use crate::Cardinality;
use crate::Claim;
use crate::attribute::Relation;
use crate::constraint::TypeOf;
use crate::corpus::{Constrained, CorpusRelation, Selector};
use crate::environment::Environment;
use crate::matching::{by_places, reads_several};
use crate::negation::Negation;
use crate::planner::RelativeBound;
use crate::proposition::Proposition;
use crate::proposition::slots::Slot;
use crate::query::Output;
use crate::query::{Application, Restriction};
use crate::selection::{Match, Selection};
use crate::selective::Ranking;
use crate::stated;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::{Any, Record};
use crate::{Binding, Entity, EvaluationError, Parameters, Premise, Schema, Term, Value};
use futures_util::{TryStreamExt as _, stream};
use serde::Serialize;
use std::fmt::Display;
use std::fmt::{Formatter, Result as FmtResult};
use std::future;
use std::ops::Not;
use std::pin::Pin;
use std::sync::Arc;

use super::all::{AttributeQueryAll, IS, OF};
use super::beside::{Ahead, Answered, Beside, beside};
use super::only::AttributeQueryOnly;
use crate::attribute::{AttributeDescriptor, Keyed, The};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::nesting::Descent;
use crate::concept::query::{CAUSE, ConceptQuery, DEDUCED, LAYER};
use crate::rule::statement::Reach;
use crate::source::{DerivesRelation, SelectRules};
use crate::try_stream;
use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use dialog_corpus::Symbol;

/// Type-erased attribute query that dispatches between cardinality variants.
///
/// `All` yields every matching fact (Cardinality::Many semantics).
/// `Only` yields one winner per `(attribute, entity)` pair (Cardinality::One).
///
/// When constructed with `cardinality: None` or `Some(Cardinality::Many)`,
/// the `All` variant is used. `Some(Cardinality::One)` selects `Only`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum DynamicAttributeQuery {
    /// Yield all matching facts.
    All(AttributeQueryAll),
    /// Yield only the winning fact per `(attribute, entity)`.
    Only(AttributeQueryOnly),
}

impl DynamicAttributeQuery {
    /// The slots of this read that take values of one type (see
    /// [`slots`](crate::proposition::slots)).
    pub(crate) fn each_slot<'a>(&'a self, visit: &mut dyn FnMut(Slot<'a>)) {
        match self {
            DynamicAttributeQuery::All(query) => query.each_slot(visit),
            DynamicAttributeQuery::Only(query) => query.each_slot(visit),
        }
    }

    /// Create a new attribute query with the given cardinality.
    ///
    /// `None` or `Some(Cardinality::Many)` → `All` variant.
    /// `Some(Cardinality::One)` → `Only` variant.
    ///
    /// Scalar semantics in both variants: zero rows on miss.
    /// Set-widening (`Absent` on miss) is a semantic-layer construct
    /// realized by [`OptionalAttributeQuery`](crate::optional::OptionalAttributeQuery).
    pub fn new(
        the: Term<Relation>,
        of: Term<Entity>,
        is: Term<Any>,
        cause: Term<Vec<u8>>,
        cardinality: Option<Cardinality>,
    ) -> Self {
        match cardinality {
            Some(Cardinality::One) => {
                DynamicAttributeQuery::Only(AttributeQueryOnly::new(the, of, is, cause))
            }
            _ => DynamicAttributeQuery::All(AttributeQueryAll::new(the, of, is, cause)),
        }
    }

    /// Whether `other` is this query written again: it reads the same
    /// cells, bound alike, under the same cardinality. Two such queries
    /// differ only in the handle each stores its claim under.
    pub(crate) fn reads_as(&self, other: &Self) -> bool {
        match (self, other) {
            (DynamicAttributeQuery::All(one), DynamicAttributeQuery::All(other)) => {
                one.reads_as(other)
            }
            (DynamicAttributeQuery::Only(one), DynamicAttributeQuery::Only(other)) => {
                one.reads_as(other)
            }
            _ => false,
        }
    }

    /// This query choosing one claim of each cell by `ranking`: the
    /// read a concept field declaring a selective aggregator makes of its stored
    /// claims.
    pub(crate) fn ranked(self, ranking: Ranking) -> Self {
        let query = match self {
            DynamicAttributeQuery::Only(query) => query,
            DynamicAttributeQuery::All(query) => AttributeQueryOnly::electing(query, None),
        };
        DynamicAttributeQuery::Only(query.ranked(ranking))
    }

    pub(crate) fn ranking(&self) -> Option<&Ranking> {
        match self {
            Self::Only(query) => query.ranking(),
            Self::All(_) => None,
        }
    }

    /// Get the 'the' (attribute) term.
    pub fn the(&self) -> &Term<Relation> {
        match self {
            DynamicAttributeQuery::All(q) => q.the(),
            DynamicAttributeQuery::Only(q) => q.the(),
        }
    }

    /// Get the 'of' (entity) term.
    pub fn of(&self) -> &Term<Entity> {
        match self {
            DynamicAttributeQuery::All(q) => q.of(),
            DynamicAttributeQuery::Only(q) => q.of(),
        }
    }

    /// Get the 'is' (value) parameter.
    pub fn is(&self) -> &Term<Any> {
        match self {
            DynamicAttributeQuery::All(q) => q.is(),
            DynamicAttributeQuery::Only(q) => q.is(),
        }
    }

    /// This query with `is` for the value it reads.
    pub(crate) fn with_value(self, is: Term<Any>) -> Self {
        match self {
            DynamicAttributeQuery::All(q) => DynamicAttributeQuery::All(q.with_value(is)),
            DynamicAttributeQuery::Only(q) => DynamicAttributeQuery::Only(q.with_value(is)),
        }
    }

    /// Return a copy with the `is` term's type narrowed to `kind`.
    /// See [`AttributeQueryAll::with_type`].
    pub(crate) fn with_type(self, kind: Kind) -> Self {
        match self {
            DynamicAttributeQuery::All(q) => DynamicAttributeQuery::All(q.with_type(kind)),
            DynamicAttributeQuery::Only(q) => DynamicAttributeQuery::Only(q.with_type(kind)),
        }
    }

    /// The value term as a row binds it: with no type where a number is
    /// bound as it is stored.
    pub(crate) fn bound_is(&self) -> Term<Any> {
        match self {
            DynamicAttributeQuery::All(query) => query.bound_is(),
            DynamicAttributeQuery::Only(query) => query.bound_is(),
        }
    }

    /// See [`AttributeQueryAll::holding_stored`].
    pub(crate) fn holding_stored(self) -> Self {
        match self {
            DynamicAttributeQuery::All(q) => DynamicAttributeQuery::All(q.holding_stored()),
            DynamicAttributeQuery::Only(q) => DynamicAttributeQuery::Only(q.holding_stored()),
        }
    }

    /// See [`AttributeQueryAll::is_ranged`].
    pub(crate) fn is_ranged(&self) -> bool {
        match self {
            DynamicAttributeQuery::All(query) => query.is_ranged(),
            DynamicAttributeQuery::Only(query) => query.is_ranged(),
        }
    }

    /// See [`AttributeQueryAll::ranged`].
    pub(crate) fn ranged(self) -> Self {
        match self {
            DynamicAttributeQuery::All(q) => DynamicAttributeQuery::All(q.ranged()),
            DynamicAttributeQuery::Only(q) => DynamicAttributeQuery::Only(q.ranged()),
        }
    }

    /// Return a copy with the `the`/`of` variable terms carrying
    /// the given kinds. See [`AttributeQueryAll::with_subject_kinds`].
    pub(crate) fn with_subject_kinds(self, the: Option<Kind>, of: Option<Kind>) -> Self {
        match self {
            DynamicAttributeQuery::All(q) => {
                DynamicAttributeQuery::All(q.with_subject_kinds(the, of))
            }
            DynamicAttributeQuery::Only(q) => {
                DynamicAttributeQuery::Only(q.with_subject_kinds(the, of))
            }
        }
    }

    /// Get the 'cause' term.
    pub fn cause(&self) -> &Term<Vec<u8>> {
        match self {
            DynamicAttributeQuery::All(q) => q.cause(),
            DynamicAttributeQuery::Only(q) => q.cause(),
        }
    }

    /// The layer term (`in:`). See [`AttributeQueryAll::layer`].
    pub fn layer(&self) -> &Term<Entity> {
        match self {
            DynamicAttributeQuery::All(q) => q.layer(),
            DynamicAttributeQuery::Only(q) => q.layer(),
        }
    }

    /// This scan over `layer` (`in:`).
    pub fn with_layer(self, layer: Term<Entity>) -> Self {
        match self {
            DynamicAttributeQuery::All(q) => DynamicAttributeQuery::All(q.with_layer(layer)),
            DynamicAttributeQuery::Only(q) => DynamicAttributeQuery::Only(q.with_layer(layer)),
        }
    }

    /// The `deduced:` term: blank for a read that does not ask whether
    /// its rows were deduced. See [`AttributeQueryAll::with_deduced`].
    pub fn deduced(&self) -> &Term<bool> {
        match self {
            DynamicAttributeQuery::All(q) => q.deduced(),
            DynamicAttributeQuery::Only(q) => q.deduced(),
        }
    }

    /// This read asking whether its rows were deduced (`deduced:`): a
    /// constant `true` reads deduced facts only, `false` written facts
    /// only, a variable both, binding which each row is.
    pub fn with_deduced(self, deduced: Term<bool>) -> Self {
        match self {
            DynamicAttributeQuery::All(q) => DynamicAttributeQuery::All(q.with_deduced(deduced)),
            DynamicAttributeQuery::Only(q) => DynamicAttributeQuery::Only(q.with_deduced(deduced)),
        }
    }

    /// See [`AttributeQueryAll::is_unconstrained`].
    pub(crate) fn is_unconstrained(&self) -> bool {
        self.every().is_unconstrained()
    }

    /// The read of every claim, the one this read elects among.
    fn every(&self) -> &AttributeQueryAll {
        match self {
            DynamicAttributeQuery::All(q) => q,
            DynamicAttributeQuery::Only(q) => q.every(),
        }
    }

    /// Whether this read finds written facts alone: one that asks for them
    /// (`deduced: false`).
    pub(crate) fn written_only(&self) -> bool {
        self.every().written_only()
    }

    /// The [`Selector`] this scan would issue against a store *given*
    /// the bindings in `source`, resolving each term to a constant where the
    /// row binds it. This is the same selector the scan's own evaluation
    /// builds per row; exposed so a planner can estimate the scan's range
    /// size without evaluating it. Returns an error only when nothing
    /// constrains the selector (which cannot happen for a well-formed
    /// attribute scan).
    pub fn resolved_selector(
        &self,
        source: &Match,
    ) -> Result<Selector<Constrained>, EvaluationError> {
        let the = self.the().resolve(source);
        let of = self.of().resolve(source);
        let is = super::all::resolved_is(self.is(), source);
        let cause = self.cause().resolve(source);
        let layer = self.layer().resolve(source);
        let resolved = AttributeQueryAll::lookup(the, of, is, cause).with_layer(layer);
        self.every().selecting(&resolved, source)
    }

    /// Whether this scan, its value bound by `source` or written in it,
    /// reads a range of numbers: in value order then, not sorted on the
    /// entity. A number another read bound is one where the scan's type reads
    /// several stored numbers as it ([`reads_several`]). A decimal written with its places is read through
    /// them whatever type the scan has ([`by_places`]).
    pub(crate) fn pinned_by(&self, source: &Match) -> bool {
        let (name, kind) = match self.is() {
            Term::Constant(value) => return by_places(value),
            Term::Variable { name: None, .. } => return false,
            Term::Variable {
                name: Some(name),
                descriptor: Any(kind),
            } => (name, kind.as_ref()),
        };
        // Most scans read a type of no number: asked without a lookup.
        if kind.is_some_and(|kind| {
            kind.primitive_part()
                .intersect(Primitive::NUMBERS)
                .is_none()
        }) {
            return false;
        }
        let Some(value) = source.get(name).and_then(Binding::as_value) else {
            return false;
        };
        value.data_type().is_number()
            && (by_places(value)
                || kind.is_some_and(|kind| reads_several(kind) && !source.written(name)))
    }

    /// Get the source term (internal claim handle).
    pub fn source(&self) -> &Term<Record> {
        match self {
            DynamicAttributeQuery::All(q) => q.source(),
            DynamicAttributeQuery::Only(q) => q.source(),
        }
    }

    /// Map `Term<Relation>` to `Term<CorpusRelation>`.
    pub fn attribute(&self) -> Term<CorpusRelation> {
        match self {
            DynamicAttributeQuery::All(q) => q.attribute(),
            DynamicAttributeQuery::Only(q) => q.attribute(),
        }
    }

    /// Get the cardinality of this query.
    pub fn cardinality(&self) -> Cardinality {
        match self {
            DynamicAttributeQuery::All(_) => Cardinality::Many,
            DynamicAttributeQuery::Only(_) => Cardinality::One,
        }
    }

    /// Returns the schema describing this application's parameters.
    pub fn schema(&self) -> Schema {
        match self {
            DynamicAttributeQuery::All(q) => q.schema(),
            DynamicAttributeQuery::Only(q) => q.schema(),
        }
    }

    /// Estimate cost based on how many parameters are constrained and cardinality.
    pub fn estimate(&self, env: &Environment) -> Option<usize> {
        match self {
            DynamicAttributeQuery::All(q) => q.estimate(env),
            DynamicAttributeQuery::Only(q) => q.estimate(env),
        }
    }

    /// Returns the parameters for this query.
    pub fn parameters(&self) -> Parameters {
        match self {
            DynamicAttributeQuery::All(q) => q.parameters(),
            DynamicAttributeQuery::Only(q) => q.parameters(),
        }
    }

    /// Evaluate: the facts written under the relation and the facts
    /// rules deduce into it, alike.
    ///
    /// A read of a named relation first asks the environment whether
    /// any rule derives the relation ([`DerivesRelation`]), which it
    /// looks up by the relation's own keys and keeps while its rules are
    /// unchanged. While none does, the read is the
    /// scan of the written facts, which each cardinality variant boxes
    /// where it builds it, and asks for no rules. When one may, it asks
    /// for the rules deducing into the relation, as a concept read of
    /// the relation does, and reads the relation's candidates as the
    /// relation's attribute concept gathers them, written and deduced,
    /// so an attribute premise and a concept premise over one relation
    /// give the same rows ([`ConceptQuery::read_relation`]). A read of
    /// written facts alone (`deduced: false`), and a read whose relation
    /// is a variable, are the scan.
    pub fn evaluate<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        self.read(env, selection, false, Descent::default())
    }

    /// [`evaluate`](Self::evaluate), the read of a relation some rule
    /// derives polled on `descent`: that of the read this is a premise
    /// of (see [`nesting`](crate::concept::query::nesting)).
    pub(crate) fn evaluate_within<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        self.read(env, selection, false, descent)
    }

    /// [`evaluate`](Self::evaluate), naming the entity and the value
    /// when they are blank and the relation's candidates answer
    /// (`name_blanks`): what a query of the attribute does, which spells
    /// each row's claim from its bindings. A premise reads with its
    /// blanks as they are: a name would join premises that share it.
    fn read<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
        name_blanks: bool,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        // A read of written facts alone, a concept's scan of its stored
        // claims among them, is the scan, and builds nothing more.
        if self.written_only() {
            return self.scan(env, selection);
        }
        let Some(reach) = self.reach() else {
            return self.scan(env, selection);
        };
        Box::pin(try_stream! {
            // The stored facts are read whatever the answer, so the scan
            // sets out while a question that is not answered from memory
            // is on its way.
            let question = Provider::<DerivesRelation>::execute(env, reach);
            let answered =
                beside(question, selection, |rows| self.clone().scan(env, rows)).await?;
            let rows = match answered {
                Answered::Read(rows) => rows,
                Answered::Known(false, selection) => self.scan(env, selection),
                Answered::Known(true, selection) => {
                    let selection: Pin<Box<dyn Selection + 'a>> = Box::pin(selection);
                    self.deduced_too(env, selection, name_blanks, descent).await?
                }
                Answered::Another(selection, under_way) => {
                    let read = self.deduced_too(env, selection, name_blanks, descent);
                    let rows = stream::once(read).try_flatten();
                    Box::pin(Beside::new(Box::pin(rows), under_way))
                }
            };
            for await row in rows {
                yield row?;
            }
        })
    }

    /// This read of a relation some rule derives: [`derived`](Self::derived),
    /// boxed so its two-step lookup state does not bloat the stream
    /// allocated for every scan of a relation none does.
    async fn deduced_too<'a, Env>(
        self,
        env: &'a Env,
        selection: Pin<Box<dyn Selection + 'a>>,
        name_blanks: bool,
        descent: Descent<'a>,
    ) -> Result<Pin<Box<dyn Selection + 'a>>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let read = if name_blanks {
            self.with_blanks_named()
        } else {
            self
        };
        Box::pin(read.derived(env, selection, descent)).await
    }

    /// What a rule has to conclude for this read to answer more than its
    /// scan does: a named relation, or a variable one over the entries of a
    /// keyed collection. `None` for a read that is its scan whatever the
    /// rules are.
    fn reach(&self) -> Option<Reach> {
        if self.written_only() {
            return None;
        }
        match self.the() {
            Term::Constant(Value::Symbol(relation)) => Some(Reach::Relation(relation.clone())),
            _ => self
                .collection()
                .map(|(collection, _)| Reach::of(&collection)),
        }
    }

    /// Whether this read may answer the rows that extend `row` out of the
    /// order of `variable`, which a merge join steps through its inputs in.
    /// The merge sorts the rows of such a read.
    ///
    /// Three reads do:
    ///
    /// - one of a relation some rule derives, which answers in the order
    ///   the relation's candidates are gathered in;
    /// - one joined on its value. A value too long for a key is stored
    ///   under its beginning and a hash, so two that begin alike are not
    ///   in order; and a read that elects answers the winner of each cell,
    ///   or of each layer's claims of it, where the cell's or the layer's
    ///   first claim was met;
    /// - one whose scan walks an index that another component leads
    ///   ([`walks_in_order`](Self::walks_in_order)).
    pub(crate) async fn answers_unsorted<Env>(
        &self,
        env: &Env,
        variable: &str,
        row: &Match,
    ) -> Result<bool, EvaluationError>
    where
        Env: Provider<DerivesRelation> + ConditionalSync,
    {
        if self.is().name() == Some(variable) {
            return Ok(true);
        }
        if !self.walks_in_order(variable, row) {
            return Ok(true);
        }
        match self.reach() {
            Some(reach) => Provider::<DerivesRelation>::execute(env, reach).await,
            None => Ok(false),
        }
    }

    /// Whether the scan for `row` walks its index in the order of
    /// `variable`: whether `variable` is the first component of the index
    /// that the selector leaves open.
    ///
    /// [`sort_order`](Self::sort_order) says so of the terms as written,
    /// which is what a plan can tell. The index is chosen by the selector
    /// (`selector_range`), and that also knows what the row binds, and the
    /// prefixes and bounds the terms' kinds add. A component that is open
    /// and has no name, a blank, leads the order as a named one does.
    fn walks_in_order(&self, variable: &str, row: &Match) -> bool {
        let Ok(selector) = self.resolved_selector(row) else {
            return false;
        };
        let the = (selector.attribute().is_none(), self.the().name());
        let of = (selector.entity().is_none(), self.of().name());
        let is = (selector.value().is_none(), self.is().name());
        let narrows_attribute = selector.attribute_prefix().is_some()
            || selector.attribute_lower().is_some()
            || selector.attribute_upper().is_some();
        // A read that elects among a known attribute's claims reads every
        // claim of a cell, whatever its value's kind says, unless a planner
        // marked it as ranged.
        let narrows_value = (selector.value_prefix().is_some()
            || selector.value_lower().is_some()
            || selector.value_upper().is_some())
            && match self {
                DynamicAttributeQuery::All(_) => true,
                DynamicAttributeQuery::Only(query) => query.is_ranged() || the.0,
            };
        let by_entity =
            !of.0 || (selector.entity_prefix().is_some() && is.0 && the.0 && !narrows_attribute);
        let components = if by_entity {
            [of, the, is]
        } else if !is.0 || narrows_value {
            [is, the, of]
        } else if !the.0 || narrows_attribute {
            [the, of, is]
        } else {
            [of, the, is]
        };
        components
            .into_iter()
            .find(|(open, _)| *open)
            .is_some_and(|(_, name)| name == Some(variable))
    }

    /// This read with a blank entity bound under [`OF`] and a blank
    /// value under [`IS`], each as the blank was typed.
    fn with_blanks_named(self) -> Self {
        if !self.of().is_blank() && !self.is().is_blank() {
            return self;
        }
        let of = match self.of() {
            Term::Variable {
                name: None,
                descriptor,
            } => Term::Variable {
                name: Some(OF.into()),
                descriptor: descriptor.clone(),
            },
            of => of.clone(),
        };
        let is = match self.is() {
            Term::Variable {
                name: None,
                descriptor,
            } => Term::Variable {
                name: Some(IS.into()),
                descriptor: descriptor.clone(),
            },
            is => is.clone(),
        };
        self.reading(of, is)
    }

    /// This read as a query asked by itself, and the bounds its rows are
    /// asked (see [`AttributeQueryAll::alone`]).
    pub(crate) fn alone(self) -> (Self, Vec<TypeOf>) {
        match self {
            DynamicAttributeQuery::All(query) => {
                let (query, bounds) = query.alone(true);
                (DynamicAttributeQuery::All(query), bounds)
            }
            DynamicAttributeQuery::Only(query) => {
                let (query, bounds) = query.alone();
                (DynamicAttributeQuery::Only(query), bounds)
            }
        }
    }

    /// This read of the entity `of` and the value `is`, every other term
    /// as it is: how a caller names a blank it needs bound.
    pub fn reading(&self, of: Term<Entity>, is: Term<Any>) -> Self {
        let query = DynamicAttributeQuery::new(
            self.the().clone(),
            of,
            is,
            self.cause().clone(),
            Some(self.cardinality()),
        )
        .with_layer(self.layer().clone())
        .with_deduced(self.deduced().clone());
        match self.ranking() {
            Some(pick) => query.ranked(pick.clone()),
            None => query,
        }
    }

    /// The read of a relation some rule may derive: the relation's
    /// candidates as its attribute concept gathers them, written and
    /// deduced, or the scan when the rules found for it are none. The rules
    /// may be a round trip away, and the rows it reads by are asked for
    /// meanwhile.
    async fn derived<'a, Env>(
        self,
        env: &'a Env,
        selection: Pin<Box<dyn Selection + 'a>>,
        descent: Descent<'a>,
    ) -> Result<Pin<Box<dyn Selection + 'a>>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let mut selection = Ahead::new(selection);
        if let Some((read, ranking)) = self.relation_read() {
            let rules = Provider::<SelectRules>::execute(env, read.predicate.clone());
            let rules = selection.while_waiting(rules).await?;
            if !rules.installed().is_empty() {
                return Ok(read.read_relation(rules, ranking, selection, env, descent));
            }
        }
        // An entry of a keyed collection some rule concludes entries of:
        // read as the collection's attribute concept gathers them, at the
        // key the attribute names, or at every key, each row then binding
        // the attribute variable to the entry it read.
        if let Some((read, ranking, attribute)) = self.collection_read() {
            let rules = Provider::<SelectRules>::execute(env, read.predicate.clone());
            let rules = selection.while_waiting(rules).await?;
            if !rules.installed().is_empty() {
                let rows = read.read_relation(rules, ranking, selection, env, descent);
                return Ok(match attribute {
                    Some((attribute, collection)) => entries(rows, attribute, collection),
                    None => rows,
                });
            }
        }
        Ok(self.scan(env, selection))
    }

    /// The scan of the facts written under the relation, dispatching to
    /// the cardinality variant.
    fn scan<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        match self {
            DynamicAttributeQuery::All(query) => query.evaluate(env, selection),
            DynamicAttributeQuery::Only(query) => query.evaluate(env, selection),
        }
    }

    /// This read as a read of its relation's attribute concept, which
    /// gathers what rules deduce into the relation beside what is written
    /// under it, with the ranking it elects by when it picks; `None` for
    /// a read of written facts alone and for one whose relation is not
    /// named.
    ///
    /// The concept's field reads the relation under this read's
    /// cardinality and layer, and the concept read binds this read's
    /// entity, value and layer, and whether each fact was deduced and
    /// its cause, under parameters no field can name.
    pub(crate) fn relation_read(&self) -> Option<(ConceptQuery, Option<Ranking>)> {
        if self.written_only() {
            return None;
        }
        let Term::Constant(the) = self.the() else {
            return None;
        };
        let relation = The::from(Relation::try_from(the.clone()).ok()?);
        Some(self.read_of(relation, None))
    }

    /// This read as an occurrence of its relation's attribute concept
    /// inside a cycle of rules the relation is on
    /// ([`relation_read`](Self::relation_read)), which the fixpoint joins
    /// from its answer table. `None` for a read that asks for a fact's
    /// cause, pick or whether it was deduced, which the table's rows do not
    /// keep, and for one of written facts alone or of no relation.
    pub(crate) fn occurrence(&self) -> Option<ConceptQuery> {
        let (query, ranking) = self.relation_read()?;
        let layered = usize::from(query.terms.get(LAYER).is_some());
        let plain = ranking.is_none() && query.terms.iter().count() == 2 + layered;
        plain.then_some(query)
    }

    /// This read as a read of the attribute concept of the keyed
    /// collection it reads an entry of ([`collection`](Self::collection)),
    /// which gathers the entries rules conclude beside the written ones,
    /// at the key its attribute names or at every key. `None` for a read
    /// of written facts alone and for one of no collection.
    ///
    /// A read whose attribute is a named variable binds the entry's key
    /// under a name of its own, given with the variable and the
    /// collection, so each row can bind the variable to the entry it read
    /// ([`entries`]).
    pub(crate) fn collection_read(&self) -> Option<CollectionRead> {
        if self.written_only() {
            return None;
        }
        let (collection, key) = self.collection()?;
        let (key, attribute) = match (key, self.the()) {
            (Some(key), _) => (Term::Constant(Value::String(key)), None),
            (
                None,
                Term::Variable {
                    name: Some(name), ..
                },
            ) => (
                Term::var(The::key_operand(name)),
                Some((name.to_string(), collection.clone())),
            ),
            (None, _) => (Term::blank(), None),
        };
        let (read, ranking) = self.read_of(collection, Some(key));
        Some((read, ranking, attribute))
    }

    /// [`collection_read`](Self::collection_read) where this read stays
    /// an attribute read once a rule holding it is rewritten to read the
    /// collections rules conclude entries of
    /// ([`DeductiveRule::reading_derived`](crate::DeductiveRule::reading_derived)):
    /// a read whose attribute is a variable, or one asking for a fact's
    /// cause, its layer or whether it was deduced, which no rewrite turns into
    /// a concept read. Any other read of an entry is rewritten wherever
    /// some rule concludes entries of its collection, so it reads the
    /// collection's attribute concept as a concept premise, and none is
    /// built for it here.
    pub(crate) fn unrewritten_collection_read(&self) -> Option<CollectionRead> {
        let asks =
            !self.cause().is_blank() || !self.deduced().is_blank() || self.layer().name().is_some();
        if matches!(self.the(), Term::Constant(_)) && !asks {
            return None;
        }
        self.collection_read()
    }

    /// The read of the attribute concept over `relation` this read makes,
    /// at `key` where `relation` is a keyed collection.
    fn read_of(&self, relation: The, key: Option<Term<Any>>) -> (ConceptQuery, Option<Ranking>) {
        // A ranking chooses among every value, so the stored ones are read as
        // many: under cardinality one the scan hands over the newest alone.
        let cardinality = match self.ranking() {
            Some(_) => Cardinality::Many,
            None => self.cardinality(),
        };
        let mut descriptor = AttributeDescriptor::over(relation, "", cardinality, None);
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), self.of().clone().into());
        terms.insert(ConceptDescriptor::VALUE.to_string(), self.is().clone());
        if let Some(key) = key {
            terms.insert(The::key_operand(ConceptDescriptor::VALUE), key);
        }
        match self.layer() {
            layer @ Term::Constant(_) => descriptor = descriptor.in_layer(layer.clone()),
            layer @ Term::Variable { name: Some(_), .. } => {
                descriptor = descriptor.in_layer(Term::var(LAYER));
                terms.insert(LAYER.to_string(), Term::<Any>::from(layer));
            }
            Term::Variable { name: None, .. } => {}
        }
        if !self.deduced().is_blank() {
            terms.insert(DEDUCED.to_string(), Term::<Any>::from(self.deduced()));
        }
        if !self.cause().is_blank() {
            terms.insert(CAUSE.to_string(), Term::<Any>::from(self.cause()));
        }
        let ranking = self.ranking().cloned();
        (
            ConceptQuery {
                predicate: ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(
                    descriptor,
                )),
                terms,
            },
            ranking,
        )
    }

    /// The keyed collection this read reads an entry of, with the key it
    /// reads it at where its attribute names one: a constant attribute
    /// `domain/key` is the entry under `key` of the collection over
    /// `domain`, and a variable attribute refined to one half of a domain
    /// (as a read by key lowers to, see
    /// [`shaped`](crate::proposition::shaped)) any entry of it. `None`
    /// for an attribute that is neither.
    ///
    /// Whether the collection is one at all is the caller's to know: a
    /// constant attribute is an entry of a collection only where some
    /// rule concludes entries of it.
    pub(crate) fn collection(&self) -> Option<(The, Option<String>)> {
        match self.the() {
            Term::Constant(Value::Symbol(relation)) => {
                let (domain, name) = relation.split().ok()?;
                Some((
                    The::collection(domain, Keyed::from(name.shape())),
                    Some(relation.name().to_string()),
                ))
            }
            Term::Variable { .. } => {
                let kind = self.the().kind()?;
                let refinement = kind.refinement()?;
                let domain = refinement.prefix.as_deref()?.strip_suffix('/')?;
                let shape = refinement.name_shape?;
                let domain = Symbol::try_from(domain.to_owned()).ok()?;
                Some((The::collection(domain, Keyed::from(shape)), None))
            }
            _ => None,
        }
    }

    /// The variable this read binds each entry of a keyed collection's
    /// attribute to, where it reads every entry of the collection: a named
    /// attribute variable refined to a domain. `None` for a read of one
    /// relation, which a key range cannot narrow.
    fn entry_variable(&self) -> Option<&str> {
        let name = self.the().name()?;
        let (_, None) = self.collection()? else {
            return None;
        };
        Some(name)
    }

    /// This read of the entries whose key is in the interval `key` states
    /// ([`The::entries_within`]): the range a comparison of the key with a
    /// constant proved. `None` for a read of no collection's entries, and
    /// where `key` gives no range.
    pub(crate) fn within_keys(&self, key: &Kind) -> Option<Self> {
        self.entry_variable()?;
        let (collection, _) = self.collection()?;
        let entries = collection.entries_within(self.the().kind()?, key)?;
        Some(self.clone().with_subject_kinds(Some(entries), None))
    }

    /// Whether this read, made with `bound` bound, scans the range of
    /// entries its attribute variable states
    /// ([`within_keys`](Self::within_keys)).
    pub(crate) fn takes_key_range(&self, bound: &Environment) -> bool {
        let ranged = |kind: Kind| {
            kind.refinement()
                .is_some_and(|kind| kind.interval.is_some())
        };
        self.entry_variable()
            .is_some_and(|name| !bound.contains(name))
            && !self.is().is_bound(bound)
            && self.the().kind().is_some_and(ranged)
    }

    /// Whether `range` bounds the entry this read binds its attribute
    /// variable to ([`entry_variable`](Self::entry_variable)): a
    /// comparison of the collection's key, restated over the attribute
    /// (see the planner's `relative_ranges`).
    pub(crate) fn compares_key_with(&self, range: &RelativeBound) -> bool {
        self.entry_variable() == Some(range.key.as_str())
    }

    /// Whether, with the variables in `bound` bound, a comparison of the
    /// collection's key with a variable bound before this read can give its
    /// scan a key range ([`entry_range`](Self::entry_range)): its attribute
    /// variable and its value are free, and a comparison bounds its key by
    /// a bound variable. The entity may be bound: a window names its list.
    pub(crate) fn takes_relative_bound(
        &self,
        bound: &Environment,
        relative: &[RelativeBound],
    ) -> bool {
        let Some(key) = self.entry_variable() else {
            return false;
        };
        !bound.contains(key)
            && !self.is().is_bound(bound)
            && relative
                .iter()
                .any(|range| range.key == key && bound.contains(&range.other))
    }

    /// Whether this read's key is free and compared with a variable not
    /// yet bound in `bound`: read now, it scans the whole collection,
    /// where read once that variable is bound it scans the range.
    pub(crate) fn awaits_relative_bound(
        &self,
        bound: &Environment,
        relative: &[RelativeBound],
    ) -> bool {
        let Some(key) = self.entry_variable() else {
            return false;
        };
        !bound.contains(key)
            && !self.is().is_bound(bound)
            && relative
                .iter()
                .any(|range| range.key == key && !bound.contains(&range.other))
    }

    /// The kind of this read's attribute variable that holds the range of
    /// entries `row` bounds the collection's key to, by the comparisons in
    /// `relative`; `None` where it bounds none, or the row binds the
    /// attribute already.
    ///
    /// An entry's attribute is the domain, a `/` and the key, so the
    /// attributes of one domain order as their keys do, and a range of the
    /// key is the same range of the attribute (as
    /// `ConceptQuery::relative_bounds` reads it). The range excludes whole
    /// cells, each key being a cell of its own, so it holds under every
    /// pick. A bound that is not a text, or that cannot be an attribute,
    /// gives no range on its side; the comparison stays in the rule and
    /// filters each row, so it reads more rows, never other answers.
    fn entry_range(&self, row: &Match, relative: &[RelativeBound]) -> Option<Kind> {
        let key = self.entry_variable()?;
        if row.value_of(key).is_some() {
            return None;
        }
        let (The::Collection { domain, .. }, _) = self.collection()? else {
            return None;
        };
        let mut kind = self.the().kind()?;
        let mut bounded = false;
        for range in relative.iter().filter(|range| range.key == key) {
            let Some(Value::String(value)) = row.value_of(&range.other) else {
                continue;
            };
            let Ok(entry) = CorpusRelation::try_from(format!("{}/{value}", domain.as_str())) else {
                continue;
            };
            let Some(next) =
                kind.clone()
                    .with_interval(&Value::Symbol(entry), range.inclusive, range.lower)
            else {
                continue;
            };
            kind = next;
            bounded = true;
        }
        bounded.then_some(kind)
    }

    /// [`evaluate_within`](Self::evaluate_within) of a read whose
    /// collection's key a comparison bounds by variables each incoming row
    /// binds ([`compares_key_with`](Self::compares_key_with)): each row is
    /// read by a scan of its own, ranged by that row's bounds
    /// ([`entry_range`](Self::entry_range)). One scan for all rows would
    /// range every row by the first row's bounds.
    ///
    /// Its own boxed stream, so a read that takes no such range holds
    /// nothing of it.
    pub(crate) fn evaluate_each_row<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
        relative: Arc<[RelativeBound]>,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        Box::pin(try_stream! {
            for await row in selection {
                let row = row?;
                let read = match self.entry_range(&row, &relative) {
                    Some(kind) => self.clone().with_subject_kinds(Some(kind), None),
                    None => self.clone(),
                };
                let single = stream::once(future::ready(Ok(row)));
                for await each in read.evaluate_within(env, single, descent.clone()) {
                    yield each?;
                }
            }
        })
    }

    /// The claim a row of this read holds: the one its scan cited, or,
    /// for a row the relation's candidates answered (a deduced fact, or
    /// a written one read beside deduced ones), the one its bindings
    /// spell.
    fn claim_of(&self, input: &Match) -> Result<Claim, EvaluationError> {
        if let Ok(claim) = input.prove(self.source()) {
            return Ok(claim);
        }
        // A variable attribute holds the entry of a keyed collection the
        // collection's candidates bound it to (see `entries`).
        let the = match self.the() {
            Term::Constant(the) => the.clone(),
            the @ Term::Variable { name: Some(_), .. } => {
                match input
                    .lookup(&Term::<Any>::from(the))
                    .and_then(|bound| bound.content())
                {
                    Ok(the) => the,
                    Err(_) => return input.prove(self.source()),
                }
            }
            _ => return input.prove(self.source()),
        };
        let the = Relation::try_from(the).map_err(|_| {
            EvaluationError::Store("an attribute read names no relation".to_string())
        })?;
        // A blank entity or value was read under the name a query of
        // the attribute gives it (see `with_blanks_named`).
        let of = match self.of() {
            of if of.is_blank() => Term::<Any>::var(OF),
            of => Term::<Any>::from(of),
        };
        let is = match self.is() {
            is if is.is_blank() => Term::<Any>::var(IS),
            is => is.clone(),
        };
        let of = Entity::try_from(input.lookup(&of)?.content()?)?;
        let is = input.lookup(&is)?.content()?;
        Ok(Claim { the, of, is })
    }

    /// Execute this query, returning a stream of claims.
    pub fn perform<'a, Env>(self, env: &'a Env) -> impl Output<Claim> + 'a
    where
        Env: crate::Scope<'a>,
        Self: Sized,
    {
        Application::perform(self, env)
    }
}

/// A read of a keyed collection's attribute concept
/// ([`DynamicAttributeQuery::collection_read`]): the concept read, the
/// ranking it elects by, and the attribute variable each row binds with
/// the collection its entries are of, where the read names one.
pub(crate) type CollectionRead = (ConceptQuery, Option<Ranking>, Option<(String, The)>);

/// `rows` of a collection's attribute concept, read at the key under the
/// key operand of `attribute`, each binding `attribute` to the entry of
/// `collection` it read: what the scan of the collection's domain binds
/// the variable to. A row already binding `attribute` to another entry
/// is no match.
fn entries<'a>(
    rows: Pin<Box<dyn Selection + 'a>>,
    attribute: String,
    collection: The,
) -> Pin<Box<dyn Selection + 'a>> {
    let variable = Term::<Any>::var(&attribute);
    let key = Term::<Any>::var(The::key_operand(&attribute));
    Box::pin(try_stream! {
        for await row in rows {
            let mut row: Match = row?;
            let Value::String(name) = row.lookup(&key)?.content()? else {
                continue;
            };
            let Ok(entry) = collection.entry(&name) else {
                continue;
            };
            if row.bind(&variable, Value::Symbol(entry)).is_ok() {
                yield row;
            }
        }
    })
}

impl Application for DynamicAttributeQuery {
    type Conclusion = Claim;

    fn evaluate<'a, Env, M: Selection + 'a>(self, selection: M, env: &'a Env) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let (query, bounds) = self.alone();
        stated::holding(query.evaluate(env, selection), bounds)
    }

    fn realize(&self, input: Match) -> Result<Claim, EvaluationError> {
        self.claim_of(&input)
    }

    /// Evaluate, then spell each row's claim. A row of the relation's
    /// candidates holds no fact to cite, so its claim is spelled from its
    /// bindings: the read names a blank entity or value (see `read`), and
    /// a blank still matches any.
    fn perform<'a, Env>(self, env: &'a Env) -> impl Output<Claim> + 'a
    where
        Env: crate::Scope<'a>,
        Self: Sized,
    {
        stated::claims(self, env, Self::is, |query, env| {
            // A read that elects does not see the bound of its value.
            let (query, bounds) = match query {
                DynamicAttributeQuery::All(query) => {
                    let (query, bounds) = query.placed(true);
                    (DynamicAttributeQuery::All(query), bounds)
                }
                query => query.alone(),
            };
            let rows = query.read(env, Match::new().seed(), true, Descent::default());
            stated::holding_boxed(rows, bounds)
        })
    }

    fn bindings(&self, claim: &Claim) -> Option<Match> {
        match self {
            DynamicAttributeQuery::All(q) => Application::bindings(q, claim),
            DynamicAttributeQuery::Only(q) => Application::bindings(q, claim),
        }
    }

    fn binds(&self) -> Option<Vec<&str>> {
        match self {
            DynamicAttributeQuery::All(q) => q.binds(),
            DynamicAttributeQuery::Only(q) => q.binds(),
        }
    }

    fn restrict(&self, entity: &Entity) -> Restriction<Self> {
        match self.of() {
            Term::Constant(Value::Entity(this)) if this == entity => {
                Restriction::Scoped(self.clone())
            }
            Term::Constant(_) => Restriction::Unaffected,
            Term::Variable {
                name: Some(name), ..
            } if [
                self.the().name(),
                self.is().name(),
                self.cause().name(),
                self.layer().name(),
                self.deduced().name(),
            ]
            .into_iter()
            .flatten()
            .any(|other| other == &**name) =>
            {
                // `of` joins another slot through a shared variable
                // name; pinning it would sever the join.
                Restriction::Unsupported
            }
            _ => {
                let scoped = DynamicAttributeQuery::new(
                    self.the().clone(),
                    Term::Constant(Value::Entity(entity.clone())),
                    self.is().clone(),
                    self.cause().clone(),
                    Some(self.cardinality()),
                )
                .with_layer(self.layer().clone())
                .with_deduced(self.deduced().clone());
                // A ranked read elects one claim per cell; the scoped
                // re-read must elect the same way or it would deliver
                // every candidate of the entity.
                Restriction::Scoped(match self.ranking() {
                    Some(pick) => scoped.ranked(pick.clone()),
                    None => scoped,
                })
            }
        }
    }
}

impl TryFrom<&DynamicAttributeQuery> for Selector<Constrained> {
    type Error = EvaluationError;

    fn try_from(from: &DynamicAttributeQuery) -> Result<Self, Self::Error> {
        match from {
            DynamicAttributeQuery::All(q) => Selector::try_from(q),
            DynamicAttributeQuery::Only(q) => Selector::try_from(q),
        }
    }
}

impl Display for DynamicAttributeQuery {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            DynamicAttributeQuery::All(q) => Display::fmt(q, f),
            DynamicAttributeQuery::Only(q) => Display::fmt(q, f),
        }
    }
}

impl Not for DynamicAttributeQuery {
    type Output = Premise;

    fn not(self) -> Self::Output {
        Premise::Unless(Negation::not(Proposition::Attribute(Box::new(self))))
    }
}

impl From<DynamicAttributeQuery> for Proposition {
    fn from(query: DynamicAttributeQuery) -> Self {
        Proposition::Attribute(Box::new(query))
    }
}

impl From<DynamicAttributeQuery> for Premise {
    fn from(query: DynamicAttributeQuery) -> Self {
        Premise::Assert(Proposition::Attribute(Box::new(query)))
    }
}

impl From<&DynamicAttributeQuery> for Premise {
    fn from(query: &DynamicAttributeQuery) -> Self {
        Premise::Assert(Proposition::Attribute(Box::new(query.clone())))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::Value;
    use crate::attribute::AttributeStatement;
    use crate::corpus::Type as ValueType;
    use crate::optional::OptionalAttributeQuery;
    use crate::query::Output;
    use crate::selection::{Match, Selection};
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::the;
    use crate::type_system::{Primitive, Type as Kind};
    use dialog_peer::helpers::{test_repo, test_session_with_peer};

    /// Construct an optional `is` variable. The query derives its
    /// resolution from the `is` term, so typing the slot as optional
    /// is what flips the query into Absent-fallback mode.
    fn optional_is(name: &str) -> Term<Any> {
        Term::<Any>::typed_var(name, Kind::from(Primitive::ALL).optional())
    }

    macro_rules! assert_relation {
        ($branch:expr, $operator:expr, $the:expr, $of:expr, $is:expr) => {{
            $branch
                .transaction()
                .assert($the.clone().of($of.clone()).is($is))
                .commit()
                .publish()
                .perform($operator)
                .await
                .unwrap();
        }};
    }

    /// An attribute query asked by itself holds the bound its value's type
    /// states (#1255), where the range it scans is wider than the bound (a
    /// `float`, whose range begins at the float before) and where it spans
    /// every number type, under every cardinality, with the value named and
    /// blank, and by each way of asking.
    #[dialog_common::test]
    async fn it_holds_a_bound_of_a_query_asked_by_itself() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let below = 1.5f64.next_down();
        for value in [below, 1.5, 2.5] {
            branch
                .transaction()
                .assert(the!("demo/score").of(Entity::new()?).is(value))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        // Its newest is below the bound, and no older one stands for it.
        let fell = Entity::new()?;
        for value in [7.5, 0.5] {
            branch
                .transaction()
                .assert(the!("demo/score").of(fell.clone()).is(value))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let kept = |cardinality| {
            let one = vec![Value::Float(1.5), Value::Float(2.5)];
            match cardinality {
                Cardinality::One => one,
                Cardinality::Many => [one, vec![Value::Float(7.5)]].concat(),
            }
        };
        let mut wrong = Vec::new();
        for kind in [Kind::from(ValueType::Float), Kind::from(Primitive::NUMERIC)] {
            let kind = kind
                .with_interval(&Value::Float(1.5), true, true)
                .expect("a float takes a bound");
            for is in [Term::<Any>::var("score"), Term::blank()] {
                for cardinality in [Cardinality::One, Cardinality::Many] {
                    let query = DynamicAttributeQuery::new(
                        Term::from(the!("demo/score")),
                        Term::<Entity>::var("this"),
                        is.clone().with_kind(kind.clone()),
                        Term::blank(),
                        Some(cardinality),
                    );
                    let direct = match query.clone() {
                        DynamicAttributeQuery::All(q) => {
                            Application::perform(q, &source).try_vec().await?
                        }
                        DynamicAttributeQuery::Only(q) => {
                            Application::perform(q, &source).try_vec().await?
                        }
                    };
                    let whole = Application::perform(query, &source).try_vec().await?;
                    for (how, claims) in [("whole", whole), ("direct", direct)] {
                        let mut values: Vec<Value> =
                            claims.iter().map(|claim| claim.is().clone()).collect();
                        values.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                        if values != kept(cardinality) {
                            wrong.push(format!("{how} {is} {cardinality:?} {kind}: {values:?}"));
                        }
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));

        // A lookup that may find nothing elects before it asks, too.
        let kind = Kind::from(ValueType::Float)
            .with_interval(&Value::Float(1.5), true, true)
            .expect("a float takes a bound");
        let maybe = OptionalAttributeQuery::new(
            Term::from(the!("demo/score")),
            Term::from(fell),
            Term::<Any>::var("score").with_kind(kind),
            Term::blank(),
            Some(Cardinality::One),
        );
        let rows = Selection::try_vec(Application::evaluate(maybe, Match::new().seed(), &source));
        assert_eq!(rows.await?.len(), 0);
        Ok(())
    }

    /// A relation nothing deduces into holds written facts alone: asked
    /// for deduced facts only (`deduced: true`) it reads nothing, asked
    /// for written ones (`false`) or left to say (a variable) it reads
    /// the written fact, the variable bound to `false`; under one and
    /// under many alike.
    #[dialog_common::test]
    async fn it_reads_a_relation_nothing_deduces_as_written() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        for cardinality in [Cardinality::One, Cardinality::Many] {
            let rows = async |deduced: Term<bool>| -> anyhow::Result<Vec<(Value, Option<Value>)>> {
                let query = DynamicAttributeQuery::new(
                    Term::from(the!("person/name")),
                    Term::var("person"),
                    Term::var("name"),
                    Term::blank(),
                    Some(cardinality),
                )
                .with_deduced(deduced);
                let rows =
                    Selection::try_vec(Application::evaluate(query, Match::new().seed(), &source))
                        .await?;
                Ok(rows
                    .iter()
                    .map(|row| {
                        (
                            row.value_of("name").cloned().expect("a name"),
                            row.value_of("made").cloned(),
                        )
                    })
                    .collect())
            };
            let alice = Value::String("Alice".to_string());
            assert_eq!(rows(Term::from(true)).await?, vec![], "{cardinality:?}");
            assert_eq!(
                rows(Term::from(false)).await?,
                vec![(alice.clone(), None)],
                "{cardinality:?}"
            );
            assert_eq!(
                rows(Term::var("made")).await?,
                vec![(alice.clone(), Some(Value::Boolean(false)))],
                "{cardinality:?}"
            );
            assert_eq!(
                rows(Term::blank()).await?,
                vec![(alice, None)],
                "{cardinality:?}"
            );
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_evaluates() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let name_attr = the!("person/name");

        branch
            .transaction()
            .assert(name_attr.clone().of(alice.clone()).is("Alice".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = DynamicAttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::Many),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let selection = Application::evaluate(query, Match::new().seed(), &source);

        let results = Selection::try_vec(selection).await?;

        assert_eq!(results.len(), 1);

        let candidate = &results[0];

        assert!(candidate.contains(&Term::var("person")));
        assert!(candidate.contains(&Term::var("name")));

        let person_id: Entity =
            Entity::try_from(candidate.lookup(&Term::var("person"))?.content()?)?;
        let name_value: Value = candidate.lookup(&Term::var("name"))?.content()?;

        assert_eq!(person_id, alice);
        assert_eq!(name_value, Value::String("Alice".to_string()));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_single_value_for_cardinality_one() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let name_attr = the!("person/name");

        branch
            .transaction()
            .assert(name_attr.clone().of(alice.clone()).is("Alice".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        branch
            .transaction()
            .assert(name_attr.clone().of(alice.clone()).is("Alicia".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = DynamicAttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(
            results.len(),
            1,
            "Cardinality::One should return only one value per entity-attribute pair, got {}",
            results.len()
        );

        let query_many = DynamicAttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::Many),
        );

        let results_many = query_many.perform(&source).try_vec().await?;

        assert_eq!(
            results_many.len(),
            2,
            "Cardinality::Many should return all values, got {}",
            results_many.len()
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_selects_winner_via_eav_scan() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let name_attr = the!("person/name");
        let age_attr = the!("person/age");

        assert_relation!(branch, &operator, name_attr, alice, "Alice".to_string());
        assert_relation!(branch, &operator, name_attr, alice, "Alicia".to_string());
        assert_relation!(branch, &operator, age_attr, alice, 30i64);

        let query = DynamicAttributeQuery::new(
            Term::var("the"),
            Term::from(alice.clone()),
            Term::var("value"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(
            results.len(),
            2,
            "EAV scan with Cardinality::One should return one value per attribute, got {}",
            results.len()
        );

        let name_results: Vec<_> = results.iter().filter(|f| *f.the() == name_attr).collect();
        let age_results: Vec<_> = results.iter().filter(|f| *f.the() == age_attr).collect();

        assert_eq!(name_results.len(), 1, "Should have exactly one name result");
        assert_eq!(age_results.len(), 1, "Should have exactly one age result");
        // Written as an integer, read back raw as the narrowest type that
        // holds the number: the store keys every number in one band.
        assert_eq!(age_results[0].is(), &Value::UnsignedInt(30));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_selects_winner_via_aev_scan() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let name_attr = the!("person/name");

        assert_relation!(branch, &operator, name_attr, alice, "Alice".to_string());
        assert_relation!(branch, &operator, name_attr, alice, "Alicia".to_string());
        assert_relation!(branch, &operator, name_attr, bob, "Bob".to_string());
        assert_relation!(branch, &operator, name_attr, bob, "Robert".to_string());

        let query = DynamicAttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(
            results.len(),
            2,
            "AEV scan with Cardinality::One should return one value per entity, got {}",
            results.len()
        );

        let alice_results: Vec<_> = results.iter().filter(|f| f.of() == &alice).collect();
        let bob_results: Vec<_> = results.iter().filter(|f| f.of() == &bob).collect();

        assert_eq!(
            alice_results.len(),
            1,
            "Should have exactly one alice result"
        );
        assert_eq!(bob_results.len(), 1, "Should have exactly one bob result");

        Ok(())
    }

    #[dialog_common::test]
    async fn it_selects_winner_via_vae_scan() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let name_attr = the!("person/name");

        assert_relation!(branch, &operator, name_attr, alice, "Alice".to_string());
        assert_relation!(branch, &operator, name_attr, alice, "Alicia".to_string());

        let aev_query = DynamicAttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let aev_results = aev_query.perform(&source).try_vec().await?;
        assert_eq!(aev_results.len(), 1);
        let expected_winner_value = aev_results[0].is().clone();

        let vae_query = DynamicAttributeQuery::new(
            Term::var("the"),
            Term::var("person"),
            Term::Constant(expected_winner_value.clone()),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let vae_results = vae_query.perform(&source).try_vec().await?;

        assert_eq!(
            vae_results.len(),
            1,
            "VAE scan should return the winner after secondary lookup, got {}",
            vae_results.len()
        );
        assert_eq!(vae_results[0].is(), &expected_winner_value);

        let losing_value = if expected_winner_value == Value::String("Alice".into()) {
            Value::String("Alicia".into())
        } else {
            Value::String("Alice".into())
        };

        let vae_loser_query = DynamicAttributeQuery::new(
            Term::var("the"),
            Term::var("person"),
            Term::Constant(losing_value),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let vae_loser_results = vae_loser_query.perform(&source).try_vec().await?;

        assert_eq!(
            vae_loser_results.len(),
            0,
            "VAE scan for the losing value should return nothing, got {}",
            vae_loser_results.len()
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_picks_deterministic_winner() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let name_attr = the!("person/name");

        assert_relation!(branch, &operator, name_attr, alice, "Alice".to_string());
        assert_relation!(branch, &operator, name_attr, alice, "Alicia".to_string());

        let eav_query = DynamicAttributeQuery::new(
            Term::var("the"),
            Term::from(alice.clone()),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let eav_results = eav_query.perform(&source).try_vec().await?;
        let eav_name_results: Vec<_> = eav_results
            .iter()
            .filter(|f| *f.the() == name_attr)
            .collect();
        assert_eq!(eav_name_results.len(), 1);
        let eav_winner = eav_name_results[0].is().clone();
        assert_eq!(
            eav_winner,
            Value::String("Alicia".into()),
            "one writer's later revision wins outright"
        );

        let aev_query = DynamicAttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        let aev_results = aev_query.perform(&source).try_vec().await?;
        let aev_alice: Vec<_> = aev_results.iter().filter(|f| f.of() == &alice).collect();
        assert_eq!(aev_alice.len(), 1);
        let aev_winner = aev_alice[0].is().clone();

        assert_eq!(
            eav_winner, aev_winner,
            "EAV and AEV paths should pick the same winner"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_queries_from_the() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let name_attr = the!("person/name");

        branch
            .transaction()
            .assert(name_attr.of(alice.clone()).is("Alice".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = DynamicAttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
            None,
        );

        assert_eq!(query.the(), &Term::from(the!("person/name")));

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].of(), &alice);
        assert_eq!(results[0].is(), &Value::String("Alice".to_string()));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_executes_query() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let name_attr = the!("person/name");

        branch
            .transaction()
            .assert(name_attr.clone().of(alice.clone()).is("Alice".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = DynamicAttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::var("name"),
            Term::var("cause"),
            Some(Cardinality::Many),
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(results.len(), 1);
        let fact = &results[0];
        assert_eq!(fact.the(), &name_attr);
        assert_eq!(fact.of(), &alice);
        assert_eq!(fact.is(), &Value::String("Alice".to_string()));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_retracts_facts() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;

        let alice_name: AttributeStatement = the!("user/name")
            .of(alice.clone())
            .is("Alice".to_string())
            .into();

        branch
            .transaction()
            .assert(alice_name.clone())
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = DynamicAttributeQuery::new(
            Term::from(the!("user/name")),
            alice.clone().into(),
            Term::blank(),
            Term::blank(),
            None,
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].of(), &alice);
        assert_eq!(results[0].is(), &Value::String("Alice".to_string()));

        branch
            .transaction()
            .retract(alice_name)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query2 = DynamicAttributeQuery::new(
            Term::from(the!("user/name")),
            alice.clone().into(),
            Term::blank(),
            Term::blank(),
            None,
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results2 = query2.perform(&source).try_vec().await?;

        assert_eq!(results2.len(), 0, "Fact should be retracted");

        Ok(())
    }

    #[dialog_common::test]
    async fn it_mixes_constants_and_variables() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;

        branch
            .transaction()
            .assert(the!("user/name").of(alice.clone()).is("Alice".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = DynamicAttributeQuery::new(
            Term::from(the!("user/name")),
            alice.clone().into(),
            Term::blank(),
            Term::blank(),
            None,
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(results.len(), 1, "Should find Alice's name fact");
        assert_eq!(results[0].domain(), "user");
        assert_eq!(results[0].name(), "name");
        assert_eq!(results[0].of(), &alice);
        assert_eq!(results[0].is(), &Value::String("Alice".to_string()));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_queries_without_descriptor() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        branch
            .transaction()
            .assert(the!("user/name").of(alice.clone()).is("Alice".to_string()))
            .assert(the!("user/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = DynamicAttributeQuery::new(
            Term::from(the!("user/name")),
            Term::blank(),
            Term::blank(),
            Term::blank(),
            None,
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(results.len(), 2, "Should find both Alice and Bob");

        let has_alice = results
            .iter()
            .any(|f| f.of == alice && f.is == Value::String("Alice".to_string()));
        let has_bob = results
            .iter()
            .any(|f| f.of == bob && f.is == Value::String("Bob".to_string()));
        assert!(has_alice && has_bob);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_accepts_string_literal_as_value_term() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;

        branch
            .transaction()
            .assert(the!("user/name").of(alice.clone()).is("Alice".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = DynamicAttributeQuery::new(
            Term::from(the!("user/name")),
            alice.clone().into(),
            Term::constant("Alice".to_string()),
            Term::blank(),
            None,
        );

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;
        assert_eq!(results.len(), 1);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_queries_via_dynamic_expression() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let premise: Premise = the!("person/name")
            .of(alice.clone())
            .is(Term::<String>::var("name"))
            .into();

        let query = match premise {
            Premise::Assert(Proposition::Attribute(q)) => *q,
            _ => panic!("Expected Attribute query"),
        };

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].of(), &alice);
        assert_eq!(results[0].is(), &Value::String("Alice".into()));

        Ok(())
    }

    mod person {
        use crate::Attribute;

        #[derive(Attribute, Clone)]
        pub struct Name(pub String);
    }

    #[dialog_common::test]
    async fn it_queries_via_typed_expression() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;

        branch
            .transaction()
            .assert(person::Name::of(alice.clone()).is("Alice"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let premise: Premise = person::Name::of(alice.clone())
            .is(Term::<String>::var("name"))
            .into();

        let query = match premise {
            Premise::Assert(Proposition::Attribute(q)) => *q,
            _ => panic!("Expected Attribute query"),
        };

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let results = query.perform(&source).try_vec().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].of(), &alice);
        assert_eq!(results[0].is(), &Value::String("Alice".into()));

        Ok(())
    }

    /// The associative layer is scalar: a set-widened (`Nothing`-
    /// bearing) `is` kind is stripped at construction, in both
    /// cardinality variants. Set-widening belongs to
    /// [`OptionalAttributeQuery`](crate::optional::OptionalAttributeQuery).
    #[dialog_common::test]
    fn it_normalizes_optional_is_kind_at_construction() {
        let many = DynamicAttributeQuery::new(
            Term::var("the"),
            Term::var("of"),
            optional_is("is"),
            Term::var("cause"),
            Some(Cardinality::Many),
        );
        let one = DynamicAttributeQuery::new(
            Term::var("the"),
            Term::var("of"),
            optional_is("is"),
            Term::var("cause"),
            Some(Cardinality::One),
        );
        assert!(!many.is().is_optional(), "Many variant strips Nothing");
        assert!(!one.is().is_optional(), "One variant strips Nothing");
        assert!(matches!(many, DynamicAttributeQuery::All(_)));
        assert!(matches!(one, DynamicAttributeQuery::Only(_)));
    }

    /// A ranked read restricted to one entity elects by the same
    /// ranking: the subscription re-reads a touched entity through
    /// `restrict`, and a read that dropped the ranking would elect the
    /// newer claim in place of the greatest.
    #[dialog_common::test]
    fn it_keeps_the_ranking_when_restricted_to_an_entity() -> anyhow::Result<()> {
        use crate::selective::{Ranking, Selective};
        let ranked = DynamicAttributeQuery::new(
            Term::var("the"),
            Term::var("of"),
            Term::var("is"),
            Term::var("cause"),
            Some(Cardinality::Many),
        )
        .ranked(Ranking::new(Selective::Max, Vec::new()));
        let entity = Entity::new()?;
        let Restriction::Scoped(scoped) = ranked.restrict(&entity) else {
            anyhow::bail!("a read with a variable entity is scoped");
        };
        assert_eq!(scoped.of(), &Term::Constant(Value::Entity(entity)));
        assert_eq!(scoped.ranking(), ranked.ranking());
        assert!(
            matches!(
                scoped.ranking(),
                Some(Ranking {
                    aggregate: Selective::Max,
                    ..
                })
            ),
            "{:?}",
            scoped.ranking()
        );
        Ok(())
    }

    /// The schema's `is` slot never carries the `Nothing` bit,
    /// even when constructed from a `Term<Option<U>>`: the inner
    /// value type is preserved, the widening is dropped.
    #[dialog_common::test]
    fn it_emits_scalar_schema_even_for_optional_input_term() {
        let typed_is: Term<Any> = Term::<Option<String>>::var("name").into();
        let q = DynamicAttributeQuery::new(
            Term::var("the"),
            Term::var("of"),
            typed_is,
            Term::var("cause"),
            None,
        );
        let schema = q.schema();
        let is = schema.get("is").expect("is field present");
        let content = is.content_type().expect("content_type present");
        assert!(!content.is_optional(), "the associative layer is scalar");
        assert!(
            content.primitive_part().contains(ValueType::String),
            "normalization preserves the inner primitive type"
        );

        let untyped = DynamicAttributeQuery::new(
            Term::var("the"),
            Term::var("of"),
            Term::var("is"),
            Term::var("cause"),
            None,
        );
        let schema = untyped.schema();
        let is = schema.get("is").expect("is field present");
        assert!(
            is.content_type().is_none(),
            "untyped is slot reports unknown, not widened"
        );
    }

    /// A typed `is` slot is a constraint: attribute values are
    /// dynamically typed in the store, and facts whose value falls
    /// outside the term's kind are filtered, not errors.
    #[dialog_common::test]
    async fn it_filters_values_outside_the_terms_kind() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // One attribute, two facts of different value types.
        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(the!("misc/tag").of(alice.clone()).is("blue".to_string()))
            .assert(the!("misc/tag").of(alice.clone()).is(7u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let typed = DynamicAttributeQuery::new(
            Term::from(the!("misc/tag")),
            Term::Constant(Value::Entity(alice.clone())),
            Term::<String>::var("tag").into(),
            Term::blank(),
            Some(Cardinality::Many),
        );
        let results =
            Selection::try_vec(Application::evaluate(typed, Match::new().seed(), &source)).await?;
        assert_eq!(results.len(), 1, "only the String fact inhabits the kind");

        let untyped = DynamicAttributeQuery::new(
            Term::from(the!("misc/tag")),
            Term::Constant(Value::Entity(alice)),
            Term::var("tag"),
            Term::blank(),
            Some(Cardinality::Many),
        );
        let results =
            Selection::try_vec(Application::evaluate(untyped, Match::new().seed(), &source))
                .await?;
        assert_eq!(results.len(), 2, "an untyped slot admits every value");
        Ok(())
    }

    /// Evaluation yields zero rows when the underlying fact is
    /// missing (standard EAV) regardless of the input term's
    /// kind. The Absent fallback lives in `OptionalAttributeQuery`, not here.
    #[dialog_common::test]
    async fn it_yields_zero_rows_on_miss() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Don't assert any facts: the lookup misses.
        let alice = Entity::new()?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let scalar = DynamicAttributeQuery::new(
            Term::Constant(Value::from(the!("person/name").clone())),
            Term::Constant(Value::Entity(alice.clone())),
            Term::var("is"),
            Term::blank(),
            Some(Cardinality::One),
        );
        let results =
            Selection::try_vec(Application::evaluate(scalar, Match::new().seed(), &source)).await?;
        assert_eq!(results.len(), 0, "scalar lookup yields no rows on miss");

        let widened_term = DynamicAttributeQuery::new(
            Term::Constant(Value::from(the!("person/nickname").clone())),
            Term::Constant(Value::Entity(alice)),
            optional_is("nickname"),
            Term::blank(),
            Some(Cardinality::One),
        );
        let results = Selection::try_vec(Application::evaluate(
            widened_term,
            Match::new().seed(),
            &source,
        ))
        .await?;
        assert_eq!(
            results.len(),
            0,
            "an optional-kinded input term is normalized: still no fallback row"
        );
        Ok(())
    }
}
