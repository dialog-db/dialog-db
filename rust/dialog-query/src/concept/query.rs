/// Adornment types for parameter binding pattern caching.
pub mod adornment;
/// Affected-entity discovery for incremental maintenance.
pub mod affected;
/// Dispatch of a read with its entity bound to the rules that can match.
mod dispatch;
pub(crate) mod exit;
/// Semi-naive fixpoint evaluation for recursive concepts.
pub mod fixpoint;
/// Which recursions end by themselves, and when one that may not is
/// stopped.
pub mod growth;
#[cfg(test)]
mod invariants;
/// Finding the rows a caller can meet among those gathered once.
mod lookup;
/// How concept reads nest to any depth on a bounded stack.
pub mod nesting;
/// Shared, branch-owned plan cache keyed by (rule identity, adornment).
mod plan_cache;
/// Per-concept rule management with adornment-keyed plan caching.
pub mod rules;
/// A long evaluation lets others run.
mod turn;

use crate::dependencies::Yielded;
pub use plan_cache::{PLAN_CACHE_CAPACITY, PlanCache};
pub use rules::{ConceptRules, Exact, Installed, RuleSource};
use rules::{Rank, Ranks, newer_ranked};

use std::cmp::Ordering;
use std::fmt;
use std::iter;

use crate::attribute::layer::{HeadLayer, layer_slot};
use crate::attribute::query::Pipelined;
use crate::attribute::query::all::{pushes_interval, read_kind};
use crate::attribute::query::beside::{Beside, asking, at_end, setting_out};
use crate::attribute::query::dynamic::DynamicAttributeQuery;
use crate::attribute::{LayersRead, The};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::corpus::{CorpusRelation, Type, Value};
use crate::error::TypeError;
use crate::matching::{self, by_places};
use crate::notation::is_gathered;
use crate::pattern::{self, Pattern};
use crate::planner::{Conjunction, Disjunction, LOOKED_UP, Plan, Ranges, RelativeBound};
#[cfg(test)]
use crate::recall::evaluations;
use crate::rule::body;
use crate::rule::deductive::rename::variables;
use crate::rule::deductive::{DeductiveRule, names_onto};
use crate::schema::{CONCEPT_OVERHEAD, RANGE_SCAN_COST};
use crate::selection::{Selection, Standing};
use crate::selective::{Ranking, Selective};
use crate::session::FactDetail;
use crate::source::SelectRules;
use crate::stream::{fork_stream, stream_select};
use crate::term::Buffered;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::unmade::LimitsMet;
use crate::{
    Binding, Cardinality, Environment, EvaluationError, Match, Parameters, Premise, Proposition,
    Requirement, Schema, Term, try_stream,
};
use dialog_capability::Provider;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Entity, Holding, LayerId, Lookahead, Selector, encode_value_owned};
use exit::{Exit, Exiting};
use futures_util::future::{Either, FutureExt, try_join, try_join_all};
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use lookup::{Elected, Holds, Lookup};
use nesting::{Descent, Identity, Input, Nested};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, hash_map};
use std::fmt::Display;
use std::future;
use std::mem;
use std::pin::{Pin, pin};
use std::ptr;
use std::slice;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::{LazyLock, OnceLock};
use std::task::{Context, Poll};

/// Extract a Match with parameter names from a Match with user
/// variable names. Maps values from user-specified variable names
/// to internal parameter names for scoped evaluation. Both Present
/// and Absent bindings are propagated.
///
/// Parameters are bound by name: a concept's parameter variables are
/// untyped (`Term::var`), so no kind check applies to them.
fn extract_parameters(source: &Match, terms: &Parameters) -> Result<Match, EvaluationError> {
    let mut matched = Match::for_scope_of(source);

    // A number written out enters the scope bound, as one tied to a
    // variable does: each read in the scope meets it by what its own type
    // reads (#1592). A decimal written with its places, a constant here or
    // one the caller's row holds written, enters written: every read meets
    // it through those places (R69). It is bound after the rest, into a
    // frame of its own, which a scope of none never makes.
    let mut writes = false;
    let holds = source.writes();
    for (param_name, user_param) in terms.iter() {
        match user_param {
            // The slot moves in as it is: a value the caller's row holds in
            // place is not hydrated to enter the scope. Unbound is expected
            // here: the user supplied a placeholder term (e.g.
            // `Term::var("alice")` in `Query<Person> { this: ..., ... }`)
            // that the concept query is about to bind; downstream
            // evaluation fills it in.
            Term::Variable {
                name: Some(name), ..
            } => {
                if holds && source.written(name) {
                    writes = true;
                    continue;
                }
                matched.bind_param(param_name, source, name)?;
            }
            Term::Constant(value) if by_places(value) => writes = true,
            Term::Constant(value) => {
                matched.bind_variable(param_name, None, value.clone())?;
            }
            Term::Variable { name: None, .. } => {}
        }
    }
    if writes {
        matched.bind_written(terms.iter().filter_map(|(param_name, term)| {
            let value = match term {
                Term::Constant(value) if by_places(value) => value.clone(),
                Term::Variable {
                    name: Some(name), ..
                } if source.written(name) => source.value_of(name)?.clone(),
                _ => return None,
            };
            Some((Arc::<str>::from(param_name.as_str()), value))
        }));
    }

    Ok(matched)
}

/// [`extract_parameters`] for a scope that is the body of the rule concluding
/// what `terms` ask for. A number written out is met by the number the rule
/// concludes, which a type in the body may read off another one (#1956): it
/// enters the scope as a number bound there, which a scan meets by what its
/// type reads. A decimal written with its places enters it as written: it is
/// met by every number that reads as it through them, and stands among
/// `terms` only where one read of the body looks for it so ([`looks_for`]).
fn extract_concluded(source: &Match, terms: &Parameters) -> Result<Match, EvaluationError> {
    let mut matched = Match::for_scope_of(source);
    let mut written = Vec::new();
    for (param_name, term) in terms.iter() {
        match term {
            Term::Variable {
                name: Some(name), ..
            } => match source.value_of(name) {
                Some(value) if source.written(name) && matching::by_places(value) => {
                    written.push((Arc::<str>::from(param_name.as_str()), value.clone()));
                }
                _ => matched.bind_param(param_name, source, name)?,
            },
            Term::Constant(value) if matching::by_places(value) => {
                written.push((Arc::<str>::from(param_name.as_str()), value.clone()));
            }
            Term::Constant(value) => {
                matched.bind_variable(param_name, None, value.clone())?;
            }
            Term::Variable { name: None, .. } => {}
        }
    }
    if !written.is_empty() {
        matched.bind_written(written);
    }
    Ok(matched)
}

/// Whether the body of `rule` looks for `value`, a decimal written with its
/// places, where it is seeded with it as `field`: one read of facts or of a
/// concept has the field, once, and nothing else in the body does, and the body
/// takes each number as it is or down to the same places. What it reads then
/// reads as `value` just where what the rule concludes does.
fn looks_for(rule: &DeductiveRule, field: &str, value: &Value) -> bool {
    let analysis = rule.analysis();
    // What the head reads apart from the body is met once it is read so.
    if analysis.types.concluded_as(field).is_some() {
        return false;
    }
    let mut having = (analysis.premises()).filter(|premise| {
        let named = variables(slice::from_ref(*premise));
        named.contains(field)
    });
    let read = match having.next() {
        Some(Premise::Assert(Proposition::Attribute(_))) => true,
        // A concept of which two fields are the one value reads it twice.
        Some(Premise::Assert(Proposition::Concept(query))) => {
            let named = |term: &Term<Any>| term.name() == Some(field);
            query.terms.iter().filter(|(_, term)| named(term)).count() == 1
        }
        _ => false,
    };
    read && having.next().is_none()
        && (analysis.type_of(field)).is_none_or(|kind| matching::keeps_places(kind, value))
}

/// `terms` without those of `fields`.
fn less(mut terms: Parameters, fields: &[(String, Term<Any>)]) -> Parameters {
    for (field, _) in fields {
        terms.remove(field);
    }
    terms
}

/// The type the caller's value term reads through, as a stored scan's does
/// ([`read_kind`]): a variable's, a blank's included, or a constant's. An
/// attribute's type is part of which attribute it is, so to a term of a type
/// a value of another type is a fact of another attribute: it takes no part
/// in an election and does not make the entity one that has a value. `None`
/// reads every value.
fn lens(terms: &Parameters) -> Option<Kind> {
    read_kind(terms.get(ConceptDescriptor::VALUE)?)
}

/// The type the field of an attribute concept declares, when it
/// declares one. A rule concludes a relation whatever type its head
/// declares, so what the read's own type does not read is no fact of
/// the attribute it asks for, as it is no fact of a stored one: the
/// stored scan reads through the type, and every derived candidate is
/// read through it here ([`read_as`]).
fn declared(predicate: &ConceptDescriptor) -> Option<Kind> {
    predicate
        .attribute_field()?
        .1
        .content_type()
        .map(Kind::from)
}

/// The decimal written with its places that `row`, a caller of a read over
/// `terms`, asks its attribute for, if any: it is met by the number stored or
/// concluded, read through those places, not by what the field's type reads
/// that as ([`matching::Asked`]). Any other number is met by what the type
/// reads (#1592).
fn written_out(terms: &Parameters, row: &Match) -> Option<Value> {
    written_as(terms.get(ConceptDescriptor::VALUE)?, row)
}

/// [`written_out`] of the attribute's own term.
fn written_as(term: &Term<Any>, row: &Match) -> Option<Value> {
    let value = match term {
        Term::Constant(value) => value,
        Term::Variable {
            name: Some(name), ..
        } if row.written(name) => row.value_of(name)?,
        Term::Variable { .. } => return None,
    };
    by_places(value).then(|| value.clone())
}

/// `value` as `kind` reads it, in place, as a scan reads a stored
/// fact ([`Kind::view`]): `false` when `kind` does not read it at all.
/// A value that already inhabits a primitive kind is left as it is.
fn read_as(kind: &Kind, value: &mut Value) -> bool {
    if matches!(kind, Kind::Primitive(_)) && kind.admits(value) {
        return true;
    }
    match kind.view(mem::replace(value, Value::Boolean(false))) {
        Some(viewed) => {
            *value = viewed;
            true
        }
        None => false,
    }
}

/// [`read_as`] for the value `row` binds to the concept's field:
/// `false` when `kind` does not read it. A row that binds no value, or
/// binds it absent, is left to the caller's terms. The value is read
/// in place, and copied only when `kind` has to view it.
fn read_bound_as(kind: &Kind, row: &mut Match, stored: bool) -> Result<bool, EvaluationError> {
    match row.view(ConceptDescriptor::VALUE) {
        None | Some(None) => return Ok(true),
        Some(Some(view)) => {
            if let Kind::Primitive(primitive) = kind
                && primitive.contains(view.data_type())
            {
                return Ok(true);
            }
        }
    }
    let mut value = row
        .lookup(&Term::<Any>::var(ConceptDescriptor::VALUE))?
        .content()?;
    if !read_as(kind, &mut value) {
        return Ok(false);
    }
    if !stored {
        row.rebind(ConceptDescriptor::VALUE, value);
    }
    Ok(true)
}

/// Whether a bind took. A value the term's type does not read, and one
/// that disagrees with what the term is already bound to, make the row
/// one the caller's terms do not match: it is passed over, as a scan
/// into the same term passes over it. Any other failure is an error.
fn took(bound: Result<(), EvaluationError>) -> Result<bool, EvaluationError> {
    match bound {
        Ok(()) => Ok(true),
        Err(EvaluationError::KindMismatch { .. } | EvaluationError::Assignment { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Plan-time narrowing for a [`ConceptQuery`] step: undeclared fields whose
/// caller-narrowed variable carries a narrower type, fields of any type whose
/// caller variable is of a listing of entities, and declared fields whose
/// caller variable carries a kind that can round or truncate a numeric value
/// read through the field's declared lens. Computed once when the plan step is
/// built so evaluation pays only a pointer check in the common (`None`) case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConceptNarrowing {
    /// Undeclared fields narrowed by the surrounding rule's `TypeEnv`, and
    /// fields read as one of the entities listed, keyed
    /// by the canonical field name (`ConceptDescriptor::VALUE` for an
    /// attribute concept).
    pub(crate) fields: Vec<(String, Kind)>,
    /// Parameter names (as keyed in `ConceptQuery::terms`) of declared fields
    /// whose caller variable carries a kind that can round or truncate a
    /// numeric value read through the field's declared lens, so
    /// `merge_parameters` must check `Value::same_number` on those fields.
    pub(crate) exact_fields: Vec<String>,
    /// Whether the read of an attribute concept binds a number as it is
    /// stored or concluded, for a reader that reads it through the type the
    /// field declares itself: a concept's own rule, whose row a number
    /// written out is met by ([`ConceptQuery::holding_stored`]). The type decides
    /// which rows are read and elected among either way.
    pub(crate) stored: bool,
}

/// Whether `kind` is of every value, so that it narrows no read.
fn reads_any(kind: &Kind) -> bool {
    matches!(kind, Kind::Primitive(p) if *p == Primitive::ALL || *p == Primitive::ANY)
}

impl ConceptNarrowing {
    /// The narrowing that narrows nothing.
    fn none() -> Self {
        Self {
            fields: Vec::new(),
            exact_fields: Vec::new(),
            stored: false,
        }
    }

    /// `narrowing`, with the value of an attribute of any type narrowed to
    /// `kind`, the type the caller reads it through ([`lens`]), unless it is
    /// narrowed already. A constant and a blank of a type narrow nothing at
    /// plan time, and a stored scan that is not told the type elects a value
    /// of another one and passes over the value asked for.
    fn electing(narrowing: Option<Arc<Self>>, kind: &Kind) -> Arc<Self> {
        let kind = kind.without_interval();
        let any = reads_any(&kind);
        let mut narrowing = narrowing.unwrap_or_else(|| Arc::new(Self::none()));
        let value = ConceptDescriptor::VALUE;
        if !any && !narrowing.fields.iter().any(|(name, _)| name == value) {
            Arc::make_mut(&mut narrowing)
                .fields
                .push((value.to_string(), kind));
        }
        narrowing
    }

    /// Whether `narrowing` reads numbers [as stored](Self::stored).
    fn reads_stored(narrowing: Option<&Self>) -> bool {
        narrowing.is_some_and(|narrowing| narrowing.stored)
    }
}

fn is_whole_number(vt: Type) -> bool {
    matches!(
        vt,
        Type::UnsignedInt
            | Type::SignedInt
            | Type::U8
            | Type::U16
            | Type::U32
            | Type::U64
            | Type::U128
            | Type::I8
            | Type::I16
            | Type::I32
            | Type::I64
            | Type::I128
    )
}

/// Whether reading a value already lensed through `declared` into a caller
/// variable of kind `stripped` (interval removed) can change its numeric
/// value (flooring a fraction or rounding an integer/float).
fn can_round_declared(declared: Type, stripped: &Kind) -> bool {
    if !declared.is_number() {
        return false;
    }
    let base = Kind::from(declared);
    if *stripped == base || (stripped.is_optional() && stripped.clone().required() == base) {
        return false;
    }
    if is_whole_number(declared)
        && !stripped.primitive_part().contains(Type::Float)
        && !stripped
            .refinement()
            .is_some_and(|r| r.views.iter().any(|v| !is_whole_number(v)))
    {
        return false;
    }
    true
}

#[inline]
fn narrow_disjunction(plan: Disjunction, narrowing: Option<&ConceptNarrowing>) -> Disjunction {
    match narrowing {
        Some(narrowing) if !narrowing.fields.is_empty() => plan.narrowed(&narrowing.fields),
        _ => plan,
    }
}

#[inline]
fn narrow_arc_disjunction(
    plan: Arc<Disjunction>,
    narrowing: Option<&ConceptNarrowing>,
) -> Arc<Disjunction> {
    match narrowing {
        Some(narrowing) if !narrowing.fields.is_empty() => {
            Arc::new(plan.narrowed(&narrowing.fields))
        }
        _ => plan,
    }
}

/// Merge a Match with parameter names back into a Match with user
/// variable names after evaluation. Both Present and Absent
/// bindings are propagated. `None` when the caller's terms do not
/// match the result (see [`took`]).
///
/// For each parameter in `exact`, a numeric value already read through a
/// declared field's own lens must equal what the caller variable's narrowed
/// kind reads it as (`Value::same_number`): e.g. `0.5` read from a `float:`
/// field does not silently floor to `0` when bound into a variable narrowed by
/// a `natural:` join, whereas `3.0` (`3`) and `-0.0` (`0`) pass.
fn merge_parameters(
    base: &Match,
    result: &Match,
    terms: &Parameters,
    exact: &[String],
) -> Result<Option<Match>, EvaluationError> {
    let mut merged = base.clone();
    let mut cited = None;

    for (param_name, user_param) in terms.iter() {
        if matches!(user_param, Term::Constant(_)) {
            continue;
        }
        if exact.iter().any(|name| name == param_name)
            && let Some(kind) = user_param.kind()
            && let Some(value) = result.value_of(param_name)
            && value.data_type().is_number()
        {
            match kind.view(value.clone()) {
                Some(viewed) if viewed.same_number(value) => {}
                _ => return Ok(None),
            }
        }

        // The slot moves over as it is: a binding a scan made in place
        // stays in place in the caller's row.
        match merged.bind_slot_of(user_param, result, param_name) {
            // Unbound is expected: not every parameter survives the
            // concept evaluation (e.g. a blank slot the rule never
            // touched). Skip and let the user variable stay
            // un-extended.
            Ok(None) | Ok(Some(false)) => {}
            Ok(Some(true)) => {
                if let Some(name) = user_param.shared_name()
                    && let Some(standing) = result.held_standing(param_name)
                {
                    merged.cite_held_standing(name, standing);
                    cited = Some(standing.newest);
                }
            }
            Err(error) => {
                if !took(Err(error))? {
                    return Ok(None);
                }
            }
        }
    }
    merged.adopt_citations(result, cited);

    Ok(Some(merged))
}

/// Represents an application of a concept with specific term bindings.
/// This is used when querying for entities that match a concept pattern.
///
/// Serializes as the formal notation:
/// `{ "assert": <ConceptDescriptor>, "where": <Parameters> }`.
///
/// A keyed-collection field is bound as an **entry**: under the field,
/// `{"the": <key term>, "is": <value term>}` — a mini fact, in the
/// slots an attribute query already uses. Internally the pair is two
/// operands, the field and its key operand
/// ([`The::key_operand`]), and the two forms convert on the
/// wire: the entry is what a document holds, the operands are what
/// the rule binds.
#[derive(Debug, Clone, PartialEq)]
pub struct ConceptQuery {
    /// The concept predicate being applied.
    pub predicate: ConceptDescriptor,
    /// The term bindings for this concept application.
    pub terms: Parameters,
}

/// One binding of a `where` map on the wire: a term, or a
/// collection entry.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Bound {
    Entry {
        #[serde(default = "blank", skip_serializing_if = "is_blank")]
        the: Pattern,
        #[serde(default = "blank", skip_serializing_if = "is_blank")]
        is: Pattern,
    },
    Term(Pattern),
}

fn blank() -> Pattern {
    Pattern::Term(Term::blank())
}

fn is_blank(pattern: &Pattern) -> bool {
    matches!(pattern, Pattern::Term(term) if term.says_nothing())
}

#[derive(Serialize)]
struct ConceptQueryOut<'a> {
    assert: &'a ConceptDescriptor,
    #[serde(rename = "where")]
    terms: BTreeMap<&'a str, Bound>,
}

#[derive(Deserialize)]
struct ConceptQueryIn {
    assert: ConceptDescriptor,
    #[serde(rename = "where")]
    terms: BTreeMap<String, Buffered>,
}

impl Serialize for ConceptQuery {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut terms: BTreeMap<&str, Bound> = BTreeMap::new();
        let mut keys: BTreeMap<String, &str> = BTreeMap::new();
        for (name, _) in self.predicate.collections() {
            keys.insert(The::key_operand(name), name);
        }
        // What a name holds as it is written: the pattern where it holds
        // a map or a list of terms, and its term otherwise. A premise
        // reads the whole value's variable there, which is never written.
        let held = |name: &str| -> Option<Pattern> { self.terms.pattern(name) };
        for (name, _) in self.terms.iter() {
            let Some(written) = held(name) else {
                continue;
            };
            if let Some(field) = keys.get(name) {
                // The key half of an entry: folded under its field.
                let is = held(field).unwrap_or_else(blank);
                terms.insert(field, Bound::Entry { the: written, is });
            } else if self.predicate.collections().any(|(field, _)| field == name) {
                terms.entry(name).or_insert_with(|| Bound::Entry {
                    the: blank(),
                    is: written,
                });
            } else {
                terms.insert(name, Bound::Term(written));
            }
        }
        ConceptQueryOut {
            assert: &self.predicate,
            terms,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ConceptQuery {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let raw = ConceptQueryIn::deserialize(deserializer)?;
        let mut terms = Parameters::new();
        for (name, Buffered(value)) in raw.terms {
            // A binding of a name its concept does not have (not its entity,
            // a field, a field's key or a layer a field reads): a body an
            // earlier release wrote may hold one, which reads nothing and is
            // read as absent (see `body::reading_earlier`); in a body in a
            // format this release writes it is a key it does not know. An
            // author's premise is refused for one as it compiles.
            if !raw.assert.binds(&name) {
                if body::reading_earlier() {
                    continue;
                }
                body::unknown(|| format!("where.{name}"));
            }
            let collection = raw.assert.collections().any(|(field, _)| field == name);
            // An entry object carries `the`/`is` and no `?`, and is
            // empty when both are blank, which are left out; anything
            // else under a collection field is a bare value term,
            // which binds every entry (`{_: ?value}`).
            let entry = collection
                && value.as_object().is_some_and(|map| {
                    map.is_empty()
                        || (!map.contains_key("?")
                            && (map.contains_key("the") || map.contains_key("is")))
                });
            let bound: Bound = if entry {
                body::from_value(value).map_err(D::Error::custom)?
            } else {
                Bound::Term(body::from_value(value).map_err(D::Error::custom)?)
            };
            match bound {
                Bound::Entry { the, is } => {
                    terms.set(The::key_operand(&name), the);
                    terms.set(name, is);
                }
                Bound::Term(pattern) => {
                    terms.set(name, pattern);
                }
            }
        }
        Ok(ConceptQuery {
            predicate: raw.assert,
            terms,
        })
    }
}

/// One alternative of an attribute some rule derives: the installed head it
/// evaluates by its place among those planned (`None` for the stored scan),
/// its plan, and what it yields.
type Read<'p> = (Option<usize>, &'p Conjunction, Alternative);

/// What one alternative of an attribute some rule derives yields.
enum Alternative {
    /// Nothing was read: not yet, or as its head concludes an entry at another
    /// key than the one asked for.
    Passed,
    /// The rows a rule's body was remembered to yield.
    Recalled(Arc<Vec<Match>>),
    /// The rows of the stored scan, or of a rule evaluated in scope.
    Rows(Vec<Match>),
}

impl ConceptQuery {
    /// This application with each constant conformed to the type its
    /// field declares (see [`Value::conform`]), and a constant `this` to
    /// an entity. A constant written bare reads as the first type its
    /// payload fits, so it may name the field's value under another type,
    /// which no claim of the field would match.
    ///
    /// A natural past the greatest `i64` stays the natural it is under an
    /// `integer` field: a stored body holds no integer that wide, and the
    /// field's type reads the one number either way.
    pub fn conformed(mut self) -> Self {
        let mut conformed = Vec::new();
        for (name, term) in self.terms.iter() {
            let Term::Constant(value) = term else {
                continue;
            };
            let kind = if name == "this" {
                Some(Type::Entity)
            } else {
                self.predicate
                    .with()
                    .iter()
                    .find(|(field, _)| field == name)
                    .and_then(|(_, field)| field.content_type())
            };
            if let Some(kind) = kind {
                let fitted = value.clone().conform(kind);
                if matches!(fitted, Value::SignedInt(integer) if i64::try_from(integer).is_err()) {
                    continue;
                }
                if &fitted != value || matches!(kind, Type::DecimalPlaces(_)) {
                    conformed.push((name.clone(), fitted));
                }
            }
        }
        for (name, value) in conformed {
            self.terms.insert(name, Term::Constant(value));
        }
        self
    }

    /// This application with each number written out that its field, a
    /// `float`, does not hold exactly as the float nearest it: what the
    /// field reads the stored number as, so that `9007199254740993` finds
    /// the one stored (#1592). For evaluation alone. A rule keeps the
    /// number it was written with, which is part of its identity.
    pub(crate) fn asking_floats(mut self) -> Self {
        let mut nearest = Vec::new();
        for (name, term) in self.terms.iter() {
            let Term::Constant(value) = term else {
                continue;
            };
            if !value.data_type().is_number() || by_places(value) {
                continue;
            }
            let Some(kind) = (self.predicate.with().iter())
                .find(|(field, _)| field == name)
                .and_then(|(_, field)| field.content_type())
                .filter(|kind| kind.storage() == Type::Float)
            else {
                continue;
            };
            if let Some(read) = value.clone().viewed_as(kind)
                && !read.same_number(value)
            {
                nearest.push((name.clone(), read));
            }
        }
        for (name, value) in nearest {
            self.terms.insert(name, Term::Constant(value));
        }
        self
    }

    /// Estimate the cost of this concept application given the current environment.
    /// A concept is essentially a join over N fact lookups (one per attribute).
    /// Each fact lookup has the form: (this, attribute_i, value_i).
    ///
    /// Cost model:
    /// - If "this" is bound: Sum of costs for each attribute lookup
    ///   - For both 2/3 and 3/3 constraint:
    ///     - Cardinality::One: LOOKUP_COST
    ///     - Cardinality::Many: RANGE_READ_COST
    ///
    /// - If "this" is unbound but any attribute value is bound:
    ///   - Prefer Cardinality::One attribute (nearly free - just returns `this`)
    ///   - Otherwise use Cardinality::Many (expensive - scan + lookups for each result)
    ///
    /// - If nothing is bound: Returns None (should be blocked)
    pub fn estimate(&self, env: &Environment) -> Option<usize> {
        // Check if "this" parameter is bound
        let this_bound = if let Some(this) = self.terms.get("this") {
            this.is_bound(env)
        } else {
            false
        };

        if this_bound {
            // Entity is known - each attribute is a lookup (the + of known)
            let mut total = CONCEPT_OVERHEAD; // Add overhead for potential rule evaluation
            for (name, attribute) in self.predicate.with().iter() {
                // Check if this attribute's value is also bound
                total += attribute.estimate(
                    true,
                    if let Some(param) = self.terms.get(name) {
                        param.is_bound(env)
                    } else {
                        false
                    },
                );
            }
            Some(total)
        } else {
            // Entity is not bound - categorize attributes to find best execution strategy
            let mut bound_one: Option<&ConceptFieldDescriptor> = None;
            let mut bound_many: Option<&ConceptFieldDescriptor> = None;
            let mut unbound_one: Option<&ConceptFieldDescriptor> = None;
            let mut unbound_many: Option<&ConceptFieldDescriptor> = None;

            for (name, attribute) in self.predicate.with().iter() {
                if let Some(param) = self.terms.get(name) {
                    if param.is_bound(env) {
                        match attribute.cardinality() {
                            Cardinality::One => {
                                bound_one = Some(attribute);
                                break; // Best case found, stop searching
                            }
                            Cardinality::Many if bound_many.is_none() => {
                                bound_many = Some(attribute);
                            }
                            _ => {}
                        }
                    } else {
                        // Term exists but not bound
                        match attribute.cardinality() {
                            Cardinality::One if unbound_one.is_none() => {
                                unbound_one = Some(attribute);
                            }
                            Cardinality::Many if unbound_many.is_none() => {
                                unbound_many = Some(attribute);
                            }
                            _ => {}
                        }
                    }
                } else {
                    // No term at all
                    match attribute.cardinality() {
                        Cardinality::One if unbound_one.is_none() => {
                            unbound_one = Some(attribute);
                        }
                        Cardinality::Many if unbound_many.is_none() => {
                            unbound_many = Some(attribute);
                        }
                        _ => {}
                    }
                }
            }

            // Determine initial scan strategy based on what we found
            // For lead attribute: of=false (finding entity), is=bound (value bound or not)
            let (lead, bound) = if let Some(attribute) = bound_one {
                // Best case: bound Cardinality::One - lookup returns `this` directly
                (attribute, true)
            } else if let Some(attribute) = bound_many {
                // Bound Cardinality::Many - scan with value constraint
                (attribute, true)
            } else if let Some(attribute) = unbound_one {
                // No bound attributes but have Cardinality::One - cheaper scan
                (attribute, false)
            } else if let Some(attribute) = unbound_many {
                // Worst case: use unbound Cardinality::Many
                (attribute, false)
            } else {
                unreachable!("concept without attributes is not possible")
            };

            // Start with initial cost including overhead for potential rule evaluation
            // of=false (finding entity), is=bound
            let mut total = CONCEPT_OVERHEAD + lead.estimate(false, bound);

            for (name, attribute) in self.predicate.with().iter() {
                if lead != attribute {
                    total += attribute.estimate(
                        true,
                        if let Some(param) = self.terms.get(name) {
                            param.is_bound(env)
                        } else {
                            false
                        },
                    );
                }
            }

            Some(total)
        }
    }

    /// Returns the parameters for this concept application
    pub fn parameters(&self) -> Parameters {
        self.terms.clone()
    }

    /// Returns the schema describing this concept's attributes and their types.
    pub fn schema(&self) -> Schema {
        let mut schema = self.predicate.schema();
        // A set-widened read of an attribute concept binds its value
        // `Absent` where nothing matched, so the slot admits `Nothing`
        // for inference and planning alike. A field that declares no
        // type admits any value, and `Nothing` with it: left untyped, the
        // slot would be inferred to demand a value, and the entity with
        // none dropped.
        if let Some((name, _)) = self.predicate.attribute_field()
            && self.widens()
        {
            if let Some(field) = schema.get_mut(name) {
                field.content_type = Some(match field.content_type.take() {
                    Some(kind) => kind.optional(),
                    None => Kind::from(Primitive::ANY),
                });
                field.requirement = Requirement::Optional;
            }
            // A left join is per entity: the entity must come from a
            // premise before it, as an optional scan's does.
            if let Some(this) = schema.get_mut("this") {
                this.requirement = Requirement::Required(None);
            }
        }
        // No field declares a listing of entities, so the variable of a
        // premise written with one is typed by its term: left out, the
        // rule's inference would type it by the field and lose the cases.
        for (name, kind) in self.listed() {
            if let Some(field) = schema.get_mut(name) {
                field.content_type = Some(match field.content_type.take() {
                    Some(declared) if declared.is_optional() => {
                        let kind = kind.clone().optional();
                        declared.intersect(&kind).unwrap_or(kind)
                    }
                    Some(declared) => declared.intersect(kind).unwrap_or_else(|| kind.clone()),
                    None => kind.clone(),
                });
            }
        }
        schema
    }

    /// The reads of each field of this concept alone, one of the relation of
    /// each ([`ConceptDescriptor::of_attribute`]), where the concept holds of
    /// a row exactly where every one of them does: its fields are all
    /// required and name no layer, `bound` says the row binds its entity, and
    /// no two fields share a variable the row leaves free, which each read
    /// would bind for itself. `None` for any other, and for a concept of one field.
    pub(crate) fn apart(&self, bound: impl Fn(&str) -> bool) -> Option<Vec<Self>> {
        let fields = self.predicate.with();
        fields.iter().nth(1)?;
        let this = self.terms.get("this")?;
        if !matches!(this, Term::Constant(_)) {
            this.name().filter(|name| bound(name))?;
        }
        let mut free: BTreeSet<String> = BTreeSet::new();
        let mut taken = 1;
        let mut reads = Vec::new();
        for (name, field) in fields.iter() {
            // Two fields may name one layer, which is then to be the same.
            let layer = field.descriptor().layer().and_then(Term::name);
            if field.is_optional()
                || field.conforms().is_some()
                || field.pick().is_some()
                || layer.is_some()
            {
                return None;
            }
            let mut terms = Parameters::new();
            // With the map or list a term stands for, where it is one.
            if let Some(value) = self.terms.pattern(name) {
                terms.set(ConceptDescriptor::VALUE.to_string(), value);
                taken += 1;
            }
            if let The::Collection { .. } = field.the()
                && let Some(key) = self.terms.pattern(&The::key_operand(name))
            {
                terms.set(The::key_operand(ConceptDescriptor::VALUE), key);
                taken += 1;
            }
            let own: BTreeSet<String> = terms
                .leaves()
                .filter_map(|term| term.name().map(String::from))
                .filter(|name| !bound(name))
                .collect();
            if own.iter().any(|name| free.contains(name)) {
                return None;
            }
            free.extend(own);
            terms.insert("this".to_string(), this.clone());
            reads.push(ConceptQuery {
                predicate: ConceptDescriptor::of_attribute(field),
                terms,
            });
        }
        // A term no field takes, or two fields do, is read as it stands.
        (taken == self.terms.iter().count()).then_some(reads)
    }

    /// Whether a term of this read is typed by a listing of entities.
    pub(crate) fn lists(&self) -> bool {
        self.listed().next().is_some()
    }

    /// Each parameter whose variable is typed by a listing of entities
    /// ([`Kind::lists`]), with its type.
    fn listed(&self) -> impl Iterator<Item = (&str, &Kind)> {
        self.terms.iter().filter_map(|(name, term)| match term {
            Term::Variable {
                descriptor: Any(Some(kind)),
                ..
            } if kind.lists() => Some((name.as_str(), kind)),
            _ => None,
        })
    }

    /// What this read polls its rows under ([`Identity`]): its concept,
    /// and the key it reads a keyed collection's entry at, where its terms
    /// hold one.
    fn identity(&self) -> Identity {
        let key = match self.terms.get(entry_key()) {
            Some(Term::Constant(key)) => Some(key),
            _ => None,
        };
        Identity::of(self.predicate.identity_cell(), key)
    }

    /// Evaluates this concept application within the given context, producing
    /// a selection stream.
    ///
    /// Rather than threading a scope through the entire evaluation pipeline,
    /// we derive the binding pattern (adornment) from the first match and
    /// use it to obtain a specialized, cached execution plan. This is the
    /// key insight from magic set optimization applied locally: the adornment
    /// is computed at the point of use from what's actually bound, rather
    /// than carried globally through every evaluation step.
    ///
    /// Every incoming row goes through one evaluation of that plan: each is
    /// renamed into the concept's parameters and placed in a scope nested in
    /// it ([`Match::within`]), and each result is merged back into the row it
    /// came from. Evaluating the plan once per row instead rebuilt the whole
    /// pipeline, every step's stream and a copy of the plan, for every row.
    ///
    /// Each constant is first conformed to the type its field declares
    /// ([`conformed`](Self::conformed)): `+41` under a natural field reads
    /// the natural `41`, which is the value a claim of the field holds.
    ///
    /// The one implementation of [`Application::evaluate`] for a concept
    /// query, reached through the trait alone, so every caller (a plan's
    /// concept premise, an embedder's `select`) evaluates the same way.
    ///
    /// [`Application::evaluate`]: crate::query::Application::evaluate
    pub(crate) fn evaluate_application<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        // The caller's stream is erased at every entry (here, in
        // `evaluate_unsorted`, `through` and the conjunction's merge), and
        // the body lives in a function generic over the environment
        // alone. A rule body evaluates its premises through these entries
        // again, and a closure or async block inside a generic function
        // carries that function's arguments in its own type: a body
        // generic over the stream handed the next level a type that held
        // this level's, and the compiler unrolled the recursion forty
        // levels deep (a 50 KB type term) in a workload's binary.
        //
        // No relation declares a listing of entities, so a term of one
        // narrows this read here, as a rule's plan narrows its premises.
        let narrowing = match self.lists() {
            true => self.narrowing(),
            false => None,
        };
        self.evaluate_proved(selection, env, None, narrowing, Descent::default())
    }

    /// [`evaluate_application`](Self::evaluate_application), as a step of a
    /// rule whose comparisons give the read `ranges`: the variables its
    /// comparisons with a constant filter, and its comparisons of two
    /// variables. See [`bounds`](Self::bounds) and
    /// [`relative_bounds`](Self::relative_bounds). The read is polled on
    /// `descent`, the descent of the read whose body it is a premise of, or
    /// none where it is read by itself (see [`nesting`]).
    pub(crate) fn evaluate_proved<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
        ranges: Option<Arc<Ranges>>,
        narrowing: Option<Arc<ConceptNarrowing>>,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        if !self.terms.has_shapes() {
            let narrowing = self.narrowed_to_shapes(narrowing);
            return self.conformed().asking_floats().evaluate_erased(
                Box::pin(selection),
                env,
                false,
                ranges,
                narrowing,
                descent,
            );
        }
        // A parameter that is a map or a list of terms: the concept is
        // read with a variable standing for the whole value in its place.
        // Where the pattern's variables are bound the whole is built
        // first and the concept is read by it. What the concept binds the
        // whole to is then taken apart by the pattern, and a row that
        // does not match is dropped. A rule's body has this done by its
        // plan (see `pattern::lower`); a query run by itself, and a
        // negated premise, come here.
        //
        // Both ways leave by the one stream `evaluate_erased` makes, and
        // that stream holds nothing for the patterns: it reads them from
        // the terms it is given. A stream wrapped around it, or a box
        // around it to give the two ways one type, would be more for
        // every query of terms alone to be moved and polled through.
        let (terms, shapes) = self.terms.told_apart();
        let built: Pin<Box<dyn Selection + 'a>> =
            Box::pin(pattern::build(shapes.into(), selection));
        let query = ConceptQuery {
            predicate: self.predicate,
            terms,
        };
        let narrowing = query.narrowed_to_shapes(narrowing);
        query
            .conformed()
            .asking_floats()
            .evaluate_erased(built, env, true, ranges, narrowing, descent)
    }

    /// Evaluates the application. Where its terms hold a map or a list,
    /// which `apart` says, the concept is read with the whole of each in
    /// its slot, and each row it yields has what the concept bound each
    /// whole to taken apart by its pattern; a row that does not match is
    /// dropped (see [`pattern::take_apart`]).
    fn evaluate_erased<'a, Env>(
        self,
        selection: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        apart: bool,
        ranges: Option<Arc<Ranges>>,
        narrowing: Option<Arc<ConceptNarrowing>>,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let descent = descent.unsplit();
        // The read of a concept of one field that picks is its own boxed
        // stream, entered through a pointer: held inline, its state would
        // be part of every concept read's, picking or not.
        let picking = self.predicate.picked_relation().is_some();
        let asked = picking.then(|| self.clone());
        let app = self.canonical();
        let this = app.terms.get("this").cloned();
        // The application is given whole to its evaluation where its
        // terms are terms alone, as it was before a parameter could hold
        // a pattern, and is kept where they hold one, to take each row
        // apart by. It is held as an option for that, which is no larger
        // than the application: the stream of a read of terms alone
        // holds what it held, and nothing for the patterns.
        let mut app = Some(app);

        // What this read derives, the rows its rules' bodies yield, is
        // polled as a read nested in the reads polling it
        // (`nesting::Nested`), so reads inside any number of others poll
        // with a bounded stack. Those rows are boxed as they were, and
        // the box is what a read hands to its driver. What comes before
        // is polled here: the first row of the input, which is not
        // derived inside this read, and the ask for its rules.
        try_stream! {
            // A read that closes a cycle of rules fails before it reads
            // anything, its input included.
            descent.acyclic()?;
            let mut descent = descent;
            let mut selection = selection;
            if let Some(asked) = asked {
                // The pick's rows are this read's: they are polled on
                // its descent, and the input as its input.
                descent = descent.root();
                let input = Input::within(descent.clone(), selection);
                match Box::pin(asked.picked(input, env, descent.clone())).await? {
                    Picked::Answered(mut rows) => {
                        while let Some(mut row) = rows.next().await {
                            if apart && let Some(query) = &app {
                                row = match pattern::take_apart(&query.terms, row) {
                                    Some(row) => row,
                                    None => continue,
                                };
                            }
                            yield row?;
                        }
                        return;
                    }
                    Picked::Declined(rows) => selection = rows.into_rows(),
                }
            }
            let Some(query) = app.as_ref() else {
                return;
            };
            // Its rules are the same whatever the first row is.
            let rules = || Provider::<SelectRules>::execute(env, query.predicate.clone());
            let (first, asked) = asking(selection.next(), rules).await;
            let Some(first) = first else {
                return;
            };
            let first = first?;
            let partial = descent.is_partial();
            // The rules may be a round trip away, and what is stored is read
            // whichever they are: it is set out on meanwhile. That wait is
            // boxed, so a read that finds them at hand does not hold it.
            let stored = || query.stored(&first, ranges.as_deref(), narrowing.as_deref(), partial, env);
            let (rules, under_way) = match asked {
                None => {
                    let mut answer = rules();
                    match (&mut answer).now_or_never() {
                        Some(rules) => (rules, None),
                        None => Box::pin(setting_out(answer, stored)).await,
                    }
                }
                Some(mut asked) => {
                    let answer = async {
                        asked.as_mut().await;
                        match asked.as_mut().take_output() {
                            Some(rules) => rules,
                            None => rules().await,
                        }
                    };
                    Box::pin(setting_out(answer, stored)).await
                }
            };
            let mut rules = rules?;
            let Some(query) = app.as_ref() else {
                return;
            };
            // The rules that conclude in a layer the read finds.
            if !rules.installed().is_empty() {
                rules = rules.concluding_in(&LayersRead::of(&query.predicate, Some(&query.terms)));
            }
            // An attribute concept read with its entity free is a merge
            // input (see `Conjunction::merge_variable`): its rows leave
            // sorted on the entity, as a scan's would. Derived rows arrive
            // in their rules' order, so the read is buffered and sorted
            // whenever something derives the attribute.
            let sort = query.predicate.attribute_field().is_some()
                && (!rules.installed().is_empty() || rules.reads_an_entry())
                && this
                    .as_ref()
                    .is_some_and(|term| term.name().is_some() && !first.contains(term));
            let reading = if apart {
                query.clone()
            } else {
                let Some(query) = app.take() else {
                    return;
                };
                query
            };
            // The inner evaluation is boxed. Held inline, its state would
            // be part of this stream's state, which every caller moves when
            // it returns and again when it boxes it: the inner state's size
            // copied per evaluation of a concept, before any row is read.
            // That box is the read nested in the reads polling this one:
            // the rest of the input is polled inside it, as its input,
            // and the reads its rules' bodies make are handed its descent.
            //
            // A read made by itself of a concept no rule derives (a read
            // of stored claims, the commonest) is alone: nothing is
            // derived inside it, and a read its rows make that some rule
            // derives roots a descent of its own, so it starts none.
            let derived = rules.derive();
            let alone = !descent.rooted() && !derived;
            // Where nothing derives what is read and the first row is the
            // only one, the read that set out is the same one.
            let mut same = false;
            if under_way.is_some() && !derived {
                (same, selection) = at_end(selection);
            }
            let (identity, descent, input): (_, _, Pin<Box<dyn Selection + 'a>>) = if alone {
                (
                    None,
                    descent,
                    Box::pin(stream::iter([Ok(first)]).chain(selection)),
                )
            } else {
                let identity = reading.identity();
                let descent = descent.root();
                let input = Input::within(
                    descent.clone(),
                    stream::iter([Ok(first)]).chain(selection),
                );
                (Some(identity), descent, Box::pin(input))
            };
            let rows = Box::pin(reading.evaluate_unsorted(
                rules,
                input,
                env,
                ranges,
                narrowing,
                descent.clone(),
            ));
            let unsorted = match identity {
                None => Rows::Alone(rows),
                Some(identity) => Rows::Nested(Nested::within(descent, identity, rows).admitted()),
            };
            // The same read gets to a row first, and what both read is asked
            // for once. Many rows may be read at once, from other blocks.
            let mut unsorted = match same {
                true => Beside::after(unsorted, under_way),
                false => Beside::new(unsorted, under_way),
            };
            if sort {
                let mut rows: Vec<(Vec<u8>, Match)> = Vec::new();
                let key = |row: &Match| {
                    this.as_ref()
                        .and_then(|term| row.value_of(term.name()?))
                        .map(dialog_corpus::encode_value_owned)
                        .unwrap_or_default()
                };
                // A read of terms alone takes each row as it arrives, as
                // it did before a parameter could hold a pattern; a read
                // with patterns takes each apart first.
                if app.is_none() {
                    while let Some(row) = unsorted.next().await {
                        let row = row?;
                        rows.push((key(&row), row));
                    }
                } else {
                    while let Some(row) = unsorted.next().await {
                        let taken = app
                            .as_ref()
                            .and_then(|query| pattern::take_apart(&query.terms, row));
                        let Some(row) = taken else {
                            continue;
                        };
                        let row = row?;
                        rows.push((key(&row), row));
                    }
                }
                rows.sort_by(|a, b| a.0.cmp(&b.0));
                for (_, row) in rows {
                    yield row;
                }
                return;
            }
            // A read of terms alone yields each row as it arrives, as it
            // did before a parameter could hold a pattern: one loop with a
            // take-apart in it moved every row through the place it could
            // be replaced in. A read with patterns has its own loop, which
            // takes each row apart in the place it arrived in, borrowing
            // the application afresh for each row. Neither holds a second
            // value across its yield, nor a borrow of the application, so
            // the stream holds no more than it did; the second loop is a
            // second place to resume at, not more to keep.
            if app.is_none() {
                while let Some(row) = unsorted.next().await {
                    yield row?;
                }
            } else {
                while let Some(row) = unsorted.next().await {
                    let taken = app
                        .as_ref()
                        .and_then(|query| pattern::take_apart(&query.terms, row));
                    let Some(row) = taken else {
                        continue;
                    };
                    yield row?;
                }
            }
        }
    }

    /// [`evaluate`](Self::evaluate) with the rules already resolved,
    /// yielding rows in evaluation order. The reads its rules' bodies
    /// make are polled on `descent`, this read's.
    fn evaluate_unsorted<'a, Env>(
        self,
        rules: ConceptRules,
        selection: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        ranges: Option<Arc<Ranges>>,
        narrowing: Option<Arc<ConceptNarrowing>>,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let app = self;
        // An entry of a collection others of which are on a cycle evaluates as
        // any relation, by the rules of the type it is read under. Settled here
        // and not in the stream, which would have room for the rules twice.
        let rules = match app.is_off_every_cycle(&rules) {
            true => app.off_every_cycle(rules),
            false => rules,
        };

        try_stream! {
            let mut selection = selection;
            let Some(first) = selection.next().await else {
                return;
            };
            let first = first?;

            // A concept on a dependency cycle cannot evaluate top-down (it
            // would recurse unboundedly): its component's semi-naive fixpoint
            // is computed once and the caller's bindings join against the
            // rows.
            let widen = app.widens();
            // A concept of several fields that binds the layer of one reads each
            // field by itself, as its own rule does: a row of the component
            // does not hold the layers its fields are in.
            let several = app.predicate.attribute_field().is_none();
            let binds = several && LayersRead::of(&app.predicate, None).binds();
            if let Some(analysis) = rules.recursion().filter(|_| !binds) {
                // Boxed, as the relation below is. The caller boxes this
                // stream, and a stream has room for the largest thing each
                // of its stops waits on, one beside the other, so without
                // these boxes that allocation would carry the fixpoint's two
                // futures and the relation's stream, which a plain read
                // never runs.
                //
                // The type an attribute of any type is read through. A bound
                // is no part of it: it is checked of the value elected.
                let lens = match app.predicate.attribute_field() {
                    Some((_, field))
                        if field.content_type().is_none() && Election::of(field).elects() =>
                    {
                        lens(&app.terms)
                            .map(|kind| kind.without_interval())
                            .filter(|kind| !reads_any(kind))
                    }
                    _ => None,
                };
                let reading = Exiting::Elected {
                    stored: ConceptNarrowing::reads_stored(narrowing.as_deref()),
                    lens,
                };
                let exit =
                    Box::pin(Exit::of(&app, &rules, analysis, reading, env, &descent))
                        .await?;
                let slot = layer_slot(&app.predicate);
                let rows = stream::iter([Ok(first)]).chain(selection);
                for await each in rows {
                    let input = each?;
                    let mut matched = false;
                    // A number written out is met by what each row was read
                    // from, any other by what the row reads as.
                    let written = fixpoint::written_in(&input, &app.terms);
                    // Two rows that read as one may both meet it, where a
                    // type reads by places: they are one answer.
                    let mut answered = (exit.repeats && !written.is_empty()).then(HashSet::new);
                    for answer in exit.rows_for(&input, operands(&app.terms, slot)) {
                        if let Some(merged) = fixpoint::met(answer, &input, &app.terms, &written, slot)? {
                            if let Some(answered) = &mut answered
                                && !answered.insert((slot.map(|_| answer.layer()), fixpoint::row_key(&answer.row)))
                            {
                                continue;
                            }
                            matched = true;
                            yield merged;
                        }
                    }
                    if widen && !matched {
                        let row = widened(&input, &app.terms)?;
                        if let Some(row) = row {
                            yield row;
                        }
                    }
                }
                return;
            }

            // A reducing rule's fold reads every row of a group, so a
            // caller's bindings must never restrict the rows within one:
            // each reducing rule's folded rows are computed once and the
            // caller's bindings join against the output (the fixpoint-table
            // shape). A constant the query names for a grouping field
            // restricts which groups are folded, never a group's rows, so
            // it seeds the body. The plain rules plan as usual.
            // The concept's own rule copies the facts its fields pick: a
            // pick ties by the numbers held, and a number written out is
            // met by them.
            let reduced = reduce_each(&rules, &app.terms, env, &descent, true).await?;
            // All matches in the selection share the first one's binding
            // pattern (same variables bound), only the values differ.
            // One rule derives the attribute of this attribute concept:
            // while nothing is stored under it, the rule re-headed onto
            // the concept is its whole answer, its rows elected per
            // entity as the relation's would be. A concept of several
            // attributes selects each attribute and joins them, which a
            // body yielding several rows for one entity does not; it is
            // answered this way only when its rule's body yields at most
            // one row per entity, which is then each attribute's one
            // candidate and so what every election picks.
            if let Some(exact) = rules.exact()
                && (app.layer_free() || app.layer_constant())
                && (app.predicate.attribute_field().is_some() || exact.rule.single_valued())
                && stored_absent(&exact.attributes, env).await?
                && let elect = app.election(&rules)
                && let observed = app.observed(&first, &exact.rule)
                && let Some(plan) =
                    rules.plan_exact(&less(app.seeds(elect.is_some()), &observed), &first)
            {
                #[cfg(test)]
                evaluations::note();
                let declared = declared(&app.predicate);
                let stored = ConceptNarrowing::reads_stored(narrowing.as_deref());
                let plan = narrow_disjunction(plan, narrowing.as_deref());
                let exact = narrowing.filter(|n| !n.exact_fields.is_empty());
                let rows = stream::iter([Ok(first)]).chain(selection);
                for await merged in app.through(&plan, rows, env, Reading { elect, widen, declared, stored, exact, concluded: Some(observed) }, descent) {
                    yield merged?;
                }
                return;
            }

            // An attribute concept some rule derives: candidates from the
            // stored scan, every head and every fold are elected per
            // entity and one row is built per winner.
            if app.predicate.attribute_field().is_some() && !rules.installed().is_empty() {
                let rows = stream::iter([Ok(first)]).chain(selection);
                for await row in Box::pin(app.relation(rules, reduced, None, rows, env, narrowing, descent)) {
                    yield row?;
                }
                return;
            }

            let elect = app.election(&rules);
            let seeds = app.seeds(elect.is_some());
            // A key range from the values each incoming row binds: a
            // window's read of its list, read row by row
            // ([`read_each_row`](Self::read_each_row)). Its stream is a box of
            // its own, read by the loop that reads a plan's rows: a loop of
            // its own here would add room for its row to this stream's state,
            // which every read holds, ranged or not.
            let each_row = elect.is_none()
                && !widen
                && reduced.iter().all(|rows| rows.is_empty())
                && Ranges::relative(ranges.as_deref())
                    .is_some_and(|ranged| app.relative_bounds(&first, ranged, &mut Vec::new()));

            if reduced.iter().all(|rows| rows.is_empty()) {
                let read = if each_row {
                    let rows = Box::pin(stream::iter([Ok(first)]).chain(selection));
                    app.read_each_row(rules, rows, env, ranges, narrowing, descent)
                } else {
                    let bounds = app.proved_bounds(&first, ranges.as_deref(), elect.is_none() && !widen);
                    if bounds.is_empty() {
                        let plan = app.ranged_plan(&rules, &seeds, &first, &bounds, narrowing.as_deref());
                        let exact = narrowing.filter(|n| !n.exact_fields.is_empty());
                        let rows = stream::iter([Ok(first)]).chain(selection);
                        app.through(&plan, rows, env, Reading { elect, widen, declared: None, stored: false, exact, concluded: None }, descent)
                    } else {
                        app.read_compared(rules, first, Box::pin(selection), bounds, env, narrowing, descent)
                    }
                };
                for await merged in read {
                    yield merged?;
                }
                return;
            }
            let plan = app.ranged_plan(
                &rules,
                &seeds,
                &first,
                &app.proved_bounds(&first, ranges.as_deref(), elect.is_none() && !widen),
                narrowing.as_deref(),
            );
            let exact = narrowing.filter(|n| !n.exact_fields.is_empty());
            let rows = stream::iter([Ok(first)]).chain(selection);

            let answers = reduced
                .into_iter()
                .fold(fixpoint::Folded::none(), also_reduced);
            let mut lookup = Lookup::default();

            if widen {
                // Folded rows and scanned rows both count as matches for
                // the widening, so each input is evaluated on its own:
                // the one shape where the pipeline is per row.
                for await each in rows {
                    let input = each?;
                    let mut matched = false;
                    for merged in fixpoint::meeting(&answers, &mut lookup, &input, &app.terms)? {
                        matched = true;
                        yield merged;
                    }
                    let copy = input.clone();
                    let single = stream::once(async move { Ok(copy) });
                    for await merged in app.through(&plan, single, env, Reading { elect: elect.clone(), widen: false, declared: None, stored: false, exact: exact.clone(), concluded: None }, descent.clone()) {
                        matched = true;
                        yield merged?;
                    }
                    if !matched {
                        let row = widened(&input, &app.terms)?;
                        if let Some(row) = row {
                            yield row;
                        }
                    }
                }
            } else {
                let (joining, planned) = fork_stream(rows);
                let terms = app.terms.clone();
                let joined = joining
                    .and_then(move |input| {
                        let rows = fixpoint::meeting(&answers, &mut lookup, &input, &terms);
                        future::ready(rows.map(|rows| stream::iter(rows.into_iter().map(Ok))))
                    })
                    .try_flatten();
                let planned = app.through(&plan, planned, env, Reading { elect, widen, declared: None, stored: false, exact, concluded: None }, descent);
                for await merged in stream_select!(Box::pin(joined), planned) {
                    yield merged?;
                }
            }
        }
    }

    /// Whether this reads an entry on no cycle of a collection `rules` holds
    /// as one on some. Asked for each row the read is given, so it says no by
    /// itself where no collection is taken apart.
    fn is_off_every_cycle(&self, rules: &ConceptRules) -> bool {
        let analysis = rules.recursion().filter(|it| it.takes_apart());
        analysis.is_some_and(|analysis| analysis.yielding(self) == Yielded::TopDown)
    }

    /// `rules` for this read, which [no cycle yields](Self::is_off_every_cycle):
    /// those a read off every cycle takes, of the type it is read under. The
    /// rules of a concept on a cycle are of every type.
    fn off_every_cycle(&self, rules: ConceptRules) -> ConceptRules {
        self.of_type(rules).without_recursion()
    }

    /// The rules of `rules` a read under this read's type takes.
    fn of_type(&self, rules: ConceptRules) -> ConceptRules {
        let field = self.predicate.attribute_field();
        let read = field.and_then(|(_, field)| field.content_type());
        rules.only(|rule| rule.concludes_for(read))
    }

    /// Every candidate the cycles `on` yield for this read: of a collection read
    /// whole, each entry's from the cycle that yields it. A standing query's
    /// are those of the things its changes moved, unless `whole` or what no
    /// cycle yields ([`beside_cycles`](Self::beside_cycles)) asks for all.
    async fn cycles<'a, Env>(
        &self,
        rules: &ConceptRules,
        on: &Yielded,
        whole: bool,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Vec<fixpoint::Answer>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let Some(analysis) = rules.recursion() else {
            return Ok(Vec::new());
        };
        let (cycles, part) = match on {
            Yielded::TopDown => (&[][..], false),
            Yielded::By(on) => (slice::from_ref(on), false),
            Yielded::InPart(cycles) => (&cycles[..], true),
        };
        let continuation = rules
            .continuation()
            .map(|continuation| match whole || part {
                true => continuation.clone().whole(),
                false => continuation.clone(),
            });
        let root = &self.predicate;
        let mut table = Vec::new();
        for &on in cycles {
            let mut rows = match &continuation {
                Some(continuation) => {
                    Box::pin(continuation.rows(root, analysis, on, env, descent)).await?
                }
                None => {
                    Box::pin(fixpoint::evaluate_within(root, analysis, on, env, descent)).await?
                }
            };
            if part {
                rows.retain(|answer| {
                    entry_named(answer).is_some_and(|key| analysis.yields(root, key, on))
                });
            }
            // The rows of one cycle alone are moved, not copied.
            match table.is_empty() {
                true => table = rows,
                false => table.extend(rows),
            }
        }
        Ok(table)
    }

    /// The rules of the entries no cycle yields, for a read of a whole
    /// collection that the cycles `on` yield some of; `None` for any other
    /// read.
    fn beside_cycles(&self, rules: &ConceptRules, on: &Yielded) -> Option<ConceptRules> {
        let analysis = rules.recursion()?;
        let Yielded::InPart(cycles) = on else {
            return None;
        };
        let concluded = |rule: &DeductiveRule| match rule.origin()?.key.as_ref()? {
            Term::Constant(Value::String(key)) => Some(key.clone()),
            _ => None,
        };
        let rest = self.of_type(rules.clone()).only(|rule| {
            concluded(rule).is_none_or(|key| {
                !cycles
                    .iter()
                    .any(|on| analysis.yields(&self.predicate, &key, *on))
            })
        });
        Some(rest.without_recursion())
    }

    /// Whether a cycle yields the entry `answer` is of.
    fn on_cycle(&self, rules: &ConceptRules, answer: &fixpoint::Answer) -> bool {
        let (Some(analysis), Some(key)) = (rules.recursion(), entry_named(answer)) else {
            return false;
        };
        let key = Term::<Any>::Constant(Value::String(key.to_string()));
        analysis.yielded(&self.predicate, Some(&key)) != Yielded::TopDown
    }

    /// Every entry this read reads by `rules` as a relation off every cycle
    /// is read ([`relation`](Self::relation)), its values through `lens`. A
    /// `ranking` picks among the candidates of each.
    async fn read_off<'a, Env>(
        &self,
        rules: ConceptRules,
        lens: Option<&Kind>,
        ranking: Option<&Ranking>,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Vec<fixpoint::Answer>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let Some((name, _)) = self.predicate.attribute_field() else {
            return Ok(Vec::new());
        };
        let reduced = reduce_each(&rules, &Parameters::new(), env, descent, true).await?;
        let mut terms = Parameters::new();
        for operand in ["this", entry_key()]
            .into_iter()
            .chain(layer_slot(&self.predicate))
        {
            terms.insert(operand.to_string(), Term::var(operand.to_string()));
        }
        let value = match lens {
            Some(kind) => Term::typed_var(name.to_string(), kind.clone()),
            None => Term::var(name.to_string()),
        };
        terms.insert(name.to_string(), value);
        let entries = ConceptQuery {
            predicate: self.predicate.clone(),
            terms,
        };
        // Each keeps the number it holds, which one written out is met by,
        // unless the caller's own type is what reads it.
        let declared = lens.is_none() || lens == declared(&self.predicate).as_ref();
        let (entries, narrowing) = match entries.holding_stored().filter(|_| declared) {
            Some((entries, narrowing)) => (entries, Some(narrowing)),
            None => (entries, None),
        };
        let rows: Vec<Match> = Box::pin(entries.relation(
            rules,
            reduced,
            ranking.cloned(),
            stream::iter([Ok(Match::new())]),
            env,
            narrowing,
            descent.clone(),
        ))
        .try_collect()
        .await?;
        Ok(fixpoint::answers_of(&self.predicate, &rows))
    }

    /// The ranges this read's scans take for the values `row` binds: those a
    /// comparison with a constant gives, where the rule proved one
    /// ([`bounds`](Self::bounds)), and the one entry a key written in the read
    /// names ([`written_keys`](Self::written_keys)). None where `ranged` is
    /// false, for a read that elects or widens.
    fn proved_bounds(
        &self,
        row: &Match,
        ranges: Option<&Ranges>,
        ranged: bool,
    ) -> Vec<(String, Kind)> {
        if !ranged {
            return Vec::new();
        }
        let proved = ranges.and_then(|ranges| ranges.proved.as_ref());
        let mut bounds = proved.map_or_else(Vec::new, |proved| self.bounds(row, proved));
        bounds.extend(self.written_keys());
        bounds
    }

    /// The bound a key written as a text gives the scan of its collection:
    /// that key and no other, as [`key_bound`](Self::key_bound) gives it for a
    /// range of a key that is a variable.
    fn written_keys(&self) -> impl Iterator<Item = (String, Kind)> + '_ {
        self.predicate.with().iter().filter_map(|(name, field)| {
            let entries = field.the().kind()?;
            let key = match self.terms.get(&The::key_operand(name))? {
                Term::Constant(key @ Value::String(_)) => Kind::from(Type::String)
                    .with_interval(key, true, true)?
                    .with_interval(key, true, false)?,
                _ => return None,
            };
            let attribute = field.the().entries_within(entries, &key)?;
            Some((The::attribute_variable(name), attribute))
        })
    }

    /// The plan of this read's `rules` for `row`, its scans ranged by
    /// `bounds` and narrowed by `narrowing`. A plan with no range comes from
    /// the rules' cache.
    fn ranged_plan(
        &self,
        rules: &ConceptRules,
        seeds: &Parameters,
        row: &Match,
        bounds: &[(String, Kind)],
        narrowing: Option<&ConceptNarrowing>,
    ) -> Arc<Disjunction> {
        if ConceptNarrowing::reads_stored(narrowing) && rules.plans_implicit() {
            return Arc::new(self.at_entries(rules, seeds, row, bounds).reading_stored());
        }
        narrow_arc_disjunction(self.at_entries(rules, seeds, row, bounds), narrowing)
    }

    /// The plan of `rules` for `row`, its scans ranged by `bounds` and by the
    /// entries the terms name ([`entry_bounds`](Self::entry_bounds)).
    fn at_entries(
        &self,
        rules: &ConceptRules,
        seeds: &Parameters,
        row: &Match,
        bounds: &[(String, Kind)],
    ) -> Arc<Disjunction> {
        let mut bounds = bounds.to_vec();
        if rules.plans_implicit() {
            bounds.extend(self.entry_bounds());
        }
        if bounds.is_empty() {
            return rules.plan(seeds, row);
        }
        let mut ranged = Environment::new();
        for (field, _) in &bounds {
            ranged.add(field.clone());
        }
        Arc::new(rules.plan_ranged(seeds, row, &ranged).bounded(&bounds))
    }

    /// The bound each collection field whose key is written out gives its
    /// scan: the attribute variable of the scan, with the kind that holds the
    /// attribute of that entry and no other. The scan then reads the one
    /// entry, as a read of the relation of its name does, where it read every
    /// entry of the entity and left the key to drop the rest.
    ///
    /// Each key is a cell of its own, so it holds under every pick, and for a
    /// read that widens. A key that no attribute can hold gives no bound, and
    /// is compared with each row as before.
    fn entry_bounds(&self) -> Vec<(String, Kind)> {
        let fields = self.predicate.with().iter();
        let bound = |(name, field): (&str, &ConceptFieldDescriptor)| {
            let entry = self.entry_named(name, field)?;
            let entry = Value::Symbol(entry);
            let from = field.the().kind()?.with_interval(&entry, true, true)?;
            let only = from.with_interval(&entry, true, false)?;
            Some((The::attribute_variable(name), only))
        };
        fields.filter_map(bound).collect()
    }

    /// The relation of the one entry that this reads of the collection
    /// `field`, where the key of `name` is written out.
    pub fn entry_named(
        &self,
        name: &str,
        field: &ConceptFieldDescriptor,
    ) -> Option<CorpusRelation> {
        let The::Collection { domain, .. } = field.the() else {
            return None;
        };
        let Some(Term::Constant(Value::String(key))) = self.terms.get(&The::key_operand(name))
        else {
            return None;
        };
        CorpusRelation::try_from(format!("{}/{key}", domain.as_str())).ok()
    }

    /// Whether this reads one entry of a collection, by a key written out,
    /// and scans that entry alone.
    pub(crate) fn reads_one_entry(&self) -> bool {
        !self.entry_bounds().is_empty()
    }

    /// The stored facts that this read of one relation reads for `row`,
    /// whatever rules there are beside them. `None` for a read of more than one
    /// relation, and for one that picks. Its rows may be left before the last
    /// where it is `partial`.
    fn stored<'a, Env>(
        &self,
        row: &Match,
        ranges: Option<&Ranges>,
        narrowing: Option<&ConceptNarrowing>,
        partial: bool,
        env: &'a Env,
    ) -> Option<Pin<Box<dyn Selection + 'a>>>
    where
        Env: crate::Scope<'a>,
    {
        self.predicate.attribute_field()?;
        let rules = ConceptRules::new(&self.predicate);
        let seeds = self.seeds(false);
        let bounds = self.proved_bounds(row, ranges, true);
        let plan = self.ranged_plan(&rules, &seeds, row, &bounds, narrowing);
        let [only] = plan.conjunctions()[..] else {
            return None;
        };
        let Some(Plan::Scan(_, scan)) = only.steps.first() else {
            return None;
        };
        let row = extract_parameters(row, &seeds).ok()?;
        Some(
            scan.as_ref()
                .clone()
                .scan(env, stream::iter([Ok(row)]), partial),
        )
    }

    /// The one range of stored facts that answers this read of an attribute
    /// for `row`, or `None` where there is not one: some rule derives the
    /// attribute, or the read is none of a single relation.
    pub(crate) async fn stored_range<'a, Env>(
        &self,
        row: &Match,
        ranges: Option<&Ranges>,
        narrowing: Option<&ConceptNarrowing>,
        env: &'a Env,
    ) -> Option<Selector<Constrained>>
    where
        Env: crate::Scope<'a>,
    {
        self.predicate.attribute_field()?;
        if self.widens() || self.predicate.picked_relation().is_some() {
            return None;
        }
        let read = self.clone().canonical();
        let rules = Provider::<SelectRules>::execute(env, read.predicate.clone())
            .await
            .ok()?;
        if rules.derive() {
            return None;
        }
        let seeds = read.seeds(false);
        let bounds = read.proved_bounds(row, ranges, true);
        let plan = read.ranged_plan(&rules, &seeds, row, &bounds, narrowing);
        let [only] = plan.conjunctions()[..] else {
            return None;
        };
        let [Plan::Scan(_, scan)] = &only.steps[..] else {
            return None;
        };
        let row = extract_parameters(row, &seeds).ok()?;
        scan.resolved_selector(&row).ok()
    }

    /// The rows of this read for each of `rows`, each read by a plan of its
    /// own that ranges its collections' scans by the bounds that row binds
    /// ([`relative_bounds`](Self::relative_bounds), with the constant ones of
    /// [`bounds`](Self::bounds)). One plan for all rows would read the first
    /// row's range for every row. A plan of the same shape comes from the
    /// rules' cache, so a row costs its own read and little else.
    ///
    /// A read that elects, widens or folds does not come here.
    fn read_each_row<'a, Env>(
        &self,
        rules: ConceptRules,
        rows: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        ranges: Option<Arc<Ranges>>,
        narrowing: Option<Arc<ConceptNarrowing>>,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let app = self.clone();
        Box::pin(try_stream! {
            let seeds = app.seeds(false);
            for await each in rows {
                let input = each?;
                let mut bounds = app.proved_bounds(&input, ranges.as_deref(), true);
                if let Some(relative) = Ranges::relative(ranges.as_deref()) {
                    app.relative_bounds(&input, relative, &mut bounds);
                }
                let plan = app.ranged_plan(&rules, &seeds, &input, &bounds, narrowing.as_deref());
                let exact = narrowing.clone().filter(|n| !n.exact_fields.is_empty());
                let single = stream::once(async move { Ok(input) });
                let reading = Reading { elect: None, widen: false, declared: None, stored: false, exact, concluded: None };
                for await merged in app.through(&plan, single, env, reading, descent.clone()) {
                    yield merged?;
                }
            }
        })
    }

    /// The rows of this read for `first` and for those of `rest`, where a
    /// comparison with a constant bounds a field ([`bounds`](Self::bounds)).
    ///
    /// Read by the range of its values, or whole where the range leaves many
    /// rows ([`Disjunction::ranges_widely`]): the comparison filters them
    /// either way. The range is begun beside the question, so that one few
    /// rows are in waits for no answer.
    ///
    /// A read that elects or widens does not come here.
    #[allow(clippy::too_many_arguments)]
    fn read_compared<'a, Env>(
        &self,
        rules: ConceptRules,
        first: Match,
        rest: Pin<Box<dyn Selection + 'a>>,
        bounds: Vec<(String, Kind)>,
        env: &'a Env,
        narrowing: Option<Arc<ConceptNarrowing>>,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let app = self.clone();
        Box::pin(try_stream! {
            let seeds = app.seeds(false);
            let ranged = app.ranged_plan(&rules, &seeds, &first, &bounds, narrowing.as_deref());
            let whole = app.ranged_plan(&rules, &seeds, &first, &[], narrowing.as_deref());
            let exact = narrowing.filter(|n| !n.exact_fields.is_empty());
            let reading = || Reading { elect: None, widen: false, declared: None, stored: false, exact: exact.clone(), concluded: None };

            let asking = extract_parameters(&first, &seeds)
                .map_err(|e| EvaluationError::Store(e.to_string()))?;
            let rows = stream::iter([Ok(first)]).chain(rest);
            if !ranged.may_range_widely(&whole, &asking) {
                for await merged in app.through(&ranged, rows, env, reading(), descent) {
                    yield merged?;
                }
                return;
            }
            // What the range takes of the rows is kept for the other read.
            let (rows, kept) = fork_stream(rows);
            let mut begun = app.through(&ranged, rows, env, reading(), descent.clone());
            let mut found = Vec::new();
            let wide = {
                let mut asked = Box::pin(ranged.ranges_widely(&whole, &asking, env));
                // Both are polled each time, the range first: it is read on
                // while the question waits, and held no longer than that.
                future::poll_fn(|context| {
                    while found.len() < LOOKED_UP {
                        let row = begun.poll_next_unpin(context);
                        if let Poll::Ready(None) = row {
                            return Poll::Ready(false);
                        }
                        if let Poll::Ready(wide) = asked.poll_unpin(context) {
                            if let Poll::Ready(Some(row)) = row {
                                found.push(row);
                            }
                            return Poll::Ready(wide);
                        }
                        match row {
                            Poll::Ready(Some(row)) => found.push(row),
                            _ => return Poll::Pending,
                        }
                    }
                    asked.poll_unpin(context)
                })
                .await
            };
            if wide {
                drop((begun, found));
                for await merged in app.through(&whole, kept, env, reading(), descent) {
                    yield merged?;
                }
                return;
            }
            drop(kept);
            for merged in found {
                yield merged?;
            }
            for await merged in begun {
                yield merged?;
            }
        })
    }

    /// Evaluate `plan` once for every row of `rows`: each row is renamed
    /// into this concept's parameters in a scope nested in it, and each
    /// result is merged back into the row it came from, as `reading`
    /// says ([`Reading`]).
    fn through<'a, Env, M: Selection + 'a>(
        &self,
        plan: &Disjunction,
        rows: M,
        env: &'a Env,
        reading: Reading,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        // Erased at the entry; see `evaluate`.
        self.through_erased(plan, Box::pin(rows), env, reading, descent)
    }

    fn through_erased<'a, Env>(
        &self,
        plan: &Disjunction,
        rows: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        reading: Reading,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let Reading {
            elect,
            widen,
            declared,
            stored,
            exact,
            concluded,
        } = reading;
        let key_operand = entry_key();
        let mut into = self.seeds(elect.is_some());
        let mut back = self.terms.clone();
        // What an election asks for is met by what it yields.
        let concludes = concluded.is_some();
        let observed = concluded.filter(|_| elect.is_none()).unwrap_or_default();
        if !observed.is_empty() {
            into = less(into, &observed);
            back = less(back, &observed);
        }
        // A set-widened read keeps every caller to tell, once the plan
        // has run, which of them nothing matched.
        let callers: Arc<Mutex<Callers>> = Arc::default();
        let kept = callers.clone();
        // Under an election, the callers that ask by nothing but the value
        // ask the plan the same question, as the value is asked of what was
        // elected: the plan answers it once, for the first of them, and each
        // finds the rows of its value among those.
        let sharing = elect.is_some().then(|| back.clone());
        let scope = move |mut input: Match| {
            // Every result merges back into a clone of this row: share its
            // bindings rather than copy them into each.
            input.share();
            let shared = (sharing.as_ref()).is_some_and(|terms| asks_by_value(terms, &input));
            let caller = Arc::new(input);
            let mut second = false;
            if widen || shared {
                let mut kept = kept.lock().expect("callers lock");
                if widen {
                    kept.every.push(caller.clone());
                }
                if shared {
                    kept.sharing.push(caller.clone());
                    if kept.sharing.len() > 2 {
                        return Ok(None);
                    }
                    second = kept.sharing.len() == 2;
                }
            }
            let inner = match concludes {
                true => extract_concluded(&caller, &into),
                false => extract_parameters(&caller, &into),
            }
            .map_err(|e| EvaluationError::Store(e.to_string()))?;
            Ok(Some((inner.within(caller), second)))
        };
        // The second that shares goes through the plan too while blocks are
        // fetched, and what it is answered is dropped. A scan with one row
        // in hand fetches the first block of its range before the others, as
        // its reader may stop early. This one never does, and a second row
        // that asks the same has them all fetched at once.
        let scoped = rows.filter_map(move |each| match each.and_then(&scope) {
            Ok(Some((row, true))) => {
                Either::Right(Box::pin(
                    async move { fetches(env).await.then_some(Ok(row)) },
                ))
            }
            Ok(Some((row, false))) => Either::Left(future::ready(Some(Ok(row)))),
            Ok(None) => Either::Left(future::ready(None)),
            Err(error) => Either::Left(future::ready(Some(Err(error)))),
        });
        let results = plan.clone().evaluate_within(scoped, env, descent);
        if elect.is_none() && !widen {
            return Box::pin(results.filter_map(move |result| {
                let merged = result.and_then(|mut result| {
                    let caller = result.take_caller().ok_or_else(|| {
                        EvaluationError::Store(
                            "a concept's result lost the row it was evaluated for".to_string(),
                        )
                    })?;
                    if let Some(kind) = &declared
                        && !read_bound_as(kind, &mut result, stored)?
                    {
                        return Ok(None);
                    }
                    let meets = |(field, term): &(String, Term<Any>)| {
                        let asked = written_as(term, &caller);
                        let value = result.value_of(field);
                        value.is_some_and(|value| asked.is_some_and(|asked| value.reads_as(&asked)))
                    };
                    if !observed.iter().all(meets) {
                        return Ok(None);
                    }
                    let exact_fields = exact.as_deref().map_or(&[][..], |n| &n.exact_fields);
                    merge_parameters(&caller, &result, &back, exact_fields)
                        .map_err(|e| EvaluationError::Store(e.to_string()))
                });
                future::ready(merged.transpose())
            }));
        }
        // An attribute concept read under its cardinality: what the
        // cardinality
        // keeps of an entity's candidates leaves here, elected from the
        // stored row and every derived candidate alike. The candidates
        // for an entity arrive in no particular order, so the election
        // buffers the results of the whole input.
        let lens = lens(&back);
        Box::pin(try_stream! {
            let mut groups: Groups = BTreeMap::new();
            let derived: Arc<str> = Arc::from(ConceptDescriptor::VALUE);
            let mut matched: HashSet<usize> = HashSet::new();
            let asked = back.get(ConceptDescriptor::VALUE).filter(|_| elect.is_some());
            let elects = elect.as_ref().is_some_and(Election::elects);
            // An election compares the number concluded, which a type that
            // reads each value as itself leaves as it is.
            let holds = elects && declared.as_ref().is_some_and(matching::reads_several);
            for await result in results {
                let mut result = result?;
                let caller = result.take_caller().ok_or_else(|| {
                    EvaluationError::Store(
                        "a concept's result lost the row it was evaluated for".to_string(),
                    )
                })?;
                let caller_id = Arc::as_ptr(&caller) as usize;
                if elect.is_some() && callers.lock().expect("callers lock").is_second(caller_id) {
                    continue;
                }
                // Met by the number the rule concluded, before the field's
                // type reads it; what the election leaves is asked, so a
                // number met does not stand where another won its cell.
                let written = asked.and_then(|asked| written_as(asked, &caller));
                let met = written.as_ref().is_none_or(|written| {
                    result
                        .value_of(ConceptDescriptor::VALUE)
                        .is_some_and(|value| matching::Asked::Written(written).met_by(value))
                });
                if !met && !elects {
                    continue;
                }
                let held = match holds {
                    true => result.value_of(ConceptDescriptor::VALUE).cloned(),
                    false => None,
                };
                if let Some(kind) = &declared
                    && !read_bound_as(kind, &mut result, stored)?
                {
                    continue;
                }
                // A value the caller's variable does not read is no fact
                // of the attribute it asks for: it is not elected among,
                // and the entity is not one a set-widened read matched.
                if let Some(kind) = &lens
                    && let Some(Binding::Present(value)) = result.get(ConceptDescriptor::VALUE)
                    && !kind.reads(value)
                {
                    continue;
                }
                matched.insert(caller_id);
                if elect.is_none() {
                    let exact_fields = exact.as_deref().map_or(&[][..], |n| &n.exact_fields);
                    let merged = merge_parameters(&caller, &result, &back, exact_fields)
                        .map_err(|e| EvaluationError::Store(e.to_string()))?;
                    if let Some(merged) = merged {
                        yield merged;
                    }
                    continue;
                }
                let this = match result.lookup(&Term::<Any>::var("this")) {
                    Ok(Binding::Present(value)) => value,
                    _ => continue,
                };
                let value = match (held, result.lookup(&Term::<Any>::var(ConceptDescriptor::VALUE))) {
                    (Some(held), Ok(Binding::Present(_))) => held,
                    (None, Ok(Binding::Present(value))) => value,
                    _ => continue,
                };
                let identity = match result.lookup(&Term::<Any>::var(key_operand)) {
                    Ok(Binding::Present(key)) => encode_value(&key)?,
                    _ => Vec::new(),
                };
                // Per entity: this election is of a covering rule's rows,
                // and no keyed collection has one (`RuleRegistry::exact`),
                // so no candidate here holds a key.
                let key = (caller_id, entity_key(&this)?);
                // A derived value stands as the newest fact its
                // derivation consumed, whichever bound it. It is cited on
                // the value, so the caller's variable carries it out with
                // the row: a read further up that picks the newest of these
                // candidates has their standings to pick by.
                let standing = result.stand_derived(&derived);
                groups.entry(key).or_default().push(Entry {
                    standing,
                    installed: Rank::STORED,
                    value,
                    identity,
                    joined: false,
                    carrier: (result, caller, written.map(|written| Box::new((written, met)))),
                });
            }
            let Callers { every, sharing } = mem::take(&mut *callers.lock().expect("callers lock"));
            let first = sharing.first().map(|caller| Arc::as_ptr(caller) as usize);
            if let Some(election) = &elect {
                let exact_fields = exact.as_deref().map_or(&[][..], |n| &n.exact_fields);
                let most = if first.is_some() { groups.len() } else { 0 };
                let mut shared: Vec<Match> = Vec::with_capacity(most);
                for ((caller_id, _), entries) in groups {
                    for entry in election.resolve(entries)? {
                        let (mut result, caller, written) = entry.carrier;
                        if entry.joined
                            && let Some(standing) = entry.standing
                        {
                            result.cite_variable_standing(&derived, standing);
                        }
                        if let Some(written) = written {
                            let (written, met) = *written;
                            if !met {
                                continue;
                            }
                            result.rebind(ConceptDescriptor::VALUE, written);
                        }
                        if first == Some(caller_id) {
                            shared.push(result);
                            continue;
                        }
                        if !agrees(&result, &caller, &back, &[ConceptDescriptor::VALUE, key_operand])? {
                            continue;
                        }
                        let merged =
                            merge_parameters(&caller, &result, &back, exact_fields)
                            .map_err(|e| EvaluationError::Store(e.to_string()))?;
                        if let Some(merged) = merged {
                            yield merged;
                        }
                    }
                }
                let mut shared = Elected::new(shared);
                for caller in &sharing {
                    for result in finding(&mut shared, &back, caller) {
                        if !agrees(result, caller, &back, &[ConceptDescriptor::VALUE, key_operand])? {
                            continue;
                        }
                        let merged = merge_parameters(caller, result, &back, exact_fields)
                            .map_err(|e| EvaluationError::Store(e.to_string()))?;
                        if let Some(merged) = merged {
                            yield merged;
                        }
                    }
                }
            }
            // What the plan gave the first of them, it gave each.
            if widen && first.is_some_and(|first| matched.contains(&first)) {
                matched.extend(sharing.iter().map(|caller| Arc::as_ptr(caller) as usize));
            }
            if widen {
                for caller in every {
                    if !matched.contains(&(Arc::as_ptr(&caller) as usize)) {
                        let row = widened(&caller, &back)?;
                        if let Some(row) = row {
                            yield row;
                        }
                    }
                }
            }
        })
    }

    /// Read what each of `alternatives` of an attribute some rule derives
    /// yields for `input`. No rule waits for another, so they are read side by
    /// side, and a replica that lacks what they read fetches it together. Only
    /// those of one body are read one after the other, as they share what the
    /// first of them remembers. `entity` and `key` are those the caller asks
    /// for, if any. Each is filled in where it stands, as this runs once for
    /// every row of the caller.
    async fn read_alternatives<'a, Env>(
        &self,
        alternatives: &mut [Read<'_>],
        input: &Match,
        entity: Option<&Value>,
        key: Option<&Value>,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<(), EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        // Each would derive again what several of them read, so side by side
        // only near the outermost read ([`Descent::may_repeat`]).
        if alternatives.len() < 2 || !descent.may_repeat() {
            return self
                .read_in_turn(alternatives, input, entity, key, env, descent)
                .await;
        }
        let mut bodies: Vec<(Option<&[u8]>, Vec<&mut Read<'_>>)> = Vec::new();
        for alternative in alternatives {
            let body = match alternative.1.steps.as_slice() {
                [Plan::Recall(_, recall)] => Some(recall.rule.as_slice()),
                _ => None,
            };
            let shared = bodies
                .iter_mut()
                .find(|(other, _)| body.is_some() && *other == body);
            match shared {
                Some((_, heads)) => heads.push(alternative),
                None => bodies.push((body, vec![alternative])),
            }
        }
        let descent = match bodies.len() {
            0 | 1 => descent.clone(),
            _ => descent.clone().repeating(),
        };
        let reads = bodies
            .into_iter()
            .map(|(_, heads)| self.read_in_turn(heads, input, entity, key, env, &descent));
        try_join_all(reads).await?;
        Ok(())
    }

    /// Read `alternatives` one after the other
    /// ([`read_alternatives`](Self::read_alternatives)).
    async fn read_in_turn<'a, 'p: 'r, 'r, Env>(
        &self,
        alternatives: impl IntoIterator<Item = &'r mut Read<'p>>,
        input: &Match,
        entity: Option<&Value>,
        key: Option<&Value>,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<(), EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        for (_, conjunction, found) in alternatives {
            *found = match conjunction.steps.as_slice() {
                [Plan::Recall(_, recall)] => match (&recall.key, key) {
                    (Some(Term::Constant(concluded)), Some(asked))
                        if !concluded.same_number(asked) =>
                    {
                        Alternative::Passed
                    }
                    _ if recall.of_another(entity) => Alternative::Passed,
                    _ => Alternative::Recalled(
                        recall
                            .rows_for_within(recall.seeded(entity), env, descent)
                            .await?,
                    ),
                },
                _ => {
                    // Seeded with the caller's entity only: its value is
                    // tested after the election.
                    let mut scoped = extract_parameters(input, &self.seeds(true))
                        .map_err(|e| EvaluationError::Store(e.to_string()))?;
                    scoped.share();
                    Alternative::Rows(
                        (*conjunction)
                            .clone()
                            .evaluate_within(scoped.seed(), env, descent.clone())
                            .try_collect()
                            .await?,
                    )
                }
            };
        }
        Ok(())
    }

    /// Evaluate an attribute concept some rule derives. Per input row,
    /// the candidates for the attribute are gathered from every source
    /// at once: the stored scan and any attribute-headed rule evaluated
    /// in scope, every head split from a source rule through the rows
    /// its body was remembered to yield, and every fold's rows. A
    /// cardinality-one attribute keeps one candidate per entity, the
    /// best standing then the greatest value; a cardinality-many one
    /// keeps every distinct value. One row is built per survivor,
    /// citing the facts it came from, and a set-widened read yields an
    /// `Absent` row where nothing survived.
    #[allow(clippy::too_many_arguments)]
    fn relation<'a, Env, M: Selection + 'a>(
        self,
        rules: ConceptRules,
        reduced: Vec<Arc<fixpoint::Folded>>,
        ranking: Option<Ranking>,
        rows: M,
        env: &'a Env,
        narrowing: Option<Arc<ConceptNarrowing>>,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let app = self;
        try_stream! {
            let mut rows = Box::pin(rows);
            let Some(first) = rows.next().await else {
                return;
            };
            let first = first?;
            // The plan of the rules, made when an input first reads them.
            let mut stored: Option<Arc<Disjunction>> = None;
            // What a read of an entity's guard attributes learned of the
            // rules, kept for the next input (see [`dispatch`]).
            let mut derived = dispatch::Derived::default();
            // Whether the read asks if a fact was deduced, or for its cause.
            // `None` for a read asking none.
            let reads = Reads::of(&app);
            let widen = app.widens();
            let lens = lens(&app.terms);
            // The layer each installed head concludes in, in the order the
            // plan holds them, and the layers the read finds them in.
            let heads: Vec<HeadLayer> = rules
                .installed()
                .iter()
                .filter(|rule| rule.reduce().is_empty())
                .map(HeadLayer::of)
                .collect();
            // Since when each of them is in force, in that order.
            let installs: Vec<Rank> = rules
                .installed()
                .iter()
                .zip(rules.ranks())
                .filter(|(rule, _)| rule.reduce().is_empty())
                .map(|(_, rank)| *rank)
                .collect();
            let layers = LayersRead::of(&app.predicate, Some(&app.terms));
            let slot = reads.as_ref().and_then(|reads| reads.slot.as_deref());
            let declared = declared(&app.predicate);
            let election = match app.predicate.attribute_field() {
                Some((_, field)) => Election::of(field),
                None => Election::plain(Cardinality::One),
            };
            let narrowing = match (&lens, &declared) {
                (Some(kind), None) if election.elects() => {
                    Some(ConceptNarrowing::electing(narrowing, kind))
                }
                _ => narrowing,
            };
            let this_term = app.terms.get("this").cloned();
            let key_operand = entry_key();
            let key_term = app
                .predicate
                .attribute_field()
                .filter(|(_, field)| matches!(field.the(), The::Collection { .. }))
                .and_then(|_| app.terms.get(key_operand).cloned());
            // Which conjunction of the plan reads the stored claims; each
            // other is an installed head's.
            let stored_first = rules.plans_implicit();
            let holds = ConceptNarrowing::reads_stored(narrowing.as_deref());
            // One that is elected among, or picked from, keeps the number
            // stored until the winner stands, by which it ties. A type that
            // reads each value as itself reads it at once.
            let electing = (ranking.is_some() || election.elects())
                && declared.as_ref().is_some_and(matching::reads_several);
            let held = holds || electing;

            // The survivors of an election no input row informed: an input
            // binding none of the query's variables, or the value alone,
            // which is asked of what was elected, asks the same question as
            // every other such input, so it is answered once.
            let mut unconditional: Option<Elected<Candidate>> = None;

            // Each input is answered by itself, one after another. What is
            // written of the entities of the next ones is asked for
            // meanwhile, as a scan does for its rows. The leaves that hold
            // it hold what else is written of those entities, which is what
            // a rule about them reads. An input that names no entity has
            // nothing to ask for, and is not said to look ahead: the reads
            // beside this one would look less far for it. The scan is made for
            // the second input: many reads have one, and ask for nothing.
            let ahead = stored_first && app.names_entity(&first);
            let written = OnceLock::new();
            let of_entity = |row: &Match| {
                let written = written.get_or_init(|| app.written_of_entity().map(Box::new));
                let selector = written.as_ref()?.resolved_selector(row).ok()?;
                selector.entity().is_some().then_some(selector)
            };
            let rows = stream::once(async { Ok(first) }).chain(rows);
            let mut rows = Pipelined::new(rows, env, of_entity).only_where(ahead);
            while let Some(input) = rows.next().await? {
                let written = written_out(&app.terms, &input);
                let independent = asks_by_value(&app.terms, &input);
                if independent && let Some(survivors) = &mut unconditional {
                    if survivors.is_empty() && widen {
                        let row = widened(&input, &app.terms)?;
                        if let Some(row) = row {
                            yield row;
                        }
                        continue;
                    }
                    for candidate in finding(survivors, &app.terms, &input) {
                        if let Some(merged) = merge_candidate(&input, &app.terms, candidate.clone(), written.as_ref(), key_operand, reads.as_deref())? {
                            yield merged;
                        }
                    }
                    continue;
                }
                // The entity the caller bound, if any: a constant, or a
                // variable an earlier premise bound.
                let entity: Option<Value> = match &this_term {
                    Some(Term::Constant(value)) => Some(value.clone()),
                    Some(term @ Term::Variable { name: Some(name), .. }) if input.contains(term) => {
                        input.value_of(name).cloned()
                    }
                    _ => None,
                };
                // The key of the entry the caller asks for, if any: a
                // head concluding the entry at another text key derives
                // nothing for it, and its body is not evaluated.
                let asked_key: Option<Value> = match &key_term {
                    Some(Term::Constant(value)) => Some(value.clone()),
                    Some(term @ Term::Variable { name: Some(name), .. }) if input.contains(term) => {
                        input.value_of(name).cloned()
                    }
                    _ => None,
                };

                // What the read asks of this input's candidates.
                let asked = match reads.as_deref() {
                    Some(reads) => reads.asked(&input),
                    None => Asked::NOTHING,
                };
                // The stored scan reads each number as it is stored
                // where the winner, or a number written out, is met by it.
                let as_stored = stored_first && (held || written.is_some());
                // An input binding the entity evaluates the rules whose
                // guard the entity's facts can meet, and no other (see
                // [`dispatch`]); any other input evaluates every rule.
                let guards = match &entity {
                    Some(_) => rules.guards(),
                    None => None,
                };
                let admitted = match (&entity, &guards) {
                    (Some(entity), Some(guards)) => {
                        let admitted = pin!(guards.admitted(entity, env, &mut derived));
                        rows.during(admitted).await?
                    }
                    _ => None,
                };
                // Under test the rules passed over are evaluated all the
                // same, and each is checked to derive nothing.
                #[cfg(test)]
                let (admitted, checked) = match admitted {
                    Some(admitted) if dispatch::tally::checking() => (None, Some(admitted)),
                    admitted => (admitted, None),
                };
                let few: Vec<(Option<usize>, Conjunction)>;
                let mut alternatives: Vec<Read<'_>> = match (&admitted, &guards) {
                    (Some(admitted), Some(guards)) => {
                        #[cfg(test)]
                        dispatch::tally::skipped(guards.planned() - admitted.len());
                        few = rules
                            .plan_admitted(&app.seeds(true), &input, guards, admitted)
                            .into_iter()
                            .map(|(head, plan)| {
                                let plan = match head {
                                    None => plan.bounded(&app.entry_bounds()),
                                    Some(_) => plan,
                                };
                                let plan = match narrowing.as_deref() {
                                    Some(narrowing) if !narrowing.fields.is_empty() => {
                                        plan.narrowed(&narrowing.fields)
                                    }
                                    _ => plan,
                                };
                                match head.is_none() && as_stored {
                                    true => (head, plan.reading_stored()),
                                    false => (head, plan),
                                }
                            })
                            .collect();
                        few.iter().map(|(head, plan)| (*head, plan, Alternative::Passed)).collect()
                    }
                    _ => {
                        let plan = stored.get_or_insert_with(|| {
                            let plan = app.at_entries(&rules, &app.seeds(true), &input, &[]);
                            let plan = narrow_arc_disjunction(plan, narrowing.as_deref());
                            match as_stored {
                                true => Arc::new(plan.reading_stored()),
                                false => plan,
                            }
                        });
                        // Which conjunction of the plan reads the stored
                        // claims; each other is an installed head's, by its
                        // place among those planned.
                        let places = iter::repeat_n(None, usize::from(stored_first)).chain((0..).map(Some));
                        places.zip(plan.conjunctions()).map(|(head, plan)| (head, plan, Alternative::Passed)).collect()
                    }
                };
                // What is stored is read beside what the rules conclude: both
                // are read whichever holds the winner, and over a tree this
                // replica holds in part each may be round trips away.
                let (entity_asked, key_asked) = (entity.as_ref(), asked_key.as_ref());
                let stored_ones = alternatives.partition_point(|(head, ..)| head.is_none());
                let (scans, concluding) = alternatives.split_at_mut(stored_ones);
                let both = try_join(
                    app.read_alternatives(scans, &input, entity_asked, key_asked, env, &descent),
                    app.read_alternatives(concluding, &input, entity_asked, key_asked, env, &descent),
                );
                rows.during(pin!(both)).await?;
                let mut candidates: Vec<Candidate> = Vec::new();
                // Each with the installed head it evaluates, `None` for the
                // stored scan.
                for (at, conjunction, found) in alternatives {
                    let head = at.map(|at| &heads[at]);
                    let installed = at.and_then(|at| installs.get(at).copied());
                    #[cfg(test)]
                    let before = candidates.len();
                    #[cfg(test)]
                    if head.is_some() {
                        dispatch::tally::evaluated();
                    }
                    match (conjunction.steps.as_slice(), found) {
                        ([Plan::Recall(_, recall)], Alternative::Recalled(shared)) => {
                            let seeded = recall.seeded(entity.as_ref());
                            let head = HeadLayer::recalled(recall);
                            for (index, row) in shared.iter().enumerate() {
                                let read = |term: &Term<Any>| match row.lookup(term) {
                                    Ok(Binding::Present(value)) => Some(value),
                                    _ => None,
                                };
                                // A head is about an entity, and an
                                // entry's key is a text.
                                let Some(this @ Value::Entity(_)) = read(&recall.entity) else {
                                    continue;
                                };
                                // A seeded run's rows are the entity's; only
                                // the free run of a constant entity is
                                // matched against the entity asked for.
                                if seeded.is_none()
                                    && entity.as_ref().is_some_and(|asked| {
                                        asked.identity_key() != this.identity_key()
                                    })
                                {
                                    continue;
                                }
                                let Some(value) = read(&recall.value) else { continue };
                                let layer = head.at(row);
                                if !layer.is_some_and(|layer| layers.find(layer)) {
                                    continue;
                                }
                                let key = match &recall.key {
                                    Some(operand) => match read(operand) {
                                        Some(key @ Value::String(_)) => Some(key),
                                        _ => continue,
                                    },
                                    None => None,
                                };
                                let standing = recall
                                    .value
                                    .name()
                                    .and_then(|name| row.derived_standing(name))
                                    .or_else(|| row.standing());
                                candidates.push(Candidate {
                                    entity: encode_value_owned(&this),
                                    this,
                                    value,
                                    key,
                                    standing,
                                    installed: installed.unwrap_or(Rank::STORED),
                                    deduced: true,
                                    layer,
                                    met: true,
                                    source: Source::Shared(shared.clone(), index),
                                });
                            }
                        }
                        (_, Alternative::Passed) => continue,
                        (_, Alternative::Recalled(_)) => {
                            return Err(EvaluationError::Store(
                                "a plan that recalls nothing was read as one that does".to_string(),
                            ))?;
                        }
                        (_, Alternative::Rows(results)) => {
                            for row in results {
                                let Some(this) = row.value_of("this").cloned() else { continue };
                                let Some(value) = row.value_of(ConceptDescriptor::VALUE).cloned() else {
                                    continue;
                                };
                                let key = row.value_of(key_operand).cloned();
                                if key.as_ref().is_some_and(|key| !matches!(key, Value::String(_))) {
                                    continue;
                                }
                                let layer = match head {
                                    // What is stored is in the layer the scan
                                    // bound, where the read asks for it.
                                    None => slot.and_then(|slot| match row.value_of(slot) {
                                        Some(Value::Entity(layer)) => Some(LayerId::of(layer)),
                                        _ => None,
                                    }),
                                    Some(head) => match head.at(&row) {
                                        Some(layer) if layers.find(layer) => Some(layer),
                                        _ => continue,
                                    },
                                };
                                let standing = row.derived_standing(ConceptDescriptor::VALUE);
                                candidates.push(Candidate {
                                    entity: encode_value_owned(&this),
                                    this,
                                    value,
                                    key,
                                    standing,
                                    installed: installed.unwrap_or(Rank::STORED),
                                    deduced: head.is_some(),
                                    layer,
                                    met: true,
                                    source: Source::Owned(row),
                                });
                            }
                        }
                    }
                    #[cfg(test)]
                    if let Some(admitted) = &checked
                        && at.is_some_and(|at| admitted.binary_search(&at).is_err())
                    {
                        assert_eq!(
                            candidates.len(),
                            before,
                            "a rule passed over for {entity:?} by its guard derives something: {at:?}"
                        );
                    }
                }
                for folded in reduced.iter().flat_map(|rows| rows.about(entity.as_ref())) {
                    #[cfg(test)]
                    evaluations::note_folded_row();
                    let row = &folded.row;
                    let (Some(this), Some(value)) = (row.get("this"), row.get(ConceptDescriptor::VALUE)) else {
                        continue;
                    };
                    let layer = folded.layer();
                    if !layers.find(layer) {
                        continue;
                    }
                    candidates.push(Candidate {
                        entity: encode_value_owned(this),
                        this: this.clone(),
                        value: value.clone(),
                        key: row.get(key_operand).cloned(),
                        // A fold that chose one of its inputs stands
                        // as the row it chose; one that computed a
                        // value, as the newest of those it folded.
                        standing: folded.standing.clone(),
                        installed: rules.ranked().rank(folded.installed.as_ref()),
                        deduced: true,
                        layer: Some(layer),
                        met: true,
                        source: Source::Folded,
                    });
                }
                // A number written out is met by what is stored or concluded,
                // before the field's type reads it. A relation of many
                // values keeps each that is met; under one, or a pick, the
                // one that wins is asked.
                if let Some(written) = &written {
                    let number = matching::Asked::Written(written);
                    for candidate in &mut candidates {
                        candidate.met = number.met_by(&candidate.value);
                    }
                    if ranking.is_none() && !election.elects() {
                        candidates.retain(|candidate| candidate.met);
                    }
                }
                if let Some(kind) = &declared {
                    let reads = |candidate: &mut Candidate| match held {
                        true => kind.reads(&candidate.value),
                        false => read_as(kind, &mut candidate.value),
                    };
                    candidates.retain_mut(|candidate| reads(candidate));
                }
                if let Some(lens) = &lens {
                    let unread = declared.as_ref().filter(|_| electing && !holds);
                    let reads = |candidate: &Candidate| lens.reads(&matching::as_read(unread, &candidate.value));
                    candidates.retain(|candidate| reads(candidate));
                }
                // A read narrowed to written or deduced facts keeps the
                // candidates it asks for before any is elected.
                candidates.retain(|candidate| asked.admits(candidate));

                // A field's pick keeps one candidate per entity, chosen
                // among all of them; a plain read keeps what the
                // cardinality keeps. A read binding whether a fact was
                // deduced, or the layer it is in, elects within each.
                if asked.by_deduced {
                    for candidate in &mut candidates {
                        candidate.entity =
                            cell(&candidate.entity, &[u8::from(candidate.deduced)]);
                    }
                }
                if slot.is_some() {
                    for candidate in &mut candidates {
                        let layer = candidate.layer.map_or(0, LayerId::get);
                        candidate.entity = cell(&candidate.entity, &layer.to_be_bytes());
                    }
                }
                let mut survivors = match &ranking {
                    Some(ranking) => pick(join_derivations(candidates)?, ranking, declared.as_ref().filter(|_| held)),
                    None => elect(candidates, &election)?,
                };
                if electing
                    && !holds
                    && let Some(kind) = &declared
                {
                    for survivor in &mut survivors {
                        read_as(kind, &mut survivor.value);
                    }
                }
                if survivors.is_empty() && widen {
                    let row = widened(&input, &app.terms)?;
                    if let Some(row) = row {
                        yield row;
                    }
                    if independent {
                        unconditional = Some(Elected::new(survivors));
                    }
                    continue;
                }
                if independent {
                    let survivors = unconditional.insert(Elected::new(survivors));
                    for candidate in finding(survivors, &app.terms, &input) {
                        if let Some(merged) = merge_candidate(&input, &app.terms, candidate.clone(), written.as_ref(), key_operand, reads.as_deref())? {
                            yield merged;
                        }
                    }
                    continue;
                }
                for candidate in survivors {
                    if let Some(merged) = merge_candidate(&input, &app.terms, candidate, written.as_ref(), key_operand, reads.as_deref())? {
                        yield merged;
                    }
                }
            }
        }
    }

    /// Whether this reads a relation, and not a keyed collection, of an entity
    /// that `input` gives.
    fn names_entity(&self, input: &Match) -> bool {
        let relation = self
            .predicate
            .attribute_field()
            .is_some_and(|(_, field)| matches!(field.the(), The::Relation(_)));
        let entity = self.terms.get("this").and_then(Term::name);
        relation
            && entity
                .and_then(|name| input.value_of(name))
                .is_some_and(|value| matches!(value, Value::Entity(_)))
    }

    /// The scan of what is written under this attribute concept's relation in
    /// the layer the caller reads, whatever its value: what a read of one
    /// entity reads first. `None` for a keyed collection, and where the entity
    /// is no variable of an input.
    fn written_of_entity(&self) -> Option<DynamicAttributeQuery> {
        let (_, field) = self.predicate.attribute_field()?;
        let The::Relation(relation) = field.the() else {
            return None;
        };
        let entity = self.terms.get("this")?.name()?;
        let layer = match field.descriptor().layer() {
            Some(layer) => match layer.name().map(|slot| self.terms.get(slot)) {
                None => layer.clone(),
                Some(Some(Term::Constant(given))) => Term::Constant(given.clone()),
                Some(_) => Term::blank(),
            },
            None => Term::blank(),
        };
        let written = DynamicAttributeQuery::new(
            Term::Constant(Value::Symbol(relation.clone().into())),
            Term::<Entity>::var(entity),
            Term::blank(),
            Term::blank(),
            Some(field.cardinality()),
        );
        Some(written.with_layer(layer))
    }

    /// Read this attribute concept, which `rules` derive, as an attribute
    /// read reads it: every candidate the stored claims and the rules
    /// offer, narrowed and bound by whether each was deduced and its cause,
    /// as the terms ask (see [`DEDUCED`] and [`CAUSE`]),
    /// and elected under the field's cardinality or by `ranking`.
    ///
    /// A relation on a cycle of rules is read by its fixpoint, whose rows
    /// keep neither: they are of a value, however many ways it came to be. A
    /// read asking for either is made once the cycle is settled, so it is
    /// answered as one of a relation on no cycle is: from the stored claims
    /// and the relation's own rules, applied once, whose premises read the
    /// settled rows. Those are kept for the read
    /// ([`Descent::keeping`]), which applies the rules for each entity it is
    /// asked about. A `ranking` picks among the rows of the finished fixpoint,
    /// or among those candidates.
    pub(crate) fn read_relation<'a, Env, M: Selection + 'a>(
        self,
        rules: ConceptRules,
        ranking: Option<Ranking>,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let selection: Pin<Box<dyn Selection + 'a>> = Box::pin(selection);
        let descent = descent.unsplit();
        // A read in a layer no rule concludes in is of stored facts alone, and
        // on no cycle.
        let rules = rules.concluding_in(&LayersRead::of(&self.predicate, Some(&self.terms)));
        let rules = match self.is_off_every_cycle(&rules) {
            true => self.off_every_cycle(rules),
            false => rules,
        };
        let asks = self.terms.get(DEDUCED).is_some() || self.terms.get(CAUSE).is_some();
        let settled = rules.recursion().is_some();
        if settled && !asks {
            return match ranking {
                Some(ranking) => {
                    let descent = descent.root();
                    let selection = Input::within(descent.clone(), selection);
                    let identity = self.identity();
                    Box::pin(Nested::within(
                        descent.clone(),
                        identity,
                        Box::pin(self.pick_of_cycle(rules, ranking, selection, env, descent)),
                    ))
                }
                None => Box::pin(self.evaluate_proved(selection, env, None, None, descent)),
            };
        }
        // The rows are boxed for the read to hand to its driver, and what
        // reads the relation is held in that box, where it had a box of
        // its own.
        let descent = match settled {
            true => descent.keeping(),
            false => descent.root(),
        };
        let selection = Input::within(descent.clone(), selection);
        // A read asking of a cycle has no name on the derivation path: the
        // settled read of the same relation its rules make is no second turn.
        let identity = match settled {
            true => Identity::default(),
            false => self.identity(),
        };
        let reading = descent.clone();
        Box::pin(Nested::within(
            descent,
            identity,
            Box::pin(try_stream! {
                let reduced = reduce_each(&rules, &self.terms, env, &reading, false).await?;
                for await row in self.relation(rules, reduced, ranking, selection, env, None, reading) {
                    yield row?;
                }
            }),
        ))
    }

    /// Read this attribute concept, which is on a cycle of rules, picking
    /// one value of each entity by `ranking`: among every row its fixpoint
    /// holds, before the caller's bindings narrow them, as a relation on no
    /// cycle is picked from its candidates. A row stands as the newest fact
    /// its derivations consumed, which decides between equal values.
    fn pick_of_cycle<'a, Env, M: Selection + 'a>(
        self,
        rules: ConceptRules,
        ranking: Ranking,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        try_stream! {
            let mut selection = Box::pin(selection);
            let (Some(first), Some(analysis)) = (selection.next().await, rules.recursion()) else {
                return;
            };
            let first = first?;
            let reading = Exiting::Picked { ranking, lens: lens(&self.terms) };
            let exit =
                Box::pin(Exit::of(&self, &rules, analysis, reading, env, &descent))
                    .await?;
            let slot = layer_slot(&self.predicate);
            let widen = self.widens();
            let rows = stream::iter([Ok(first)]).chain(selection);
            for await input in rows {
                let input = input?;
                let mut matched = false;
                // A number written out is met by the number picked, any
                // other by what that reads as.
                let written = fixpoint::written_in(&input, &self.terms);
                for answer in exit.rows_for(&input, operands(&self.terms, slot)) {
                    if let Some(merged) = fixpoint::met(answer, &input, &self.terms, &written, slot)? {
                        matched = true;
                        yield merged;
                    }
                }
                if widen && !matched {
                    let row = widened(&input, &self.terms)?;
                    if let Some(row) = row {
                        yield row;
                    }
                }
            }
        }
    }

    /// The fields the row `first` asks for a decimal written with its places
    /// that the body of `rule` does not look for ([`looks_for`]), each with its
    /// term. Such a one is met by every number that reads as it through the
    /// places, which no scan of a body reading through a type of its own can
    /// look for: it is asked of what the rule concludes.
    ///
    /// The first row says it for every row of a selection. A number is marked
    /// as written by the constant that asked for it, which each row has from
    /// the same term, and no premise binds another number over it
    /// ([`Match::written`]): one that a row reads itself is not written, and
    /// is met by the number it is.
    fn observed(&self, first: &Match, rule: &DeductiveRule) -> Vec<(String, Term<Any>)> {
        let unmet = |(field, term): &(&String, &Term<Any>)| {
            written_as(term, first)
                .is_some_and(|value| matching::by_places(&value) && !looks_for(rule, field, &value))
        };
        let fields = self.terms.iter().filter(unmet);
        fields
            .map(|(field, term)| (field.clone(), term.clone()))
            .collect()
    }

    /// Whether this reads what a step of a rule that gathers concludes.
    pub(crate) fn gathers(&self) -> bool {
        let mut fields = self.predicate.with().iter();
        fields.any(|(_, field)| match field.the() {
            The::Relation(the) => is_gathered(the.as_str()),
            _ => false,
        })
    }

    /// The terms that seed a rule's body, and so the terms its plan is
    /// made for. Under an election the caller's value and key, bound or
    /// constant, are tested against what the election yields and never
    /// seed the body: seeding would elect among the candidates that
    /// happen to equal them, or sum only those. A plan made for the
    /// caller's terms as they are would take the value as bound and
    /// order a premise that reads it ahead of the one that binds it.
    fn seeds(&self, elected: bool) -> Parameters {
        let mut seeds = self.terms.clone();
        if elected {
            seeds.remove(ConceptDescriptor::VALUE);
            seeds.remove(entry_key());
        }
        seeds
    }

    /// Whether this query reads its attribute concept set-widened: the
    /// caller's value term admits `Nothing`, so an entity no row
    /// matched yields one row with the value `Absent` instead of none.
    pub(crate) fn layer_free(&self) -> bool {
        self.predicate
            .attribute_field()
            .is_none_or(|(_, field)| field.descriptor().layer().is_none())
    }

    /// What this query, a read of a relation's attribute concept elected by
    /// `ranking`, asks of a fact that the rows of a cycle do not keep, in a
    /// rule of the relation's own cycle: the first of what it asks. `None`
    /// where the rows answer it.
    ///
    /// Such a rule joins the rows as they are derived, so it can pick none.
    pub(crate) fn asks(&self, ranking: Option<&Ranking>) -> Option<FactDetail> {
        if self.terms.get(CAUSE).is_some() {
            return Some(FactDetail::Cause);
        }
        if self.terms.get(DEDUCED).is_some() {
            return Some(FactDetail::Deduced);
        }
        ranking.map(|_| FactDetail::Pick)
    }

    /// Whether this query reads its attribute in one layer a constant
    /// names.
    pub(crate) fn layer_constant(&self) -> bool {
        self.predicate
            .attribute_field()
            .is_some_and(|(_, field)| matches!(field.descriptor().layer(), Some(Term::Constant(_))))
    }

    /// Whether this query reads its attribute concept set-widened: the
    /// caller's value term admits `Nothing`, so an entity no row
    /// matched yields one row with the value `Absent` instead of none.
    pub(crate) fn widens(&self) -> bool {
        self.predicate
            .attribute_field()
            .is_some_and(|(name, _)| self.terms.get(name).is_some_and(|term| term.is_optional()))
    }

    /// How this query's rows are elected on their way out, if they
    /// are: the query reads an attribute concept some rule contributes
    /// rows to, so several candidates per entity may arrive and the
    /// cardinality decides what leaves: the newest under one, each
    /// distinct value once under many. A read of a relation nothing
    /// derives is the stored rows as they are, so it elects nothing here.
    fn election(&self, rules: &ConceptRules) -> Option<Election> {
        let (_, field) = self.predicate.attribute_field()?;
        if rules.installed().is_empty() {
            return None;
        }
        Some(Election::of(field))
    }

    /// The fields whose scans can take a bound that this call proved, with
    /// the kind that carries it, given the first row of the call.
    ///
    /// The surrounding rule proved an interval about a variable, and states
    /// it on the term it passes here. `proved` names the variables that a
    /// comparison of that rule filters. An interval on any other term is a
    /// caller's statement of a type, and no comparison would keep the answer
    /// exact. A scan can read by that range when the range cannot change
    /// which rows the concept gives within it:
    ///
    /// - A required field that declares no pick, or `last`. A read under
    ///   cardinality one checks the winner of the cell for each row it
    ///   finds, and a read under cardinality many gives each claim. A pick
    ///   that elects by value (`max`, `min`, `top`) reads every claim of a
    ///   cell to choose one, so a range would change what it chooses.
    /// - A field of one stored relation. A collection takes no bound on its
    ///   value, and it takes one on its key (see [`key_bound`](Self::key_bound)).
    /// - An optional field stays out, because a scan that finds nothing there
    ///   yields an `Absent` row where a value does exist.
    ///
    /// A field that a rule derives has no scan to take the bound, and a kind
    /// that rounds or narrows a number takes none
    /// ([`pushes_interval`](crate::attribute::query::all::pushes_interval)).
    /// The comparison still filters each row, as it does for every field here.
    /// This read binding its number as it is stored or concluded, and the
    /// narrowing that says so; `None` where it reads no relation declared as
    /// a number, and so binds what it holds already.
    pub(crate) fn holding_stored(&self) -> Option<(Self, Arc<ConceptNarrowing>)> {
        let (name, field) = self.predicate.attribute_field()?;
        field
            .content_type()
            .filter(|declared| declared.is_number())?;
        let mut query = self.clone();
        if let Some(bound) = self.terms.get(name).and_then(Term::name) {
            let bound = Term::var(bound.to_string());
            query.terms.insert(name.to_string(), bound);
        }
        let narrowing = ConceptNarrowing {
            fields: Vec::new(),
            exact_fields: Vec::new(),
            stored: true,
        };
        Some((query, Arc::new(narrowing)))
    }

    /// `narrowing`, with each field of any type that a map, a tuple or a list
    /// is asked of, written out or of terms, narrowed to the values of its
    /// shape: the term is that value, or the whole of the pattern, which
    /// has its type ([`Parameters::told_apart`]).
    fn narrowed_to_shapes(
        &self,
        narrowing: Option<Arc<ConceptNarrowing>>,
    ) -> Option<Arc<ConceptNarrowing>> {
        let shaped = |term: &Term<Any>| match term {
            Term::Constant(Value::Composite(_)) => read_kind(term),
            Term::Variable {
                descriptor: Any(Some(kind)),
                ..
            } if kind.has_shape() => Some(kind.without_interval()),
            _ => None,
        };
        let mut narrowing = narrowing;
        for (name, term) in self.terms.iter() {
            let Some(kind) = shaped(term) else { continue };
            let Some((_, field)) = self
                .predicate
                .with()
                .iter()
                .find(|(field, _)| *field == name)
            else {
                continue;
            };
            if field.content_type().is_some() {
                continue;
            }
            let name = match self.predicate.attribute_field() {
                Some(_) => ConceptDescriptor::VALUE,
                None => name,
            };
            let narrowing = narrowing.get_or_insert_with(|| Arc::new(ConceptNarrowing::none()));
            if !narrowing.fields.iter().any(|(known, _)| known == name) {
                Arc::make_mut(narrowing)
                    .fields
                    .push((name.to_string(), kind));
            }
        }
        narrowing
    }

    /// Plan-time narrowing for this concept read: undeclared fields narrowed
    /// by the surrounding rule's `TypeEnv` (keyed by canonical field name),
    /// and whether any declared field is bound to a caller variable carrying a
    /// different kind. Returns `None` in the common case so evaluation pays
    /// only a pointer check.
    pub(crate) fn narrowing(&self) -> Option<Arc<ConceptNarrowing>> {
        // Only a variable the surrounding rule typed narrows a field or
        // asks for an exact one, and one of a listing, which its own term
        // types, named or not: with none, nothing below is looked up.
        let typed = |term: &Term<Any>| match term {
            Term::Variable {
                name,
                descriptor: Any(Some(kind)),
            } => name.is_some() || kind.lists(),
            _ => false,
        };
        if !self.terms.iter().any(|(_, term)| typed(term)) {
            return None;
        }
        let is_attribute = || self.predicate.attribute_field().is_some();
        let mut fields = Vec::new();
        let mut exact_fields = Vec::new();
        for (name, field) in self.predicate.with().iter() {
            let Some(Term::Variable {
                name: named,
                descriptor: Any(Some(kind)),
            }) = self.terms.get(name)
            else {
                continue;
            };
            if named.is_none() && !kind.lists() {
                continue;
            }
            // A listing is of fewer values than any type a field declares,
            // so it narrows a declared field as it does an undeclared one:
            // what it does not list is passed over before the election.
            if let Some(declared) = field.content_type()
                && !kind.lists()
            {
                if !declared.is_number() {
                    continue;
                }
                if !declared.is_view()
                    && matches!(kind, Kind::Primitive(p) if p.required() == Primitive::from(declared))
                {
                    continue;
                }
                let stripped = kind.without_interval();
                if can_round_declared(declared, &stripped) {
                    let canonical = if is_attribute() {
                        ConceptDescriptor::VALUE.to_string()
                    } else {
                        name.to_string()
                    };
                    exact_fields.push(canonical);
                }
                continue;
            }
            if matches!(kind, Kind::Primitive(p) if *p == Primitive::ALL || *p == Primitive::ANY) {
                continue;
            }
            let stripped = kind.without_interval();
            if matches!(
                stripped,
                Kind::Primitive(p) if p == Primitive::ALL || p == Primitive::ANY
            ) {
                continue;
            }
            let canonical = if is_attribute() {
                ConceptDescriptor::VALUE.to_string()
            } else {
                name.to_string()
            };
            fields.push((canonical, stripped));
        }
        if fields.is_empty() && exact_fields.is_empty() {
            None
        } else {
            Some(Arc::new(ConceptNarrowing {
                stored: false,
                fields,
                exact_fields,
            }))
        }
    }

    fn bounds(&self, first: &Match, proved: &Environment) -> Vec<(String, Kind)> {
        let mut bounds = Vec::new();
        for (name, field) in self.predicate.with().iter() {
            if matches!(field.the(), The::Collection { .. }) {
                bounds.extend(self.key_bound(name, field, first, proved));
                continue;
            }
            let Some(term) = self.terms.get(name) else {
                continue;
            };
            if first.contains(term) || !takes_bound(field, term, proved) {
                continue;
            }
            if let Some(kind) = term.kind() {
                bounds.push((name.to_string(), kind));
            }
        }
        bounds
    }

    /// The estimate of this concept read with its entity and every field
    /// free, when one of its fields takes a range that a comparison of the
    /// surrounding rule proved, as [`bounds`](Self::bounds) admits it at
    /// evaluation: a field's scan by a range of its value, or a collection's
    /// by a range of its key ([`key_bound`](Self::key_bound)). That field's
    /// scan reads the range, and each other field is looked up for each
    /// entity it finds. Without it, the concept costs as a scan of a whole
    /// attribute, or a collection as a scan of its whole domain, and the
    /// planner would order it after a concept that nothing narrows, or by
    /// the order the rule lists them in.
    ///
    /// `None` when the entity or a field is bound, where
    /// [`estimate`](Self::estimate) leads with what is bound, and when no
    /// field takes a range. The planner cannot see that a rule derives a
    /// concept, so a derived field is costed as narrowed though no range
    /// reaches its rows; its answers are the same.
    pub(crate) fn narrowed_estimate(
        &self,
        env: &Environment,
        proved: &Environment,
    ) -> Option<usize> {
        let bound = |name: &str| self.terms.get(name).is_some_and(|term| term.is_bound(env));
        if bound("this") || self.predicate.with().iter().any(|(name, _)| bound(name)) {
            return None;
        }
        let unbound = Match::new();
        let (lead, _) = self.predicate.with().iter().find(|(name, field)| {
            self.key_bound(name, field, &unbound, proved).is_some()
                || self
                    .terms
                    .get(name)
                    .is_some_and(|term| takes_bound(field, term, proved))
        })?;
        let mut total = CONCEPT_OVERHEAD + RANGE_SCAN_COST;
        for (name, field) in self.predicate.with().iter() {
            if name != lead {
                total += field.estimate(true, false);
            }
        }
        Some(total)
    }

    /// Adds to `bounds` the key ranges that comparisons of two variables
    /// give the scans of this read's collections, for the values `row`
    /// binds: for each collection field whose key a [`RelativeBound`]
    /// compares with a variable `row` binds to a text, the attribute
    /// variable of its scan, with the range of the entries between those
    /// keys. Where `bounds` already ranges that scan, by a constant
    /// ([`key_bound`](Self::key_bound)), the two ranges meet in its one
    /// entry, since a scan takes one range. Whether it added any.
    ///
    /// As in [`key_bound`](Self::key_bound), a range of the key is the same
    /// range of the attribute, since an entry's attribute is the domain, a
    /// `/` and the key, and it excludes whole cells, so it holds under every
    /// pick. A bound that is not a text, or that cannot be an attribute,
    /// gives no range on its side. The comparison stays in the rule and
    /// filters each row, so a bound that gives no range reads more rows,
    /// never other answers.
    fn relative_bounds(
        &self,
        row: &Match,
        relative: &[RelativeBound],
        bounds: &mut Vec<(String, Kind)>,
    ) -> bool {
        let mut added = false;
        for (name, field) in self.predicate.with().iter() {
            let The::Collection { domain, .. } = field.the() else {
                continue;
            };
            let Some(key) = self.terms.get(&The::key_operand(name)) else {
                continue;
            };
            let Some(key_name) = key.name() else {
                continue;
            };
            if row.contains(key) {
                continue;
            }
            let variable = The::attribute_variable(name);
            let existing = bounds.iter().position(|(bound, _)| *bound == variable);
            let start = match existing {
                Some(at) => Some(bounds[at].1.clone()),
                None => field.the().kind(),
            };
            let Some(mut attribute) = start else {
                continue;
            };
            let mut bounded = false;
            for bound in relative.iter().filter(|bound| bound.key == key_name) {
                let Some(Value::String(value)) = row.value_of(&bound.other) else {
                    continue;
                };
                let Ok(entry) = CorpusRelation::try_from(format!("{}/{value}", domain.as_str()))
                else {
                    continue;
                };
                let Some(next) = attribute.clone().with_interval(
                    &Value::Symbol(entry),
                    bound.inclusive,
                    bound.lower,
                ) else {
                    continue;
                };
                attribute = next;
                bounded = true;
            }
            if bounded {
                match existing {
                    Some(at) => bounds[at].1 = attribute,
                    None => bounds.push((variable, attribute)),
                }
                added = true;
            }
        }
        added
    }

    /// Whether, with the variables in `bound` bound, a comparison of two
    /// variables can give this read's scan a key range
    /// ([`relative_bounds`](Self::relative_bounds)): a collection field's key
    /// is free and compared with a variable bound before this read. The
    /// planner costs the read as a scan of a range then. The entity may be
    /// bound: a window names its list, and the collection of one list is
    /// what the range narrows. Not when a field is bound, where the read is
    /// a lookup of that value.
    pub(crate) fn takes_relative_bound(
        &self,
        bound: &Environment,
        relative: &[RelativeBound],
    ) -> bool {
        let is_bound = |name: &str| {
            self.terms
                .get(name)
                .is_some_and(|term| term.is_bound(bound))
        };
        if self.predicate.with().iter().any(|(name, _)| is_bound(name)) {
            return false;
        }
        self.predicate.with().iter().any(|(name, field)| {
            matches!(field.the(), The::Collection { .. })
                && self
                    .terms
                    .get(&The::key_operand(name))
                    .and_then(|key| key.name())
                    .is_some_and(|key| {
                        !bound.contains(key)
                            && relative
                                .iter()
                                .any(|range| range.key == key && bound.contains(&range.other))
                    })
        })
    }

    /// Whether a collection field's key is free and compared with a
    /// variable not yet bound in `bound`: read now, this concept scans the
    /// whole collection, where read once that variable is bound it scans the
    /// range ([`takes_relative_bound`](Self::takes_relative_bound)).
    pub(crate) fn awaits_relative_bound(
        &self,
        bound: &Environment,
        relative: &[RelativeBound],
    ) -> bool {
        let is_bound = |name: &str| {
            self.terms
                .get(name)
                .is_some_and(|term| term.is_bound(bound))
        };
        if self.predicate.with().iter().any(|(name, _)| is_bound(name)) {
            return false;
        }
        relative.iter().any(|range| {
            !bound.contains(&range.other)
                && !bound.contains(&range.key)
                && self.compares_key_with(range)
        })
    }

    /// Whether `range` bounds the key of one of this read's collection
    /// fields.
    pub(crate) fn compares_key_with(&self, range: &RelativeBound) -> bool {
        self.range_keys().any(|key| key == range.key)
    }

    /// The variables that hold the keys of this read's collection fields.
    pub(crate) fn range_keys(&self) -> impl Iterator<Item = &str> {
        let collections = (self.predicate.with().iter())
            .filter(|(_, field)| matches!(field.the(), The::Collection { .. }));
        collections.filter_map(|(name, _)| self.terms.get(&The::key_operand(name))?.name())
    }

    /// Whether a comparison of the surrounding rule with a constant ranges the
    /// key of a collection this read reads the entries of, and those
    /// entries are free: read now, it reads the range.
    pub(crate) fn takes_key_range(&self, bound: &Environment, proved: &Environment) -> bool {
        let unbound = Match::new();
        let is_bound = |name: &str| {
            self.terms
                .get(name)
                .is_some_and(|term| term.is_bound(bound))
        };
        !self.predicate.with().iter().any(|(name, _)| is_bound(name))
            && self
                .predicate
                .with()
                .iter()
                .any(|(name, field)| self.key_bound(name, field, &unbound, proved).is_some())
    }

    /// The bound that a proved range of the key of the collection field
    /// `name` gives the scan of that collection: the attribute variable of
    /// the scan, with the kind that holds the range.
    ///
    /// An entry of a collection is a fact whose attribute is the domain, a
    /// `/`, and the key. So the attributes of one domain order as their keys
    /// do, and a range of the key is the same range of the attribute, each
    /// bound with the domain before it. The scan then reads the entries in
    /// the range alone, where it read each entry of the domain and left the
    /// comparison to drop the rest.
    ///
    /// The range excludes whole cells, since each key is a cell of its own.
    /// So it cannot change what a pick elects within a cell, and it holds
    /// under every pick. A bound whose attribute cannot be an attribute,
    /// such as one past the length an attribute can have, gives no bound on
    /// its side. The comparison still filters each row, as it does for every
    /// bound here.
    fn key_bound(
        &self,
        name: &str,
        field: &ConceptFieldDescriptor,
        first: &Match,
        proved: &Environment,
    ) -> Option<(String, Kind)> {
        let entries = field.the().kind()?;
        let key = self.terms.get(&The::key_operand(name))?;
        if first.contains(key) || !key.name().is_some_and(|name| proved.contains(name)) {
            return None;
        }
        let attribute = field.the().entries_within(entries, &key.kind()?)?;
        Some((The::attribute_variable(name), attribute))
    }

    /// This query over the concept narrowed to the fields it binds:
    /// an optional field the terms leave out, or bind to an anonymous
    /// variable, is dropped from the predicate. A set-widened read of
    /// a field nobody binds yields every row once whatever the field
    /// holds, so it decides nothing; and when the field is derived by
    /// rules whose bodies read this concept, selecting it would put
    /// the concept on a cycle with those rules through a read the
    /// caller never asked for. Required fields stay: an entity
    /// without one is not an instance. An attribute concept is left
    /// as it is. A dropped field's binding goes with it, and so does a
    /// layer slot's that only dropped fields read in, so the query binds
    /// only fields and slots its concept has.
    pub fn narrowed(self) -> Self {
        self.narrowed_by(&BTreeSet::new())
    }

    /// A name this query binds that its concept does not have: not its
    /// entity, a field, a field's key or a layer a field reads. An
    /// author's misspelled field.
    pub(crate) fn stray(&self) -> Option<&str> {
        self.terms
            .keys()
            .map(String::as_str)
            .find(|name| !self.predicate.binds(name))
    }

    /// [`Self::narrowed`], with an optional field bound to a variable in
    /// `once` dropped too: a variable the rule reads nowhere else binds
    /// nothing, and an optional field bound to it reads present or
    /// absent, so it decides no more than a blank there does.
    pub(crate) fn narrowed_by(mut self, once: &BTreeSet<String>) -> Self {
        if self.predicate.attribute_field().is_some() {
            return self;
        }
        let unbound = |name: &str| match self.terms.get(name) {
            None | Some(Term::Variable { name: None, .. }) => true,
            Some(Term::Variable {
                name: Some(variable),
                ..
            }) => once.contains(&**variable),
            Some(_) => false,
        };
        let dropped: Vec<String> = self
            .predicate
            .with()
            .iter()
            .filter(|(name, field)| field.is_optional() && unbound(name))
            .map(|(name, _)| name.to_string())
            .collect();
        if dropped.is_empty() {
            return self;
        }
        let kept: Vec<(String, ConceptFieldDescriptor)> = self
            .predicate
            .with()
            .iter()
            .filter(|(name, _)| !dropped.iter().any(|field| field == name))
            .map(|(name, field)| (name.to_string(), field.clone()))
            .collect();
        match ConceptDescriptor::try_from(kept) {
            Ok(predicate) => {
                for field in &dropped {
                    self.terms.remove(field);
                }
                // A layer slot only dropped fields read in goes with them:
                // what it is bound to says where a field read nothing reads,
                // and the concept left has no such slot to bind.
                let slots: Vec<String> = self
                    .terms
                    .keys()
                    .filter(|name| self.predicate.binds(name) && !predicate.binds(name))
                    .cloned()
                    .collect();
                for slot in &slots {
                    self.terms.remove(slot);
                }
                ConceptQuery {
                    predicate,
                    terms: self.terms,
                }
            }
            Err(_) => self,
        }
    }

    /// The read of a concept of one field that picks, over a relation
    /// rules derive outside any cycle: the relation's candidates are
    /// gathered as a read of it gathers them, and the pick chooses
    /// among them per entity. The selecting rule that folds the field
    /// answers the same, through a rule and a fold more. Declined, the
    /// rows are handed back for the concept's own rules to answer.
    async fn picked<'a, Env>(
        self,
        selection: Input<'a, Pin<Box<dyn Selection + 'a>>>,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Result<Picked<'a>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let identity = self.identity();
        let Some((relation, ranking)) = self.picking() else {
            return Ok(Picked::Declined(selection));
        };
        let rules = Provider::<SelectRules>::execute(env, relation.predicate.clone()).await?;
        if rules.installed().is_empty()
            || rules.recursion().is_some()
            || rules.reducing().next().is_some()
        {
            return Ok(Picked::Declined(selection));
        }
        let rows = Box::pin(relation.relation(
            rules,
            Vec::new(),
            Some(ranking),
            selection,
            env,
            None,
            descent.clone(),
        ));
        Ok(Picked::Answered(Box::pin(
            Nested::within(descent, identity, rows).admitted(),
        )))
    }

    /// When this query reads a concept of one required field that
    /// picks: the read of the field's relation, every claim of it, with
    /// the caller's terms re-keyed onto the relation's operands, and
    /// the ranking the pick chooses by.
    fn picking(&self) -> Option<(ConceptQuery, Ranking)> {
        let mut fields = self.predicate.with().iter();
        let (name, field) = fields.next()?;
        if fields.next().is_some() || field.is_optional() || field.conforms().is_some() {
            return None;
        }
        let ranking = field.ranking()?;
        let mut terms = Parameters::new();
        for (param, term) in self.terms.iter() {
            let param = if param == name {
                ConceptDescriptor::VALUE.to_string()
            } else {
                param.clone()
            };
            terms.insert(param, term.clone());
        }
        Some((
            ConceptQuery {
                predicate: ConceptDescriptor::of_attribute(field),
                terms,
            },
            ranking,
        ))
    }

    /// This query over the canonical spelling of its concept: an
    /// attribute concept under a field name of the caller's choosing
    /// is the attribute concept, and its rules bind the attribute's
    /// own operand name, so the caller's terms are re-keyed onto it.
    pub(crate) fn canonical(self) -> Self {
        let Some((name, field)) = self.predicate.attribute_field() else {
            return self;
        };
        if name == ConceptDescriptor::VALUE {
            return self;
        }
        let rename = |param: &str| {
            if param == name {
                ConceptDescriptor::VALUE.to_string()
            } else if The::is_key_operand(param, name) {
                entry_key().to_string()
            } else {
                param.to_string()
            }
        };
        // Renamed with what each name holds, a pattern included, so a
        // read that holds one takes its rows apart under the new name.
        let terms = if self.terms.has_shapes() {
            self.terms.rekeyed(rename)
        } else {
            // Terms alone are moved under their names one by one, as
            // they were before a parameter could hold a pattern: every
            // concept read comes through here.
            let mut terms = Parameters::new();
            for (param, term) in self.terms.iter() {
                terms.insert(rename(param), term.clone());
            }
            terms
        };
        ConceptQuery {
            predicate: ConceptDescriptor::of_attribute(field),
            terms,
        }
    }

    /// This query with the field names of `target`, the same concept under
    /// others: each field takes the name of a field of the same attribute,
    /// and the terms are re-keyed with them. Each field is read in the layer
    /// it was, whatever layer `target` reads its own in. The query itself
    /// where the names are already `target`'s, or the fields are not the
    /// same.
    pub(crate) fn respelled(self, target: &ConceptDescriptor) -> Result<Self, TypeError> {
        let Some(names) = names_onto(&self.predicate, target).filter(|names| !names.is_empty())
        else {
            return Ok(self);
        };
        let named = |name: &str| names.get(name).map_or(name, String::as_str).to_string();
        let fields: Vec<_> = (self.predicate.with().iter())
            .map(|(name, field)| (named(name), field.clone()))
            .collect();
        Ok(ConceptQuery {
            predicate: ConceptDescriptor::try_from(fields)?,
            terms: self.terms.rekeyed(named),
        })
    }
}

/// Whether nothing is stored under any of `attributes`, in any layer
/// the environment reads: each attribute's range is opened and must
/// yield no row. A range estimate would not do, since it reads the
/// committed tree alone and an overlay may hold the fact. The answer
/// per attribute is kept on the query's memo, since the facts do not
/// change within a query and a concept is evaluated many times in one.
async fn stored_absent<'a, Env>(
    attributes: &[CorpusRelation],
    env: &'a Env,
) -> Result<bool, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    for attribute in attributes {
        let key = attribute.to_string().into_bytes();
        let absent = match env.memo().and_then(|memo| memo.stored_absent(&key)) {
            Some(absent) => absent,
            None => {
                let selector = dialog_corpus::Selector::new().the(attribute.clone());
                let mut rows =
                    Provider::<dialog_corpus::Select<'_>>::execute(env, selector).await?;
                let absent = rows.next().await.is_none();
                if let Some(memo) = env.memo() {
                    memo.remember_stored_absent(key, absent);
                }
                absent
            }
        };
        if !absent {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether the scan of `field`, read through `term`, can take a range that a
/// comparison proved about `term`'s variable: see
/// [`ConceptQuery::bounds`] for why each condition holds.
fn takes_bound(field: &ConceptFieldDescriptor, term: &Term<Any>, proved: &Environment) -> bool {
    !field.is_optional()
        && term.name().is_some_and(|name| proved.contains(name))
        && pushes_interval(term)
        && matches!(field.pick(), None | Some(Selective::Last))
        && !matches!(field.the(), The::Collection { .. })
}

/// The row for `candidate` merged into the caller's `input`, citing the
/// facts the candidate came from; `None` when the caller's bindings
/// disagree with it. `written` is the number written out the read asks for
/// ([`written_out`]): a candidate that met it binds it as it was written.
fn merge_candidate(
    input: &Match,
    terms: &Parameters,
    candidate: Candidate,
    written: Option<&Value>,
    key_operand: &str,
    reads: Option<&Reads>,
) -> Result<Option<Match>, EvaluationError> {
    let mut row = Vec::with_capacity(4);
    row.push((fixpoint::operand_name("this"), candidate.this));
    let value = match written {
        Some(_) if !candidate.met => return Ok(None),
        Some(written) => written.clone(),
        None => candidate.value,
    };
    row.push((fixpoint::operand_name(ConceptDescriptor::VALUE), value));
    if let Some(key) = candidate.key {
        row.push((key_operand.into(), key));
    }
    // The layer the candidate is in, whether it was deduced, and the cause it
    // stands on bind what an attribute read asks of them.
    if let Some(reads) = reads {
        if let (Some(slot), Some(layer)) = (&reads.slot, candidate.layer) {
            row.push((slot.as_str().into(), Value::Entity(layer.entity())));
        }
        if reads.deduced.is_some() {
            row.push((DEDUCED.into(), Value::Boolean(candidate.deduced)));
        }
    }
    if reads.is_some_and(|reads| reads.cause) {
        row.push((CAUSE.into(), Value::Bytes(vec![0; 32])));
    }
    let row = row.into_iter().collect();
    let Some(mut merged) = fixpoint::join(input, terms, &row)? else {
        return Ok(None);
    };
    match &candidate.source {
        Source::Owned(source) => merged.adopt_citations(source, None),
        Source::Shared(rows, index) => merged.adopt_citations(&rows[*index], None),
        Source::Folded => {}
    }
    // The value stands as the claim it was elected as, stored or derived,
    // so a fold over the caller's variable ranks it as that claim, as it
    // ranks a value a scan bound: the newer, where the caller's row has
    // the variable from another claim.
    if let (Some(standing), Some(name)) = (
        candidate.standing,
        terms
            .get(ConceptDescriptor::VALUE)
            .and_then(|term| term.shared_name()),
    ) {
        merged.cite_variable_standing(name, standing);
    }
    Ok(Some(merged))
}

/// Rows of a concept read: polled directly when the read is alone (no
/// descent and no rules), or through [`Nested`] on its descent otherwise.
enum Rows<'a, S> {
    Alone(Pin<Box<S>>),
    Nested(Nested<'a, S>),
}

impl<'a, S> Stream for Rows<'a, S>
where
    S: Selection + 'a,
{
    type Item = Result<Match, EvaluationError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.get_mut() {
            Rows::Alone(rows) => rows.as_mut().poll_next(cx),
            Rows::Nested(nested) => Pin::new(nested).poll_next(cx),
        }
    }
}
/// What became of a read of a concept of one field that picks.
enum Picked<'a> {
    /// The relation's candidates answer it: the rows, nested on the
    /// read's descent.
    Answered(Pin<Box<dyn Selection + 'a>>),
    /// The concept's own rules answer it: the input, as it came.
    Declined(Input<'a, Pin<Box<dyn Selection + 'a>>>),
}

/// How [`ConceptQuery::through`] reads what its plan derives.
struct Reading {
    /// The election among an entity's candidates, where the concept
    /// elects one.
    elect: Option<Election>,
    /// Whether the read is set-widened: a row nothing matched is kept,
    /// widened.
    widen: bool,
    /// The type the field declares, each value read through it
    /// ([`read_as`]) where a rule derives the rows; `None` for a plan of
    /// the stored scan alone, which already reads through it.
    declared: Option<Kind>,
    /// Whether a value `declared` reads is left as it was concluded
    /// ([`ConceptNarrowing::stored`]).
    stored: bool,
    /// The declared fields a caller's narrowed variable must read
    /// exactly ([`ConceptNarrowing::exact_fields`]); `None` when it reads
    /// none.
    exact: Option<Arc<ConceptNarrowing>>,
    /// For the plan of the one rule that concludes the concept, whose body
    /// meets a number as it concludes it: what is asked of its rows instead
    /// ([`ConceptQuery::observed`]).
    concluded: Option<Vec<(String, Term<Any>)>>,
}

/// One value a source offers for an attribute of an entity.
#[derive(Clone)]
struct Candidate {
    /// The entity's merge key, for grouping: for a read that elects within
    /// each kind of fact, with the kind beside it.
    entity: Vec<u8>,
    this: Value,
    value: Value,
    key: Option<Value>,
    standing: Option<Standing>,
    /// Where the rule that deduced it ranks among the rules of its
    /// relation, [`Rank::STORED`] of a stored one.
    installed: Rank,
    /// Whether a rule deduced it, rather than a write storing it.
    deduced: bool,
    /// The layer it is in: of one deduced always, of a stored one where the
    /// read asks for it.
    layer: Option<LayerId>,
    /// Whether it is the number written out that the read asks for, if the
    /// read asks for one ([`written_out`]).
    met: bool,
    source: Source,
}

/// The parameter an attribute read binds whether a fact was deduced to,
/// beside `this` and the value of its attribute concept: no field can
/// be named so.
pub(crate) const DEDUCED: &str = "~deduced";

/// The parameter an attribute read binds the layer of each fact under.
pub(crate) const LAYER: &str = "~layer";

/// The parameter an attribute read binds a fact's cause to: for a
/// deduced fact, the cause of the newest fact it cites.
pub(crate) const CAUSE: &str = "~cause";

/// What the parameters an attribute read binds, and no field can be
/// named, begin with.
const ASKED: char = '~';

/// What an attribute concept read asks of its candidates beyond the
/// entity and the value.
struct Reads {
    /// The parameter the field's layer is bound under, where the concept
    /// leaves it to a variable.
    slot: Option<String>,
    /// The caller's term for whether a fact was deduced.
    deduced: Option<Term<Any>>,
    /// Whether the caller asks for each fact's cause.
    cause: bool,
}

impl Reads {
    /// What `query` asks, or `None` when it asks for neither whether a fact
    /// was deduced nor its cause, and the concept leaves no layer to a
    /// variable.
    fn of(query: &ConceptQuery) -> Option<Box<Self>> {
        // A layer the concept leaves to a variable is each layer's, also where
        // the caller gives that variable no term.
        let slot = layer_slot(&query.predicate).map(str::to_string);
        // Only an attribute read binds a parameter no field can be named
        // (`~`): a concept read has none, and looks up neither.
        let asks = query.terms.keys().any(|name| name.starts_with(ASKED));
        let deduced = asks.then(|| query.terms.get(DEDUCED).cloned()).flatten();
        let cause = asks && query.terms.get(CAUSE).is_some();
        (slot.is_some() || deduced.is_some() || cause).then(|| {
            Box::new(Reads {
                slot,
                deduced,
                cause,
            })
        })
    }

    /// What this read asks of the candidates for `input`: the caller's
    /// constant, or the variable `input` binds.
    fn asked(&self, input: &Match) -> Asked {
        let bound = match &self.deduced {
            None => return Asked::NOTHING,
            Some(Term::Constant(value)) => Some(value),
            Some(Term::Variable {
                name: Some(name), ..
            }) => match input.value_of(name) {
                Some(value) => Some(value),
                None => {
                    return Asked {
                        deduced: None,
                        by_deduced: true,
                    };
                }
            },
            Some(Term::Variable { name: None, .. }) => None,
        };
        Asked {
            deduced: match bound {
                Some(Value::Boolean(deduced)) => Some(*deduced),
                _ => None,
            },
            by_deduced: false,
        }
    }
}

/// What a read asks of the candidates for one input row.
struct Asked {
    /// Written facts only (`false`) or deduced facts only (`true`).
    deduced: Option<bool>,
    /// Whether the read binds whether each candidate was deduced, and
    /// elects within each.
    by_deduced: bool,
}

impl Asked {
    /// What a read asking for no kind of fact asks: every candidate,
    /// elected by its cell alone.
    const NOTHING: Asked = Asked {
        deduced: None,
        by_deduced: false,
    };

    /// Whether `candidate` is one this read asks for.
    fn admits(&self, candidate: &Candidate) -> bool {
        self.deduced
            .is_none_or(|deduced| deduced == candidate.deduced)
    }
}

/// Where a candidate's citations live.
#[derive(Clone)]
enum Source {
    /// A row the stored scan or an attribute-headed rule built in scope.
    Owned(Match),
    /// A row of a source rule's remembered body, by index.
    Shared(Arc<Vec<Match>>, usize),
    /// A fold's row, which cites nothing.
    Folded,
}

/// How an attribute concept read elects: under the field's
/// cardinality, the newest candidate of each entity under one, every
/// distinct value under many. The newest is decided by the order every
/// cardinality-one read and write shares ([`Cardinality::newer`]).
#[derive(Clone, Debug)]
pub struct Election {
    cardinality: Cardinality,
}

/// The candidates of `through`, grouped by caller and entity: each
/// group's entries carry the result and the caller it answers.
type Groups = BTreeMap<(usize, Vec<u8>), Vec<Entry<Carried>>>;

/// A result under election, the caller it answers and, where the caller asks
/// for a number written out, that number and whether the result meets it.
/// Boxed, so that an entry of any other read holds a pointer's room for it.
type Carried = (Match, Arc<Match>, Option<Box<(Value, bool)>>);

/// One candidate under election: its standing and value, the key that
/// makes it a distinct fact when the relation is a keyed collection,
/// and whatever the caller keeps of it.
struct Entry<T> {
    standing: Option<Standing>,
    /// Where the rule that gave it ranks among those the election may
    /// meet, [`Rank::STORED`] where none did.
    installed: Rank,
    /// Whether it stands as several derivations of its value do together,
    /// and not as the carrier alone.
    joined: bool,
    /// What the election compares: under one, the number as it is stored or
    /// concluded, whatever the field's type reads it as, as a scan of stored
    /// claims compares them.
    value: Value,
    identity: Vec<u8>,
    carrier: T,
}

/// One derivation of a value, among the others a read finds.
trait Derivation {
    /// The value, and the number it is held as.
    fn value(&self) -> &Value;
    /// What it stands as.
    fn standing(&self) -> Option<&Standing>;
    /// Stand as `standing`, what every derivation of the value says.
    fn stand(&mut self, standing: Standing);
    /// What tells the fact it derives from every other the read finds.
    fn fact(&self) -> Result<Vec<u8>, EvaluationError>;
    /// Where the rule that gave it ranks, [`Rank::STORED`] of what is
    /// stored.
    fn installed(&self) -> Rank;
    /// Count as given by `installed`.
    fn install(&mut self, installed: Rank);
}

impl<T> Derivation for Entry<T> {
    fn value(&self) -> &Value {
        &self.value
    }

    fn standing(&self) -> Option<&Standing> {
        self.standing.as_ref()
    }

    fn stand(&mut self, standing: Standing) {
        self.standing = Some(standing);
        self.joined = true;
    }

    fn fact(&self) -> Result<Vec<u8>, EvaluationError> {
        Ok(cell(&encode_value(&self.value)?, &self.identity))
    }

    fn installed(&self) -> Rank {
        self.installed
    }

    fn install(&mut self, installed: Rank) {
        self.installed = installed;
    }
}

impl Derivation for Candidate {
    fn value(&self) -> &Value {
        &self.value
    }

    fn standing(&self) -> Option<&Standing> {
        self.standing.as_ref()
    }

    fn stand(&mut self, standing: Standing) {
        self.standing = Some(standing);
    }

    fn fact(&self) -> Result<Vec<u8>, EvaluationError> {
        Ok(cell(&self.entity, &encode_value(&self.value)?))
    }

    fn installed(&self) -> Rank {
        self.installed
    }

    fn install(&mut self, installed: Rank) {
        self.installed = installed;
    }
}

/// `derivations` with those of one fact joined into one: it stands as all of
/// them do together ([`Standing::raise`]), as a row on a cycle of rules does
/// ([`fixpoint::Answer`]), and is otherwise the newest of them. So what a
/// value stands as depends on the facts behind it, and not on which rules, or
/// how many ways, derive it from them.
///
/// Where each stands as the one claim it was drawn from, as every stored one
/// does, the newest says what all of them do, and an election keeps that one.
fn join_derivations<T: Derivation>(derivations: Vec<T>) -> Result<Vec<T>, EvaluationError> {
    let apart = |one: &T| one.standing().is_some_and(Standing::is_drawn_apart);
    if derivations.len() < 2 || !derivations.iter().any(apart) {
        return Ok(derivations);
    }
    let mut at: HashMap<Vec<u8>, usize> = HashMap::with_capacity(derivations.len());
    // Each with what the derivations of its fact stand as, once there are two.
    let mut kept: Vec<(T, Option<Standing>)> = Vec::with_capacity(derivations.len());
    for derivation in derivations {
        match at.entry(derivation.fact()?) {
            hash_map::Entry::Vacant(slot) => {
                slot.insert(kept.len());
                kept.push((derivation, None));
            }
            hash_map::Entry::Occupied(slot) => {
                let (held, together) = &mut kept[*slot.get()];
                let mut standing = together.take().or_else(|| held.standing().cloned());
                fixpoint::raise(&mut standing, derivation.standing());
                *together = standing;
                // A fact several derivations give counts as given by the
                // source of the newest, and of those that stand equal by
                // the one that ranks first: what an election between them
                // would keep.
                let source = match newer_ranked(
                    (derivation.standing(), derivation.installed()),
                    (held.standing(), held.installed()),
                ) {
                    true => derivation.installed(),
                    false => held.installed(),
                };
                let (one, other) = (
                    (derivation.value(), derivation.standing()),
                    (held.value(), held.standing()),
                );
                if Cardinality::newer(one, other) || (one.0 == other.0 && one.1 > other.1) {
                    *held = derivation;
                }
                held.install(source);
            }
        }
    }
    let kept = kept.into_iter().map(|(mut held, together)| {
        if let Some(standing) = together {
            held.stand(standing);
        }
        held
    });
    Ok(kept.collect())
}

impl Election {
    /// The election a concept field declares.
    pub(crate) fn of(field: &ConceptFieldDescriptor) -> Self {
        Election::plain(field.cardinality())
    }

    /// An election under `cardinality`.
    fn plain(cardinality: Cardinality) -> Self {
        Election { cardinality }
    }

    /// Whether the election keeps one candidate of each entity.
    fn elects(&self) -> bool {
        self.cardinality == Cardinality::One
    }

    /// Resolve one entity's candidates. Under many every distinct value
    /// is kept, a keyed collection every distinct (value, key) pair;
    /// under one the newest. A value derived in several ways is kept once,
    /// standing as they do together ([`join_derivations`]).
    fn resolve<T>(&self, entries: Vec<Entry<T>>) -> Result<Vec<Entry<T>>, EvaluationError> {
        let entries = join_derivations(entries)?;
        if !self.elects() {
            let mut seen: HashMap<Vec<u8>, usize> = HashMap::new();
            let mut chosen: Vec<Entry<T>> = Vec::new();
            for entry in entries {
                let distinct = [encode_value(&entry.value)?, entry.identity.clone()].concat();
                match seen.entry(distinct) {
                    hash_map::Entry::Vacant(first) => {
                        first.insert(chosen.len());
                        chosen.push(entry);
                    }
                    hash_map::Entry::Occupied(held) => {
                        let held = &mut chosen[*held.get()];
                        if entry.standing > held.standing {
                            *held = entry;
                        }
                    }
                }
            }
            return Ok(chosen);
        }
        let mut best: Option<Entry<T>> = None;
        for entry in entries {
            best = Some(match best {
                // Two that stand equal: where they come from decides before
                // the hash of the value does, also between two sources of one
                // value, so that the one kept is the same in whatever order
                // the candidates are met.
                Some(incumbent)
                    if entry.standing.cmp(&incumbent.standing) == Ordering::Equal
                        && entry.installed != incumbent.installed =>
                {
                    match entry.installed.cmp(&incumbent.installed) {
                        Ordering::Greater => entry,
                        _ => incumbent,
                    }
                }
                Some(incumbent)
                    if !Cardinality::newer(
                        (&entry.value, entry.standing.as_ref()),
                        (&incumbent.value, incumbent.standing.as_ref()),
                    ) && !(entry.value == incumbent.value
                        && entry.standing > incumbent.standing) =>
                {
                    incumbent
                }
                _ => entry,
            });
        }
        Ok(best.into_iter().collect())
    }
}

/// Whether `result` agrees with what the caller bound or fixed for
/// `operands`: a constant term must equal the result's value, a
/// variable the caller bound must too, and an unbound one agrees with
/// anything.
fn agrees(
    result: &Match,
    caller: &Match,
    terms: &Parameters,
    operands: &[&str],
) -> Result<bool, EvaluationError> {
    for name in operands {
        let Some(term) = terms.get(name) else {
            continue;
        };
        let Some(Binding::Present(actual)) = result.get(name) else {
            continue;
        };
        let asked = match term {
            Term::Constant(value) => Some(matching::Asked::Written(value)),
            Term::Variable {
                name: Some(variable),
                ..
            } => match caller.get(variable) {
                Some(Binding::Present(value)) if caller.written(variable) => {
                    Some(matching::Asked::Written(value))
                }
                Some(Binding::Present(value)) => Some(matching::Asked::Bound(value, None)),
                _ => None,
            },
            _ => None,
        };
        if asked.is_some_and(|asked| !asked.met_by(actual)) {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Election {
    /// The candidates `rows` a recursive component holds of an attribute
    /// concept, ranked by which rewrote which, and elected
    /// ([`elect_rows`](Self::elect_rows)).
    fn elect_component(
        &self,
        mut rows: Vec<fixpoint::Answer>,
        field: &str,
    ) -> Result<Vec<fixpoint::Answer>, EvaluationError> {
        fixpoint::rank_successions(&mut rows, field);
        self.elect_rows(rows, field)
    }

    /// The rows a recursive component yields, elected per cell (the
    /// entity, and a keyed collection's key) under this cardinality at the
    /// component's exit. The rows are keyed by the
    /// query's field name, `field`, as the fixpoint projects them.
    fn elect_rows(
        &self,
        rows: Vec<fixpoint::Answer>,
        field: &str,
    ) -> Result<Vec<fixpoint::Answer>, EvaluationError> {
        let key_operand = The::key_operand(field);
        let mut order: Vec<Vec<u8>> = Vec::new();
        let mut groups: HashMap<Vec<u8>, Vec<Entry<fixpoint::Answer>>> = HashMap::new();
        // The rows' own sources ranked among themselves, each held once:
        // nothing is allocated where every row is stored.
        let ranks = Ranks::of(rows.iter().filter_map(|answer| answer.installed.clone()));
        for answer in rows {
            let row = &answer.row;
            let (Some(this), Some(value)) = (row.get("this"), row.get(field)) else {
                continue;
            };
            // The number stored or concluded, where the row reads as another.
            let held = answer.held.as_ref().and_then(|held| held.get(field));
            let value = held.unwrap_or(value).clone();
            let identity = match row.get(&key_operand) {
                Some(key) => encode_value(key)?,
                None => Vec::new(),
            };
            // Per cell: the entity, and a keyed collection's key.
            let key = cell(&entity_key(this)?, &identity);
            if !groups.contains_key(&key) {
                order.push(key.clone());
            }
            let entry = Entry {
                standing: answer.standing.clone(),
                installed: ranks.rank(answer.installed.as_ref()),
                joined: false,
                value,
                identity,
                carrier: answer,
            };
            groups.entry(key).or_default().push(entry);
        }
        let mut elected = Vec::new();
        for key in order {
            let entries = groups.remove(&key).unwrap_or_default();
            // A row of a cycle stands as every derivation of it already.
            let kept = self.resolve(entries)?.into_iter();
            elected.extend(kept.map(|entry| entry.carrier));
        }
        Ok(elected)
    }
}

/// The candidate each entity's pick chooses among all of its
/// candidates, in the order the entities were first seen. Where they hold
/// their numbers as stored, `declared` is the type that reads them to be
/// ranked.
///
/// A pick (`last`, `max`, `min`) goes by the standing and then the hash of
/// the value, whatever gave each: where two stand equal it does not ask
/// their sources, as [`Election::resolve`] does for a relation of one value
/// (#2426).
fn pick(candidates: Vec<Candidate>, ranking: &Ranking, declared: Option<&Kind>) -> Vec<Candidate> {
    // Where each entity's candidate lies among `candidates`, in the order
    // the entities were first seen. An entity is hashed once a candidate,
    // read where the candidate holds it, and the table has room for every
    // one from the start: growing it would hash each of them again.
    let mut picked: Vec<usize> = Vec::new();
    let mut at: HashMap<&[u8], usize> = HashMap::with_capacity(candidates.len());
    for (index, candidate) in candidates.iter().enumerate() {
        match at.entry(&candidate.entity) {
            hash_map::Entry::Occupied(slot) => {
                let held = &mut picked[*slot.get()];
                let incumbent = &candidates[*held];
                if ranking.aggregate.prefers_as(
                    &ranking.listed,
                    declared,
                    (&candidate.value, candidate.standing.as_ref()),
                    (&incumbent.value, incumbent.standing.as_ref()),
                ) || (candidate.value == incumbent.value
                    && candidate.standing > incumbent.standing)
                {
                    *held = index;
                }
            }
            hash_map::Entry::Vacant(slot) => {
                slot.insert(picked.len());
                picked.push(index);
            }
        }
    }
    drop(at);
    let mut candidates: Vec<Option<Candidate>> = candidates.into_iter().map(Some).collect();
    let mut chosen = Vec::with_capacity(picked.len());
    chosen.extend(
        picked
            .into_iter()
            .filter_map(|index| candidates[index].take()),
    );
    chosen
}

/// The row of each entity `ranking` prefers, as [`pick`] picks among the
/// candidates of a relation on no cycle: each by the number it holds, which
/// `declared` reads to rank it.
fn pick_rows(
    rows: Vec<fixpoint::Answer>,
    ranking: &Ranking,
    declared: Option<&Kind>,
) -> Vec<fixpoint::Answer> {
    fn held(answer: &fixpoint::Answer) -> Option<&Value> {
        let row = answer.held.as_deref().unwrap_or(&answer.row);
        row.get(ConceptDescriptor::VALUE)
    }
    let mut picked: Vec<fixpoint::Answer> = Vec::new();
    let mut at: HashMap<Vec<u8>, usize> = HashMap::new();
    for answer in rows {
        let (Some(this), Some(value)) = (answer.row.get("this"), held(&answer)) else {
            continue;
        };
        match at.entry(this.identity_key()) {
            hash_map::Entry::Occupied(slot) => {
                let incumbent = &picked[*slot.get()];
                if held(incumbent).is_none_or(|best| {
                    ranking.aggregate.prefers_as(
                        &ranking.listed,
                        declared,
                        (value, answer.standing.as_ref()),
                        (best, incumbent.standing.as_ref()),
                    )
                }) {
                    picked[*slot.get()] = answer;
                }
            }
            hash_map::Entry::Vacant(slot) => {
                slot.insert(picked.len());
                picked.push(answer);
            }
        }
    }
    picked
}

/// The candidates that survive the attribute's election under the
/// field's cardinality: one per entity under one, every distinct value
/// per entity under many.
///
/// Under one the candidates hold their numbers as stored, and are elected
/// by them, on a cycle of rules and off it alike. Under many nothing is
/// elected: each number a candidate holds is a distinct one.
fn elect(
    candidates: Vec<Candidate>,
    election: &Election,
) -> Result<Vec<Candidate>, EvaluationError> {
    if candidates.len() <= 1 {
        return Ok(candidates);
    }
    let mut order: Vec<Vec<u8>> = Vec::new();
    let mut groups: HashMap<Vec<u8>, Vec<Entry<Candidate>>> = HashMap::new();
    for candidate in candidates {
        let identity = match &candidate.key {
            Some(key) => encode_value(key)?,
            None => Vec::new(),
        };
        // A keyed collection's cell is its entity and its key: each key
        // is a relation of its own, elected on its own, as a stored read
        // of the cell elects it.
        let key = cell(&candidate.entity, &identity);
        if !groups.contains_key(&key) {
            order.push(key.clone());
        }
        groups.entry(key).or_default().push(Entry {
            standing: candidate.standing.clone(),
            installed: candidate.installed,
            joined: false,
            value: candidate.value.clone(),
            identity,
            carrier: candidate,
        });
    }
    let mut survivors = Vec::new();
    for key in order {
        let entries = groups.remove(&key).unwrap_or_default();
        survivors.extend(
            election
                .resolve(entries)?
                .into_iter()
                .map(|entry| Candidate {
                    standing: entry.standing,
                    installed: entry.installed,
                    ..entry.carrier
                }),
        );
    }
    Ok(survivors)
}

/// The callers a read keeps until its plan has run.
#[derive(Default)]
struct Callers {
    /// Each, where one that nothing matched is answered too.
    every: Vec<Arc<Match>>,
    /// Those that ask an election by nothing but the value, and share what the
    /// plan gives the first of them.
    sharing: Vec<Arc<Match>>,
}

impl Callers {
    /// Whether `caller` is the second that shares, whose rows are the first's
    /// again.
    fn is_second(&self, caller: usize) -> bool {
        (self.sharing.get(1)).is_some_and(|second| Arc::as_ptr(second) as usize == caller)
    }
}

/// What a caller of a read over `terms` can find a finished row by: every
/// operand but `slot`, which binds the layer a row is in and is no part of it.
fn operands<'t>(
    terms: &'t Parameters,
    slot: Option<&str>,
) -> impl Iterator<Item = (&'t str, &'t Term<Any>)> {
    let operands = terms.iter().map(|(operand, term)| (operand.as_str(), term));
    operands.filter(move |(operand, _)| slot != Some(*operand))
}

/// Whether `env` takes a hint of what to fetch: not where all is at hand.
async fn fetches<Env: Provider<Lookahead>>(env: &Env) -> bool {
    let outlook = Provider::<Lookahead>::execute(env, Holding::default());
    outlook.await.likelihood.is_some()
}

/// Whether `input` asks a read over `terms` by its value alone, or by nothing:
/// every other variable of it is unbound, and the value is no number written
/// out, which is met before an election ([`written_out`]). Every such input
/// asks the same question of an election, and its value of what is elected.
fn asks_by_value(terms: &Parameters, input: &Match) -> bool {
    terms.iter().all(|(param, term)| {
        let Some(name) = term.name() else {
            return true;
        };
        match param == ConceptDescriptor::VALUE {
            true => !input.written(name),
            false => !input.contains(term),
        }
    })
}

/// The rows of `rows`, those every such input shares, that `input` can meet.
fn finding<'e, T: Holds>(
    rows: &'e mut Elected<T>,
    terms: &Parameters,
    input: &Match,
) -> impl Iterator<Item = &'e T> {
    let value = ConceptDescriptor::VALUE;
    rows.asked(value, terms.get(value), input)
}

impl Holds for Candidate {
    fn held(&self, operand: &str) -> Option<&Value> {
        (operand == ConceptDescriptor::VALUE).then_some(&self.value)
    }
}

/// What an election groups candidates by: the entity, and for a keyed
/// collection the key too, so each cell is elected on its own. The
/// entity's encoding and the key's are kept apart by their lengths.
fn cell(entity: &[u8], key: &[u8]) -> Vec<u8> {
    if key.is_empty() {
        return entity.to_vec();
    }
    let mut cell = Vec::with_capacity(8 + entity.len() + key.len());
    cell.extend_from_slice(&(entity.len() as u64).to_be_bytes());
    cell.extend_from_slice(entity);
    cell.extend_from_slice(key);
    cell
}

/// `input` extended with the query's value bound `Absent`: the row a
/// set-widened read yields where nothing matched. `None` where `input`
/// holds a value there: one no fact matches is a mismatch, not absence.
fn widened(input: &Match, terms: &Parameters) -> Result<Option<Match>, EvaluationError> {
    let mut widened = input.clone();
    if let Some(term) = terms.get(ConceptDescriptor::VALUE) {
        if widened.is_present(term) {
            return Ok(None);
        }
        widened.bind_absent(term)?;
    }
    Ok(Some(widened))
}

/// The text key of the entry `answer` is a row of.
fn entry_named(answer: &fixpoint::Answer) -> Option<&str> {
    match answer.row.get(entry_key()) {
        Some(Value::String(key)) => Some(key),
        _ => None,
    }
}

/// The bytes an election tells values apart by: one key per value, the
/// natural 3 and the float 3.0 included (see [`Value::identity_key`]).
fn encode_value(value: &Value) -> Result<Vec<u8>, EvaluationError> {
    Ok(value.identity_key())
}

/// `rows` apart by the layer each is in, where a read binds it under `slot`,
/// as one that does elects within each.
fn by_layer(rows: Vec<fixpoint::Answer>, slot: Option<&str>) -> Vec<Vec<fixpoint::Answer>> {
    if slot.is_none() {
        return vec![rows];
    }
    let mut layers: BTreeMap<u32, Vec<fixpoint::Answer>> = BTreeMap::new();
    for row in rows {
        layers.entry(row.layer().get()).or_default().push(row);
    }
    layers.into_values().collect()
}

/// The bytes an election groups an entity under: the entity's own,
/// without encoding, when the value is one.
fn entity_key(value: &Value) -> Result<Vec<u8>, EvaluationError> {
    match value {
        Value::Entity(entity) => Ok(entity.to_string().into_bytes()),
        other => encode_value(other),
    }
}

/// What each reducing rule of `rules` folds to, in the order of the rules
/// ([`reduce_rows`]). No fold waits for another, so near the outermost read
/// the rules are read side by side: a replica that lacks what they read
/// fetches it together. `held` says whether the concept's own rule is read by
/// the numbers stored.
async fn reduce_each<'a, Env>(
    rules: &ConceptRules,
    terms: &Parameters,
    env: &'a Env,
    descent: &Descent<'a>,
    held: bool,
) -> Result<Vec<Arc<fixpoint::Folded>>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let own = |rule| held && ptr::eq(rule, rules.implicit());
    // Each would derive again what several of them read, so side by side only
    // near the outermost read ([`Descent::may_repeat`]).
    if rules.reducing().nth(1).is_none() || !descent.may_repeat() {
        let mut reduced = Vec::new();
        for rule in rules.reducing() {
            reduced.push(reduce_rows(rules, rule, terms, env, descent, own(rule)).await?);
        }
        return Ok(reduced);
    }
    let below = descent.clone().repeating();
    let folds = rules.reducing();
    try_join_all(folds.map(|rule| reduce_rows(rules, rule, terms, env, &below, own(rule)))).await
}

/// Evaluate one reducing rule to its folded conclusion rows: the
/// body plans and evaluates at *empty* scope (the fold must see the
/// full relation, never a caller-restricted slice), the [`Reduce`]
/// fold groups by the non-reduced head fields and computes each
/// entry, and every folded match projects to a conclusion row for
/// the caller join. The body's plan is kept with the plans of `rules`,
/// the rule set `rule` is of. Computed once per query for the rule and the
/// groups asked for, and remembered on the query's memo where it keeps
/// one: what a fold reads does not depend on what its caller binds, and
/// a premise evaluated row by row asks for the same fold once a row.
/// Incremental maintenance is milestone A5.
///
/// [`Reduce`]: crate::reduce::Reduce
async fn reduce_rows<'a, Env>(
    rules: &ConceptRules,
    rule: &DeductiveRule,
    terms: &Parameters,
    env: &'a Env,
    descent: &Descent<'a>,
    own: bool,
) -> Result<Arc<fixpoint::Folded>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let reducer = rule
        .reducer()
        .expect("only rules with a reduce clause reach reduce_rows");
    // The concept's own rule is read as its facts are stored, where a type
    // reads several numbers as one, and through its types once folded.
    let held = own && fixpoint::reads_several(rule.conclusion());
    // What the fold is remembered under: the rule, as its plans are
    // keyed, and each group the query names. A rule with no identity is
    // folded each time.
    let part = |key: &mut Vec<u8>, bytes: &[u8]| {
        key.extend((bytes.len() as u64).to_be_bytes());
        key.extend(bytes);
    };
    let mut key = rule.plan_key().map(|(identity, spelling)| {
        let mut key = Vec::new();
        part(&mut key, identity.to_string().as_bytes());
        part(&mut key, &spelling);
        part(&mut key, &[u8::from(held)]);
        key
    });
    // The groups the query names: a constant for the entity or for a
    // head field the rule does not reduce is part of every wanted
    // group's key, so the body is evaluated with it bound and only
    // those groups are read. A constant for a reduced field restricts
    // nothing here: it is compared with the fold's result, by the join.
    let mut seed = Match::new();
    let mut named = Vec::new();
    for group in &reducer.groups {
        if let Some(Term::Constant(value)) = terms.get(group) {
            if matches!(value, Value::Entity(_)) {
                named.push((group.as_str(), value));
            }
            if held && by_places(value) {
                seed.bind_written([(group.as_str().into(), value.clone())]);
            } else {
                seed.bind(&Term::var(group.as_str()), value.clone())?;
            }
            if let Some(key) = &mut key {
                part(key, group.as_bytes());
                part(key, &value.identity_key());
            }
        }
    }
    if let Some(rows) = key
        .as_ref()
        .and_then(|key| env.memo().and_then(|memo| memo.folded(key)))
    {
        return Ok(rows);
    }
    #[cfg(test)]
    evaluations::note_fold();
    let mut plan = rules.plan_fold(rule, &seed.environment());
    if let Some(asking) = plan.gathering_for(&named) {
        plan = asking;
    }
    if held {
        plan = plan.reading_stored();
    }
    let body = plan.evaluate_within(seed.seed(), env, descent.clone());
    let mut met = LimitsMet::new();
    let folded = match held {
        true => {
            let declared = fixpoint::declared(rule.conclusion());
            reducer.fold_held(body, declared, &mut met).await?
        }
        false => reducer.fold(body, &mut met).await?,
    };
    for limit in met {
        env.leave_out_of(&rules.maker(rule), limit);
    }
    let mut operands = fixpoint::operand_names(rule.conclusion());
    if rule.conclusion().attribute_field().is_none() {
        // A read that binds the layer of a field finds it in the row: the
        // fold keeps apart what is in two layers, and its caller asks which.
        for (_, field) in rule.conclusion().with().iter() {
            if let Some(layer) = field.descriptor().layer().and_then(Term::name)
                && !operands.iter().any(|operand| **operand == *layer)
            {
                operands.push(layer.into());
            }
        }
    }
    let head = HeadLayer::of(rule);
    // Since when the rule is in force, for a row of it that stands equal
    // with another's.
    let this = rule.this();
    let at = rules
        .installed()
        .iter()
        .position(|held| held.this() == this);
    let installed = at.and_then(|at| rules.sources().get(at).cloned());
    let answers = folded
        .iter()
        .filter_map(|matched| {
            let row = fixpoint::project_complete(rule.conclusion(), &operands, matched)?;
            let mut answer = fixpoint::Answer::new(row, matched.standing());
            answer.installed = installed.clone();
            match own {
                true => Some(answer),
                false => Some(answer.in_layer(head.at(matched)?)),
            }
        })
        .collect();
    let answers = match held {
        true => {
            let mut answers = fixpoint::read_out(answers, rule.conclusion());
            fixpoint::mark_repeats(&mut answers);
            answers
        }
        false => answers,
    };
    let rows = Arc::new(fixpoint::Folded::new(answers));
    if let (Some(key), Some(memo)) = (key, env.memo()) {
        memo.remember_folded(key, rows.clone());
    }
    Ok(rows)
}

/// The folded rows of the reducing rules before, and `rows`, those of
/// one more: the one rule's rows as they are remembered where no rule
/// came before, which is nearly always.
fn also_reduced(
    before: Arc<fixpoint::Folded>,
    rows: Arc<fixpoint::Folded>,
) -> Arc<fixpoint::Folded> {
    if before.is_empty() {
        return rows;
    }
    Arc::new(fixpoint::Folded::new(
        before.iter().chain(rows.iter()).cloned().collect(),
    ))
}

impl Display for ConceptQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {{", self.predicate.this())?;
        for (name, term) in self.terms.iter() {
            write!(f, "{}: {},", name, term)?;
        }

        write!(f, "}}")
    }
}

/// The operand a read of a keyed collection's attribute concept binds
/// the entry's key to.
fn entry_key() -> &'static str {
    static KEY: LazyLock<String> = LazyLock::new(|| The::key_operand(ConceptDescriptor::VALUE));
    KEY.as_str()
}

#[cfg(test)]
mod tie_tests;

#[cfg(test)]
mod tests {
    use crate::premise::reading;
    use crate::query::Application as _;
    mod picking {
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

        use super::super::{Candidate, Source, pick};
        use crate::selective::{Ranking, Selective};
        use crate::{Match, Value};

        fn candidate((entity, value): (&str, u128)) -> Candidate {
            Candidate {
                layer: None,
                entity: entity.as_bytes().to_vec(),
                this: Value::String(entity.into()),
                value: Value::UnsignedInt(value),
                key: None,
                standing: None,
                installed: super::super::Rank::STORED,
                deduced: false,
                met: false,
                source: Source::Owned(Match::new()),
            }
        }

        /// One candidate for each entity, in the order the entities were
        /// first seen, whichever of its candidates is picked and wherever
        /// the others stand among them.
        #[dialog_common::test]
        fn it_picks_one_of_each_entity_in_the_order_first_seen() {
            let candidates = [("a", 1), ("b", 5), ("a", 3), ("c", 2), ("b", 4), ("a", 2)];
            for (aggregate, expected) in [
                (Selective::Max, [("a", 3), ("b", 5), ("c", 2)]),
                (Selective::Min, [("a", 1), ("b", 4), ("c", 2)]),
            ] {
                let picked = pick(
                    candidates.map(candidate).to_vec(),
                    &Ranking::new(aggregate, Vec::new()),
                    None,
                );
                let picked: Vec<_> = picked
                    .into_iter()
                    .map(|candidate| (candidate.entity, candidate.value))
                    .collect();
                let expected = expected
                    .map(|(entity, value)| (entity.as_bytes().to_vec(), Value::UnsignedInt(value)));
                assert_eq!(picked, expected, "{aggregate:?}");
            }
        }
    }
    mod entry_form {
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

        use crate::attribute::{AttributeDescriptor, Keyed, The};
        use crate::concept::descriptor::ConceptFieldDescriptor;
        use crate::{Cardinality, ConceptDescriptor, ConceptQuery, Term, Type};
        use dialog_corpus::Symbol;
        use std::str::FromStr;

        fn ordered() -> ConceptDescriptor {
            ConceptDescriptor::try_from(vec![(
                "member".to_owned(),
                ConceptFieldDescriptor::required(AttributeDescriptor::over(
                    The::collection(
                        Symbol::from_str("todo.list").expect("a valid domain"),
                        Keyed::Sequence,
                    ),
                    "members",
                    Cardinality::Many,
                    Some(Type::String),
                )),
            )])
            .expect("a collection field builds a concept")
        }

        /// `member: {the: ?key, is: ?member}` on the wire is the two
        /// operands `member/key` and `member` in the query, and
        /// writes back as the entry.
        #[dialog_common::test]
        fn it_reads_and_writes_a_collection_entry() {
            let wire = serde_json::json!({
                "assert": ordered(),
                "where": {
                    "this": {"?": {"name": "list"}},
                    "member": {"the": {"?": {"name": "key"}}, "is": {"?": {"name": "member"}}}
                }
            });
            let query: ConceptQuery = serde_json::from_value(wire.clone()).expect("parses");
            assert_eq!(query.terms.get("member/key"), Some(&Term::var("key")));
            assert_eq!(query.terms.get("member"), Some(&Term::var("member")));
            assert_eq!(query.terms.get("this"), Some(&Term::var("list")));

            let written = serde_json::to_value(&query).expect("serializes");
            assert_eq!(
                written["where"], wire["where"],
                "the entry form round-trips"
            );
        }

        /// A literal key is a constant `the`; a bare term under a
        /// collection field binds every entry with the key blank, and
        /// the operand form is accepted on the way in.
        #[dialog_common::test]
        fn it_accepts_literal_bare_and_operand_forms() {
            let literal: ConceptQuery = serde_json::from_value(serde_json::json!({
                "assert": ordered(),
                "where": {"member": {"the": "N5", "is": {"?": {"name": "m"}}}}
            }))
            .expect("parses");
            assert_eq!(
                literal.terms.get("member/key"),
                Some(&Term::constant("N5".to_string()))
            );

            let bare: ConceptQuery = serde_json::from_value(serde_json::json!({
                "assert": ordered(),
                "where": {"member": {"?": {"name": "m"}}}
            }))
            .expect("parses");
            assert_eq!(bare.terms.get("member"), Some(&Term::var("m")));
            assert!(bare.terms.get("member/key").is_none());
            let written = serde_json::to_value(&bare).expect("serializes");
            assert_eq!(
                written["where"]["member"],
                serde_json::json!({"is": {"?": {"name": "m"}}}),
                "a bare value writes as an entry with no key"
            );

            let operands: ConceptQuery = serde_json::from_value(serde_json::json!({
                "assert": ordered(),
                "where": {
                    "member": {"?": {"name": "m"}},
                    "member/key": {"?": {"name": "k"}}
                }
            }))
            .expect("parses");
            assert_eq!(operands.terms.get("member/key"), Some(&Term::var("k")));
        }

        /// An entry whose key and value are both blank writes as `{}`,
        /// neither half said, and reads back as that entry, not as a
        /// constant.
        #[dialog_common::test]
        fn it_reads_back_an_entry_whose_key_and_value_are_blank() {
            let query: ConceptQuery = serde_json::from_value(serde_json::json!({
                "assert": ordered(),
                "where": {
                    "this": {"?": {"name": "list"}},
                    "member": {"?": {}},
                    "member/key": {"?": {}}
                }
            }))
            .expect("parses");
            let written = serde_json::to_value(&query).expect("serializes");
            assert_eq!(written["where"]["member"], serde_json::json!({}));
            assert_eq!(
                serde_json::from_value::<ConceptQuery>(written).map_err(|e| e.to_string()),
                Ok(query.clone())
            );

            let bytes = serde_ipld_dagcbor::to_vec(&query).expect("encodes");
            assert_eq!(
                serde_ipld_dagcbor::from_slice::<ConceptQuery>(&bytes).map_err(|e| e.to_string()),
                Ok(query)
            );
        }
    }

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::Binding;
    use crate::attribute::query::AttributeQuery;
    use crate::concept::descriptor::ConceptDescriptor;
    use crate::error::{AnalyzerError, TypeError};
    use crate::the;
    use crate::types::Any;
    use std::collections::{BTreeSet, HashSet};

    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::{
        AttributeDescriptor, Cardinality, DeductiveRule, Negation, Parameters, Premise,
        Proposition, Query, Term, Type, Value,
    };
    use dialog_corpus::Entity;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use futures_util::TryStreamExt;

    /// A premise reads the fields it binds and the required ones: an
    /// optional field left out, or bound to a blank, is dropped from
    /// the concept it reads; one bound to a variable stays, and so
    /// does every required field, named or not.
    #[dialog_common::test]
    fn it_narrows_a_premise_to_the_fields_it_binds() {
        let descriptor: ConceptDescriptor = serde_json::from_value(serde_json::json!({
            "with": {
                "name": { "the": "narrow/name", "as": "text:" },
                "nick": { "the": "narrow/nick", "as": "text:", "optional": true },
                "mood": { "the": "narrow/mood", "as": "text:", "optional": true }
            }
        }))
        .unwrap();
        let fields = |query: &ConceptQuery| -> Vec<String> {
            query.predicate.with().keys().map(String::from).collect()
        };

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        let bare = ConceptQuery {
            predicate: descriptor.clone(),
            terms,
        }
        .narrowed();
        assert_eq!(
            fields(&bare),
            vec!["name"],
            "unnamed optionals go, required stays"
        );

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("nick".into(), Term::var("nick"));
        terms.insert("mood".into(), Term::<Any>::blank());
        let bound = ConceptQuery {
            predicate: descriptor.clone(),
            terms,
        }
        .narrowed();
        assert_eq!(
            fields(&bound),
            vec!["name", "nick"],
            "a variable keeps its field, a blank does not"
        );

        let mut terms = Parameters::new();
        terms.insert("nick".into(), Term::var("nick"));
        terms.insert("mood".into(), Term::var("mood"));
        let full = ConceptQuery {
            predicate: descriptor.clone(),
            terms,
        }
        .narrowed();
        assert_eq!(
            full.predicate, descriptor,
            "nothing to drop leaves it as it is"
        );
    }

    // Note: Async tests are commented out due to Rust recursion limit issues in test compilation
    // with deeply nested async streams. The functionality is tested indirectly through integration
    // tests and the planning tests above verify the core logic.

    /// The exact path elects like any other: one rule derives the
    /// concept's only attribute and nothing is stored under it, so the
    /// rule re-headed onto the concept is its whole answer, and where
    /// its body offers two values for one entity a cardinality-one
    /// read sees one row.
    #[dialog_common::test]
    async fn it_elects_on_the_exact_path() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let thing = Entity::new()?;
        branch
            .transaction()
            .assert(the!("stuff/name").of(thing.clone()).is("a".to_string()))
            .assert(the!("stuff/name").of(thing.clone()).is("b".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let stuff = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("stuff/name"),
                "",
                Cardinality::Many,
                Some(Type::String),
            ),
        )])?;
        let member = ConceptDescriptor::try_from(vec![(
            "title",
            AttributeDescriptor::new(
                the!("member/title"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        terms.insert("name".to_string(), Term::<Any>::var("title"));
        let rule = DeductiveRule::new(
            member.clone(),
            vec![Premise::Assert(Proposition::Concept(ConceptQuery {
                terms,
                predicate: stuff,
            }))],
        )?;
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let source = TestEnv::new(&branch, &operator, registry);

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("who"));
        terms.insert("title".to_string(), Term::<Any>::var("title"));
        let rows: Vec<Match> = ConceptQuery {
            terms,
            predicate: member,
        }
        .evaluate(Match::new().seed(), &source)
        .try_collect()
        .await?;
        assert_eq!(rows.len(), 1, "one title survives the election");
        assert_eq!(
            rows[0].lookup(&Term::<Any>::var("title"))?.content()?,
            Value::String("b".to_string()),
            "the greatest value wins"
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_executes_concept_query() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/age").of(alice.clone()).is(25u32))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/age").of(bob.clone()).is(30u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        // Create a person concept
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        terms.insert("age".to_string(), Term::var("age"));

        let application = ConceptQuery {
            terms,
            predicate: concept,
        };

        // Execute the query
        let selection =
            TryStreamExt::try_collect::<Vec<_>>(application.evaluate(Match::new().seed(), &source))
                .await?;

        // Should find both Alice and Bob with their name and age
        assert_eq!(selection.len(), 2, "Should find 2 people");

        let name_param = Term::var("name");
        let age_param = Term::var("age");

        let mut found_alice = false;
        let mut found_bob = false;

        for match_result in selection.iter() {
            let name = match_result.lookup(&name_param)?.content()?;
            let age = match_result.lookup(&age_param)?.content()?;

            match name {
                Value::String(n) if n == "Alice" => {
                    assert_eq!(age, Value::UnsignedInt(25), "Alice should be 25");
                    found_alice = true;
                }
                Value::String(n) if n == "Bob" => {
                    assert_eq!(age, Value::UnsignedInt(30), "Bob should be 30");
                    found_bob = true;
                }
                _ => panic!("Unexpected person: {:?}", name),
            }
        }

        assert!(found_alice, "Should find Alice");
        assert!(found_bob, "Should find Bob");

        Ok(())
    }

    /// End-to-end: a concept with a `maybe` attribute returns
    /// rows for entities that lack the optional fact, with the
    /// optional slot bound to `Binding::Absent`. Entities that
    /// have the fact get `Binding::Present(value)` for the slot.
    /// This is the v2 set-widening behavior at the concept
    /// projection layer, realized by the `OptionalAttributeQuery` left-join the
    /// concept lowering emits for `maybe` fields.
    #[dialog_common::test]
    async fn it_executes_concept_with_optional_field() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        // Alice has both name and nickname; Bob has only name.
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("person/nickname")
                    .of(alice.clone())
                    .is("Ali".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let concept = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "nickname".to_string(),
                ConceptFieldDescriptor::optional(AttributeDescriptor::new(
                    the!("person/nickname"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        terms.insert("nickname".to_string(), Term::var("nickname"));

        let application = ConceptQuery {
            terms,
            predicate: concept,
        };

        let selection =
            TryStreamExt::try_collect::<Vec<_>>(application.evaluate(Match::new().seed(), &source))
                .await?;

        assert_eq!(
            selection.len(),
            2,
            "Should find 2 people (both Alice and Bob)"
        );

        let nickname_param = Term::var("nickname");
        let name_param = Term::var("name");

        let mut found_alice_with_nickname = false;
        let mut found_bob_without_nickname = false;
        for match_result in selection.iter() {
            let name = match_result.lookup(&name_param)?.content()?;
            let nickname = match_result.lookup(&nickname_param)?;
            match (&name, nickname) {
                (Value::String(n), Binding::Present(Value::String(nick)))
                    if n == "Alice" && nick == "Ali" =>
                {
                    found_alice_with_nickname = true;
                }
                (Value::String(n), Binding::Absent) if n == "Bob" => {
                    found_bob_without_nickname = true;
                }
                _ => panic!(
                    "unexpected (name, nickname): ({:?}, {:?})",
                    name,
                    match_result.lookup(&nickname_param)
                ),
            }
        }
        assert!(
            found_alice_with_nickname,
            "Alice should have nickname Present"
        );
        assert!(
            found_bob_without_nickname,
            "Bob should have nickname Absent"
        );

        Ok(())
    }

    /// Regression (PR #348): a `this`-unbound concept query whose
    /// alphabetically-first field is *optional* must still set-widen
    /// it, not drop entities that lack the optional fact. `bio`
    /// (optional) sorts before `name` (required); Alice has only
    /// `name`, Bob has both. Both must be returned (Alice's `bio`
    /// Absent, Bob's Present).
    ///
    /// Fixed by making an optional attribute *require* its entity
    /// (`of`) bound rather than letting the choice group bind it: an
    /// unbound-entity optional scan suppresses its `Absent` fallback,
    /// so it must never lead an unbound scan. Feasibility now forces a
    /// required premise (`name`) to bind `this` first; the optional
    /// `bio` then runs with `this` known and set-widens correctly.
    #[dialog_common::test]
    async fn it_set_widens_optional_field_sorted_before_required() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        // Alice has only name; Bob has both name and bio.
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/bio").of(bob.clone()).is("Hi".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        // `bio` (optional) sorts before `name` (required).
        let concept = ConceptDescriptor::try_from(vec![
            (
                "bio".to_string(),
                ConceptFieldDescriptor::optional(AttributeDescriptor::new(
                    the!("person/bio"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        terms.insert("bio".to_string(), Term::var("bio"));

        let application = ConceptQuery {
            terms,
            predicate: concept,
        };

        let selection =
            TryStreamExt::try_collect::<Vec<_>>(application.evaluate(Match::new().seed(), &source))
                .await?;

        assert_eq!(
            selection.len(),
            2,
            "Should find 2 people (both Alice and Bob), even though the \
             optional `bio` field sorts before the required `name`"
        );

        let name_param = Term::var("name");
        let bio_param = Term::var("bio");

        let mut found_alice_without_bio = false;
        let mut found_bob_with_bio = false;
        for match_result in selection.iter() {
            let name = match_result.lookup(&name_param)?.content()?;
            let bio = match_result.lookup(&bio_param)?;
            match (&name, bio) {
                (Value::String(n), Binding::Absent) if n == "Alice" => {
                    found_alice_without_bio = true;
                }
                (Value::String(n), Binding::Present(Value::String(b)))
                    if n == "Bob" && b == "Hi" =>
                {
                    found_bob_with_bio = true;
                }
                _ => panic!(
                    "unexpected (name, bio): ({:?}, {:?})",
                    name,
                    match_result.lookup(&bio_param)
                ),
            }
        }
        assert!(found_alice_without_bio, "Alice should have bio Absent");
        assert!(found_bob_with_bio, "Bob should have bio Present");

        Ok(())
    }

    /// End-to-end: a `#[derive(Concept)]` struct with an `Option<T>`
    /// field round-trips through the full query pipeline. Alice has
    /// both `name` and `nickname`; Bob has only `name`. The macro
    /// emits `Term<Option<String>>` for the `nickname` field; at
    /// realize time, Alice's nickname appears as `Some(_)` and Bob's
    /// as `None`.
    #[dialog_common::test]
    async fn it_executes_macro_concept_with_optional_field() -> anyhow::Result<()> {
        mod employee {
            use crate::Attribute;

            /// Employee given name
            #[derive(Attribute, Clone, PartialEq)]
            #[domain("person")]
            pub struct Name(pub String);

            /// Employee preferred nickname
            #[derive(Attribute, Clone, PartialEq)]
            #[domain("person")]
            pub struct Nickname(pub String);
        }

        /// Employee with required name and optional nickname.
        #[derive(crate::Concept, Debug, Clone)]
        pub struct Employee {
            /// Employee entity
            pub this: Entity,
            /// Required given name
            pub name: employee::Name,
            /// Optional nickname
            pub nickname: Option<employee::Nickname>,
        }

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("person/nickname")
                    .of(alice.clone())
                    .is("Ali".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let query = Query::<Employee>::default();
        let employees: Vec<Employee> = query.perform(&source).try_collect().await?;

        assert_eq!(employees.len(), 2);

        let mut found_alice = false;
        let mut found_bob = false;
        for emp in employees {
            match emp.name.0.as_str() {
                "Alice" => {
                    assert_eq!(
                        emp.nickname.as_ref().map(|n| n.0.as_str()),
                        Some("Ali"),
                        "Alice should have nickname Some(Ali)"
                    );
                    found_alice = true;
                }
                "Bob" => {
                    assert!(emp.nickname.is_none(), "Bob should have nickname None");
                    found_bob = true;
                }
                other => panic!("Unexpected name: {other}"),
            }
        }
        assert!(found_alice && found_bob);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_executes_query_with_bound_entity() -> anyhow::Result<()> {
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
            .assert(the!("person/age").of(alice.clone()).is(25u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        // Create a person concept
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        terms.insert("age".to_string(), Term::var("age"));

        let application = ConceptQuery {
            terms,
            predicate: concept,
        };

        // Create evaluation context with bound entity in the match
        let mut input = Match::new();
        let person_param = Term::var("person");
        input.bind(&person_param, Value::from(alice))?;

        // Execute with bound entity via match
        application
            .evaluate(input.seed(), &source)
            .try_vec()
            .await?;

        Ok(())
    }

    #[dialog_common::test]
    fn it_operates_on_concept_conclusion() {
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        // Test that attributes are present
        let param_names: Vec<&str> = concept.with().keys().collect();
        assert!(param_names.contains(&"name"));
        assert!(param_names.contains(&"age"));
        assert!(!param_names.contains(&"height"));
        // "this" parameter is implied but not in attributes
    }

    #[dialog_common::test]
    fn it_creates_concept_descriptor() {
        let concept = ConceptDescriptor::try_from(vec![(
            "name".to_string(),
            AttributeDescriptor::new(
                the!("person/name"),
                "Person name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        // Operator is now a computed URI
        assert!(
            concept.this().to_string().starts_with("concept:"),
            "Operator should be a concept URI"
        );
        assert_eq!(concept.with().iter().count(), 1);
        assert!(concept.with().keys().any(|k| k == "name"));
    }

    #[dialog_common::test]
    fn it_analyzes_concept_application() {
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age".to_string(),
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("name".to_string(), Term::var("person_name"));
        terms.insert("age".to_string(), Term::var("person_age"));

        let concept_app = ConceptQuery {
            terms,
            predicate: concept,
        };

        let cost = concept_app.estimate(&Environment::new());
        assert_eq!(cost, Some(2200));

        let schema = concept_app.schema();

        assert_eq!(schema.iter().count(), 3);
        assert!(schema.get("this").is_some());
        assert!(schema.get("name").is_some());
        assert!(schema.get("age").is_some());
    }

    #[dialog_common::test]
    fn it_extracts_deductive_rule_parameters() {
        let predicate = ConceptDescriptor::try_from([
            (
                "name".to_string(),
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age".to_string(),
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();
        let rule = DeductiveRule::from(&predicate);

        let params: HashSet<String> = rule.parameters().collect();
        assert!(params.contains("this"));
        assert!(params.contains("name"));
        assert!(params.contains("age"));
        assert_eq!(params.len(), 3);
    }

    #[dialog_common::test]
    fn it_constructs_premises() {
        let relation = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::var("person"),
            Term::constant("Alice".to_string()),
            Term::blank(),
            None,
        );

        let premise = Premise::from(relation);

        match premise {
            Premise::Assert(Proposition::Attribute(_)) => {
                // Expected case - AttributeQuery produces Attribute premise
            }
            _ => panic!("Expected Attribute application"),
        }
    }

    #[dialog_common::test]
    fn it_produces_expected_error_types() {
        // Test AnalyzerError creation
        let predicate = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(the!("test/name"), "", Cardinality::One, Some(Type::String)),
        )])
        .unwrap();
        let rule = DeductiveRule::from(&predicate);

        let analyzer_error = AnalyzerError::UnusedParameter {
            rule: Box::new(rule.clone().into()),
            parameter: "test_param".to_string(),
        };

        // Test conversion to TypeError
        let type_error: TypeError = analyzer_error.into();
        match &type_error {
            TypeError::UnusedParameter { rule: r, parameter } => {
                // Operator is now a computed URI
                assert!(
                    r.conclusion().this().to_string().starts_with("concept:"),
                    "Operator should be a concept URI"
                );
                assert_eq!(parameter, "test_param");
            }
            _ => panic!("Expected UnusedParameter variant"),
        }
    }

    #[dialog_common::test]
    fn it_handles_application_variants() {
        // Test Attribute application
        let relation = AttributeQuery::new(
            Term::from(the!("test/attr")),
            Term::blank(),
            Term::blank(),
            Term::blank(),
            None,
        );
        let app = Proposition::Attribute(Box::new(relation));

        match app {
            Proposition::Attribute(_) => {
                // Expected
            }
            _ => panic!("Expected Attribute variant"),
        }

        // Test other variants exist
        let mut terms = Parameters::new();
        terms.insert("test".to_string(), Term::var("test_var"));
        let concept_app = Proposition::Concept(ConceptQuery {
            terms,
            predicate: ConceptDescriptor::try_from([(
                "name",
                AttributeDescriptor::new(
                    the!("test/name"),
                    "Test name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            )])
            .unwrap(),
        });

        match concept_app {
            Proposition::Concept(_) => {
                // Expected
            }
            _ => panic!("Expected Realize variant"),
        }
    }

    #[dialog_common::test]
    fn it_constructs_negation() {
        let relation = AttributeQuery::new(
            Term::from(the!("test/attr")),
            Term::blank(),
            Term::blank(),
            Term::blank(),
            None,
        );
        let app = Proposition::Attribute(Box::new(relation));
        let negation = Negation(app);

        // Test that negation wraps the application
        match negation {
            Negation(Proposition::Attribute(_)) => {
                // Expected
            }
            _ => panic!("Expected wrapped Attribute application"),
        }
    }

    #[dialog_common::test]
    async fn it_respects_constant_entity_parameter() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let concept = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "Person name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        // Query with constant entity - should only return Alice
        let mut terms = Parameters::new();
        terms.insert(
            "this".to_string(),
            Term::Constant(Value::Entity(alice.clone())),
        );
        terms.insert("name".to_string(), Term::var("name"));

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let app = ConceptQuery {
            terms,
            predicate: concept,
        };
        let selection =
            TryStreamExt::try_collect::<Vec<_>>(app.evaluate(Match::new().seed(), &source)).await?;

        assert_eq!(
            selection.len(),
            1,
            "Should find only Alice, not both people"
        );
        assert_eq!(
            selection[0].lookup(&Term::var("name"))?.content()?,
            Value::String("Alice".to_string())
        );

        Ok(())
    }

    /// The most a concept read's stream may take, in bytes. It measures
    /// 1,696 on a 64-bit target with rustc 1.97; the room above that is
    /// for a toolchain laying it out differently, not for growth.
    const READ_STREAM_LIMIT: usize = 2048;

    /// A read is returned by value and moved into the box it is polled
    /// from, so its size is copied on every read, whichever path the read
    /// takes. It was 12 KB, most of it two inline copies of the inner
    /// evaluation, which is now boxed (dialog-db/dialog-db#781,
    /// dialog-db/dialog-db#806).
    #[dialog_common::test]
    async fn it_keeps_a_read_small_enough_to_move() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let concept = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "Person name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("this"));
        terms.insert("name".to_string(), Term::var("name"));

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let app = ConceptQuery {
            terms,
            predicate: concept,
        };
        let read = app.evaluate(Match::new().seed(), &source);
        let size = mem::size_of_val(&read);
        assert!(
            size <= READ_STREAM_LIMIT,
            "a concept read is {size} bytes, over the {READ_STREAM_LIMIT} it is held to: \
             box what a plain read does not run"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_respects_constant_attribute_parameter() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/age").of(alice.clone()).is(25u32))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/age").of(bob.clone()).is(30u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let concept = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        // Query with constant name value - should only return Bob
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("entity"));
        terms.insert("name".to_string(), Term::constant("Bob".to_string()));
        terms.insert("age".to_string(), Term::var("age"));

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let app = ConceptQuery {
            terms,
            predicate: concept,
        };
        let selection =
            TryStreamExt::try_collect::<Vec<_>>(app.evaluate(Match::new().seed(), &source)).await?;

        assert_eq!(selection.len(), 1, "Should find only Bob");
        assert_eq!(
            selection[0].lookup(&Term::var("entity"))?.content()?,
            Value::Entity(bob.clone())
        );
        assert_eq!(
            selection[0].lookup(&Term::var("age"))?.content()?,
            Value::UnsignedInt(30)
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_respects_multiple_constant_parameters() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/age").of(alice.clone()).is(25u32))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/age").of(bob.clone()).is(30u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let concept = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        // Query with both name and age constants - should only match Alice
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("entity"));
        terms.insert("name".to_string(), Term::constant("Alice".to_string()));
        terms.insert("age".to_string(), Term::constant(25u32));

        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let app = ConceptQuery {
            terms,
            predicate: concept,
        };
        let selection =
            TryStreamExt::try_collect::<Vec<_>>(app.evaluate(Match::new().seed(), &source)).await?;

        assert_eq!(
            selection.len(),
            1,
            "Should find only Alice with exact name and age match"
        );
        assert_eq!(
            selection[0].lookup(&Term::var("entity"))?.content()?,
            Value::Entity(alice.clone())
        );

        Ok(())
    }

    /// Build a representative two-attribute Person concept query with mixed
    /// variable / constant bindings for the serde round-trip tests.
    fn sample_concept_query() -> ConceptQuery {
        let predicate = ConceptDescriptor::try_from(vec![
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("person/age"),
                    "",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::<Any>::var("entity"));
        terms.insert("name".into(), Term::Constant(Value::String("Alice".into())));
        terms.insert("age".into(), Term::<Any>::var("age"));

        ConceptQuery { predicate, terms }
    }

    #[dialog_common::test]
    fn it_serializes_concept_query_in_formal_notation_shape() {
        let cq = sample_concept_query();
        let value: serde_json::Value = serde_json::to_value(&cq).expect("serialize");

        let obj = value.as_object().expect("object");
        assert_eq!(
            obj.keys().collect::<BTreeSet<_>>(),
            ["assert".to_string(), "where".to_string()]
                .iter()
                .collect::<BTreeSet<_>>(),
            "ConceptQuery must serialize as {{assert, where}}"
        );

        assert!(
            value["assert"].is_object(),
            "`assert` must hold the concept descriptor"
        );
        assert!(
            value["where"].is_object(),
            "`where` must hold the parameter map"
        );
    }

    #[dialog_common::test]
    fn it_round_trips_concept_query_through_json() {
        let cq = sample_concept_query();

        let json = serde_json::to_string(&cq).expect("serialize");
        let restored: ConceptQuery = serde_json::from_str(&json).expect("deserialize");

        assert_eq!(
            restored.predicate.this(),
            cq.predicate.this(),
            "predicate content hash must survive round-trip"
        );

        let original_keys: BTreeSet<&String> = cq.terms.keys().collect();
        let restored_keys: BTreeSet<&String> = restored.terms.keys().collect();
        assert_eq!(
            original_keys, restored_keys,
            "parameter names must survive round-trip"
        );

        for (name, original_term) in cq.terms.iter() {
            assert_eq!(
                restored.terms.get(name),
                Some(original_term),
                "binding for `{name}` must survive round-trip"
            );
        }
    }

    #[dialog_common::test]
    fn it_matches_proposition_concept_serialization() {
        let cq = sample_concept_query();
        let prop: Proposition = cq.clone().into();

        let cq_json = serde_json::to_value(&cq).expect("serialize");
        let prop_json = serde_json::to_value(&prop).expect("serialize");

        assert_eq!(
            cq_json, prop_json,
            "ConceptQuery and Proposition::Concept must produce identical JSON"
        );
    }

    #[dialog_common::test]
    fn it_validates_concept_query_deserialization() {
        let only_assert = serde_json::json!({ "assert": { "with": {
            "name": { "the": "person/name", "as": "text:" }
        }}});
        assert!(
            serde_json::from_value::<ConceptQuery>(only_assert).is_err(),
            "missing `where` must fail to deserialize"
        );

        let only_where = serde_json::json!({ "where": {} });
        assert!(
            serde_json::from_value::<ConceptQuery>(only_where).is_err(),
            "missing `assert` must fail to deserialize"
        );

        // Unknown fields are ignored, consistent with other formal-notation
        // types in this crate. This keeps wire-format readers tolerant of
        // forward-compatible additions.
        let extra_field = serde_json::json!({
            "assert": { "with": { "name": { "the": "person/name", "as": "text:" } } },
            "where": {},
            "stranger": true,
        });
        assert!(
            serde_json::from_value::<ConceptQuery>(extra_field).is_ok(),
            "unknown fields must be ignored on deserialize"
        );
    }

    /// The `(this, value)` rows an attribute concept over `the` yields,
    /// sorted, read with both free.
    async fn relation_rows(source: &TestEnv<'_>, the: &str) -> anyhow::Result<Vec<(Value, Value)>> {
        let predicate = ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(
            AttributeDescriptor::new(
                the.parse().expect("a selector"),
                "",
                Cardinality::Many,
                Some(Type::String),
            ),
        ));
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("who"));
        terms.insert(ConceptDescriptor::VALUE.into(), Term::var("what"));
        let rows = ConceptQuery { terms, predicate }
            .evaluate(Match::new().seed(), source)
            .try_vec()
            .await?;
        let mut pairs: Vec<(Value, Value)> = rows
            .iter()
            .map(|row| {
                Ok((
                    row.lookup(&Term::var("who"))?.content()?,
                    row.lookup(&Term::var("what"))?.content()?,
                ))
            })
            .collect::<Result<_, EvaluationError>>()?;
        pairs.sort_by_key(|pair| format!("{pair:?}"));
        Ok(pairs)
    }

    /// A cardinality-one read returns the newest claim of a cell, and a
    /// cardinality-many read every claim: with `org/salary` holding 300
    /// and then 200, one reads 200 and many reads both.
    #[dialog_common::test]
    async fn it_reads_a_cell_under_its_cardinality() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice: Entity = "id:alice".parse()?;
        for salary in [300u64, 200] {
            branch
                .transaction()
                .assert(
                    the!("org/salary")
                        .of(alice.clone())
                        .is(salary)
                        .cardinality(Cardinality::Many),
                )
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let read = async |cardinality: Cardinality| -> anyhow::Result<Vec<u64>> {
            let predicate = ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(
                AttributeDescriptor::new(
                    "org/salary".parse().expect("a selector"),
                    "",
                    cardinality,
                    Some(Type::UnsignedInt),
                ),
            ));
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::<Any>::constant(alice.clone()));
            terms.insert(ConceptDescriptor::VALUE.into(), Term::var("salary"));
            let rows = ConceptQuery { terms, predicate }
                .evaluate(Match::new().seed(), &source)
                .try_vec()
                .await?;
            let mut values: Vec<u64> = rows
                .iter()
                .map(|row| {
                    Ok(match row.lookup(&Term::var("salary"))?.content()? {
                        Value::UnsignedInt(value) => value as u64,
                        other => anyhow::bail!("not a salary: {other:?}"),
                    })
                })
                .collect::<anyhow::Result<_>>()?;
            values.sort();
            Ok(values)
        };
        assert_eq!(read(Cardinality::One).await?, vec![200]);
        assert_eq!(read(Cardinality::Many).await?, vec![200, 300]);
        Ok(())
    }

    /// A rule body naming a derived relation by an attribute premise
    /// reads the derived candidates too: `graph/even(x) := n :-
    /// graph/odd(x) = n` sees the `graph/odd` a rule derives beside the
    /// one stored, and `graph/lonely(x) := t :- graph/tag(x) = t,
    /// unless graph/odd(x)` excludes an entity whose `graph/odd` is
    /// derived, where a stored scan would have missed it. `graph/twice`
    /// reads `graph/even`, under which nothing is stored, so its one
    /// rule is its covering rule, and the covering rule reads the
    /// derived relation the same way.
    #[dialog_common::test]
    async fn it_reads_derived_candidates_through_an_attribute_premise() -> anyhow::Result<()> {
        use crate::negation::Negation;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let a: Entity = "id:a".parse()?;
        let b: Entity = "id:b".parse()?;
        let c: Entity = "id:c".parse()?;
        let d: Entity = "id:d".parse()?;
        branch
            .transaction()
            .assert(the!("graph/node").of(a.clone()).is("a".to_string()))
            .assert(the!("graph/node").of(b.clone()).is("b".to_string()))
            .assert(the!("graph/odd").of(c.clone()).is("c".to_string()))
            .assert(the!("graph/tag").of(a.clone()).is("A".to_string()))
            .assert(the!("graph/tag").of(d.clone()).is("D".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let relation = |the: &str| -> ConceptDescriptor {
            ConceptDescriptor::try_from(vec![(
                "name",
                AttributeDescriptor::new(
                    the.parse().expect("a selector"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            )])
            .expect("a concept")
        };
        let scan = |the: &str, value: &str| -> Premise {
            reading(
                the.parse::<crate::Relation>().expect("a selector"),
                Term::<Entity>::var("this"),
                Term::var(value),
                Some(Cardinality::One),
            )
        };
        let odd = DeductiveRule::new(relation("graph/odd"), vec![scan("graph/node", "name")])?;
        let even = DeductiveRule::new(relation("graph/even"), vec![scan("graph/odd", "name")])?;
        let twice = DeductiveRule::new(relation("graph/twice"), vec![scan("graph/even", "name")])?;
        let lonely = DeductiveRule::new(
            relation("graph/lonely"),
            vec![
                scan("graph/tag", "name"),
                match reading(
                    the!("graph/odd"),
                    Term::<Entity>::var("this"),
                    Term::blank(),
                    None,
                ) {
                    Premise::Assert(read) => Premise::Unless(Negation(read)),
                    other => other,
                },
            ],
        )?;
        let mut registry = RuleRegistry::new();
        registry.register(odd)?;
        registry.register(even)?;
        registry.register(lonely)?;
        registry.register(twice)?;
        let source = TestEnv::new(&branch, &operator, registry);

        let text = |value: &str| Value::String(value.into());
        let all = vec![
            (Value::Entity(a.clone()), text("a")),
            (Value::Entity(b.clone()), text("b")),
            (Value::Entity(c.clone()), text("c")),
        ];
        assert_eq!(
            relation_rows(&source, "graph/even").await?,
            all,
            "the stored and the derived odd values are both even"
        );
        assert_eq!(
            relation_rows(&source, "graph/twice").await?,
            all,
            "the covering rule reads the derived relation too"
        );
        assert_eq!(
            relation_rows(&source, "graph/lonely").await?,
            vec![(Value::Entity(d.clone()), text("D"))],
            "a derived odd excludes its entity from the negation"
        );
        Ok(())
    }

    /// Reducing-rule evaluation: the `reduce` clause end to end
    /// through `ConceptQuery::evaluate` (milestone A3,
    /// `notes/aggregation.md`).
    mod reducing {
        use super::*;
        use crate::rule::DeductiveRuleDescriptor;

        fn compile(json: serde_json::Value) -> DeductiveRule {
            let descriptor: DeductiveRuleDescriptor =
                serde_json::from_value(json).expect("descriptor parses");
            descriptor.compile().expect("rule compiles")
        }

        /// A rule offers one candidate per employee salary under the
        /// department's `org.dept/salary`, and a field reading that
        /// relation picks among them: the greatest under `max`, the
        /// least under `min`, every distinct value under `all`. A
        /// candidate is a fact, so two employees on one salary are one
        /// value of the relation.
        #[dialog_common::test]
        async fn it_chooses_among_the_candidates_a_rule_offers() -> anyhow::Result<()> {
            let (operator, profile) = test_session_with_peer().await;
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;

            let dept: Entity = "id:dept-a".parse()?;
            let alice: Entity = "id:alice".parse()?;
            let bob: Entity = "id:bob".parse()?;
            let carol: Entity = "id:carol".parse()?;

            branch
                .transaction()
                .assert(the!("org.employee/dept").of(alice.clone()).is(dept.clone()))
                .assert(the!("org.employee/salary").of(alice.clone()).is(100u32))
                .assert(the!("org.employee/dept").of(bob.clone()).is(dept.clone()))
                .assert(the!("org.employee/salary").of(bob.clone()).is(100u32))
                .assert(the!("org.employee/dept").of(carol.clone()).is(dept.clone()))
                .assert(the!("org.employee/salary").of(carol.clone()).is(200u32))
                .commit()
                .publish()
                .perform(&operator)
                .await?;

            let rule = compile(serde_json::json!({
                "deduce": { "with": {
                    "salary": { "the": "org.dept/salary", "as": "natural:", "cardinality": "many" }
                }},
                "when": [{
                    "assert": { "with": {
                        "dept": { "the": "org.employee/dept", "as": "entity:" },
                        "salary": { "the": "org.employee/salary", "as": "natural:" }
                    }},
                    "where": {
                        "this": { "?": { "name": "employee" } },
                        "dept": { "?": { "name": "this" } },
                        "salary": { "?": { "name": "salary" } }
                    }
                }]
            }));
            let mut registry = RuleRegistry::new();
            registry.register(rule)?;
            let source = TestEnv::new(&branch, &operator, registry);

            let read = |pick: &str| -> ConceptDescriptor {
                serde_json::from_value(serde_json::json!({ "with": {
                    "n": { "the": "org.dept/salary", "as": "natural:", "pick": pick }
                }}))
                .expect("a concept over the relation")
            };
            for (select, expected) in [
                ("max", vec![200u128]),
                ("min", vec![100]),
                ("all", vec![100, 200]),
            ] {
                let mut terms = Parameters::new();
                terms.insert("this".into(), Term::var("dept"));
                terms.insert("n".into(), Term::var("n"));
                let rows = ConceptQuery {
                    terms,
                    predicate: read(select),
                }
                .evaluate(Match::new().seed(), &source)
                .try_vec()
                .await?;
                let mut values: Vec<(Value, Value)> = rows
                    .iter()
                    .map(|row| {
                        Ok((
                            row.lookup(&Term::var("dept"))?.content()?,
                            row.lookup(&Term::var("n"))?.content()?,
                        ))
                    })
                    .collect::<Result<_, EvaluationError>>()?;
                values.sort_by_key(|pair| format!("{pair:?}"));
                let expected: Vec<(Value, Value)> = expected
                    .into_iter()
                    .map(|n| (Value::Entity(dept.clone()), Value::UnsignedInt(n)))
                    .collect();
                assert_eq!(
                    values, expected,
                    "`{select}` over the department's candidates"
                );
            }
            Ok(())
        }
    }
}
