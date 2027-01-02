/// Serializable rule descriptor matching the formal notation.
pub mod descriptor;
/// A rule's heads, one per attribute.
pub mod head;
/// Renaming a body's variables.
pub(crate) mod rename;
/// Reading together what one rule derives together.
pub mod together;

pub use head::Head;

use crate::Formula;
use crate::attribute::query::AttributeQuery;
use crate::attribute::{AttributeDescriptor, Relation, The};
pub use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::descriptor::ConceptFieldDescriptor;
use crate::concept::query::{ConceptQuery, LAYER};
use crate::constraint::{Constraint, Equality, TypeOf};
use crate::corpus::{Entity, Type as ValueType};
use crate::definition::{Definition, Lowered, NamedDefinition};
use crate::error::TypeError;
use crate::formula::attribute::AttributeParts;
use crate::formula::query::FormulaQuery;
use crate::identity;
use crate::memo::Memo;
use crate::negation::Negation;
use crate::optional::OptionalAttributeQuery;
use crate::pattern;
pub use crate::planner::Plan;
use crate::planner::fit::Given;
pub use crate::planner::{Conjunction, Planner};
pub use crate::premise::Premise;
use crate::reduce::{Reduce, ReduceEntry, ReduceSpec};
use crate::rule::analyzer::AnalyzedRule;
use crate::rule::body;
use crate::rule::canonical::{
    Canonical, CanonicalSpelling, Identity, canonicalize, canonicalize_writes, exact_writes,
};
use crate::rule::reference;
use crate::rule::source::{self, SourceMap};
use crate::rule::statement::Reach;
use crate::rule::write::{Borrowed, DeduceDescriptor, Polarity, Write, Writes};
use crate::rule::{
    Compile, RuleKind, compile_concept, compile_internal, compile_rule, compile_selective,
    compile_writes, compile_writes_internal, fmt_rule_schema,
};
use crate::type_system::Primitive;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::unmade::Maker;
pub use crate::{Attribute, Cardinality, Parameters, Proposition, Requirement, Value};
use crate::{Environment, Term};
use descriptor::DeductiveRuleDescriptor;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::iter;
use std::sync::{Arc, OnceLock};

/// A deductive rule that has passed analysis: verified for every
/// invariant and plannable by construction.
///
/// Holds the analysis (the narrowed premises, inferred types, and
/// dependency graph) rather than a pre-baked plan. A concrete
/// execution plan is produced per scope by [`plan`](Self::plan).
#[derive(Debug, Clone)]
pub struct DeductiveRule {
    /// The narrowed premises, inferred types, and dependency graph
    /// produced by analysis. Shared: a rule never changes once analyzed,
    /// and rules are cloned per query (out of statics, caches, and rule
    /// sets), so a clone should not copy the analysis.
    analysis: Arc<AnalyzedRule>,
    /// The rule's content-addressed identity, computed on first use:
    /// plan-cache lookups ask for it on every query. For a rule the
    /// engine writes for itself it holds the canonical spelling too,
    /// taken in the same first ask (see [`Named`]).
    identity: Memo<Named>,
    /// For a rule re-headed onto one attribute of a source rule's head:
    /// the source rule and which of its operands this head projects, so
    /// every head of the source shares one evaluation of its body.
    origin: Option<Arc<Origin>>,
}

impl PartialEq for DeductiveRule {
    fn eq(&self, other: &Self) -> bool {
        // A copy shares the analysis, and to compare one takes its canonical
        // spelling.
        (Arc::ptr_eq(&self.analysis, &other.analysis) || self.analysis == other.analysis)
            && self.origin == other.origin
    }
}

/// What names a rule, taken on first ask: its canonical spelling, when
/// it compiled without one, and the identity that spelling hashes to.
///
/// A rule the engine writes for itself (a concept's own rule, a
/// selecting rule) is built for every concept a query reads and is
/// rarely stored, so its compile does not pay for a spelling it may
/// never need. The spelling is kept in the cell the identity is: every
/// rule has that cell already, so deferring the spelling makes a rule
/// neither larger nor costlier to build.
struct Named {
    /// The canonical spelling of a rule compiled without it; `None` for a
    /// rule whose analysis holds it.
    deferred: Option<Arc<CanonicalSpelling>>,
    /// What the canonical spelling hashes to: what the rule's plans are kept
    /// by, and what the release before this one named the rule.
    entity: Entity,
    /// The definition of a rule compiled without its spelling, on first ask;
    /// `None` within where none says it. A rule whose analysis holds its
    /// spelling holds its definition there.
    definition: OnceLock<Option<Arc<NamedDefinition>>>,
}

/// Why a rule compiled without its spelling has one: as it compiled it
/// passed every check its spelling makes of it as such, a head field
/// named `this` (`canonical::reserved`) and a constant no body carries
/// (`encodable_constants`), and its premises are those `compile_concept`
/// writes, each of which has a wire form.
/// Why a spelling with no writes has a head: only a folding rule's
/// spelling has none, and it keeps its concept.
const FOLDING: &str = "a spelling without writes is a folding rule's, which keeps its head";

const DEFERRED: &str = "a rule compiled without its spelling passed its spelling's checks as \
     it compiled (pinned by rule::invariants::every_rule_a_concept_writes_for_itself_is_stored_under_its_identity)";

/// Why a spelling has an identity and a body: `canonicalize` encoded each
/// of its premises, its head and its reductions as it spelled them.
pub(crate) const SPELLED: &str = "every part of a canonical spelling has a wire form, as canonicalize \
     encoded each (pinned by rule::invariants::every_rule_reading_an_attribute_is_stored_under_its_identity)";

/// Where a re-headed rule's rows come from: the source rule whose body
/// it shares, and the body operands its head attribute projects.
#[derive(Debug, Clone, PartialEq)]
pub struct Origin {
    /// The rule this head was split from.
    pub rule: DeductiveRule,
    /// Which of the source's writes this head concludes, in the order
    /// its [writes](DeductiveRule::writes) list them.
    pub at: usize,
    /// The source body's term for the entity the head attribute is
    /// about: `this` for a concept's head, any variable the body binds,
    /// or a constant.
    pub entity: Term<Any>,
    /// The source body's term for the head attribute's value.
    pub value: Term<Any>,
    /// The source body's term for the head attribute's key, for a keyed
    /// collection.
    pub key: Option<Term<Any>>,
}

impl Origin {
    /// Whether the head takes its rows from the source's body, evaluated
    /// once for every head. One of a number the source writes into fields of
    /// several types evaluates its own body, which reads it as this head
    /// does.
    pub(crate) fn shares_body(&self) -> bool {
        let analysis = &self.rule.analysis;
        !(self.value.name()).is_some_and(|name| analysis.writes_differently(name))
    }
}
impl Compile for DeductiveRule {
    const KIND: RuleKind = RuleKind::Deductive;

    fn from_analysis(analysis: AnalyzedRule) -> Self {
        DeductiveRule {
            analysis: Arc::new(analysis),
            identity: Memo::default(),
            origin: None,
        }
    }

    fn in_progress(conclusion: ConceptDescriptor, premises: Vec<Premise>) -> Self {
        DeductiveRule {
            analysis: Arc::new(AnalyzedRule::in_progress(conclusion, premises)),
            identity: Memo::default(),
            origin: None,
        }
    }

    /// A deduction is read by its [heads](DeductiveRule::heads), so one
    /// whose heads cannot be made is refused as it compiles. Read later, it
    /// would fail whoever reads a relation it concludes.
    ///
    /// Making a head compiles a rule, so they are made only where one can
    /// fail ([`splits_by_renaming`](DeductiveRule::splits_by_renaming)).
    fn readable(self) -> Result<Self, TypeError> {
        if !self.splits_by_renaming() {
            self.heads()?;
        }
        Ok(self)
    }
}

/// `query`, of a concept of one relation, as the read of the keyed collection
/// the relation is an entry of ([`The::holding`]), where `derived` holds that
/// and not the relation.
///
/// Resolving the concept's rules reads the collection too, for whoever reads it
/// ([`DeductiveRule::selecting`]). A rule reads it itself, so that one which
/// concludes the entry reads the cell it concludes, whose values its own
/// succeed.
fn through_collection(
    query: &ConceptQuery,
    derived: &dyn Fn(&The) -> bool,
) -> Option<ConceptQuery> {
    let (name, field) = query.predicate.attribute_field()?;
    if derived(field.the()) {
        return None;
    }
    let (collection, key) = The::holding(&field.the().attribute()?)?;
    if !derived(&collection) {
        return None;
    }
    let mut terms = query.terms.clone();
    terms.insert(The::key_operand(name), Term::Constant(Value::String(key)));
    let entry = field.descriptor().clone().from_entries_of(collection);
    let entry = ConceptFieldDescriptor::required(entry);
    Some(ConceptQuery {
        predicate: ConceptDescriptor::try_from(vec![(name.to_string(), entry)]).ok()?,
        terms,
    })
}

impl DeductiveRule {
    /// Analyze a rule from a conclusion and premises into a verified,
    /// plannable rule. Runs type inference + narrowing, validates that
    /// every conclusion variable is grounded by a positive premise and
    /// that required head variables are not bound only by optional
    /// (set-widened) sources, and confirms the body is plannable.
    pub fn new(conclusion: ConceptDescriptor, premises: Vec<Premise>) -> Result<Self, TypeError> {
        <Self as Compile>::compile(conclusion, premises)?.defined()
    }

    /// [`new`](Self::new), of a rule an engine evaluates and no branch
    /// stores: it may say what no [definition](crate::definition) does, and
    /// where it does it is known by the spelling it is compiled from.
    pub fn unstored(
        conclusion: ConceptDescriptor,
        premises: Vec<Premise>,
    ) -> Result<Self, TypeError> {
        <Self as Compile>::compile(conclusion, premises)
    }

    /// This rule as one an engine evaluates and no branch stores
    /// ([`unstored`](Self::unstored)), whatever definition it has. One that
    /// gathers stays what its definition says: that alone says what it reads
    /// what it gathers by.
    pub fn laid(mut self) -> Self {
        if !self.steps().is_empty() {
            return self;
        }
        Arc::make_mut(&mut self.analysis).definition = None;
        self.identity = Memo::default();
        self
    }

    /// This rule under the name of its [definition](crate::definition), which
    /// is what it is stored as; refused where no definition says it.
    pub(crate) fn defined(mut self) -> Result<Self, TypeError> {
        if self.analysis.definition.is_none() {
            let definition = Definition::try_from(&self);
            Arc::make_mut(&mut self.analysis).defined(definition)?;
            self.identity = Memo::default();
        }
        Ok(self)
    }

    /// This rule as the one `definition` names: read from it, or written of
    /// the same text. The two are not compared.
    pub(crate) fn defined_as(mut self, definition: Arc<NamedDefinition>) -> Self {
        Arc::make_mut(&mut self.analysis).definition = Some(definition);
        self.identity = Memo::default();
        self
    }

    /// This rule with the rules that work out what it gathers.
    pub(crate) fn in_steps(mut self, steps: Vec<DeductiveRule>) -> Self {
        if !steps.is_empty() {
            Arc::make_mut(&mut self.analysis).steps = steps;
        }
        self
    }

    /// The rules that work out what this one gathers, each after those it
    /// reads. A branch that holds this rule runs them, and stores none: they
    /// are what its definition says.
    pub fn steps(&self) -> &[DeductiveRule] {
        match self.origin() {
            Some(origin) => origin.rule.steps(),
            None => &self.analysis.steps,
        }
    }

    /// The definition this rule is stored as, with the entity that names it.
    /// `None` for a rule the engine writes for itself, but a concept's own,
    /// whose definition is taken on first ask.
    pub fn named_definition(&self) -> Option<&NamedDefinition> {
        if self.analysis.definition.is_some() || self.analysis.canonical.is_some() {
            return self.analysis.definition.as_deref();
        }
        let named = || Some(Arc::new(Definition::try_from(self).ok()?.named().ok()?));
        self.named().definition.get_or_init(named).as_deref()
    }

    /// Analyze a rule concluding `writes` from `premises`: each write
    /// its own attribute, entity and value. The body is evaluated once
    /// per query for every write it concludes.
    pub fn deduce(writes: Vec<Write>, premises: Vec<Premise>) -> Result<Self, TypeError> {
        Self::undefined(writes, premises)?.defined()
    }

    /// [`deduce`](Self::deduce), of a rule whose definition is not taken yet.
    pub(crate) fn undefined(writes: Vec<Write>, premises: Vec<Premise>) -> Result<Self, TypeError> {
        compile_writes::<Self>(None, Writes::asserting(writes), premises)
    }

    /// This rule, refused with
    /// [`RequiredHeadFromOptional`](TypeError::RequiredHeadFromOptional)
    /// where its head concludes a variable only an optional member of a
    /// record binds, as `(max ?y)` beside `(?t :c/opt {:y (option ?y)})`: a
    /// rule reading the relation itself is refused so whenever it is built.
    /// A language asks this of a rule as its author writes it. A stored rule
    /// is not asked, and concludes from the rows that hold the value.
    pub fn strict(self) -> Result<Self, TypeError> {
        self.analysis.strict(|| self.clone())?;
        Ok(self)
    }

    /// This rule needing each relation `needs` names derived: a
    /// relation the rule reads that only a rule derives, such as one a
    /// notation writes a rule of its own for. While no rule a branch holds
    /// derives one of them, the branch sets this rule aside, reports it
    /// under `dialog.rule/error` and in a query's left-out report, and
    /// answers nothing of it, rather than answering as if the relation
    /// held nothing. What a rule needs is part of its body and its
    /// identity. Each is a relation's name, `domain/name`; an empty list
    /// is a rule as it compiled.
    pub fn needing(self, needs: Vec<String>) -> Result<Self, TypeError> {
        let defined = self.analysis.definition.is_some();
        let rule = self.undefined_needing(needs)?;
        match defined {
            true => rule.defined(),
            false => Ok(rule),
        }
    }

    /// [`needing`](Self::needing), of a rule whose definition is not taken
    /// yet, or no longer the one it was.
    pub(crate) fn undefined_needing(self, needs: Vec<String>) -> Result<Self, TypeError> {
        match self.analysis.needing(needs)? {
            None => Ok(self),
            Some(analysis) => Ok(DeductiveRule {
                analysis: Arc::new(analysis),
                identity: Memo::default(),
                origin: self.origin,
            }),
        }
    }

    /// The relations this rule needs derived (see
    /// [`needing`](Self::needing)), sorted: none for nearly every rule.
    pub fn needs(&self) -> &[String] {
        match self.origin() {
            Some(origin) => origin.rule.needs(),
            None => self.analysis.needs(),
        }
    }

    /// The facts this rule concludes, over the variables its body binds
    /// as [`analysis`](Self::analysis) holds it; `None` for a rule
    /// folding a relation, which the engine writes for itself.
    pub fn writes(&self) -> Option<&Writes> {
        self.analysis.writes()
    }

    /// Whether this rule's head is the concept it is
    /// [shown as](Self::conclusion): one entity, `this`, and a variable
    /// of its own for each field. A rule concluding of several entities,
    /// or holding a constant, is evaluated by its writes alone.
    pub fn is_shaped(&self) -> bool {
        self.analysis.shaped
    }

    /// The relations this rule concludes: each write's, or each field's
    /// of a folding rule's head.
    pub fn concluded(&self) -> Vec<&ConceptFieldDescriptor> {
        self.conclusion()
            .with()
            .iter()
            .map(|(_, field)| field)
            .collect()
    }

    /// Analyze a *reducing* rule: [`Self::new`] plus a `reduce`
    /// clause, keyed by head field name. Every reduce key must name
    /// a head (`deduce`) field — an unknown key fails with
    /// [`TypeError::ReducedFieldNotInHead`] before analysis — and
    /// the reduce-specific analysis (field collision, typed entry
    /// construction, output/head unification, input grounding) runs
    /// with the shared pipeline. An empty map compiles a plain rule.
    pub fn with_reduce(
        conclusion: ConceptDescriptor,
        premises: Vec<Premise>,
        reduce: BTreeMap<String, ReduceSpec>,
    ) -> Result<Self, TypeError> {
        Self::unstored_with_reduce(conclusion, premises, reduce)?.defined()
    }

    /// [`with_reduce`](Self::with_reduce), of a rule no branch stores
    /// ([`unstored`](Self::unstored)).
    pub(crate) fn unstored_with_reduce(
        conclusion: ConceptDescriptor,
        premises: Vec<Premise>,
        reduce: BTreeMap<String, ReduceSpec>,
    ) -> Result<Self, TypeError> {
        if let Some(field) = reduce
            .keys()
            .find(|field| !conclusion.with().keys().any(|name| name == field.as_str()))
        {
            return Err(TypeError::ReducedFieldNotInHead {
                field: field.clone(),
            });
        }
        compile_rule::<Self>(conclusion, premises, reduce.into_iter().collect())
    }

    /// This rule reading every relation `derived` holds through the
    /// attribute concept over it wherever the body names the relation
    /// by an attribute premise with a constant attribute, so the
    /// premise sees stored and derived candidates alike: under `last`
    /// where the premise read one value, under `all` where it read
    /// them all. A negated premise negates the concept, an optional one
    /// reads it set-widened. A read of an entry of a keyed collection
    /// `derived` holds, at the key its attribute names or at any key,
    /// reads the collection's attribute concept at that key, so it sees
    /// the entries rules conclude as it sees written ones. Any other
    /// premise whose attribute is a variable reads stored facts only. A
    /// head split from a source rewrites the source and is split from it
    /// again, so its heads keep sharing one body. `None` when the body
    /// reads no derived relation.
    pub fn reading_derived(
        &self,
        derived: &dyn Fn(&The) -> bool,
    ) -> Result<Option<Self>, TypeError> {
        self.reading(derived, false)
    }

    /// This rule reading every keyed collection `derived` holds through
    /// the collection's attribute concept, as
    /// [`reading_derived`](Self::reading_derived) reads it, and every
    /// other premise as it is: an environment that reads a derived
    /// relation through its attribute concept as the read is evaluated
    /// (`AttributeQuery::evaluate`) reads a collection so too, but a
    /// recursion through the collection, and a change to it a
    /// subscription follows, are known by its rules' concept premises.
    /// A read at a text key of a relation `derived` holds itself is left
    /// as it is. `None` when the body reads no derived collection.
    pub fn reading_collections(
        &self,
        derived: &dyn Fn(&The) -> bool,
    ) -> Result<Option<Self>, TypeError> {
        self.reading(derived, true)
    }

    /// [`reading_derived`](Self::reading_derived), of keyed collections
    /// alone where `collections`.
    fn reading(
        &self,
        derived: &dyn Fn(&The) -> bool,
        collections: bool,
    ) -> Result<Option<Self>, TypeError> {
        if let Some(origin) = self.origin() {
            let Some(source) = origin.rule.reading(derived, collections)? else {
                return Ok(None);
            };
            return Ok(source
                .heads()?
                .into_iter()
                .find(|head| head.rule.origin().is_some_and(|it| it.at == origin.at))
                .map(|head| head.rule));
        }
        let body = &self.analysis.premises;
        // The premises that split a keyed read's attribute into its key,
        // which the read of the collection binds instead.
        let mut splits: BTreeSet<usize> = BTreeSet::new();
        let mut read =
            |query: &AttributeQuery, optional: bool, at: Option<usize>| -> Option<Proposition> {
                // A read of written facts alone is the scan it is. A read
                // asking for a fact's cause or whether it was deduced stays an
                // attribute read, which reads the deduced facts beside the
                // written ones as it is evaluated and binds what it asks of
                // each (see `AttributeQuery::evaluate`). So does one binding
                // its layer, but for an asserted read of an entry: on a cycle
                // of rules the entries are read from the rows the cycle holds,
                // which only a read of the collection's concept is, and those
                // are of a layer each.
                let layer = query
                    .layer()
                    .name()
                    .map(|_| Term::<Any>::from(query.layer()));
                if query.written_only()
                    || !query.cause().is_blank()
                    || !query.deduced().is_blank()
                    || (layer.is_some() && at.is_none())
                {
                    return None;
                }
                // A read of a relation some rule derives reads its attribute
                // concept. A read of an entry of a keyed collection some rule
                // concludes entries of reads the collection's, at the key the
                // entry's attribute names, or at each key where a variable
                // attribute reads any entry: the key the premise splitting it
                // off binds, which the collection's read binds instead.
                let (relation, key) = match query.the() {
                    Term::Constant(the) => {
                        let relation = The::from(Relation::try_from(the.clone()).ok()?);
                        if derived(&relation) {
                            if collections || layer.is_some() {
                                return None;
                            }
                            (relation, None)
                        } else {
                            let (collection, key) = query.collection()?;
                            if !derived(&collection) {
                                return None;
                            }
                            (collection, Some(Term::Constant(Value::String(key?))))
                        }
                    }
                    Term::Variable {
                        name: Some(name), ..
                    } => {
                        let at = at?;
                        let (collection, _) = query.collection()?;
                        if !derived(&collection) {
                            return None;
                        }
                        let (split, key) = key_split(body, self.conclusion(), at, name)?;
                        splits.extend(split);
                        (collection, Some(key))
                    }
                    _ => return None,
                };
                let value = if optional {
                    let kind = query
                        .is()
                        .kind()
                        .unwrap_or_else(|| Kind::from(Primitive::ALL))
                        .optional();
                    match query.is().name() {
                        Some(name) => Term::<Any>::typed_var(name, kind),
                        None => Term::blank(),
                    }
                } else {
                    query.is().clone()
                };
                let mut terms = Parameters::new();
                terms.insert("this".to_string(), query.of().clone().into());
                terms.insert(ConceptDescriptor::VALUE.to_string(), value);
                if let Some(key) = key {
                    terms.insert(The::key_operand(ConceptDescriptor::VALUE), key);
                }
                let mut attribute =
                    AttributeDescriptor::over(relation, "", query.cardinality(), None);
                if let layer @ Term::Constant(_) = query.layer() {
                    attribute = attribute.in_layer(layer.clone());
                }
                if let Some(layer) = layer {
                    attribute = attribute.in_layer(Term::var(LAYER));
                    terms.insert(LAYER.to_string(), layer);
                }
                let field = ConceptFieldDescriptor::required(attribute);
                Some(Proposition::Concept(ConceptQuery {
                    terms,
                    predicate: ConceptDescriptor::of_attribute(&field),
                }))
            };
        let mut rewritten = false;
        let mut premises: Vec<Option<Premise>> = Vec::with_capacity(body.len());
        for (at, premise) in body.iter().enumerate() {
            let replacement = match premise {
                Premise::Assert(Proposition::Attribute(query)) => {
                    read(query, false, Some(at)).map(Premise::Assert)
                }
                Premise::Assert(Proposition::OptionalAttribute(query)) => {
                    read(query.query(), true, None).map(Premise::Assert)
                }
                Premise::Unless(Negation(Proposition::Attribute(query))) => {
                    read(query, false, None).map(|concept| Premise::Unless(Negation(concept)))
                }
                Premise::Assert(Proposition::Concept(query)) => through_collection(query, derived)
                    .map(|query| Premise::Assert(Proposition::Concept(query))),
                Premise::Unless(Negation(Proposition::Concept(query))) => {
                    through_collection(query, derived)
                        .map(|query| Premise::Unless(Negation(Proposition::Concept(query))))
                }
                _ => None,
            };
            rewritten |= replacement.is_some();
            premises.push(Some(replacement.unwrap_or_else(|| premise.clone())));
        }
        for split in splits {
            premises[split] = None;
        }
        let premises: Vec<Premise> = premises.into_iter().flatten().collect();
        if !rewritten {
            return Ok(None);
        }
        // A selecting rule folds its ranked fields; the rewritten body
        // binds the same variables, so the folds carry over as they are.
        let reduce: Vec<(String, ReduceSpec)> = self
            .analysis
            .reduce
            .iter()
            .map(|entry| (entry.field.clone(), ReduceSpec::from(entry)))
            .collect();
        if !self.is_shaped()
            && let Some(writes) = self.writes()
        {
            return compile_writes_internal::<Self>(writes.clone(), premises).map(Some);
        }
        compile_selective::<Self>(self.conclusion().clone(), premises, reduce).map(Some)
    }

    /// The checked `reduce` clause entries, in head-field order.
    /// Empty for a plain rule.
    pub fn reduce(&self) -> &[ReduceEntry] {
        &self.analysis.reduce
    }

    /// The runtime fold for a reducing rule: the [`Reduce`] over the
    /// *derived* grouping fields (`this` plus every head field not in
    /// the reduce clause) and the checked entries. `None` for a
    /// plain rule.
    pub fn reducer(&self) -> Option<Reduce> {
        if self.analysis.reduce.is_empty() {
            return None;
        }
        let reduced = |name: &str| self.analysis.reduce.iter().any(|entry| entry.field == name);
        let mut groups: Vec<String> = iter::once("this".to_string())
            .chain(
                self.conclusion()
                    .with()
                    .keys()
                    .filter(|name| !reduced(name))
                    .map(String::from),
            )
            .collect();
        // What it concludes is in the layer its body binds, so it folds each
        // layer by itself.
        for layer in self
            .concluded()
            .iter()
            .filter_map(|field| field.descriptor().layer())
        {
            if let Some(layer) = layer.name()
                && !reduced(layer)
                && !groups.iter().any(|group| group == layer)
            {
                groups.push(layer.to_string());
            }
        }
        // A fold runs over the distinct combinations of what the head names:
        // within a group, whose other fields are one, what the folds name.
        let entries = self.analysis.reduce.clone();
        let folded: BTreeSet<String> = entries
            .iter()
            .flat_map(|entry| iter::once(&entry.input).chain(&entry.by).chain(&entry.with))
            .filter_map(|term| term.name().map(String::from))
            .collect();
        Some(Reduce::new(groups, entries).over(folded))
    }

    /// Returns the conclusion predicate for this rule.
    pub fn conclusion(&self) -> &ConceptDescriptor {
        &self.analysis.conclusion
    }

    /// Returns this rule's analysis (narrowed premises, inferred
    /// types, dependency graph).
    pub fn analysis(&self) -> &AnalyzedRule {
        &self.analysis
    }

    /// Plan this rule's premises against a scope, producing a concrete
    /// execution plan ([`Conjunction`]) ordered for the given bindings.
    /// Reuses the analysis-inferred types; planning never re-infers.
    pub fn plan(&self, scope: &Environment) -> Conjunction {
        self.planned(self.planner(), scope)
    }

    /// The planner of this rule's body.
    fn planner(&self) -> Planner {
        Planner::with_types(self.analysis.premises.clone(), self.analysis.types.clone())
            .concluding()
    }

    /// Plan this rule's body with `planner`, in a scope that binds the
    /// entity asked about, if any. A rule with one entity concludes about
    /// it as `this`. The heads of any other share the body, each about an
    /// entity of its own, so a row is left out for a head where that head
    /// is read ([`Recall`](crate::recall::Recall)).
    fn planned(&self, planner: Planner, scope: &Environment) -> Conjunction {
        let planned = match self.writes().filter(|_| !self.is_shaped()) {
            Some(writes) => {
                let subjects: Vec<&str> = writes
                    .assert
                    .iter()
                    .filter_map(|write| write.of.name())
                    .collect();
                planner.plan_about(scope, Given::Entities(&subjects), false)
            }
            None => planner.plan_about(scope, Given::Entities(&["this"]), true),
        };
        planned
            .expect("an analyzed rule is plannable by construction")
            .made_by(|| self.maker())
    }

    /// Whose the premises of this rule are, where no other says which rules
    /// it was split or rewritten from.
    pub fn maker(&self) -> Maker {
        let maker = Maker::held_as(self.compiled_identity().as_slice(), &self.analysis);
        match self.writes().filter(|_| !self.is_shaped()) {
            None => maker.about("this"),
            // The rows of one body are about a thing only where every write
            // is of the same.
            Some(writes) => {
                let mut subjects = writes.assert.iter().map(|write| write.of.name());
                match subjects.next().flatten() {
                    Some(first) if subjects.all(|other| other == Some(first)) => maker.about(first),
                    _ => maker,
                }
            }
        }
    }

    /// [`plan`](Self::plan), for a caller that narrows the variables in
    /// `ranged` by a range. See [`Planner::with_ranged`].
    pub fn plan_ranged(&self, scope: &Environment, ranged: &Environment) -> Conjunction {
        self.planned(self.planner().with_ranged(Some(ranged.clone())), scope)
    }

    /// Returns an iterator over the required operand names of this
    /// rule's conclusion.
    pub fn required_operands(&self) -> impl Iterator<Item = String> + '_ {
        self.conclusion().required_operands()
    }
    /// Returns the names of the parameters for this rule.
    pub fn parameters(&self) -> impl Iterator<Item = String> + '_ {
        self.conclusion().required_operands()
    }

    /// Creates a rule application by binding the provided terms to this rule's parameters.
    /// Validates that all required parameters are provided and returns an error if the
    /// application would be invalid.
    pub fn apply(&self, parameters: Parameters) -> Result<Proposition, TypeError> {
        self.conclusion().apply(parameters)
    }

    /// Converts this compiled rule back into a serializable [`DeductiveRuleDescriptor`].
    ///
    /// Reconstructs the `when`/`unless` split from the analyzed premises.
    pub fn descriptor(&self) -> DeductiveRuleDescriptor {
        match &self.analysis.authored {
            Some(authored) => self.describe(&authored.premises, &authored.reduce),
            None => self.describe(&self.analysis.premises, &self.analysis.reduce),
        }
    }

    /// This rule in its canonical spelling (see
    /// [`canonical`](crate::rule::canonical)): locals renamed by the
    /// body's structure and premises sorted, the same for every way
    /// of writing the body. Its encoding is what the rule's identity
    /// hashes. `None` for a folding rule, which is no set of writes: its
    /// canonical spelling is the descriptor of its concept's head, as
    /// [`definition`](Self::definition) is `None` for it.
    pub fn canonical_descriptor(&self) -> Option<DeduceDescriptor> {
        let identity = self.canonical_spelling();
        let writes = identity.writes.as_ref()?;
        let mut descriptor = DeduceDescriptor::new(writes.assert.clone(), &identity.premises);
        descriptor.deduce.needs = identity.needs.clone();
        Some(descriptor)
    }

    /// A folding rule in its canonical spelling, in the descriptor of one
    /// concept's head: the only form its folds have.
    fn canonical_folding(&self) -> DeductiveRuleDescriptor {
        let identity = self.canonical_spelling();
        let (when, unless) = split(&identity.premises);
        DeductiveRuleDescriptor {
            description: None,
            deduce: identity.conclusion.clone().expect(FOLDING),
            when,
            unless,
            reduce: identity.reduce.iter().cloned().collect(),
        }
    }

    /// This rule as its author spelled it, as a set of writes; `None`
    /// for a folding rule.
    pub fn definition(&self) -> Option<DeduceDescriptor> {
        let writes = self.writes()?;
        let (premises, writes) = match &self.analysis.authored {
            Some(authored) => (
                &authored.premises,
                authored.writes.as_deref().unwrap_or(writes),
            ),
            None => (&self.analysis.premises, writes),
        };
        let mut descriptor = DeduceDescriptor::new(writes.assert.clone(), premises);
        descriptor.deduce.needs = self.analysis.needs().to_vec();
        Some(descriptor)
    }

    /// The head's spelling: what the identity leaves out. Two rules of
    /// one identity under different field names plan and remember
    /// their bodies under different variables, so what is keyed by
    /// identity is keyed by this as well. It is each field's name with
    /// the relation the field reads, and the operands beside them: two
    /// heads using one set of names for different attributes bind those
    /// names from different premises, so the names alone do not say
    /// which plan is theirs.
    pub fn spelling(&self) -> Vec<u8> {
        let mut hasher = blake3::Hasher::new();
        let mut fields: Vec<(String, String)> = self
            .conclusion()
            .with()
            .iter()
            .map(|(name, field)| (name.to_string(), field.the().to_string()))
            .collect();
        // A head of writes that is no concept's names its operands in its
        // writes, not in the concept it is shown as.
        if !self.is_shaped()
            && let Some(writes) = self.writes()
        {
            for (_, write) in writes.iter() {
                fields.push((write.variables().join(" "), write.the().to_string()));
            }
        }
        fields.sort();
        for (name, relation) in &fields {
            for part in [name.as_bytes(), relation.as_bytes()] {
                hasher.update(&(part.len() as u64).to_be_bytes());
                hasher.update(part);
            }
        }
        for name in self.conclusion().sorted_operands().iter() {
            hasher.update(&(name.len() as u64).to_be_bytes());
            hasher.update(name.as_bytes());
        }
        hasher.finalize().as_bytes()[..8].to_vec()
    }

    /// This rule re-headed onto `target`, a concept of the same
    /// attributes under other field names: the body's variables
    /// renamed onto the target's operands, so a caller binding the
    /// target's names reaches the head. `None` when the fields do not
    /// pair up one to one by attribute, and `Ok(None)` as well when
    /// nothing needs renaming.
    pub fn respelled(&self, target: &ConceptDescriptor) -> Result<Option<Self>, TypeError> {
        use rename::{Rename, fresh_name, rename_premises, variables};

        // A head of writes that is no concept's has no fields to respell.
        if !self.is_shaped() {
            return Ok(None);
        }

        let Some(mut map) = names_onto(self.conclusion(), target).filter(|map| !map.is_empty())
        else {
            return Ok(None);
        };
        let premises = &self.analysis.premises;
        let taken = variables(premises);
        let targets: BTreeSet<&String> = map.values().collect();
        let mut aside = Rename::new();
        for variable in &taken {
            if targets.contains(variable) && !map.contains_key(variable) {
                let fresh = fresh_name(variable, &taken, &map);
                aside.insert(variable.clone(), fresh);
            }
        }
        map.extend(aside);
        let premises = rename_premises(premises, &map)?;
        let reduce: BTreeMap<String, ReduceSpec> = self
            .analysis
            .reduce
            .iter()
            .map(|entry| {
                let field = map
                    .get(&entry.field)
                    .cloned()
                    .unwrap_or_else(|| entry.field.clone());
                let mut spec = ReduceSpec::from(entry);
                spec.of = rename::rename_term(&spec.of, &map);
                (field, spec)
            })
            .collect();
        let respelled =
            compile_selective::<Self>(target.clone(), premises, reduce.into_iter().collect())?;
        // It is the rule it was, whatever its fields are called, and what
        // reports it names the one that is stored.
        Ok(Some(match &self.analysis.definition {
            Some(definition) => respelled.defined_as(definition.clone()),
            None => respelled,
        }))
    }

    fn describe(&self, premises: &[Premise], reduce: &[ReduceEntry]) -> DeductiveRuleDescriptor {
        let mut when = Vec::new();
        let mut unless = Vec::new();

        for premise in premises {
            match premise {
                Premise::Assert(proposition) => when.push(proposition.clone()),
                Premise::Unless(Negation(proposition)) => unless.push(proposition.clone()),
            }
        }

        DeductiveRuleDescriptor {
            description: None,
            deduce: self.conclusion().clone(),
            when,
            unless,
            reduce: reduce
                .iter()
                .map(|entry| (entry.field.clone(), ReduceSpec::from(entry)))
                .collect(),
        }
    }

    /// This rule's identity, when it took its canonical spelling as it
    /// compiled: every rule its writer compiles. `None` for a concept's
    /// own rule, which the engine builds for every concept a query reads
    /// and which takes its spelling only when [`this`](Self::this) asks.
    /// What keys a plan, a memo or the order rules are installed in by a
    /// rule's identity on every read asks this, and leaves such a rule
    /// unkeyed, as a rule the engine writes for itself always was.
    pub fn compiled_identity(&self) -> Option<Entity> {
        self.analysis.canonical.as_ref()?;
        Some(self.this())
    }

    /// What this rule's plans are cached by: its identity and spelling.
    /// `None` for a rule with no identity, which is planned each time.
    pub(crate) fn plan_key(&self) -> Option<(Entity, Vec<u8>)> {
        // The engine's own spelling names the variables a plan is over, which
        // the definition does not: a rule as written and the same one as read
        // name them differently.
        if self.analysis.canonical.as_ref()?.is_later() {
            // Its variables are the definition's. Those of a head are too, but
            // for the ones it renames, which go by the write it is of.
            let (rule, at) = match self.origin() {
                Some(origin) => (&origin.rule, format!("head {}", origin.at)),
                None => (self, String::new()),
            };
            let named = rule.analysis.definition.as_ref()?;
            return Some((named.entity().clone(), at.into_bytes()));
        }
        Some((self.identity(), self.spelling()))
    }

    /// The rule's canonical spelling, which its identity hashes and its
    /// body stores: taken as it compiled, or on first ask, with its
    /// identity, for a rule the engine writes for itself.
    fn canonical_spelling(&self) -> &Identity {
        match &self.analysis.canonical {
            Some(spelled) => spelled.identity(),
            None => (self.named().deferred.as_ref()).expect(DEFERRED).identity(),
        }
    }

    /// Whether the rule's deferred spelling was taken.
    #[cfg(test)]
    pub(crate) fn spelled(&self) -> bool {
        self.analysis.canonical.is_none() && self.identity.is_set()
    }

    /// The rule's identity, spelling it canonically first if it was not
    /// as it compiled.
    fn identity(&self) -> Entity {
        self.named().entity.clone()
    }

    /// What names the rule, taken once: the spelling a rule compiled
    /// without, and the identity its spelling hashes to.
    fn named(&self) -> &Named {
        self.identity.get_or_init(|| {
            let analysis = &self.analysis;
            let deferred = match &analysis.canonical {
                Some(_) => None,
                None => {
                    let canonical = spell(
                        &analysis.conclusion,
                        &analysis.premises,
                        analysis.writes(),
                        &analysis.reduce,
                    )
                    .expect(DEFERRED);
                    Some(Arc::new(canonical.spelled))
                }
            };
            let spelling = analysis
                .canonical
                .as_ref()
                .or(deferred.as_ref())
                .expect(DEFERRED)
                .identity();
            let reference = match &spelling.writes {
                Some(writes) => reference::writes_rule(
                    "deduce",
                    writes,
                    &spelling.premises,
                    &spelling.needs,
                    &spelling.label,
                ),
                None => reference::rule(
                    "deduce",
                    spelling.conclusion.as_ref().expect(FOLDING),
                    &spelling.premises,
                    &spelling.reduce,
                ),
            }
            .expect(SPELLED);
            Named {
                deferred,
                entity: identity::entity("rule:", reference),
                definition: OnceLock::new(),
            }
        })
    }

    /// Whether this rule's body is what was stored under `entity`:
    /// `entity` is its identity. Bytes stored under any other entity
    /// are forged, corrupt, or a rule an earlier release stored under
    /// the hash of its bytes, which stays inert until
    /// `Branch::migrate` re-installs it under its identity.
    pub fn stored_as(&self, entity: &Entity) -> bool {
        self.this() == *entity
    }

    /// The rule stored as `value`, its definition, under the entity that
    /// names it.
    pub fn restore(value: &Value) -> Result<Self, body::BodyError> {
        let undecodable = |reason: String| body::BodyError::Undecodable(reason);
        let named = NamedDefinition::of(value).map_err(|error| undecodable(error.to_string()))?;
        match named.lower() {
            Ok(Lowered::Deduce(rule)) => Ok(*rule),
            Ok(_) => Err(undecodable("it is not a rule that deduces".to_string())),
            Err(error) => Err(body::BodyError::IllTyped(error.to_string())),
        }
    }

    /// The entity the release before this one stored this rule under, beside
    /// the body [`encode`](Self::encode) gives.
    pub fn earlier_identity(&self) -> Entity {
        self.identity()
    }

    /// The source this head was split from, when it was.
    pub fn origin(&self) -> Option<&Origin> {
        self.origin.as_deref()
    }

    /// The layer the write this head concludes spells (`in:`), when it
    /// spells one: a constant, or a variable of the body. `None` for a
    /// write naming no layer.
    pub(crate) fn write_layer(&self) -> Option<&Term<Entity>> {
        match self.origin() {
            Some(origin) => match origin.rule.writes() {
                Some(writes) => writes.assert.get(origin.at).and_then(Write::layer),
                None => origin
                    .rule
                    .concluded()
                    .get(origin.at)
                    .and_then(|field| field.descriptor().layer()),
            },
            None => self
                .concluded()
                .first()
                .and_then(|field| field.descriptor().layer()),
        }
    }

    /// The layer the head names where it can be none: a blank, or a variable
    /// the body binds to values none of which is an entity. A rule whose head
    /// names one would conclude nothing.
    pub fn misplaced(&self) -> Option<&Term<Entity>> {
        let layers = self.concluded().into_iter();
        let mut layers = layers.filter_map(|field| field.descriptor().layer());
        layers.find(|layer| match layer {
            Term::Constant(value) => !matches!(value, Value::Entity(_)),
            Term::Variable { name: None, .. } => true,
            Term::Variable {
                name: Some(name), ..
            } => {
                let bound = self.analysis.types.get(name);
                bound.is_some_and(|bound| !bound.primitive_part().contains(crate::Type::Entity))
            }
        })
    }

    /// This rule, which was compiled with no spelling, taking that of `writes`
    /// from its premises on first ask.
    pub(crate) fn spelled_later(mut self, writes: Writes) -> Self {
        let analysis = Arc::make_mut(&mut self.analysis);
        let premises = analysis.premises.clone();
        analysis.canonical = Some(Arc::new(CanonicalSpelling::later(writes, premises)));
        self
    }

    /// Whether this rule was read from its definition, whose variables it runs
    /// under.
    pub(crate) fn is_as_defined(&self) -> bool {
        let analysis = &self.analysis;
        let later = (analysis.canonical.as_ref()).is_some_and(|spelled| spelled.is_later());
        later && analysis.definition.is_some()
    }

    /// This rule marked as a head split from `origin`.
    pub(crate) fn with_origin(mut self, origin: Origin) -> Self {
        self.origin = Some(Arc::new(origin));
        self
    }

    /// Bytes identifying this rule within one process: its content
    /// address when it has one ([`plan_key`](Self::plan_key)); else the
    /// address of its analysis, which every clone shares. A memo keyed by
    /// this never confuses two rules, and a built-in rule without an
    /// encodable body still has a key.
    pub fn memo_key(&self) -> Vec<u8> {
        match self.plan_key() {
            Some((entity, key)) => [entity.to_string().into_bytes(), key].concat(),
            None => (Arc::as_ptr(&self.analysis) as usize)
                .to_le_bytes()
                .to_vec(),
        }
    }

    /// Whether `other` is this rule: the same content address when both
    /// have one, else structural equality. Two hydrations of one stored
    /// body are not always equal, because analysis records its
    /// narrowings in a hash-map-dependent order, so a rule set
    /// deduplicates by this rather than by `==`.
    pub fn same(&self, other: &DeductiveRule) -> bool {
        if Arc::ptr_eq(&self.analysis, &other.analysis) {
            return true;
        }
        match (self.compiled_identity(), other.compiled_identity()) {
            (Some(a), Some(b)) => a == b,
            _ => self == other,
        }
    }

    /// Whether this rule is `other` itself, or a clone of it: told without
    /// an identity being computed.
    pub(crate) fn shares_analysis(&self, other: &DeductiveRule) -> bool {
        Arc::ptr_eq(&self.analysis, &other.analysis)
    }

    /// This rule's stored body: its canonical spelling in the current
    /// [body format](crate::rule::body), the same bytes for every
    /// spelling of the rule, so a rule's body is found by encoding the
    /// rule. Every rule that compiles has one: each premise it can hold,
    /// a direct attribute read included, has a spelling.
    ///
    /// [`decode`](Self::decode) reads back the body of every rule an
    /// author can write. It refuses some of a rule the engine builds to
    /// read by ([`selecting`](Self::selecting), [`heads`](Self::heads)),
    /// which no author can: one that folds a field by its `pick`, or that
    /// reads one relation into two fields. No store holds such a body: a
    /// commit reads every rule body back, and refuses what does not read.
    pub fn encode(&self) -> Vec<u8> {
        let spelling = self.canonical_spelling();
        if let Some(writes) = &spelling.writes {
            let body = Borrowed::new(
                RuleKind::Deductive,
                writes,
                &spelling.premises,
                &spelling.needs,
                &spelling.label,
            );
            return body::encode_writes(&body).expect(SPELLED);
        }
        let holds_pattern = pattern::held(self.analysis.premises()).is_some();
        body::encode(holds_pattern, &self.canonical_folding()).expect(SPELLED)
    }

    /// The rule's body in a canonical spelling that tells apart whatever
    /// answers differently, encoded: what names something by what a rule
    /// answers. The same bytes for every order of the premises, every
    /// naming of the variables and either way of writing an equality.
    ///
    /// It is not what the identity hashes: an identity holds a number
    /// constant of a premise as the value it is, so `1` and `1.0` spell
    /// one rule, whose stored body ([`encode`](Self::encode)) keeps the
    /// types it was written with, in the order they were written in where
    /// nothing else tells two premises apart. A number a head writes is
    /// the value it is here too. `None` for a folding rule, and for one
    /// too symmetric to be labelled so.
    pub fn exact_spelling(&self) -> Option<Vec<u8>> {
        let spelling = self.canonical_spelling();
        exact_writes(spelling.writes.as_ref()?, &spelling.premises).ok()
    }

    /// The entity this rule is stored under: the name of its definition,
    /// `deduce:1:` and the base58 of the reference of that value. Two bodies
    /// that differ only in what their locals are called or in the order of
    /// their premises are one rule. A rule that no definition says is stored
    /// nowhere, and goes by its hash (`rule:…`).
    pub fn this(&self) -> Entity {
        match self.named_definition() {
            Some(named) => named.entity().clone(),
            None => self.identity(),
        }
    }

    /// The value this rule is stored as under [`this`](Self::this): its
    /// definition. For a rule an engine evaluates and no branch stores it is
    /// what a query it is laid over holds
    /// ([`read_unstored`](Self::read_unstored)), which on a branch is no rule.
    pub fn stored(&self) -> Value {
        match self.named_definition() {
            Some(named) => named.value().clone(),
            None => Value::Bytes(self.encode()),
        }
    }

    /// Rebuild a rule from a stored body, in this release's format or an
    /// earlier one. A body in the current format gives the rule in its
    /// canonical spelling. `Err` carries a human-readable reason: the
    /// body did not decode, or its descriptor did not compile.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        Self::read(bytes).map_err(|error| error.to_string())
    }

    /// [`decode`](Self::decode), saying which way it failed: the bytes
    /// decode to no descriptor, or the descriptor does not compile.
    pub fn read(bytes: &[u8]) -> Result<Self, body::BodyError> {
        Self::read_stamped(body::Stamp::of(bytes))
    }

    /// The rule an engine evaluates and no branch stores
    /// ([`unstored`](Self::unstored)) that [`stored`](Self::stored) gave
    /// `bytes` for: a query it is laid over reads it from them. Also the rule
    /// an earlier release stored as them, whether or not a definition says it.
    /// `None` where they hold none.
    pub fn read_unstored(bytes: &[u8]) -> Option<Self> {
        Self::read_undefined(body::Stamp::of(bytes)).ok()?.ok()
    }

    /// [`read`](Self::read) of a body whose [`Stamp`](body::Stamp) the
    /// caller has read, which holds the bytes it was read from.
    pub fn read_stamped(stamp: body::Stamp<'_>) -> Result<Self, body::BodyError> {
        let defined = |rule: Self| rule.defined();
        Self::read_undefined(stamp)?
            .and_then(defined)
            .map_err(|error| body::BodyError::IllTyped(error.to_string()))
    }

    /// [`read_stamped`](Self::read_stamped), before the rule's definition is
    /// taken: what decoding failed on, or else what compiling did.
    fn read_undefined(stamp: body::Stamp<'_>) -> Result<Result<Self, TypeError>, body::BodyError> {
        // A body in the format of a set of writes holds a `deduce` of
        // writes; one in an earlier format a concept under `deduce`,
        // which is the set of writes of its fields.
        let compiled = if stamp.format() == Some(body::WRITES_FORMAT) {
            let descriptor: DeduceDescriptor =
                body::decode_stamped(stamp).map_err(body::BodyError::Undecodable)?;
            descriptor.compile_undefined()
        } else {
            let descriptor: DeductiveRuleDescriptor =
                body::decode_stamped(stamp).map_err(body::BodyError::Undecodable)?;
            body::check_shaped(stamp, descriptor.when.iter().chain(&descriptor.unless))
                .map_err(body::BodyError::Undecodable)?;
            descriptor.compile_unstored()
        };
        if let Ok(rule) = &compiled {
            body::check_pattern(stamp, || pattern::held(rule.analysis.premises()))
                .map_err(body::BodyError::Undecodable)?;
        }
        Ok(compiled)
    }

    /// This rule's source map (see [`source`](crate::rule::source)): the
    /// names a report about its stored body prints, as its author wrote
    /// them, read from the rule as it was written ([`Authored`], or the
    /// analysis where the written spelling is the working one) against the
    /// canonical labelling of that spelling. The labelling is not kept: it
    /// is taken again here, and only for a rule whose head names a layer
    /// variable that is no layer ([`misplaced`](Self::misplaced)), the one
    /// name a report prints; it is checked to spell the rule's identity, so
    /// the map names what the stored body holds. `None` for every other
    /// rule, and for one decoded from a current body, which holds no name
    /// as written.
    ///
    /// [`Authored`]: crate::rule::analyzer::Authored
    pub fn source_map(&self) -> Option<SourceMap> {
        self.misplaced()?;
        let analysis = &*self.analysis;
        // One that no definition says is stored nowhere, and has no body a
        // map would describe.
        analysis.definition.as_ref()?;
        let authored = analysis.authored.as_deref();
        let writes = authored
            .and_then(|authored| authored.writes.as_deref())
            .or(analysis.writes());
        let printed = source::printed(&analysis.conclusion, writes);
        if printed.is_empty() {
            return None;
        }
        let numbers = Definition::try_from(self).ok()?.numbers().ok()?;
        SourceMap::of_labels(&numbers.into_iter().collect(), &printed)
    }

    /// This rule's canonical spelling: the variables named as its stored
    /// body names them.
    pub(crate) fn canonical_identity(&self) -> &Identity {
        self.canonical_spelling()
    }
}

/// The canonical spelling of a rule concluding `conclusion` from
/// `premises`, by `writes` or the folds of `reduce`: what a rule the
/// engine writes for itself takes on first ask, and what a source map is
/// read against.
fn spell(
    conclusion: &ConceptDescriptor,
    premises: &[Premise],
    writes: Option<&Writes>,
    reduce: &[ReduceEntry],
) -> Result<Canonical, TypeError> {
    match writes {
        Some(writes) => canonicalize_writes(writes, premises),
        None if reduce.is_empty() => {
            canonicalize_writes(&Writes::of_concept(conclusion, Polarity::Assert), premises)
        }
        None => {
            let reduce: Vec<(String, ReduceSpec)> = reduce
                .iter()
                .map(|entry| (entry.field.clone(), ReduceSpec::from(entry)))
                .collect();
            canonicalize(conclusion, premises, &reduce)
        }
    }
}

/// A rule written against a concept is serialized as that concept's
/// descriptor, as it always was; any other, and one needing a relation
/// derived, which that descriptor has no place for, as its set of writes.
impl Serialize for DeductiveRule {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.definition() {
            Some(definition) if !self.is_shaped() || !self.analysis.needs().is_empty() => {
                definition.serialize(serializer)
            }
            _ => self.descriptor().serialize(serializer),
        }
    }
}

/// A deductive rule as it is read: a set of writes under `deduce`, or
/// one concept's head.
#[derive(Deserialize)]
#[serde(untagged)]
enum Spelled {
    Writes(DeduceDescriptor),
    Concept(DeductiveRuleDescriptor),
}

impl<'de> Deserialize<'de> for DeductiveRule {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match Spelled::deserialize(deserializer)? {
            Spelled::Writes(definition) => definition.compile(),
            Spelled::Concept(definition) => definition.compile(),
        }
        .map_err(D::Error::custom)
    }
}

impl Display for DeductiveRule {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        fmt_rule_schema(self.conclusion(), f)
    }
}

/// How the keyed read at `at` in `body`, whose attribute is the variable
/// `name`, binds the key it reads at: the premise splitting the attribute
/// into its domain and its key, by its place in `body`, and the key's
/// term; no premise and a blank key where nothing splits it. `None` where
/// anything else reads the attribute, so that a read of the collection,
/// which binds the key and not the attribute, would leave it unbound.
fn key_split(
    body: &[Premise],
    conclusion: &ConceptDescriptor,
    at: usize,
    name: &str,
) -> Option<(Option<usize>, Term<Any>)> {
    if conclusion.operands().any(|operand| operand == name) {
        return None;
    }
    let mut split = None;
    for (index, premise) in body.iter().enumerate() {
        let parameters = premise.parameters();
        if index == at || !parameters.iter().any(|(_, term)| term.name() == Some(name)) {
            continue;
        }
        let Premise::Assert(Proposition::Formula(FormulaQuery::AttributeParts(_))) = premise else {
            return None;
        };
        let splits = parameters.get("of").and_then(Term::name) == Some(name)
            && parameters.get("domain").is_none_or(Term::is_blank);
        if split.is_some() || !splits {
            return None;
        }
        split = Some((index, parameters.get("name")?.clone()));
    }
    Some(match split {
        Some((index, key)) => (Some(index), key),
        None => (None, Term::blank()),
    })
}

/// Lower a concept's fields into the body premises of its implicit
/// rule: one scan (or left-join) per field, plus a conjoined target
/// premise per concept-typed field. Shared by
/// `From<&ConceptDescriptor>` and [`DeductiveRule::variants`].
fn concept_premises(concept: &ConceptDescriptor) -> Vec<Premise> {
    selecting_premises(concept, &|_| None)
}

/// Lower a concept's fields into the body premises of its selecting
/// rule. A field that `derived` gives a relation or a keyed collection for
/// is read through the [attribute
/// concept](ConceptDescriptor::of_attribute) over that, so the field
/// sees stored and derived values alike; every other field is a scan
/// (or left-join) over stored facts, as in the implicit rule.
///
/// An optional field over a derived attribute reads the attribute
/// concept set-widened: the premise's value term admits `Nothing`, and
/// [`ConceptQuery`](crate::concept::query::ConceptQuery) yields one
/// `Absent` row for an entity no row matched.
fn selecting_premises(
    concept: &ConceptDescriptor,
    derived: &dyn Fn(&ConceptFieldDescriptor) -> Option<The>,
) -> Vec<Premise> {
    let mut premises = Vec::new();
    for (name, field) in concept.with().iter() {
        premises.extend(field_premises(name, field, derived(field)));
    }
    premises
}

/// The premises by which a concept's rule reads one field: through the
/// attribute concept over `derived` where that is given, else from stored
/// facts, plus the key projection of a collection and the conformance of a
/// concept-typed field. A field over one relation is given the keyed
/// collection that is an entry of where it reads the entry through it.
fn field_premises(
    name: &str,
    field: &ConceptFieldDescriptor,
    derived: Option<The>,
) -> Vec<Premise> {
    use crate::type_system::ConceptRef;

    let mut premises = Vec::new();

    let this = Term::<Entity>::var("this");

    {
        if let Some(derived) = derived {
            // An optional field reads the attribute concept set-widened:
            // its value term admits `Nothing`, which the concept query
            // honours by yielding one `Absent` row where no row matched.
            let kind = match (
                field.descriptor().content_type().map(Kind::from),
                field.conforms(),
            ) {
                (Some(kind), Some(target)) => Some(
                    kind.with_conformance(ConceptRef(target.this().to_string()))
                        .expect("a conforming field is entity-valued by construction"),
                ),
                (kind, _) => kind,
            };
            // A field that declares a selective aggregator reads every
            // claim of the relation into a variable of its own, which the
            // selecting rule folds into the field with the aggregator
            // (see `selective_reduce`).
            let bound = match field.pick() {
                Some(_) => claim_variable(name),
                None => name.to_string(),
            };
            let value = match (kind, field.is_optional()) {
                (Some(kind), true) => Term::<Any>::typed_var(&bound, kind.optional()),
                (Some(kind), false) => Term::<Any>::typed_var(&bound, kind),
                (None, true) => Term::<Any>::typed_var(&bound, Kind::from(Primitive::ANY)),
                (None, false) => Term::var(&bound),
            };
            let mut terms = Parameters::new();
            terms.insert("this".to_string(), Term::<Any>::var("this"));
            terms.insert(ConceptDescriptor::VALUE.to_string(), value.clone());
            if let Some(layer) = field.descriptor().layer().and_then(Term::name) {
                terms.insert(layer.to_string(), Term::<Any>::var(layer));
            }
            let key = match (field.the(), &derived) {
                (The::Relation(relation), The::Collection { .. }) => {
                    The::holding(&relation.into()).map(|(_, key)| Term::Constant(key.into()))
                }
                (The::Collection { .. }, _) => Some(Term::var(The::key_operand(name))),
                _ => None,
            };
            if let Some(key) = key {
                terms.insert(The::key_operand(ConceptDescriptor::VALUE), key);
            }
            let predicate = if derived == *field.the() {
                ConceptDescriptor::of_attribute(field)
            } else {
                let read = field.descriptor().clone().from_entries_of(derived);
                ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(read))
            };
            premises.push(Premise::Assert(Proposition::Concept(ConceptQuery {
                terms,
                predicate,
            })));
            if let Some(target) = field.conforms() {
                let mut terms = Parameters::new();
                terms.insert("this".to_string(), value);
                premises.push(Premise::Assert(Proposition::Concept(ConceptQuery {
                    terms,
                    predicate: target.clone(),
                })));
            }
            return premises;
        }
        // The value term stays scalar in both cases; the
        // associative layer never carries optionality. A
        // required field lowers to a plain scan (a missing fact
        // filters the row out); an optional field lowers to a
        // `OptionalAttributeQuery` left-join, which set-widens at the
        // projection: `this` is bound by the required fields, so
        // a miss yields one row with the slot bound to
        // `Binding::Absent`.
        //
        // A concept-typed field's slot additionally carries the
        // conformance refinement, and the constraint itself is
        // enforced structurally: the target concept is conjoined
        // as a premise over the field's variable below.
        let kind = match (field.content_type().map(Kind::from), field.conforms()) {
            (Some(kind), Some(target)) => Some(
                kind.with_conformance(ConceptRef(target.this().to_string()))
                    .expect("a conforming field is entity-valued by construction"),
            ),
            (kind, _) => kind,
        };
        let value = match kind {
            Some(kind) => Term::<Any>::typed_var(name, kind),
            None => Term::var(name),
        };

        // The scan reads under the field's cardinality: the newest
        // claim under one, every claim under many; a field that
        // declares an aggregate, the one claim of each cell it elects.
        // It reads the claims written under the relation alone
        // (`deduced: false`): what rules deduce into it is gathered
        // beside it, by the rules the concept read installs.
        let scanned = Some(field.descriptor().cardinality());
        let layer = field
            .descriptor()
            .layer()
            .cloned()
            .unwrap_or_else(Term::blank);
        let premise: Premise = if field.is_optional() {
            let query = OptionalAttributeQuery::new(
                field.the().term(name),
                this.clone(),
                value.clone(),
                Term::blank(),
                scanned,
            )
            .with_layer(layer.clone())
            .with_deduced(Term::from(false));
            match field.ranking() {
                Some(ranking) => query.ranked(ranking).into(),
                None => query.into(),
            }
        } else {
            let query = AttributeQuery::new(
                field.the().term(name),
                this.clone(),
                value.clone(),
                Term::blank(),
                scanned,
            )
            .with_layer(layer)
            .with_deduced(Term::from(false));
            match field.ranking() {
                Some(ranking) => query.ranked(ranking).into(),
                None => query.into(),
            }
        };
        premises.push(premise);

        // A keyed collection's scan binds the whole attribute
        // (`domain/key`) to an internal variable; the author-facing
        // key is its name half, projected onto the field's key
        // operand. One entry, one row, `(key, value)` bound flat.
        if let The::Collection { .. } = field.the() {
            let mut parts = Parameters::new();
            parts.insert("of".to_string(), Term::var(The::attribute_variable(name)));
            parts.insert("domain".to_string(), Term::blank());
            parts.insert("name".to_string(), Term::var(The::key_operand(name)));
            premises.push(
                AttributeParts::apply(parts)
                    .expect("attribute-parts operands are well-formed by construction")
                    .into(),
            );
        }

        // Conformance is "facts exist", not a property of the
        // scalar, so it desugars to the target concept applied
        // to the field's entity: the row survives only when the
        // target entity satisfies the concept. Only `this` is
        // projected; the target's own fields stay internal to
        // the premise.
        if let Some(target) = field.conforms() {
            let mut terms = Parameters::new();
            terms.insert("this".to_string(), value);
            premises.push(Premise::Assert(Proposition::Concept(ConceptQuery {
                terms,
                predicate: target.clone(),
            })));
        }
    }

    premises
}

impl From<&ConceptDescriptor> for DeductiveRule {
    fn from(concept: &ConceptDescriptor) -> Self {
        compile_concept::<Self>(concept.clone(), concept_premises(concept), Vec::new())
            .expect("Concept should compile")
    }
}

/// The variable a field that declares a selective aggregator reads its relation's
/// claims into when rules derive the relation: the selecting rule folds
/// it into the field.
fn claim_variable(field: &str) -> String {
    format!("{field}/claim")
}

/// The folds by which a selecting rule reads the fields that read a
/// derived relation and declare a selective aggregator: each field is
/// the claim its aggregator chooses among the relation's stored and
/// derived claims.
fn selective_reduce(
    concept: &ConceptDescriptor,
    derived: &dyn Fn(&ConceptFieldDescriptor) -> Option<The>,
) -> Vec<(String, ReduceSpec)> {
    concept
        .with()
        .iter()
        .filter(|(_, field)| derived(field).is_some())
        .filter_map(|(name, field)| {
            let ranking = field.ranking()?;
            Some((
                name.to_string(),
                ReduceSpec::selective(
                    ranking.aggregate,
                    Term::var(claim_variable(name)),
                    ranking.listed,
                ),
            ))
        })
        .collect()
}

impl DeductiveRule {
    /// The rule by which `concept` selects its rows: every field that
    /// `derived` gives what rules derive for, its relation or the keyed
    /// collection its relation is an entry of ([`The::holding`]), is read
    /// through the attribute concept over that, and every other field
    /// from stored facts. With nothing derived this is the concept's
    /// implicit rule.
    pub fn selecting(
        concept: &ConceptDescriptor,
        derived: &dyn Fn(&ConceptFieldDescriptor) -> Option<The>,
    ) -> Result<Self, TypeError> {
        let reduce = selective_reduce(concept, derived);
        if reduce.is_empty() {
            compile_concept::<Self>(
                concept.clone(),
                selecting_premises(concept, derived),
                Vec::new(),
            )
        } else {
            compile_concept::<Self>(
                concept.clone(),
                selecting_premises(concept, derived),
                reduce,
            )
        }
    }

    /// Whether the body binds at most one row per `this`. Every premise
    /// it asserts reads a concept of an entity already determined (`this`,
    /// or a value an earlier such read bound) under cardinality one for
    /// every field, so each read yields one row. A negation, a comparison
    /// and a type said of a value only remove rows. An equality with one side determined
    /// adds none, and determines its other side. Anything else (a formula,
    /// a many read, a read keyed by another variable, an equality with
    /// neither side determined) may yield several, and the body is not
    /// single-valued.
    pub fn single_valued(&self) -> bool {
        let mut determined: BTreeSet<&str> = BTreeSet::from(["this"]);
        let mut pending: Vec<&ConceptQuery> = Vec::new();
        let mut equalities: Vec<&Equality> = Vec::new();
        for premise in self.analysis().premises() {
            match premise {
                Premise::Assert(Proposition::Concept(query)) => pending.push(query),
                Premise::Assert(Proposition::Constraint(constraint)) => match constraint {
                    Constraint::Equality(equality) => equalities.push(equality),
                    Constraint::TypeOf(_)
                    | Constraint::LessThan(_)
                    | Constraint::AtMost(_)
                    | Constraint::GreaterThan(_)
                    | Constraint::AtLeast(_) => {}
                    Constraint::Coalesce(_)
                    | Constraint::StartsWith(_)
                    | Constraint::Partition(_) => {
                        return false;
                    }
                },
                Premise::Unless(_) => {}
                _ => return false,
            }
        }
        loop {
            let before = pending.len() + equalities.len();
            equalities.retain(|equality| {
                // A side is known when it builds one value: it holds no
                // blank, and each of its variables is determined. The other
                // side then unifies with that value in at most one way.
                let known = |side: &pattern::Pattern| {
                    !side.has_blank()
                        && side
                            .variables()
                            .iter()
                            .all(|name| determined.contains(name))
                };
                if !known(&equality.this) && !known(&equality.is) {
                    return true;
                }
                determined.extend(equality.this.variables());
                determined.extend(equality.is.variables());
                false
            });
            let mut index = 0;
            while index < pending.len() {
                let query = pending[index];
                let keyed = query.terms.get("this").is_some_and(|term| {
                    term.is_constant() || term.name().is_some_and(|name| determined.contains(name))
                });
                if !keyed {
                    index += 1;
                    continue;
                }
                let single = query.predicate.with().iter().all(|(_, field)| {
                    !field.is_optional()
                        && field.descriptor().cardinality() == Cardinality::One
                        && !matches!(field.the(), The::Collection { .. })
                });
                if !single || query.widens() {
                    return false;
                }
                for (name, term) in query.terms.iter() {
                    if name != "this"
                        && let Some(variable) = term.name()
                    {
                        determined.insert(variable);
                    }
                }
                pending.swap_remove(index);
            }
            if pending.is_empty() && equalities.is_empty() {
                return true;
            }
            if pending.len() + equalities.len() == before {
                return false;
            }
        }
    }

    /// This rule re-headed onto `concept`: its body, with the variables of
    /// the head fields it shares with the concept renamed to the concept's
    /// field names, joined with stored scans of the concept's other
    /// fields. This is the concept's exact evaluation when the rule is
    /// the only source of those attributes and nothing is stored under
    /// them. `None` when the heads share no attribute, when the fields
    /// over a relation the rule derives do not pair up one to one (two
    /// fields over one relation, on either side, or one read under another
    /// type or cardinality than it is written; one read under no type is
    /// answered by a head of a type that holds no number), when a shared field is
    /// optional on either side (an optional concept field admits entities
    /// the rule derives nothing for), or when the rule folds.
    ///
    /// `None` too when the re-headed body does not compile, whatever the
    /// reason: this is a shortcut, and a read without one takes the rules'
    /// own evaluation, so nothing a stored rule holds can fail a read here.
    pub fn covering(&self, concept: &ConceptDescriptor) -> Option<Self> {
        use rename::{Rename, fresh_name, rename_premises, variables};
        use std::collections::BTreeSet;

        // A head of writes that is no concept's is read through its
        // writes, each its own relation.
        if !self.reduce().is_empty() || !self.is_shaped() {
            return None;
        }
        // The body holds a number it writes into fields of several types as
        // none of them reads it.
        if self.analysis.several.is_some() {
            return None;
        }
        // A head in the layer its body binds concludes nothing where that is
        // a channel, which the body's rows do not say of themselves.
        let bound = |field: &ConceptFieldDescriptor| {
            let layer = field.descriptor().layer();
            layer.is_some_and(|layer| layer.name().is_some())
        };
        if self
            .conclusion()
            .with()
            .iter()
            .any(|(_, field)| bound(field))
        {
            return None;
        }
        // A field read in a variable layer (`in: ?where`) asks each row's
        // layer, which the cover cannot give: as its head the field would
        // write into the layer its body binds `?where` to, and the body
        // binds it nowhere, so such a rule is refused (see
        // `TypeError::RequiredBindings`). The read takes the rules' own
        // evaluation, which gives a deduced row the layer it lies in.
        if concept.with().iter().any(|(_, field)| bound(field)) {
            return None;
        }
        let premises: Vec<Premise> = self.analysis().premises().cloned().collect();
        let taken = variables(&premises);
        let targets: BTreeSet<String> = concept.operands().collect();

        let mut map = Rename::new();
        let mut shared: Vec<&str> = Vec::new();
        // The rule's own operands that stand for a concept field, under
        // either name: these are never captured variables.
        let mut kept: BTreeSet<String> = BTreeSet::from(["this".to_string()]);
        // The head fields a concept field stands for already.
        let mut paired: BTreeSet<&str> = BTreeSet::new();
        // The fields read under no type, each with the type of the head's.
        let mut typed: Vec<(&str, ValueType)> = Vec::new();
        let heads: Vec<(&str, &ConceptFieldDescriptor, Reach)> = self
            .conclusion()
            .with()
            .iter()
            .map(|(name, head)| (name, head, Reach::of(head.the())))
            .collect();
        for (name, field) in concept.with().iter() {
            let reach = Reach::of(field.the());
            let mut deriving = heads.iter().filter(|(_, _, head)| head.overlaps(&reach));
            let Some(&(mine, head, _)) = deriving.next() else {
                continue;
            };
            // One row of the body gives each head field one value, so the
            // body is the concept's answer only where the fields pair up
            // one to one. A relation the rule writes from two of its
            // fields has the values of both, a relation the concept reads
            // in two of its fields gives each of them a value of its own,
            // and one read under another type or cardinality than the
            // rule writes is not the head's field at all. The concept
            // selects each attribute of such a read instead.
            let whole = |kind: &ValueType| {
                use ValueType::{Boolean, Bytes, Entity, String, Symbol};
                matches!(kind, Boolean | Bytes | Entity | String | Symbol)
            };
            let narrowed = match field.content_type() {
                None => head.content_type().filter(whole),
                Some(_) => None,
            };
            let same = same_attribute(head, field)
                || (narrowed.is_some()
                    && head.the() == field.the()
                    && head.cardinality() == field.cardinality());
            if deriving.next().is_some() || !same || !paired.insert(mine) {
                return None;
            }
            // Read under no type, it answers every value there is, and the
            // rule's are those of the head's type. A number, and what may hold
            // one, is left out: the head gives one as its type has it, which
            // its body does not.
            if let Some(kind) = narrowed {
                typed.push((name, kind));
            }
            // A concept field the rule derives is exact only when it is
            // required: an optional one admits entities the rule derives
            // nothing for, which the rule's body never yields. Nor does the
            // body say which layer a row lies in, so a field naming one
            // layer is not its answer either.
            if field.is_optional() || head.is_optional() || field.descriptor().layer().is_some() {
                return None;
            }
            shared.push(name);
            kept.insert(mine.to_string());
            if let The::Collection { .. } = field.the() {
                kept.insert(The::key_operand(mine));
            }
            if mine != name {
                map.insert(mine.to_string(), name.to_string());
                if let The::Collection { .. } = field.the() {
                    map.insert(The::key_operand(mine), The::key_operand(name));
                }
            }
        }
        if shared.is_empty() {
            return None;
        }
        // A body variable named like a concept operand it does not stand
        // for would be captured: move it aside.
        for variable in &taken {
            if targets.contains(variable) && !kept.contains(variable) {
                let fresh = fresh_name(variable, &taken, &map);
                map.insert(variable.clone(), fresh);
            }
        }

        let mut body = rename_premises(&premises, &map).ok()?;
        for (name, kind) in typed {
            let kind = Kind::from(kind).required();
            body.push(Premise::Assert(Proposition::Constraint(
                Constraint::TypeOf(TypeOf::new(Term::<Any>::var(name), kind)),
            )));
        }
        for (name, field) in concept.with().iter() {
            if shared.contains(&name) {
                if let Some(target) = field.conforms() {
                    let mut terms = Parameters::new();
                    terms.insert("this".to_string(), Term::<Any>::var(name));
                    body.push(Premise::Assert(Proposition::Concept(ConceptQuery {
                        terms,
                        predicate: target.clone(),
                    })));
                }
            } else {
                body.extend(field_premises(name, field, None));
            }
        }
        let covering = compile_internal::<Self>(concept.clone(), body).ok()?;
        // What it reports names the rule that is stored.
        Some(match &self.analysis.definition {
            Some(definition) => covering.defined_as(definition.clone()),
            None => covering,
        })
    }
}

/// The premises split into the descriptor's `when` and `unless`.
fn split(premises: &[Premise]) -> (Vec<Proposition>, Vec<Proposition>) {
    let mut when = Vec::new();
    let mut unless = Vec::new();
    for premise in premises {
        match premise {
            Premise::Assert(proposition) => when.push(proposition.clone()),
            Premise::Unless(Negation(proposition)) => unless.push(proposition.clone()),
        }
    }
    (when, unless)
}

/// What each operand of `own` whose name differs is called in `target`,
/// their fields paired one to one by attribute; `None` where they do not
/// pair so.
pub(crate) fn names_onto(
    own: &ConceptDescriptor,
    target: &ConceptDescriptor,
) -> Option<rename::Rename> {
    let mut unpaired: Vec<(&str, &ConceptFieldDescriptor)> = own.with().iter().collect();
    let mut names = rename::Rename::new();
    for (name, field) in target.with().iter() {
        let index = unpaired.iter().position(|(_, mine)| {
            same_attribute(mine, field) && mine.is_optional() == field.is_optional()
        })?;
        let (mine, _) = unpaired.remove(index);
        if mine != name {
            names.insert(mine.to_string(), name.to_string());
            if matches!(field.the(), The::Collection { .. }) {
                names.insert(The::key_operand(mine), The::key_operand(name));
            }
        }
    }
    unpaired.is_empty().then_some(names)
}

/// Whether two fields are the same attribute: the same relation,
/// cardinality and content type, which is what an attribute's identity
/// hashes.
pub(crate) fn same_attribute(a: &ConceptFieldDescriptor, b: &ConceptFieldDescriptor) -> bool {
    a.the() == b.the() && a.cardinality() == b.cardinality() && a.content_type() == b.content_type()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attribute::AttributeDescriptor;
    use crate::attribute::Relation;
    use crate::attribute::query::AttributeQuery;
    use crate::constraint::{Coalesce, Constraint};
    use crate::corpus::{Entity, Type};
    use crate::proposition::Proposition;
    use crate::rule::analyzer::DependencyGraph;
    use crate::the;
    use crate::types::Any;
    use crate::{ConceptFieldDescriptor, Premise};

    /// Helper: an optional (set-widening) premise over the given
    /// attribute. Optionality is structural (a `OptionalAttributeQuery`
    /// left-join wrapping a scalar lookup), so this is how a test
    /// makes a variable's inferred kind admit `Nothing`.
    fn optional_premise(the: Term<Relation>, is: Term<Any>, cause: Term<Vec<u8>>) -> Premise {
        OptionalAttributeQuery::new(
            the,
            Term::<Entity>::var("this"),
            is,
            cause,
            Some(Cardinality::One),
        )
        .into()
    }

    /// A rule covers a concept only where the fields over the relations it
    /// derives pair up one to one: not where the concept reads one of them
    /// twice, where the rule writes one twice, or where a field reads one
    /// under another cardinality than the rule writes or another type, in
    /// either order of the names.
    #[dialog_common::test]
    fn it_covers_a_concept_only_where_the_fields_pair_up() {
        use serde_json::{Value as Json, json};

        let text = |the: &str| json!({ "the": the, "as": "text:", "cardinality": "many" });
        let one = |the: &str| json!({ "the": the, "as": "text:" });
        let any = |the: &str| json!({ "the": the, "cardinality": "many" });
        let covers = |head: Json, concept: Json| -> bool {
            let names: Vec<&String> = head.as_object().unwrap().keys().collect();
            let mut read = serde_json::Map::new();
            let mut terms = serde_json::Map::new();
            terms.insert("this".into(), json!({ "?": { "name": "this" } }));
            for name in names {
                let mut from = head[name].clone();
                from["the"] = json!(format!("x/{name}"));
                read.insert(name.clone(), from);
                terms.insert(name.clone(), json!({ "?": { "name": name } }));
            }
            let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
                "deduce": { "with": head },
                "when": [{ "assert": { "with": read }, "where": terms }]
            }))
            .expect("the rule parses");
            let concept: ConceptDescriptor =
                serde_json::from_value(json!({ "with": concept })).expect("the concept parses");
            descriptor
                .compile()
                .expect("the rule compiles")
                .covering(&concept)
                .is_some()
        };

        let v = || json!({ "v": text("y/v") });
        let two = || json!({ "a": text("y/v"), "b": text("y/v") });
        assert!(covers(v(), json!({ "p": text("y/v") })));
        assert!(covers(v(), json!({ "p": text("y/v"), "o": text("y/o") })));
        assert!(covers(
            json!({ "v": text("y/v"), "o": text("y/o") }),
            json!({ "o": text("y/v"), "v": text("y/o") })
        ));

        assert!(!covers(v(), two()));
        assert!(!covers(
            v(),
            json!({ "p": text("y/v"), "q": text("y/v"), "r": text("y/v") })
        ));
        assert!(!covers(two(), json!({ "p": text("y/v") })));
        assert!(!covers(two(), two()));
        // Read under no type, a head of a type that holds no number answers it.
        let number = json!({ "the": "y/v", "as": "integer:", "cardinality": "many" });
        assert!(covers(v(), json!({ "p": any("y/v") })));
        assert!(!covers(json!({ "v": number }), json!({ "p": any("y/v") })));
        assert!(!covers(json!({ "v": any("y/v") }), v()));
        for other in [one("y/v"), any("y/v")] {
            assert!(!covers(v(), json!({ "p": text("y/v"), "q": other })));
            assert!(!covers(v(), json!({ "p": other, "q": text("y/v") })));
        }
    }

    #[dialog_common::test]
    fn it_compiles_with_valid_premises() {
        let conclusion = ConceptDescriptor::try_from(vec![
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
        let this = Term::<Entity>::var("this");
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("user/name")),
                this.clone(),
                Term::var("name"),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
            AttributeQuery::new(
                Term::from(the!("user/age")),
                this,
                Term::var("age"),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let result = DeductiveRule::unstored(conclusion, premises);
        assert!(result.is_ok());
    }

    /// A successfully compiled rule retains its analysis (the
    /// dependency graph / SIPS and inferred types) rather than
    /// discarding it. The retained graph must match what the
    /// planner's ordered steps yield, confirming the analysis phase
    /// and the planned plan are consistent.
    #[dialog_common::test]
    fn it_retains_analysis_matching_planned_steps() {
        let conclusion = ConceptDescriptor::try_from(vec![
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
        let this = Term::<Entity>::var("this");
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("user/name")),
                this.clone(),
                Term::var("name"),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
            AttributeQuery::new(
                Term::from(the!("user/age")),
                this,
                Term::var("age"),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let rule = DeductiveRule::unstored(conclusion, premises).expect("rule compiles");

        let analysis = rule.analysis();
        assert_eq!(
            analysis.graph,
            DependencyGraph::from_premises(&analysis.premises),
            "retained graph must match the premises' dependency graph"
        );
    }

    /// A rule is stored as its canonical identity and as nothing else,
    /// not even the hash of its own bytes, the identity an earlier
    /// release gave it.
    #[dialog_common::test]
    fn it_is_stored_as_its_identity_alone() {
        use serde_json::json;
        let json = json!({
            "deduce": { "with": { "name": { "the": "org/employee-name", "as": "text:" } } },
            "when": [
                {
                    "assert": { "with": { "name": { "the": "org/person-name", "as": "text:" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "name": { "?": { "name": "name" } }
                    }
                }
            ]
        });
        let descriptor: DeductiveRuleDescriptor =
            serde_json::from_value(json).expect("descriptor parses");
        let rule = descriptor.compile().expect("rule compiles");
        let bytes = blake3::hash(&rule.encode()).as_bytes().to_vec();
        let legacy: Entity = format!("rule:{}", base58::ToBase58::to_base58(bytes.as_slice()))
            .parse()
            .expect("an entity");
        assert_ne!(legacy, rule.this(), "the byte hash is not the identity");
        assert!(rule.stored_as(&rule.this()));
        assert!(!rule.stored_as(&legacy));
        let other: Entity = "rule:forged".parse().expect("an entity");
        assert!(!rule.stored_as(&other));
    }

    /// A concept-bodied rule (the storable kind) has a deterministic,
    /// content-addressed `this()` — same body ⇒ same `rule:` entity
    /// across independent compilations, regardless of premise-term map
    /// iteration order. This is the plan-cache / storage key.
    #[dialog_common::test]
    fn it_has_a_deterministic_content_addressed_identity() {
        use serde_json::json;
        let json = json!({
            "deduce": { "with": { "name": { "the": "org/employee-name", "as": "text:" } } },
            "when": [
                {
                    "assert": { "with": { "name": { "the": "org/person-name", "as": "text:" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "name": { "?": { "name": "name" } }
                    }
                }
            ]
        });
        let build = || {
            let d: DeductiveRuleDescriptor =
                serde_json::from_value(json.clone()).expect("descriptor parses");
            d.compile().expect("rule compiles")
        };
        let a = build();
        let b = build();
        assert_eq!(a.this(), b.this(), "same rule body ⇒ same identity");
        assert_eq!(
            a.encode(),
            b.encode(),
            "dag-cbor encoding is stable across compilations"
        );
        assert!(
            a.this().to_string().starts_with("deduce:1:"),
            "identity names its definition, got {}",
            a.this()
        );
        // Round-trips through encode/decode.
        let decoded = DeductiveRule::decode(&a.encode()).expect("decodes");
        assert_eq!(decoded.this(), a.this(), "encode/decode preserves identity");
    }

    /// A premise that reads a collection and binds neither the key nor
    /// the value of its entries writes the entry as `{}`, and the body
    /// it is stored in reads back as the rule it was.
    #[dialog_common::test]
    fn it_decodes_a_body_that_reads_an_entry_with_its_key_and_value_blank() {
        use serde_json::json;
        let json = json!({
            "deduce": { "with": { "name": { "the": "org/employee-name", "as": "text:" } } },
            "when": [
                {
                    "assert": { "with": { "name": { "the": "org/person-name", "as": "text:" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "name": { "?": { "name": "name" } }
                    }
                },
                {
                    "assert": { "with": { "entry": {
                        "the": { "domain": "org.person", "keyed": "sequence" },
                        "as": "entity:"
                    } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "entry": { "the": { "?": {} }, "is": { "?": {} } }
                    }
                }
            ]
        });
        let descriptor: DeductiveRuleDescriptor =
            serde_json::from_value(json).expect("descriptor parses");
        let rule = descriptor.compile().expect("rule compiles");
        let bytes = rule.encode();
        assert_eq!(
            DeductiveRule::decode(&bytes).map(|decoded| (decoded.this(), decoded.encode())),
            Ok((rule.this(), bytes))
        );
    }

    #[dialog_common::test]
    fn it_rejects_unconstrained_fact() {
        let conclusion = ConceptDescriptor::try_from(vec![
            (
                "key",
                AttributeDescriptor::new(
                    the!("person/key"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "value",
                AttributeDescriptor::new(
                    the!("person/value"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
        ])
        .unwrap();
        let premises = vec![
            AttributeQuery::new(
                Term::var("the"),
                Term::var("user"),
                Term::var("value"),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        assert!(DeductiveRule::new(conclusion, premises).is_err());
    }

    #[dialog_common::test]
    fn it_rejects_unconstrained_relation() {
        let conclusion = ConceptDescriptor::try_from(vec![
            (
                "key",
                AttributeDescriptor::new(
                    the!("person/key"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "value",
                AttributeDescriptor::new(
                    the!("person/value"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
        ])
        .unwrap();

        // All terms are variables: no constants at all.
        // The planner should reject this at install time.
        let premises = vec![
            AttributeQuery::new(
                Term::var("the"),
                Term::var("user"),
                Term::var("value"),
                Term::var("cause"),
                None,
            )
            .into(),
        ];

        let result = DeductiveRule::new(conclusion, premises);
        assert!(
            result.is_err(),
            "Rule with fully unconstrained relation premise should fail at install time"
        );
    }

    #[dialog_common::test]
    fn it_rejects_unused_parameter() {
        let conclusion = ConceptDescriptor::try_from(vec![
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
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("user/name")),
                Term::var("this"),
                Term::var("name"),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let result = DeductiveRule::new(conclusion, premises);
        assert!(result.is_err());
        if let Err(TypeError::UnboundVariable { variable, .. }) = result {
            assert_eq!(variable, "age", "Should report 'age' as unbound");
        }
    }

    #[dialog_common::test]
    fn it_rejects_empty_premises() {
        let conclusion = ConceptDescriptor::try_from(vec![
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
        assert!(DeductiveRule::new(conclusion, vec![]).is_err());
    }

    #[dialog_common::test]
    fn it_compiles_with_chained_dependencies() {
        let conclusion = ConceptDescriptor::try_from(vec![
            (
                "key",
                AttributeDescriptor::new(
                    the!("result/key"),
                    "",
                    Cardinality::One,
                    Some(Type::Symbol),
                ),
            ),
            (
                "value",
                AttributeDescriptor::new(
                    the!("result/value"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
        ])
        .unwrap();
        let this = Term::<Entity>::var("this");
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("user/name")),
                this.clone(),
                Term::constant("jack".to_string()),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
            // Use ?key as the the variable
            // to ensure the conclusion parameter "key" gets bound.
            AttributeQuery::new(
                Term::var("key"),
                this,
                Term::var("value"),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let result = DeductiveRule::unstored(conclusion, premises);
        assert!(result.is_ok(), "Expected Ok, got: {:?}", result.err());
        assert_eq!(result.unwrap().analysis().premises.len(), 2);
    }

    #[dialog_common::test]
    fn it_rejects_mismatched_parameter_name() {
        let conclusion = ConceptDescriptor::try_from(vec![(
            "key",
            AttributeDescriptor::new(the!("result/key"), "", Cardinality::One, Some(Type::String)),
        )])
        .unwrap();

        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("user/name")),
                Term::<Entity>::var("this"),
                Term::var("key_var"),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
        ];

        let result = DeductiveRule::new(conclusion, premises);
        assert!(
            result.is_err(),
            "Should fail when variable name doesn't match parameter name"
        );
        if let Err(TypeError::UnboundVariable { variable, .. }) = result {
            assert_eq!(variable, "key", "Should report 'key' as unbound");
        }
    }

    #[dialog_common::test]
    fn it_rejects_negated_constraint_with_unbound_variable() {
        let conclusion = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        let name = Term::<String>::var("name");
        let z = Term::<String>::var("z");
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("person/name")),
                Term::<Entity>::var("this"),
                name.clone().into(),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
            // ?z is never bound by any premise; should fail to compile
            !name.is(z),
        ];

        let result = DeductiveRule::new(conclusion, premises);
        assert!(
            result.is_err(),
            "Should reject rule with negated constraint referencing unbound variable ?z"
        );
    }

    #[dialog_common::test]
    fn it_rejects_negated_constraint_with_unbound_variable_on_left() {
        let conclusion = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        let name = Term::<String>::var("name");
        let z = Term::<String>::var("z");
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("person/name")),
                Term::<Entity>::var("this"),
                name.clone().into(),
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
            // flipped: ?z (unbound) on the left, ?name (bound) on the right
            !z.is(name),
        ];

        let result = DeductiveRule::new(conclusion, premises);
        assert!(
            result.is_err(),
            "Should reject rule with negated constraint referencing unbound variable ?z (flipped)"
        );
    }

    /// Concept projection emits one scalar scan per `with`
    /// attribute. A concept with no `maybe` attributes produces no
    /// `Maybe` left-joins.
    #[dialog_common::test]
    fn from_concept_with_only_required_emits_required_premises() {
        let concept = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        let rule = DeductiveRule::from(&concept);

        let mut scans = 0;
        let mut maybes = 0;
        for premise in rule.analysis().premises.iter() {
            match premise {
                Premise::Assert(Proposition::Attribute(_)) => scans += 1,
                Premise::Assert(Proposition::OptionalAttribute(_)) => maybes += 1,
                _ => {}
            }
        }
        assert_eq!(scans, 1, "expected one scalar scan");
        assert_eq!(maybes, 0, "expected no Maybe left-joins");
    }

    /// Concept projection emits a scalar scan per required attribute
    /// and a `Maybe` left-join per optional attribute. The left-join
    /// wraps a *scalar* lookup; optionality is structural, not a
    /// property of the value term's kind.
    #[dialog_common::test]
    fn from_concept_with_optional_field_emits_maybe_left_join() {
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

        let rule = DeductiveRule::from(&concept);

        let mut scans = 0;
        let mut maybes = 0;
        for premise in rule.analysis().premises.iter() {
            match premise {
                Premise::Assert(Proposition::Attribute(_)) => scans += 1,
                Premise::Assert(Proposition::OptionalAttribute(query)) => {
                    assert!(
                        !query.is().is_optional(),
                        "the wrapped lookup's value term stays scalar"
                    );
                    maybes += 1;
                }
                _ => {}
            }
        }
        assert_eq!(scans, 1, "expected one scalar scan (name)");
        assert_eq!(maybes, 1, "expected one Maybe left-join (nickname)");
    }

    /// Entity locality: the implicit rule of a plain concept reads
    /// only `?this`'s facts; concept premises (conforming fields,
    /// variant negations) make a rule non-local.
    #[dialog_common::test]
    fn it_classifies_entity_locality() {
        let plain = ConceptDescriptor::try_from(vec![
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
        assert!(
            DeductiveRule::from(&plain).analysis().is_entity_local(),
            "attribute and optional premises over ?this are local"
        );

        let target = ConceptDescriptor::try_from(vec![(
            "badge",
            AttributeDescriptor::new(
                the!("employee/badge"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        let conforming = ConceptDescriptor::try_from(vec![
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
                "manager".to_string(),
                ConceptFieldDescriptor::conforming(
                    AttributeDescriptor::new(
                        the!("person/manager"),
                        "",
                        Cardinality::One,
                        Some(Type::Entity),
                    ),
                    target.clone(),
                )
                .unwrap(),
            ),
        ])
        .unwrap();
        assert!(
            !DeductiveRule::from(&conforming)
                .analysis()
                .is_entity_local(),
            "a concept premise reads another entity's facts"
        );
    }

    /// A deductive rule admits an `unless` premise: outside a
    /// dependency cycle it is stratified, and a rule closing a cycle
    /// through it is quarantined, so the rule compiles whatever program
    /// it later meets.
    #[dialog_common::test]
    fn it_admits_negation_in_a_deductive_rule() {
        use crate::negation::Negation;

        let conclusion = ConceptDescriptor::try_from(vec![(
            "handle",
            AttributeDescriptor::new(
                the!("contact/handle"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        let blocked = ConceptDescriptor::try_from(vec![(
            "blocked",
            AttributeDescriptor::new(
                the!("contact/blocked"),
                "",
                Cardinality::One,
                Some(Type::Boolean),
            ),
        )])
        .unwrap();

        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Entity>::var("this").into());
        terms.insert("blocked".to_string(), Term::blank());
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("user/email")),
                Term::<Entity>::var("this"),
                Term::var("handle"),
                Term::blank(),
                Some(Cardinality::One),
            )
            .into(),
            Premise::Unless(Negation(Proposition::Concept(ConceptQuery {
                terms,
                predicate: blocked,
            }))),
        ];
        let result = DeductiveRule::new(conclusion, premises);
        assert!(
            result.is_ok(),
            "a deductive rule admits an unless, got {result:?}"
        );
    }

    /// A `reduce` block is refused in a deductive rule an author
    /// writes: a computed value concluded into an attribute would
    /// compete with the claims stored there.
    #[dialog_common::test]
    fn it_refuses_reduce_in_a_deductive_rule() {
        use crate::reduce::{Aggregator, ReduceSpec};

        let conclusion = ConceptDescriptor::try_from(vec![(
            "total",
            AttributeDescriptor::new(the!("org/total"), "", Cardinality::One, None),
        )])
        .unwrap();
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("org/salary")),
                Term::<Entity>::var("this"),
                Term::var("salary"),
                Term::blank(),
                Some(Cardinality::Many),
            )
            .into(),
        ];
        let reduce = BTreeMap::from([(
            "total".to_string(),
            ReduceSpec::new(Aggregator::Sum, Term::var("salary")),
        )]);
        let result = DeductiveRule::with_reduce(conclusion, premises, reduce);
        assert!(
            matches!(result, Err(TypeError::ReduceInOpenRule { .. })),
            "a deductive rule admits no reduce, got {result:?}"
        );
    }

    /// A concept-typed field conjoins the target concept as a
    /// premise over the field's variable, and the field's slot kind
    /// carries the conformance refinement.
    #[dialog_common::test]
    fn from_concept_with_conforming_field_conjoins_target_premise() {
        use crate::type_system::ConceptRef;

        let target = ConceptDescriptor::try_from(vec![(
            "badge",
            AttributeDescriptor::new(
                the!("employee/badge"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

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
                "manager".to_string(),
                ConceptFieldDescriptor::conforming(
                    AttributeDescriptor::new(
                        the!("person/manager"),
                        "",
                        Cardinality::One,
                        Some(Type::Entity),
                    ),
                    target.clone(),
                )
                .expect("entity-valued attribute conforms"),
            ),
        ])
        .unwrap();

        let rule = DeductiveRule::from(&concept);

        let mut scans = Vec::new();
        let mut concepts = Vec::new();
        for premise in rule.analysis().premises.iter() {
            match premise {
                Premise::Assert(Proposition::Attribute(query)) => scans.push(query),
                Premise::Assert(Proposition::Concept(query)) => concepts.push(query),
                other => panic!("unexpected premise {other:?}"),
            }
        }
        assert_eq!(scans.len(), 2, "one scan per attribute");
        assert_eq!(concepts.len(), 1, "one conjoined target premise");

        let conformance = &concepts[0];
        assert_eq!(
            conformance.predicate.this(),
            target.this(),
            "the conjoined premise applies the target concept"
        );
        assert_eq!(
            conformance.terms.iter().count(),
            1,
            "only `this` is projected into the target"
        );
        let this = conformance.terms.get("this").expect("this bound");
        assert_eq!(this.name(), Some("manager"), "joins on the field variable");

        let manager_scan = scans
            .iter()
            .find(|scan| scan.is().name() == Some("manager"))
            .expect("manager scan present");
        let kind = manager_scan.is().kind().expect("typed slot");
        assert!(
            kind.refinement()
                .expect("conformance refinement stamped")
                .conforms
                .contains(&ConceptRef(target.this().to_string())),
            "the slot kind names the target concept"
        );
    }

    /// The degenerate "rule body binds only optionals" shape, at the
    /// concept layer: rejected by construction.
    ///
    /// A concept with zero required (`with`) attributes constrains
    /// nothing, so every entity would match it; a rule built from it
    /// would have a body of only optional premises (each yielding an
    /// Absent fallback on miss). This is unsound, and it is now
    /// *unconstructable*: `ConceptDescriptor::try_from` of an empty
    /// required set returns [`TypeError::EmptyConcept`], so the
    /// degenerate concept can never reach the rule compiler at all.
    /// Optional fields do not change this; only required ones count.
    ///
    /// (A required head bound *only* by an optional premise, the
    /// distinct shape where a `with` field exists but is fed from an
    /// optional source, is caught separately by
    /// `RequiredHeadFromOptional`; see
    /// `it_rejects_required_head_from_optional_premise`.)
    #[dialog_common::test]
    fn it_rejects_concept_with_no_required_attributes_by_construction() {
        // Empty required set: construction fails outright.
        let empty: Vec<(&str, AttributeDescriptor)> = Vec::new();
        match ConceptDescriptor::try_from(empty) {
            Err(TypeError::EmptyConcept) => {}
            other => panic!("expected EmptyConcept, got {other:?}"),
        }
    }

    /// A required-only concept carries no optional fields; building
    /// with an optional field flags exactly that field optional.
    #[dialog_common::test]
    fn optional_field_is_flagged_optional() {
        let concept = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        assert!(
            concept.with().iter().all(|(_, field)| !field.is_optional()),
            "no optional fields by default"
        );

        let with_optional = ConceptDescriptor::try_from(vec![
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

        let optional: Vec<&str> = with_optional
            .with()
            .iter()
            .filter(|(_, field)| field.is_optional())
            .map(|(name, _)| name)
            .collect();
        assert_eq!(optional, vec!["nickname"], "one optional field installed");
    }

    /// A conclusion variable bound only by an optional attribute
    /// query carries `Nothing` in its meet. Required heads cannot
    /// accept that: the rule could produce an Absent value in a
    /// required slot. Reject.
    #[dialog_common::test]
    fn it_rejects_required_head_from_optional_premise() {
        let conclusion = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        // Bind ?name only through a left-join; the meet for ?name
        // includes Nothing.
        let premises = vec![optional_premise(
            Term::from(the!("user/name")),
            Term::var("name"),
            Term::var("cause"),
        )];
        let result = DeductiveRule::new(conclusion, premises);
        match result {
            Err(TypeError::RequiredHeadFromOptional { variable, .. }) => {
                assert_eq!(variable, "name");
            }
            other => panic!("expected RequiredHeadFromOptional, got {other:?}"),
        }
    }

    /// A conclusion variable bound by *both* an optional and a
    /// required premise (with a typed `is` slot) has the Nothing
    /// bit removed by the meet: at least one premise guarantees
    /// Present. Accept.
    #[dialog_common::test]
    fn it_accepts_required_head_when_inference_strips_nothing() {
        let conclusion = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        let this = Term::<Entity>::var("this");
        let typed_name: Term<Any> = Term::<String>::var("name").into();

        let premises = vec![
            // Left-join: contributes a slot type with Nothing.
            optional_premise(
                Term::from(the!("user/name")),
                Term::<String>::var("name").into(),
                Term::var("cause1"),
            ),
            // Required `is` term: contributes a slot type without Nothing.
            AttributeQuery::new(
                Term::from(the!("user/canonical-name")),
                this,
                typed_name,
                Term::var("cause2"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let result = DeductiveRule::unstored(conclusion, premises);
        assert!(
            result.is_ok(),
            "meet of Required + Optional strips Nothing, should compile (got {:?})",
            result.err()
        );
    }

    /// Symmetric case: an *untyped* Required premise paired with a
    /// typed Optional premise should also strip Nothing from the
    /// meet. The untyped Required contribution is "any present
    /// value" (`Primitive::ALL`), so intersected with
    /// `Optional<String>` (i.e. `{String, Nothing}`) the meet
    /// resolves to `{String}`: no Nothing. Rule compiles.
    #[dialog_common::test]
    fn it_accepts_untyped_required_paired_with_typed_optional() {
        let conclusion = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        let this = Term::<Entity>::var("this");

        let premises = vec![
            // Left-join (typed): contributes `{String, Nothing}`.
            optional_premise(
                Term::from(the!("user/name")),
                Term::<String>::var("name").into(),
                Term::var("cause1"),
            ),
            // Required with *untyped* `is` (Term::var without a
            // kind). Contributes "any present value" to the meet
            // via the None-content_type branch.
            AttributeQuery::new(
                Term::from(the!("user/canonical-name")),
                this,
                Term::<Any>::var("name"),
                Term::var("cause2"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let result = DeductiveRule::unstored(conclusion, premises);
        assert!(
            result.is_ok(),
            "untyped Required + typed Optional should compile (got {:?})",
            result.err()
        );
    }

    /// The `cause` slot of a `Maybe` left-join is set-widened in
    /// the schema (since the fallback row binds it to `Absent`). A
    /// rule where a required-head variable shares its name with
    /// such a cause is therefore rejected by the meet algebra.
    #[dialog_common::test]
    fn it_rejects_required_head_from_optional_cause() {
        // Conclusion has a required `mark` field expecting a
        // typed value (Bytes).
        let conclusion = ConceptDescriptor::try_from(vec![(
            "mark",
            AttributeDescriptor::new(the!("person/mark"), "", Cardinality::One, Some(Type::Bytes)),
        )])
        .unwrap();
        // The left-join's cause slot shares the name `?mark` with
        // the conclusion's required head; the meet's cause
        // contribution carries Nothing, so the required head sees
        // Optional.
        let premises = vec![optional_premise(
            Term::from(the!("user/name")),
            Term::var("name"),
            Term::<Vec<u8>>::var("mark"),
        )];
        let result = DeductiveRule::new(conclusion, premises);
        match result {
            Err(TypeError::RequiredHeadFromOptional { variable, .. }) => {
                assert_eq!(variable, "mark");
            }
            other => panic!("expected RequiredHeadFromOptional, got {other:?}"),
        }
    }

    /// The widening crosses the concept boundary: a required head
    /// bound only through an inner concept's *optional* field is
    /// rejected, because the concept's schema declares that the
    /// slot can deliver `Absent`.
    #[dialog_common::test]
    fn it_rejects_required_head_from_concept_optional_field() {
        let conclusion = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        let inner = ConceptDescriptor::try_from(vec![
            (
                "title".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/title"),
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
        terms.insert("this".to_string(), Term::var("this"));
        terms.insert("title".to_string(), Term::var("title"));
        // The outer head's required `name` is fed by the inner
        // concept's optional `nickname`; the meet admits Nothing.
        terms.insert("nickname".to_string(), Term::var("name"));
        let premises = vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: inner,
        }))];

        let result = DeductiveRule::new(conclusion, premises);
        match result {
            Err(TypeError::RequiredHeadFromOptional { variable, .. }) => {
                assert_eq!(variable, "name");
            }
            other => panic!("expected RequiredHeadFromOptional, got {other:?}"),
        }
    }

    /// A rule containing a malformed Coalesce (non-Optional source)
    /// is rejected at compile time. This is the regression test for
    /// validate-not-called: previously `Coalesce::validate` existed
    /// but no production path invoked it, so wire-format or
    /// raw-constructor mismatches silently passed.
    #[dialog_common::test]
    fn it_rejects_coalesce_with_non_optional_source() {
        let conclusion = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        let this = Term::<Entity>::var("this");
        let typed_name: Term<Any> = Term::<String>::var("name").into();

        // Source is a `Term<Any>` carrying `String` (not Optional<String>).
        let bad_source: Term<Any> = Term::<String>::var("source").into();
        let bad_coalesce = Coalesce::new(
            bad_source,
            Term::<Any>::constant("Anon".to_string()),
            typed_name.clone(),
        );

        let premises = vec![
            // Required premise so the rule has a chance of compiling
            // up to the coalesce-validation step.
            AttributeQuery::new(
                Term::from(the!("user/name")),
                this,
                typed_name,
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
            Premise::Assert(Proposition::Constraint(Constraint::Coalesce(bad_coalesce))),
        ];
        let result = DeductiveRule::new(conclusion, premises);
        match result {
            Err(TypeError::CoalesceTypeMismatch { .. }) => {}
            other => panic!("expected CoalesceTypeMismatch, got {other:?}"),
        }
    }

    fn compiled(json: serde_json::Value) -> DeductiveRule {
        let descriptor: DeductiveRuleDescriptor =
            serde_json::from_value(json).expect("a rule descriptor");
        descriptor.compile().expect("the rule compiles")
    }

    /// A body reading fields of `this`, and of an entity a read of `this`
    /// bound, each under `last`, binds one row per entity.
    #[dialog_common::test]
    fn a_body_keyed_by_this_under_last_is_single_valued() {
        let rule = compiled(serde_json::json!({
            "deduce": { "with": { "title": { "the": "member/title", "as": "text:" } } },
            "when": [
                {
                    "assert": { "with": { "group": { "the": "member/group", "as": "entity:" } } },
                    "where": { "this": { "?": { "name": "this" } }, "group": { "?": { "name": "group" } } }
                },
                {
                    "assert": { "with": { "name": { "the": "group/name", "as": "text:" } } },
                    "where": { "this": { "?": { "name": "group" } }, "name": { "?": { "name": "title" } } }
                }
            ]
        }));
        assert!(rule.single_valued());
    }

    /// A body that finds `this` as the value of another entity's field
    /// binds a row per such entity: several memberships of one person.
    #[dialog_common::test]
    fn a_body_keyed_by_another_entity_is_not_single_valued() {
        let rule = compiled(serde_json::json!({
            "deduce": { "with": { "role": { "the": "member/role", "as": "text:" } } },
            "when": [{
                "assert": { "with": {
                    "person": { "the": "membership/person", "as": "entity:" },
                    "role": { "the": "membership/role", "as": "text:" }
                }},
                "where": {
                    "this": { "?": { "name": "membership" } },
                    "person": { "?": { "name": "this" } },
                    "role": { "?": { "name": "role" } }
                }
            }]
        }));
        assert!(!rule.single_valued());
    }

    /// A comparison only removes rows, and an equality with a constant adds
    /// none, so a body with both still binds one row per entity.
    #[dialog_common::test]
    fn a_body_with_a_comparison_and_an_equality_is_single_valued() {
        let rule = compiled(serde_json::json!({
            "deduce": { "with": {
                "channel": { "the": "segment/channel", "as": "entity:" },
                "number": { "the": "segment/number", "as": "natural:" }
            }},
            "when": [
                {
                    "assert": { "with": {
                        "channel": { "the": "message/channel", "as": "entity:" },
                        "number": { "the": "message/number", "as": "natural:" }
                    }},
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "channel": { "?": { "name": "channel" } },
                        "number": { "?": { "name": "number" } }
                    }
                },
                {
                    "assert": "==",
                    "where": { "this": { "?": { "name": "channel" } }, "is": { "entity:": "channel:0" } }
                },
                { "assert": ">=", "where": { "of": { "?": { "name": "number" } }, "with": 10 } },
                { "assert": "<", "where": { "of": { "?": { "name": "number" } }, "with": 20 } }
            ]
        }));
        assert!(rule.single_valued());
    }

    /// An equality can determine the entity that a later read is keyed by:
    /// the read still yields one row.
    #[dialog_common::test]
    fn an_equality_can_determine_the_entity_of_a_read() {
        let rule = compiled(serde_json::json!({
            "deduce": { "with": { "title": { "the": "member/title", "as": "text:" } } },
            "when": [
                {
                    "assert": { "with": { "group": { "the": "member/group", "as": "entity:" } } },
                    "where": { "this": { "?": { "name": "this" } }, "group": { "?": { "name": "group" } } }
                },
                {
                    "assert": "==",
                    "where": { "this": { "?": { "name": "same" } }, "is": { "?": { "name": "group" } } }
                },
                {
                    "assert": { "with": { "name": { "the": "group/name", "as": "text:" } } },
                    "where": { "this": { "?": { "name": "same" } }, "name": { "?": { "name": "title" } } }
                }
            ]
        }));
        assert!(rule.single_valued());
    }

    /// An equality binds nothing new about how many rows the body has when
    /// its known side comes from a read that can yield several: the body
    /// stays not single-valued.
    #[dialog_common::test]
    fn an_equality_over_a_read_of_many_values_is_not_single_valued() {
        let rule = compiled(serde_json::json!({
            "deduce": { "with": { "tag": { "the": "item/label", "as": "text:" } } },
            "when": [
                {
                    "assert": { "with": { "tag": { "the": "item/tag", "as": "text:", "cardinality": "many" } } },
                    "where": { "this": { "?": { "name": "this" } }, "tag": { "?": { "name": "seen" } } }
                },
                {
                    "assert": "==",
                    "where": { "this": { "?": { "name": "tag" } }, "is": { "?": { "name": "seen" } } }
                }
            ]
        }));
        assert!(!rule.single_valued());
    }

    /// A composite side whose variables are all determined builds one value,
    /// so the other side unifies with it in at most one way and is
    /// determined too.
    #[dialog_common::test]
    fn an_equality_with_a_built_composite_is_single_valued() {
        let rule = compiled(serde_json::json!({
            "deduce": { "with": { "title": { "the": "card/title", "as": "text:" } } },
            "when": [
                {
                    "assert": { "with": { "title": { "the": "note/title", "as": "text:" } } },
                    "where": { "this": { "?": { "name": "this" } }, "title": { "?": { "name": "title" } } }
                },
                {
                    "assert": "==",
                    "where": {
                        "this": { "match": { "map": [
                            [{ "text:": "title" }, { "?": { "name": "title" } }]
                        ] } },
                        "is": { "?": { "name": "card" } }
                    }
                }
            ]
        }));
        assert!(rule.single_valued());
    }

    /// A read under cardinality many binds a row per value.
    #[dialog_common::test]
    fn a_body_reading_under_many_is_not_single_valued() {
        let rule = compiled(serde_json::json!({
            "deduce": { "with": { "tag": { "the": "item/label", "as": "text:" } } },
            "when": [{
                "assert": { "with": { "tag": { "the": "item/tag", "as": "text:", "cardinality": "many" } } },
                "where": { "this": { "?": { "name": "this" } }, "tag": { "?": { "name": "tag" } } }
            }]
        }));
        assert!(!rule.single_valued());
    }
}
