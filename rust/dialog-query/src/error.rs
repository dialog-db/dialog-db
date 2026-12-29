//! Error types for the query engine

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::error;
use std::fmt;

use crate::attribute::Keyed;
use crate::corpus::{CorpusTypeError, DialogCorpusError, Entity, Type, Value};
use crate::definition::BuildError;
pub use crate::environment::Environment;
use crate::premise::Premise;
pub use crate::proposition::Proposition;
use crate::reduce::Aggregator;
pub use crate::rule::Rule;
use crate::rule::collected::CollectedError;
pub use crate::rule::deductive::DeductiveRule;
use crate::rule::unsettled::UnsettledError;
use crate::selective::Selective;
use crate::term::Term;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::unmade::ValueLimit;
pub use thiserror::Error;

/// Errors that occur before query execution: during rule compilation, schema
/// validation, planning, and syntax parsing.
#[derive(Error, Debug, Clone, PartialEq)]
pub enum TypeError {
    /// Invalid decimal calculation.
    #[error("decimal: {0}")]
    Decimal(String),
    /// An inductive-rule definition carries both an `assert!` and a
    /// `retract!` head; exactly one is required.
    #[error("An inductive rule must have exactly one of `assert!` / `retract!`, not both")]
    ConflictingHead,

    /// An inductive-rule definition carries neither an `assert!` nor a
    /// `retract!` head.
    #[error("An inductive rule must have an `assert!` or `retract!` head")]
    MissingHead,

    /// A rule writes nothing: its head is an empty set of writes.
    #[error("A rule must write at least one fact")]
    NoWrites,

    /// A deductive rule retracts: a deduction holds while its match
    /// holds and is never kept, so retracting one does nothing.
    #[error("A deductive rule concludes facts and retracts none")]
    RetractInDeduction,

    /// A write folds its value where no write can: only a deductive
    /// rule's assertion folds, by `count` or into a `list` ordered by a
    /// position, of a relation that is no collection, in a layer it
    /// names.
    #[error("The write of {the} folds its value, which {reason}")]
    WriteFold {
        /// The relation written.
        the: String,
        /// Why the fold cannot be made.
        reason: String,
    },

    /// A write's term is not one a write can hold: the entity a write
    /// is about is a variable or an entity, and a key a variable or a
    /// text.
    #[error("The write of {the} holds {term} as its {slot}, which is no {expected}")]
    WriteTerm {
        /// The relation written.
        the: String,
        /// The slot: `of` or `key`.
        slot: String,
        /// What the slot holds.
        term: String,
        /// What it must be.
        expected: String,
    },

    /// Two assertions of one head write one cell of cardinality one
    /// (one relation, entity, key and layer) with values that are not
    /// one term: one match would write two values where the cell holds
    /// one.
    #[error("The writes of {the} about {of} hold {is} and {other}, and the cell holds one value")]
    ConflictingWrites {
        /// The relation written.
        the: String,
        /// The entity term both writes are about.
        of: String,
        /// The value of one write.
        is: String,
        /// The value of the other.
        other: String,
    },

    /// A write's key is missing or misplaced: a write into a keyed
    /// collection names the key of its entry, and a write of one
    /// relation names none.
    #[error("The write of {the} {reason}")]
    WriteKey {
        /// The relation written.
        the: String,
        /// What is wrong.
        reason: String,
    },

    /// A binding has the wrong type.
    #[error("Expected binding \"{binding}\" with {expected} type, instead got {actual}")]
    TypeMismatch {
        /// Name of the binding.
        binding: String,
        /// Expected type.
        expected: Type,
        /// Actual term provided.
        actual: Box<Term<Any>>,
    },

    /// A binding's term cannot inhabit the slot's kind (lattice type).
    #[error("Expected binding \"{binding}\" whose kind meets {expected}, instead got {actual}")]
    KindMismatch {
        /// Name of the binding.
        binding: String,
        /// The slot's kind.
        expected: Kind,
        /// Actual term provided.
        actual: Box<Term<Any>>,
    },

    /// A keyed collection field was asked to produce one fact.
    #[error(
        "Binding \"{binding}\" is the keyed collection {domain}: every \
         entry needs its own key, so it cannot take a single value"
    )]
    UnkeyedCollection {
        /// The binding's name.
        binding: String,
        /// The collection's domain.
        domain: String,
    },

    /// A collection entry's key has the wrong name shape for its
    /// collection.
    #[error(
        "Binding \"{binding}\" key {key:?} is not a valid {keyed:?} key for \
         collection {domain}"
    )]
    KeyShape {
        /// The binding's name.
        binding: String,
        /// The collection's domain.
        domain: String,
        /// The offending key.
        key: String,
        /// The collection's key kind.
        keyed: Keyed,
    },

    /// A required binding was not provided.
    #[error("Required binding \"{binding}\" was omitted")]
    OmittedRequirement {
        /// Name of the omitted binding.
        binding: String,
    },

    /// A required binding was given the blank wildcard.
    #[error("Required binding \"{binding}\" can not be blank")]
    BlankRequirement {
        /// Name of the blank binding.
        binding: String,
    },

    /// A fact selector has no constrained terms.
    #[error("Unconstrained fact selector")]
    UnconstrainedSelector,

    /// A concept declares no required (`with`) attributes. Such a
    /// concept constrains nothing about an entity, so every entity
    /// trivially matches it: the same degenerate shape as a concept
    /// with no attributes at all. Optional (`maybe`) attributes do
    /// not count: they widen results rather than constrain them. A
    /// concept must have at least one required attribute.
    #[error("Concept declares no required attributes; at least one `with` attribute is required")]
    EmptyConcept,

    /// A concept-typed field's attribute is not entity-valued. Only
    /// an entity can conform to a concept, so a field that declares
    /// `conforms` must have `Entity` as its value type.
    #[error(
        "Attribute \"{the}\" declares conformance to {concept} but its value type is \
         {actual:?}; a concept-typed field must be entity-valued"
    )]
    NonEntityConformance {
        /// The offending attribute selector.
        the: String,
        /// The target concept's URI.
        concept: String,
        /// The attribute's declared value type.
        actual: Option<Type>,
    },

    /// A concept-typed field is marked optional. An optional
    /// concept-typed field is a left-join over "edge exists AND the
    /// target conforms" — absence over a rule-derived (IDB)
    /// predicate — which requires stratification to evaluate
    /// soundly. Not supported yet; make the field required or drop
    /// the conformance.
    #[error(
        "Attribute \"{the}\" is both optional and concept-typed; optional conformance \
         (absence over a derived predicate) is not supported yet"
    )]
    OptionalConformance {
        /// The offending attribute selector.
        the: String,
    },
    /// A deductive rule carries a `reduce` block. A computed value is
    /// none of the claims it was computed from, so concluded into an
    /// attribute it would compete with the claims stored there; where
    /// it belongs is not settled, and until it is a deductive rule
    /// admits no fold. A concept field's `pick` chooses among a
    /// relation's claims instead.
    #[error("Rule {rule} is deductive and folds: a deductive rule admits no `reduce`")]
    ReduceInOpenRule {
        /// The offending rule.
        rule: Box<Rule>,
    },

    /// A concept field declares a selective aggregator its attribute
    /// cannot be read under.
    #[error("{the} cannot be read with `pick: {aggregate}`: {reason}")]
    SelectiveAggregate {
        /// The field's attribute selector.
        the: String,
        /// The selective aggregator it declares.
        aggregate: Selective,
        /// Why the attribute cannot be read under it.
        reason: String,
    },
    /// A keyed collection field is marked optional. A collection's
    /// key is projected by a formula over the matched attribute, and
    /// a formula filters an `Absent` input, so an optional collection
    /// could never yield the widened row it promises. A collection
    /// is already zero-or-more; leave it required.
    #[error(
        "collection field over {domain} is optional; a keyed collection is \
         zero-or-more already and cannot be widened"
    )]
    OptionalCollection {
        /// The collection's domain.
        domain: String,
    },

    /// A rule's premise binds a name its concept does not have: not its
    /// entity, a field, or a layer a field reads. A misspelled field.
    #[error("A premise binds \"{field}\", which its concept does not have")]
    UnknownField {
        /// The name the premise binds.
        field: String,
    },

    /// A rule declares a parameter that none of its premises use.
    #[error("Rule {rule} does not use parameter \"{parameter}\"")]
    UnusedParameter {
        /// The rule containing the unused parameter.
        rule: Box<Rule>,
        /// Name of the unused parameter.
        parameter: String,
    },

    /// A rule's conclusion references a variable that no premise binds.
    #[error("Rule {rule} does not bind variable \"{variable}\"")]
    UnboundVariable {
        /// The rule with the unbound variable.
        rule: Box<Rule>,
        /// Name of the unbound variable.
        variable: String,
    },

    /// A rule's conclusion references a required variable that is
    /// bound only by Optional (set-widened) premises: the rule
    /// could produce a row with the conclusion variable in Absent
    /// state, which a required head cannot accept. Nothing narrows
    /// implicitly: the author either coalesces the optional source
    /// with a fallback, or constrains the variable to a type that
    /// requires a value, which keeps the rows that have one.
    #[error(
        "Rule {rule}: field \"{variable}\" is optional but the conclusion requires a value. \
         Use coalesce(...) to provide a fallback, or constrain \"{variable}\" to a type that \
         requires a value (a type constraint, or binding it from a required premise)."
    )]
    RequiredHeadFromOptional {
        /// The offending rule.
        rule: Box<Rule>,
        /// Name of the optionally-bound head variable.
        variable: String,
    },

    /// A head field's declared type does not read every value the
    /// body can bind to the field's variable: an integer that may be
    /// negative into a natural field, a float that may have a
    /// fraction into an integer field, or a value of a type the field
    /// never holds. Narrow the variable in the body (a comparison such
    /// as `?n >= 0`, a rounding formula) or widen the field's type.
    #[error(
        "Rule {rule}: head field \"{field}\" is {declared}, but ?{variable} is {inferred}: {reason}{}",
        bound_by.as_ref().map(|premise| format!(" (bound by {premise})")).unwrap_or_default()
    )]
    HeadField {
        /// The offending rule.
        rule: Box<Rule>,
        /// The head field.
        field: String,
        /// The field's declared type.
        declared: Box<Kind>,
        /// The body variable the field is bound from.
        variable: String,
        /// The variable's body-inferred type.
        inferred: Box<Kind>,
        /// Why the field does not read it, and how to fix it.
        reason: String,
        /// The premise that gave the variable the shape the field
        /// does not read, when inference recorded one.
        bound_by: Option<String>,
    },

    /// An inductive rule writes a head field into a layer (`in:`) that
    /// is no entity: a blank, which names no layer, or a variable its
    /// body binds to values of which none is an entity, such as text
    /// naming a layer. A layer is an entity; bind the variable from an
    /// entity-typed field, or write the field in a constant layer.
    #[error(
        "Rule {rule}: head field \"{field}\" is written in {layer}, which {reason}; a layer is an entity"
    )]
    HeadLayer {
        /// The offending rule.
        rule: Box<Rule>,
        /// The head field.
        field: String,
        /// The layer term, as written: `?name`, or `_` for a blank.
        layer: String,
        /// Why that names no layer.
        reason: String,
    },

    /// A `Coalesce` constraint in this rule violates its type
    /// contract: its source must be set-widened (`Optional<α>`)
    /// and its `fallback` and `is` must each unify with `α`.
    #[error("Rule {rule} has an invalid Coalesce constraint: {reason}")]
    CoalesceTypeMismatch {
        /// The offending rule.
        rule: Box<Rule>,
        /// Human-readable reason for the mismatch.
        reason: String,
    },

    /// A set-widening (`maybe`) premise appears under `unless`. A
    /// left-join always yields a row for a bound entity (Present or
    /// the Absent fallback), so negating it filters every row and
    /// the rule is vacuously false. Negate the scalar lookup ("the
    /// entity has no such fact") or the concept instead.
    #[error(
        "Rule {rule} negates an optional (maybe) premise, which is always false. \
         Negate the scalar attribute lookup or the concept instead."
    )]
    NegatedOptional {
        /// The offending rule.
        rule: Box<Rule>,
    },

    /// A rule negates its own conclusion concept: a negative
    /// self-loop no stratification can order (the rule would derive
    /// a row exactly when it doesn't). Cycles through negation that
    /// span multiple rules are the global stratification pass's
    /// job; this is the local, always detectable case.
    #[error("Rule {rule} negates its own conclusion {concept}")]
    SelfNegation {
        /// The offending rule.
        rule: Box<Rule>,
        /// The conclusion concept's URI.
        concept: String,
    },

    /// A premise under `unless` that is more than one: a read or a formula
    /// that holds a pattern, or a read by a key it binds, runs as a read and
    /// what takes its value apart, and a negation is of one premise.
    #[error(
        "{premise} is negated: a read or a formula holding a pattern, or a read by a key it \
         binds, is more than one premise, and a negation is of one"
    )]
    NegatedPattern {
        /// The premise, as the engine writes one.
        premise: String,
    },

    /// Type inference over a rule's premises produced a
    /// contradiction (a variable appears in slots with conflicting
    /// kinds). The planner cannot proceed because the rule has no
    /// valid interpretation.
    #[error("Type inference failed: {reason}")]
    TypeInference {
        /// Human-readable description of the conflict, including
        /// the offending variable.
        reason: String,
    },

    /// A rule holds a formula or resolver the engine declares and another
    /// crate supplies ([`crate::supplied`]). A built-in formula is on
    /// every replica; one whose implementation comes from another crate
    /// is only where that crate is linked, and what it does would become
    /// part of what a stored rule means. It is asked in a
    /// [`PremiseQuery`](crate::query::PremiseQuery) alone.
    #[error(
        "A rule cannot hold \"{formula}\": its implementation is supplied from outside the \
         engine, only where that code is, and what it does would become part of what the stored \
         rule means; ask it in a premise query"
    )]
    SuppliedInRule {
        /// The formula's or resolver's name.
        formula: String,
    },

    /// A rule reads what a run of a set pattern took of each member
    /// anywhere but under a run of a set in what it concludes: see
    /// [`CollectedError`].
    #[error(transparent)]
    Collected(#[from] CollectedError),

    /// Two optional reads of a rule share a variable for the layer they read,
    /// and no other premise binds it: see [`UnsettledError`].
    #[error(transparent)]
    Unsettled(#[from] UnsettledError),

    /// An inductive rule has a premise that reads an attribute directly
    /// through a relation that is not a constant relation: a variable,
    /// or a constant of another type. A commit wakes an inductive rule
    /// by the relations its premises read, which are written down when
    /// the rule is installed, and such a read names none, so a write it
    /// would match could never wake the rule.
    #[error(
        "An inductive rule cannot read {premise}: the relation a premise reads directly must \
         be a constant, so that a write to it can wake the rule"
    )]
    UnnamedRelation {
        /// The premise, as it is displayed.
        premise: String,
    },

    /// A premise writes a map, a list or a set that is no value whatever its
    /// variables are bound to: it is past a limit one value is held to.
    #[error(
        "A premise writes a value {limit}, which no value may be: whatever its variables are \
         bound to, nothing would match it"
    )]
    Outgrown {
        /// The limit.
        limit: ValueLimit,
    },

    /// A premise query selects a variable none of its premises binds.
    #[error("The premise query selects \"{variable}\", which none of its premises binds")]
    UnselectedVariable {
        /// The variable.
        variable: String,
    },

    /// A concept's field is named `this`, the name its entity has in
    /// every query and rule, or `<field>/key`, the name the key of its
    /// collection field `<field>` has: the two would be one.
    #[error(
        "A concept field cannot be named \"{field}\": that is the name of the entity, or of a \
         collection field's key"
    )]
    ReservedField {
        /// The field.
        field: String,
    },

    /// A rule names a constant its stored body cannot carry: dag-cbor
    /// holds integers of at most 64 bits and finite floats, and NaN is
    /// not a value.
    #[error("The constant {value} cannot be stored in a rule: {reason}")]
    UnencodableConstant {
        /// The constant, as it prints.
        value: String,
        /// Why no body can carry it.
        reason: String,
    },

    /// A premise of a rule holds a constant that names nothing it could
    /// read: a relation that is no symbol, an entity or a layer that is no
    /// entity, or a cause that is no byte string. Reading by it fails,
    /// which would fail every read of what the rule concludes and every
    /// commit that wakes the rule.
    #[error("A premise has {value} as its \"{slot}\", which is no {expected}")]
    UnreadableConstant {
        /// The slot, as the premise spells it: `the`, `of`, `in` or
        /// `cause` of a direct read, `this` of a concept, or `in` for the
        /// layer of one of its fields, whether the field names it or a
        /// parameter of the premise does.
        slot: String,
        /// The constant, as a rule spells it.
        value: String,
        /// What the slot takes: a symbol, an entity, a byte string or a
        /// boolean.
        expected: String,
    },

    /// A rule application omits a required parameter.
    #[error("Rule {rule} application omits required parameter \"{parameter}\"")]
    OmittedParameter {
        /// The rule missing the parameter.
        rule: Box<Rule>,
        /// Name of the omitted parameter.
        parameter: String,
    },

    /// A rule uses a local variable that no premise can provide.
    #[error("Rule {rule} uses local {variable} that no premise can provide")]
    RequiredLocalVariable {
        /// The rule with the unprovided local variable.
        rule: Box<Rule>,
        /// Name of the local variable.
        variable: String,
    },

    /// A rule passes an unbound term into a required parameter.
    #[error("Rule {rule} passes unbound {term} into required parameter \"{parameter}\"")]
    UnboundRuleParameter {
        /// The rule with the unbound parameter.
        rule: Box<Rule>,
        /// Name of the required parameter.
        parameter: String,
        /// The unbound term.
        term: Box<Term<Any>>,
    },

    /// A premise passes an unbound variable in a required parameter.
    #[error("Premise {application} passes unbound variable in required parameter \"{parameter}\"")]
    UnboundParameter {
        /// The premise application.
        application: Box<Proposition>,
        /// Name of the required parameter.
        parameter: String,
        /// The unbound term.
        term: Box<Term<Any>>,
    },

    /// A formula application omits a required cell.
    #[error("Formula {formula} application omits required cell \"{cell}\"")]
    OmittedCell {
        /// Name of the formula.
        formula: &'static str,
        /// Name of the omitted cell.
        cell: String,
    },

    /// A formula application passes blank into a required cell.
    #[error("Formula {formula} can not pass blank '_' in required cell \"{cell}\"")]
    BlankCell {
        /// Name of the formula.
        formula: &'static str,
        /// Name of the cell.
        cell: String,
    },

    /// A formula application passes an unbound variable into a required cell.
    #[error("Formula {formula} passes unbound variable '{variable}' into required cell \"{cell}\"")]
    UnboundCell {
        /// Name of the formula.
        formula: &'static str,
        /// Name of the cell.
        cell: String,
        /// Name of the unbound variable.
        variable: String,
    },

    /// A formula passes an unbound parameter into a required cell.
    #[error("Formula {formula} passes unbound {parameter} into required cell \"{cell}\"")]
    UnboundFormulaParameter {
        /// Name of the formula.
        formula: &'static str,
        /// Name of the cell.
        cell: String,
        /// The unbound parameter term.
        parameter: Box<Term<Any>>,
    },

    /// An application has no non-blank parameters.
    #[error("Application requires at least one non-blank parameter")]
    UnparameterizedApplication,

    /// A type of numbers only, admitting no absence, whose integer bounds
    /// no value of it lies within: a natural at most -1, or a number at
    /// least 5 and at most 3. So is one bounded past the infinity at the
    /// far end of a side, which no number lies beyond (`> inf`), and, when
    /// no member is a float, at it (`>= inf`): no integer is infinite. An
    /// infinity at the end of its own side (`<= inf`) bounds nothing, and
    /// is no bound. Its interval is advisory, so it would admit
    /// every value of its members. Only those bounds are read: a natural
    /// more than 5 and less than 6, or float or text bounds out of order,
    /// are not refused.
    #[error("A type no value inhabits: no value of the type is {bounds}")]
    EmptyInterval {
        /// The bounds, as written.
        bounds: String,
    },

    /// A premise reads facts by nothing: its relation, entity and value are
    /// all blank, so no other premise can bind what to look up by, in any
    /// order.
    #[error("The premise {premise} can never run: nothing in it can be looked up by")]
    UnconstrainedRead {
        /// The premise, as the rule is analyzed.
        premise: Box<Premise>,
    },

    /// A constraint needs a value where its premise holds a blank, which
    /// binds none: a side of a comparison, `?a > _`, a blank in both sides of
    /// an equality, `[_ 1] = _`, or the source of a `coalesce`. No other
    /// premise can give it one, in any order.
    #[error(
        "The premise {premise} can never run: it needs a value for `{input}`, \
         and a blank has none"
    )]
    BlankInput {
        /// The premise, as the rule is analyzed.
        premise: Box<Premise>,
        /// The slot of the constraint the blank stands in.
        input: &'static str,
    },

    /// A rule that no definition says, so there is nothing to store it as.
    #[error("The rule that writes {rule} cannot be stored: {why}")]
    NoDefinition {
        /// The relations the rule writes.
        rule: String,
        /// What the rule says that no definition does.
        why: Box<BuildError>,
    },

    /// A rule that has a definition, which has no canonical value, so there is
    /// no name for the rule.
    #[error("The rule has no name to be stored under: {reason}")]
    Unnamed {
        /// Why.
        reason: String,
    },

    /// A rule's variables are too symmetric for its canonical spelling
    /// to be found: telling them apart would try more than `bound`
    /// spellings, and the best of the ones tried would depend on the
    /// names the rule was written with, so the rule has no identity.
    #[error(
        "The rule's variables are too symmetric to name canonically: telling them apart \
         takes more than {bound} spellings"
    )]
    Unlabellable {
        /// The most spellings the search tries.
        bound: usize,
    },

    /// Required bindings are not bound in the rule environment.
    #[error("Required bindings {required} are not bound in the rule environment")]
    RequiredBindings {
        /// The set of required but unbound bindings.
        required: Environment,
    },

    /// An attribute identifier has invalid syntax.
    #[error("Attribute format is \"domain/predicate\", but got \"{actual}\"")]
    InvalidAttributeSyntax {
        /// The malformed attribute string.
        actual: String,
    },

    /// A reduce entry applies an aggregator to an input whose type
    /// cannot feed it: no present shape of the input meets the
    /// aggregator's requirement (`sum`/`avg` need numeric input,
    /// `min`/`max` comparable input). Raised at construction by
    /// [`ReduceEntry::try_new`](crate::reduce::ReduceEntry::try_new),
    /// never at evaluation.
    #[error(
        "Reduce field \"{field}\" applies {aggregator} to a {actual} input, \
         but {aggregator} requires {required}"
    )]
    ReduceInput {
        /// The reduce output field being declared.
        field: String,
        /// The aggregator that cannot consume the input.
        aggregator: Aggregator,
        /// The aggregator's input requirement.
        required: Box<Kind>,
        /// The declared or inferred type of the input.
        actual: Box<Kind>,
    },

    /// A `reduce` block names an output field the rule's head
    /// (`deduce`) does not declare. The map is keyed by head field
    /// name — a key with no head field has nothing to bind. Raised
    /// at descriptor construction, before analysis.
    #[error("Reduce block names field \"{field}\" which the rule's head does not declare")]
    ReducedFieldNotInHead {
        /// The unknown reduce key.
        field: String,
    },

    /// A fold's projection binds a field the fold already binds, a
    /// grouping field or an aggregate's.
    #[error("A fold's projection binds \"{field}\", which the fold already binds")]
    ProjectionField {
        /// The field the projection would bind.
        field: String,
    },

    /// A fold's projection names a variable a folded row does not bind:
    /// one that is neither a grouping field nor an aggregate's, or a
    /// blank, so the projection could never be built.
    #[error("A fold's projection \"{field}\" names {variable}, which the fold never binds")]
    ProjectionVariable {
        /// The field the projection would bind.
        field: String,
        /// The variable, or `_` for a blank.
        variable: String,
    },

    /// A fold's projection names the field of an aggregate that is
    /// absent over a group with no inputs (`min`, `max`, `avg`, `last`,
    /// `top`), so a group with none would have no projection and drop out
    /// of whatever collects it.
    #[error(
        "A fold's projection \"{field}\" names \"{aggregate}\", a {aggregator} that a group \
         with no inputs has no value for; use an aggregate with an identity, such as \
         count or distinct"
    )]
    ProjectionWithoutIdentity {
        /// The field the projection would bind.
        field: String,
        /// The aggregate field the pattern names.
        aggregate: String,
        /// Its fold.
        aggregator: Aggregator,
    },

    /// A body premise binds a variable with the same name as a
    /// *reduced* head field: the fold defines that field, so the
    /// body binding is a second definition for it. Always authored
    /// confusion; a hard error, sibling of
    /// [`RequiredHeadFromOptional`](Self::RequiredHeadFromOptional).
    #[error(
        "Rule {rule}: field \"{field}\" is defined by the reduce clause, \
         but a body premise also binds a variable named \"{field}\" — \
         two definitions for one field. Rename the body variable."
    )]
    ReducedFieldCollision {
        /// The offending rule.
        rule: Box<Rule>,
        /// The doubly defined field.
        field: String,
    },

    /// A reduce entry's output type does not unify with its head
    /// field's declared content type: no value the fold can produce
    /// inhabits the declared type.
    #[error(
        "Reduce field \"{field}\": {aggregator} produces {output}, \
         which does not unify with the head field's declared type {declared}"
    )]
    ReduceOutput {
        /// The reduce output field.
        field: String,
        /// The aggregator whose output mismatches.
        aggregator: Aggregator,
        /// The fold's output type.
        output: Box<Kind>,
        /// The head field's declared type.
        declared: Box<Kind>,
    },
}

impl From<AnalyzerError> for TypeError {
    fn from(error: AnalyzerError) -> Self {
        match error {
            AnalyzerError::UnusedParameter { rule, parameter } => {
                TypeError::UnusedParameter { rule, parameter }
            }
            AnalyzerError::UnboundVariable { rule, variable } => {
                TypeError::UnboundVariable { rule, variable }
            }
            AnalyzerError::RequiredParameter { rule, parameter } => {
                TypeError::OmittedParameter { rule, parameter }
            }
            AnalyzerError::OmitsRequiredCell { formula, cell } => {
                TypeError::OmittedCell { formula, cell }
            }
            AnalyzerError::RequiredLocalVariable { rule, variable } => {
                TypeError::RequiredLocalVariable { rule, variable }
            }
        }
    }
}

impl<'a> From<EstimateError<'a>> for TypeError {
    fn from(error: EstimateError<'a>) -> Self {
        match error {
            EstimateError::RequiredParameters { required } => TypeError::RequiredBindings {
                required: required.clone(),
            },
        }
    }
}

/// Per-field type validation error used by `Cell` and `AttributeDescriptor`.
/// Use `.at(binding)` to convert into a [`TypeError`] with context.
#[derive(Error, Debug, Clone, PartialEq)]
pub enum FieldTypeError {
    /// The term has the wrong type.
    #[error("Expected a term with type {expected}, instead got {actual}")]
    TypeMismatch {
        /// Expected type.
        expected: Type,
        /// Actual term provided.
        actual: Box<Term<Any>>,
    },
    /// The term cannot inhabit the slot's kind (lattice type).
    #[error("Expected a term whose kind meets {expected}, instead got {actual}")]
    KindMismatch {
        /// The slot's kind.
        expected: Kind,
        /// Actual term provided.
        actual: Box<Term<Any>>,
    },
    /// A collection field was asked to produce one fact. Its facts
    /// are keyed per entry, so the key comes from the writer rather
    /// than from the schema.
    #[error(
        "Cannot write a single fact for the keyed collection {domain}: \
         every entry needs its own key"
    )]
    UnkeyedCollection {
        /// The collection's domain.
        domain: String,
    },
    /// A collection entry's key does not have the collection's name
    /// shape: a sequence is keyed by positions, a dictionary by
    /// symbols, and a key of the other shape would land in the other
    /// half of the domain.
    #[error("key {key:?} is not a valid {keyed:?} key for collection {domain}")]
    KeyShape {
        /// The collection's domain.
        domain: String,
        /// The offending key.
        key: String,
        /// The collection's key kind.
        keyed: Keyed,
    },
    /// A required term is missing.
    #[error("Required term is missing")]
    OmittedRequirement,
    /// A required term was given the blank wildcard.
    #[error("Required term can not be blank")]
    BlankRequirement,
}

impl FieldTypeError {
    /// Converts this error into a [`TypeError`] by attaching a binding name.
    pub fn at(self, binding: String) -> TypeError {
        match self {
            FieldTypeError::TypeMismatch { expected, actual } => TypeError::TypeMismatch {
                binding,
                expected,
                actual,
            },
            FieldTypeError::KindMismatch { expected, actual } => TypeError::KindMismatch {
                binding,
                expected,
                actual,
            },
            FieldTypeError::UnkeyedCollection { domain } => {
                TypeError::UnkeyedCollection { binding, domain }
            }
            FieldTypeError::KeyShape { domain, key, keyed } => TypeError::KeyShape {
                binding,
                domain,
                key,
                keyed,
            },
            FieldTypeError::OmittedRequirement => TypeError::OmittedRequirement { binding },
            FieldTypeError::BlankRequirement => TypeError::BlankRequirement { binding },
        }
    }
}

/// Errors that occur during query execution at runtime.
#[derive(Error, Debug, Clone, PartialEq)]
pub enum EvaluationError {
    /// Decimal arithmetic failed.
    #[error("decimal: {0}")]
    Decimal(#[from] dialog_number::DecimalError),
    /// A named variable has no binding in the current match.
    #[error("Unbound variable {variable_name:?}")]
    UnboundVariable {
        /// Name of the unbound variable.
        variable_name: String,
    },

    /// A binding for the variable exists, but it is
    /// [`Binding::Absent`](crate::Binding::Absent), i.e., an
    /// optional resolver looked up the entity's attribute and
    /// found no fact. Distinct from
    /// [`Self::UnboundVariable`] (no binding at all): `Absent`
    /// means "we looked, and the answer is no value." Consumers
    /// that require a `Value` can call
    /// [`Binding::content`](crate::Binding::content) to convert
    /// this case into an error; consumers that handle optionality
    /// (Coalesce, the macro's `realize`) pattern-match on
    /// [`Binding`](crate::Binding) directly.
    #[error("Variable {variable_name:?} is bound to Absent")]
    Absent {
        /// Name of the variable bound to Absent.
        variable_name: String,
    },

    /// A formula parameter references a variable that is not bound.
    #[error("Variable for '{parameter}' is not bound: {term}")]
    UnboundFormulaVariable {
        /// Name of the formula parameter.
        parameter: String,
        /// The unbound term.
        term: Box<Term<Any>>,
    },

    /// A variable is already bound to a different value than expected.
    #[error("Inconsistency on '{parameter}': bound to {actual}, expected {expected}")]
    Conflict {
        /// Name of the conflicting parameter.
        parameter: String,
        /// The value the variable is currently bound to.
        actual: Box<Term<Any>>,
        /// The value that was expected.
        expected: Box<Term<Any>>,
    },

    /// A value has the wrong fact type.
    #[error("Type mismatch: expected {expected}, got {actual}")]
    TypeMismatch {
        /// Expected fact type.
        expected: Type,
        /// Actual fact type.
        actual: Type,
    },

    /// Two concrete values do not match.
    #[error("Value mismatch: expected {expected:?}, got {actual:?}")]
    ValueMismatch {
        /// The expected value.
        expected: Box<Value>,
        /// The actual value.
        actual: Box<Value>,
    },

    /// A variable assignment failed.
    #[error("Cannot assign variable: {reason}")]
    Assignment {
        /// Description of why the assignment failed.
        reason: String,
    },

    /// A value's type fell outside a variable's rule-inferred kind
    /// at bind time. Scans filter mismatched facts before binding,
    /// so reaching this is a planner-contract violation (an untyped
    /// construction path fed a value the rule's types exclude), not
    /// a data-dependent non-match.
    #[error("Variable ?{variable} of kind {kind} cannot bind {value} ({value_type})")]
    KindMismatch {
        /// Name of the variable whose kind rejected the value.
        variable: String,
        /// The variable's rule-inferred kind (display form).
        kind: String,
        /// The rejected value (debug form).
        value: String,
        /// The rejected value's type (debug form).
        value_type: String,
    },

    /// A constraint was violated during evaluation.
    #[error("Constraint violation: {constraint}")]
    ConstraintViolation {
        /// Description of the violated constraint.
        constraint: String,
    },

    /// A required parameter was not provided.
    #[error("Missing required parameter \"{parameter}\"")]
    MissingParameter {
        /// Name of the missing parameter.
        parameter: String,
    },

    /// A query asks a formula or resolver the engine declares and another
    /// crate supplies ([`crate::supplied`]), and the environment it runs
    /// in holds no implementation of it.
    #[error(
        "The formula \"{formula}\" is declared and no implementation of it is held where the \
         query runs: supply one to the environment"
    )]
    Unsupplied {
        /// The formula's or resolver's name.
        formula: String,
    },

    /// An implementation supplied from outside the engine gave a value
    /// for a cell its formula does not declare as an output: a fault in
    /// the code that supplies it.
    #[error(
        "The formula \"{formula}\" gave a value for \"{cell}\", which it does not declare as an output"
    )]
    UndeclaredOutput {
        /// The formula's name.
        formula: String,
        /// The cell.
        cell: String,
    },

    /// An implementation supplied from outside the engine gave a value
    /// its cell's declared type does not admit: a fault in the code that
    /// supplies it.
    #[error(
        "The formula \"{formula}\" gave {actual:?} for \"{cell}\", which it declares as {expected}"
    )]
    MistypedOutput {
        /// The formula's name.
        formula: String,
        /// The cell.
        cell: String,
        /// The type the cell declares.
        expected: Box<Kind>,
        /// The value's own type.
        actual: Type,
    },

    /// An implementation supplied from outside the engine gave a row
    /// without a value for an output its formula declares: a fault in the
    /// code that supplies it.
    #[error("The formula \"{formula}\" gave a row with no value for its output \"{cell}\"")]
    MissingOutput {
        /// The formula's name.
        formula: String,
        /// The cell.
        cell: String,
    },

    /// A selector matched no facts.
    #[error("Empty selector: {message}")]
    EmptySelector {
        /// Description of the empty selector.
        message: String,
    },

    /// An error from the underlying fact store.
    #[error("Fact store: {0}")]
    Store(String),

    /// The read takes a durable layer that stands at a tree the replica
    /// cannot read: its newest claim names blocks that are not held and
    /// cannot be fetched now, or that do not read
    /// ([`DialogCorpusError::UnreadLayer`]). Says the layer, the tree
    /// and the block.
    #[error("Layer {layer} stands at the tree {tree}, which this replica cannot read: {reason}")]
    UnreadLayer {
        /// The durable layer read.
        layer: Entity,
        /// The tree the layer stands at.
        tree: String,
        /// What did not read, naming the block.
        reason: String,
    },

    /// A serialization or deserialization error.
    #[error("Serialization error: {message}")]
    Serialization {
        /// Description of the serialization error.
        message: String,
    },

    /// An error that occurred during query planning.
    #[error("Planning error: {message}")]
    Planning {
        /// Description of the planning error.
        message: String,
    },

    /// An aggregation fold failed at evaluation time: overflow past
    /// the `i128` accumulator, an incomparable pair under `min`/`max`,
    /// a non-numeric input to a numeric fold, or mixed integer/float
    /// inputs in one group. Milestone A2 makes most of these
    /// unconstructable statically; this is the runtime backstop.
    #[error("Reduce {aggregator} over field {field:?} failed: {reason}")]
    Reduce {
        /// The reduce output field being computed.
        field: String,
        /// Display name of the aggregator that failed.
        aggregator: String,
        /// Why the fold failed.
        reason: String,
    },

    /// The queried concept's dependency closure contains a cycle
    /// through aggregation: some *reducing* rule concluding
    /// `concept` folds over `aggregated` inside the same dependency
    /// cycle, so the fold reads a relation the cycle itself is
    /// still deriving. No stratified semantics exists for such a
    /// program, and a fold has no deterministic reading over a set still
    /// growing. Rules are installed unconditionally
    /// (replicas must converge on the merged rule set), so this
    /// surfaces at query time, on exactly the queries whose closure
    /// folds in a cycle. The program analysis quarantines a rule of
    /// such a cycle, so this is left for a cycle with no rule to set
    /// aside.
    #[error(
        "Aggregation through recursion: rules for {concept} fold over \
         {aggregated} inside the same dependency cycle; no stratified \
         semantics exists"
    )]
    AggregationThroughRecursion {
        /// The concluding concept whose reducing rule folds into
        /// its cycle.
        concept: String,
        /// The aggregated concept inside the same cycle.
        aggregated: String,
    },

    /// A dependency cycle reads itself through an absence test (a
    /// negation, an optional read or an election) and has no rule the
    /// analysis could set aside. Unreachable for installed rules, which
    /// all have a content address; kept so such a cycle fails loudly
    /// rather than evaluating to something no rule says.
    #[error(
        "{concept} reads {target} inside the same dependency cycle through an absence test, \
         and the cycle has no rule to set aside"
    )]
    AbsenceThroughRecursion {
        /// The concept whose rule tests absence in its own cycle.
        concept: String,
        /// The concept tested, inside the same cycle.
        target: String,
    },

    /// A concept read inside its own read, again and again, by rules
    /// reading one another round a cycle the program analysis did not
    /// send to its fixpoint or set a rule of aside. The read fails
    /// rather than descending without end. An acyclic program never
    /// fails so, however deep its chains of rules are.
    #[error(
        "`{concept}` is read inside its own read, round a cycle of rules the analysis did not \
         set aside"
    )]
    ReadsItself {
        /// The concept read inside itself.
        concept: String,
        /// The concepts of the cycle, in the order the descent read
        /// them, `concept`'s first: what an environment sets a rule of
        /// aside over ([`SetAside`](crate::source::SetAside)).
        cycle: Vec<crate::Entity>,
    },

    /// A recursion that makes new values, through a formula say, made or
    /// joined more rows than a read may
    /// ([`growth`](crate::concept::query::growth)), and which of its rules to
    /// leave out cannot be told, as one that makes values is none the store
    /// names. One that only passes on the values facts hold ends by itself,
    /// and is never refused.
    #[error("Fixpoint for {concept} did not converge after {rounds} rounds")]
    FixpointDivergence {
        /// The queried recursive concept.
        concept: String,
        /// Rounds evaluated before giving up.
        rounds: usize,
    },

    /// A rule the query was given to read with, laid over it by the
    /// caller (`query().with(rule)`), is no rule the store reads: one
    /// concluding into a channel, say, whose facts last one invocation. A rule a peer synced is set aside and reported; one the
    /// caller lays is refused, where the caller can act: at the first
    /// select or poll, before anything is read and whatever is reached.
    #[error("the rule {rule} laid over this query is refused: {reason}")]
    RefusedRule {
        /// The rule's entity.
        rule: String,
        /// Why it is no rule, as the store says it.
        reason: String,
    },
}

/// Result type for query operations
pub type QueryResult<T> = Result<T, EvaluationError>;

impl From<serde_json::Error> for EvaluationError {
    fn from(err: serde_json::Error) -> Self {
        Self::Serialization {
            message: err.to_string(),
        }
    }
}

impl From<DialogCorpusError> for EvaluationError {
    fn from(value: DialogCorpusError) -> Self {
        match value {
            DialogCorpusError::UnreadLayer {
                layer,
                tree,
                reason,
            } => EvaluationError::UnreadLayer {
                layer,
                tree,
                reason,
            },
            value => EvaluationError::Store(format!("{value}")),
        }
    }
}

impl From<Infallible> for EvaluationError {
    fn from(_: Infallible) -> Self {
        unreachable!("Infallible can not occur")
    }
}

impl From<CorpusTypeError> for EvaluationError {
    fn from(error: CorpusTypeError) -> Self {
        let CorpusTypeError::TypeMismatch(expected, actual) = error;
        EvaluationError::TypeMismatch { expected, actual }
    }
}

/// Errors that can occur during rule or formula analysis.
/// These errors indicate structural problems with rules that would prevent execution.
#[derive(Error, Debug, Clone, PartialEq)]
pub enum AnalyzerError {
    /// A rule declares a parameter that none of its premises use.
    #[error("Rule {rule} does not makes use of the \"{parameter}\" parameter")]
    UnusedParameter {
        /// The rule containing the unused parameter.
        rule: Box<Rule>,
        /// Name of the unused parameter.
        parameter: String,
    },
    /// A rule application omits a required parameter.
    #[error("Rule {rule} application omits required parameter \"{parameter}\"")]
    RequiredParameter {
        /// The rule missing the parameter.
        rule: Box<Rule>,
        /// Name of the required parameter.
        parameter: String,
    },
    /// A formula application omits a required cell.
    #[error("Formula {formula} application omits required cell \"{cell}\"")]
    OmitsRequiredCell {
        /// Name of the formula.
        formula: &'static str,
        /// Name of the omitted cell.
        cell: String,
    },
    /// A rule uses a local variable that no premise can provide.
    #[error("Rule {rule} makes use of local {variable} that no premise can provide")]
    RequiredLocalVariable {
        /// The rule with the unprovided local variable.
        rule: Box<Rule>,
        /// Name of the local variable.
        variable: String,
    },
    /// A rule's conclusion references a variable that no premise binds.
    #[error("Rule {rule} does not bind a variable \"{variable}\"")]
    UnboundVariable {
        /// The rule with the unbound variable.
        rule: Box<Rule>,
        /// Name of the unbound variable.
        variable: String,
    },
}

/// Errors that can occur when estimating the cost of a premise.
#[derive(Error, Debug, Clone, PartialEq)]
pub enum EstimateError<'a> {
    /// Required parameters are not bound in the environment.
    #[error("Required parameters {required} are not bound in the environment ")]
    RequiredParameters {
        /// The set of required but unbound parameters.
        required: &'a Environment,
    },
}

/// Error from validating a relation identifier (`Relation`).
///
/// Carries the raw input bytes so it can be produced in `const` context.
/// The human-readable input is rendered on display.
#[derive(Debug, Clone, PartialEq)]
pub struct InvalidIdentifier<'a> {
    /// The raw input that failed validation.
    pub input: &'a [u8],
    /// Why the input is invalid.
    pub reason: &'static str,
}

impl fmt::Display for InvalidIdentifier<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let input = String::from_utf8_lossy(self.input);
        write!(f, "invalid relation \"{input}\": {}", self.reason)
    }
}

impl error::Error for InvalidIdentifier<'_> {}

/// Owned version of [`InvalidIdentifier`] for use in contexts that cannot
/// carry the input lifetime (e.g. [`FromStr`](std::str::FromStr)).
#[derive(Debug, Clone, PartialEq)]
pub struct OwnedInvalidIdentifier {
    /// The input that failed validation.
    pub input: String,
    /// Why the input is invalid.
    pub reason: &'static str,
}

impl fmt::Display for OwnedInvalidIdentifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid relation \"{}\": {}", self.input, self.reason)
    }
}

impl error::Error for OwnedInvalidIdentifier {}

impl From<OwnedInvalidIdentifier> for DialogCorpusError {
    fn from(e: OwnedInvalidIdentifier) -> Self {
        DialogCorpusError::InvalidRelation(e.to_string())
    }
}

/// Why a premise cannot run yet under the current bindings: the
/// `Err` case of the SIPS binding function
/// [`Premise::feasible`](crate::Premise::feasible). Names which
/// variables the premise is still waiting on, so the planner (and
/// later demand reification) knows what would unblock it.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum Infeasible {
    /// All of these still-unbound variables must be bound before the
    /// premise can run. A choice group already satisfied (by a
    /// constant or a bound variable) contributes nothing here.
    #[error("premise needs these variables bound first: {0:?}")]
    NeedsAll(BTreeSet<String>),
}

/// Errors raised by type inference over a rule's premises
/// ([`TypeEnv::infer`](crate::rule::types::TypeEnv::infer)).
#[derive(Debug, Clone, PartialEq, Error)]
pub enum InferenceError {
    /// A variable appears in slots whose declared kinds have no
    /// common type: unification produced a contradiction.
    #[error("variable {variable} has conflicting kinds across premises: {reason}")]
    Conflict {
        /// Name of the offending variable.
        variable: String,
        /// Underlying unifier error message.
        reason: String,
    },
}

/// Errors raised by rule analysis
/// ([`analyze`](crate::rule::analyzer::analyze)). Each variant
/// describes a structural or type problem that prevents a rule from
/// being plannable.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum AnalysisError {
    /// Type inference produced a contradiction; see
    /// [`InferenceError`].
    #[error("type inference failed: {reason}")]
    Inference {
        /// Description of the conflict.
        reason: String,
    },
    /// A conclusion variable's inferred type admits `Nothing`:
    /// the rule could produce `Absent` in a required slot.
    #[error("conclusion variable {variable} is optional")]
    RequiredHeadFromOptional {
        /// Name of the offending head variable.
        variable: String,
    },
    /// A `Coalesce` constraint's type contract is violated.
    #[error("Coalesce type mismatch: {reason}")]
    CoalesceTypeMismatch {
        /// Human-readable reason from the unifier.
        reason: String,
    },
    /// A set-widening (`maybe`) premise appears under `unless`. A
    /// left-join always yields a row for a bound entity (Present or
    /// Absent), so negating it filters every row; the rule would
    /// be vacuously false.
    #[error("negation over an optional (maybe) premise is always false")]
    NegatedOptional,
    /// A rule negates its own conclusion concept: a negative
    /// self-loop no stratification can order. The local, always
    /// detectable case of recursion through negation; cycles
    /// spanning multiple rules are the global stratification
    /// pass's job.
    #[error("rule negates its own conclusion {concept}")]
    SelfNegation {
        /// The conclusion concept's URI.
        concept: String,
    },
    /// A premise holds a formula or resolver the engine declares and
    /// another crate supplies, which no rule may hold. See
    /// [`TypeError::SuppliedInRule`].
    #[error("rule holds {formula}, whose implementation is supplied from outside the engine")]
    SuppliedInRule {
        /// The formula's or resolver's name.
        formula: String,
    },
    /// A body premise binds a variable named as a *reduced* head
    /// field — two definitions for one field. See
    /// [`TypeError::ReducedFieldCollision`].
    #[error("body premise binds reduced field {field}")]
    ReducedFieldCollision {
        /// The doubly defined field.
        field: String,
    },
    /// A head field's declared type does not read every value the
    /// body can bind to the field's variable: an integer that may be
    /// negative into a natural field, a float that may have a
    /// fraction into an integer field, or a value of a type the field
    /// never holds. The body narrows the variable (a comparison such
    /// as `?n >= 0`, a rounding formula) or the field widens.
    #[error(
        "head field {field} is {declared}, but ?{variable} is {inferred}: {reason}{}",
        bound_by.as_ref().map(|premise| format!(" (bound by {premise})")).unwrap_or_default()
    )]
    HeadField {
        /// The head field.
        field: String,
        /// The field's declared type.
        declared: Box<Kind>,
        /// The body variable the field is bound from.
        variable: String,
        /// The variable's body-inferred type.
        inferred: Box<Kind>,
        /// Why the field does not read it, and how to fix it.
        reason: String,
        /// The premise that gave the variable the shape the field
        /// does not read, when inference recorded one.
        bound_by: Option<String>,
    },
    /// An inductive head field is written into a layer that is no
    /// entity: a blank, or a variable the body binds to values of
    /// which none is an entity. See [`TypeError::HeadLayer`].
    #[error("head field {field} is written in {layer}, which {reason}")]
    HeadLayer {
        /// The head field.
        field: String,
        /// The layer term, as written: `?name`, or `_` for a blank.
        layer: String,
        /// Why that names no layer.
        reason: String,
    },
    /// A reduce entry failed its type check: the carried
    /// [`TypeError`] is one of the entry-scoped variants
    /// ([`TypeError::ReduceInput`], [`TypeError::ReduceOutput`],
    /// [`TypeError::ReducedFieldNotInHead`]), passed through
    /// unchanged by rule compilation.
    #[error("{0}")]
    Reduce(Box<TypeError>),
}
