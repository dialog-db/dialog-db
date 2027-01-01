//! Rule-based deduction and induction system.
//!
//! Two rule kinds share the same analysis pipeline and differ only at
//! evaluation time:
//!
//! - [`DeductiveRule`] derives new facts on demand when its body is
//!   queried. Standard Datalog semantics.
//! - [`InductiveRule`] (a.k.a. *effect*) asserts its head facts when
//!   its body matches during commit-time evaluation. Fires the
//!   reactor's fixpoint loop; trigger facts on `effect:system` are
//!   ephemeral.
//!
//! The [`Rule`] enum carries either variant and is what compile-time
//! analysis errors (in [`TypeError`](crate::TypeError) and
//! [`AnalyzerError`](crate::AnalyzerError)) reference, so error
//! reporting is uniform across both kinds.

use crate::Constraint;
use crate::concept::descriptor::ConceptDescriptor;
use crate::corpus::Value;
use crate::error::{AnalysisError, TypeError};
use crate::negation::Negation;
use crate::pattern;
use crate::planner::Planner;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped;
use crate::reduce::ReduceSpec;
use crate::rule::analyzer::Authored;
use crate::rule::deductive::rename::{Rename, rename_premises};
use crate::term::Term;
use crate::type_system::Type as Kind;
use crate::type_system::wire::{uninhabited, unspellable};
use crate::types::Any;
use crate::{Environment, Type};
use std::collections::{BTreeSet, HashMap};
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::iter;
use std::slice::from_ref;
use std::sync::Arc;

/// Rule analysis: inference and dependency graph over premises.
pub mod analyzer;
pub mod body;
pub mod canonical;
/// What a rule may do with what a set's part collected.
pub mod collected;
/// Deductive rule definitions for deriving new facts.
pub mod deductive;
/// Inductive rule definitions (a.k.a. effects).
pub mod inductive;
#[cfg(test)]
mod invariants;
/// Premises collection type.
pub mod premises;
#[cfg(test)]
mod strict_tests;

mod records;
pub(crate) mod reference;
/// A rule's source map: its variables as its author wrote them.
pub mod source;
/// Rules as statements: `dialog.rule/*` vocabulary and install-by-assert.
pub mod statement;
/// Type inference over a rule's premises.
pub mod types;
/// What the layer two optional reads share may be.
pub mod unsettled;
/// What a rule says that its author all but certainly did not mean.
pub mod warning;
/// When trait and tuple implementations.
pub mod when;
/// A rule's head: a set of writes.
pub mod write;

pub use analyzer::{AnalyzedRule, analyze};
pub use deductive::DeductiveRule;
pub use deductive::descriptor::DeductiveRuleDescriptor;
pub use inductive::InductiveRule;
pub use inductive::descriptor::InductiveRuleDescriptor;
pub use premises::*;
pub use types::{DeadOptionality, Narrowing, Source, TypeEnv};
pub use when::*;
use write::Polarity;
pub use write::{Deduce, DeduceDescriptor, Induce, InduceDescriptor, Write, Writes};

/// A compiled rule: either deductive or inductive.
///
/// Both variants share the same head ([`ConceptDescriptor`]) and
/// body ([`Conjunction`]); they differ in what the evaluator does
/// with a matching body. Errors raised during compile-time analysis
/// reference the in-progress rule via this enum so the same error
/// type works for both kinds.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum Rule {
    /// A deductive rule: yields tuples on query.
    Deductive(DeductiveRule),
    /// An inductive rule: asserts head facts on commit.
    Inductive(InductiveRule),
}

impl Rule {
    /// The conclusion (head) of this rule.
    pub fn conclusion(&self) -> &ConceptDescriptor {
        match self {
            Rule::Deductive(r) => r.conclusion(),
            Rule::Inductive(r) => r.conclusion(),
        }
    }
}

impl Display for Rule {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            Rule::Deductive(r) => Display::fmt(r, f),
            Rule::Inductive(r) => Display::fmt(r, f),
        }
    }
}

impl From<DeductiveRule> for Rule {
    fn from(r: DeductiveRule) -> Self {
        Rule::Deductive(r)
    }
}

impl From<InductiveRule> for Rule {
    fn from(r: InductiveRule) -> Self {
        Rule::Inductive(r)
    }
}

/// Which of the two rule kinds is being compiled — equivalently,
/// *when* the conclusion takes effect relative to the state the body
/// reads.
///
/// A deductive rule concludes at the same instant its body is
/// evaluated: the head is a derived view of the current state. An
/// inductive rule's body (including its `unless` premises) reads the
/// current state while its head is *asserted into the next one* — a
/// committed transaction, since facts persist in the store until
/// retracted (there are no Dedalus-style frame rules to encode).
/// From the deductive program's perspective an inductive head is
/// base data, not a derived predicate, which is why the two kinds
/// stratify differently (see [`analyze`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleKind {
    /// Concludes at the same instant: a derived view.
    Deductive,
    /// Concludes at the next state: a transaction generator.
    Inductive,
}

/// Common construction surface for both rule kinds.
///
/// Implementors are constructible from a head + planned body via
/// [`from_parts`](Compile::from_parts), and convertible into a
/// [`Rule`] so analysis errors can refer to the in-progress rule
/// uniformly. The default [`compile`](Compile::compile) runs the
/// shared analysis pipeline (planner + unbound-variable check).
pub trait Compile: Sized + Into<Rule> {
    /// Which rule kind this type compiles as. Analysis is shared
    /// except where the kinds genuinely differ. A rule of either kind
    /// may negate what it concludes: for an inductive rule that is the
    /// standard idempotence guard ("create one unless one exists"),
    /// because the negation reads the pre-transition state, and a
    /// deductive one is a cycle through an absence test, which the
    /// program analysis sets aside as it does every other, whichever
    /// way the premise reads the relation.
    const KIND: RuleKind;

    /// Build the rule from its analysis. Called by
    /// [`analyze`](Self::analyze) once analysis passes: the
    /// [`AnalyzedRule`] holds the narrowed premises, dependency graph
    /// (SIPS), and inferred types.
    fn from_analysis(analysis: AnalyzedRule) -> Self;

    /// Build a partial rule for display only, used to embed an
    /// in-progress rule in a [`TypeError`] on a compile-error path.
    /// Carries just the conclusion (which is all [`Display`] reads);
    /// the body is irrelevant because such a rule is never planned or
    /// evaluated.
    fn in_progress(conclusion: ConceptDescriptor, premises: Vec<Premise>) -> Self;

    /// This rule, compiled as one its writer compiles, a commit stores or a
    /// body decodes to, where every way it is read by can be made of it. A
    /// rule read as it was written is that by compiling.
    fn readable(self) -> Result<Self, TypeError> {
        Ok(self)
    }

    /// Analyze a rule's conclusion and premises into a verified,
    /// plannable rule. The default impl is shared by both kinds;
    /// [`Self::KIND`] parameterizes the checks where they differ, and
    /// evaluation semantics differ at runtime.
    ///
    /// Runs type inference + narrowing, the required-head and Coalesce
    /// contract checks, and the dependency-graph build (all in
    /// [`analyzer::analyze`]), then verifies the rule is *plannable*
    /// (orders at an empty scope without unsatisfiable premises) and
    /// that every conclusion variable is bound by the body. A returned
    /// rule is therefore plannable by construction.
    fn compile(conclusion: ConceptDescriptor, premises: Vec<Premise>) -> Result<Self, TypeError> {
        compile_rule::<Self>(conclusion, premises, Vec::new())
    }
}

/// The shared compilation pipeline behind [`Compile::compile`] and
/// [`DeductiveRule::with_reduce`](deductive::DeductiveRule::with_reduce):
/// analysis, plannability, and head grounding, parameterized over an
/// optional `reduce` clause (`(field, spec)` pairs in head-field
/// order; empty for a plain rule).
///
/// A deductive rule an author writes admits no `reduce`. A computed
/// value (a count, a sum) is none of the claims it was computed from,
/// so concluded into an attribute it would compete with the claims
/// stored there, and nothing could be written through it. Where such a
/// value belongs is not settled, so the clause stays out of a deductive
/// rule until it is; a field's `pick` chooses among a relation's
/// claims instead (see [`compile_selective`]). The check depends on the
/// rule alone, never on the rest of the program, so no merge of rule
/// sets is ever rejected.
pub(crate) fn compile_rule<T: Compile>(
    conclusion: ConceptDescriptor,
    premises: Vec<Premise>,
    reduce: Vec<(String, ReduceSpec)>,
) -> Result<T, TypeError> {
    if matches!(T::KIND, RuleKind::Deductive) && !reduce.is_empty() {
        let rule = Box::new(T::in_progress(conclusion, premises).into());
        return Err(TypeError::ReduceInOpenRule { rule });
    }
    if !reduce.is_empty() {
        return compile_rule_as::<T>(conclusion, premises, reduce, Spelling::Stored, None);
    }
    concluding::<T>(conclusion, Polarity::Assert, premises)
}

/// Compile a rule concluding `conclusion`: the set of writes of one
/// entity, `this`, one per field, under `polarity`, with `conclusion` as
/// the head it is evaluated and shown by.
pub(crate) fn concluding<T: Compile>(
    conclusion: ConceptDescriptor,
    polarity: Polarity,
    premises: Vec<Premise>,
) -> Result<T, TypeError> {
    canonical::reserved(&conclusion)?;
    let writes = Writes::of_concept(&conclusion, polarity);
    compile_writes::<T>(Some(conclusion), writes, premises)
}

/// Compile a rule whose head is `writes`. A head of one entity whose
/// values are variables of their own is a concept's (see
/// [`Writes::concept`]): its entity is renamed `this`, and the rule is
/// evaluated as one concluding that concept, `conclusion` when the rule
/// was written against one. Any other head is evaluated by its writes.
pub(crate) fn compile_writes<T: Compile>(
    conclusion: Option<ConceptDescriptor>,
    writes: Writes,
    premises: Vec<Premise>,
) -> Result<T, TypeError> {
    compile_writes_as::<T>(conclusion, writes, premises, Spelling::Stored)?.readable()
}

/// [`compile_writes`] for a rule read from its definition (see
/// [`Spelling::Defined`]).
pub(crate) fn compile_defined<T: Compile>(
    writes: Writes,
    premises: Vec<Premise>,
) -> Result<T, TypeError> {
    compile_writes_as::<T>(None, writes, premises, Spelling::Defined)?.readable()
}

/// [`compile_writes`] for a rule the engine rebuilds while it reads (one
/// whose premises it rewrote): no body stores it, so its spelling is not
/// planned as a stored one (see [`Spelling::Now`]).
pub(crate) fn compile_writes_internal<T: Compile>(
    writes: Writes,
    premises: Vec<Premise>,
) -> Result<T, TypeError> {
    compile_writes_as::<T>(None, writes, premises, Spelling::Now)
}

fn compile_writes_as<T: Compile>(
    conclusion: Option<ConceptDescriptor>,
    writes: Writes,
    premises: Vec<Premise>,
    spelling: Spelling,
) -> Result<T, TypeError> {
    writes.check(T::KIND)?;
    let writes = canonical::written_once(writes)?;
    if writes.folds() {
        return compile_folding::<T>(writes, premises, spelling);
    }
    if writes.subject().is_none() {
        let view = writes.view();
        return compile_rule_as::<T>(view, premises, Vec::new(), spelling, Some((writes, false)));
    }
    // The entity becomes `this` and each key its value's key operand; a
    // variable already named so moves aside.
    let mut map = writes.operands();
    let (premises, writes) = if map.is_empty() {
        (premises, writes)
    } else {
        let mut taken = deductive::rename::variables(&premises);
        taken.extend(writes.variables());
        let targets: BTreeSet<String> = map.values().cloned().collect();
        let mut aside = deductive::rename::Rename::new();
        for variable in &taken {
            if targets.contains(variable) && !map.contains_key(variable) {
                let fresh = deductive::rename::fresh_name(variable, &taken, &map);
                aside.insert(variable.clone(), fresh);
            }
        }
        map.extend(aside);
        let premises = deductive::rename::rename_premises(&premises, &map)?;
        let writes = writes.map_terms(|term| deductive::rename::rename_term(term, &map));
        (premises, writes)
    };
    // Renamed, the head is still of one subject, now `this`; its writes
    // may still make no concept (every one optional, say), which is
    // refused rather than evaluated.
    let conclusion = match conclusion {
        Some(conclusion) => conclusion,
        None => match writes.concept() {
            Some(concept) => concept?,
            None => {
                let view = writes.view();
                return compile_rule_as::<T>(
                    view,
                    premises,
                    Vec::new(),
                    spelling,
                    Some((writes, false)),
                );
            }
        },
    };
    compile_rule_as::<T>(
        conclusion,
        premises,
        Vec::new(),
        spelling,
        Some((writes, true)),
    )
}

/// Compile a rule one of whose writes folds its value (see
/// [`write::Fold`]). It runs as a rule concluding a concept that folds
/// its fields: each folding write's value is a field the fold defines,
/// grouped by the entity and the other writes' values, which is the
/// fold a rule the engine writes for itself runs by. It is stored and
/// shown by its writes, each fold where its author wrote it.
///
/// Only a deduction folds, every write about one entity: a group is
/// the matches that agree on what the head writes, besides the folded
/// values, and an induction writes per match.
fn compile_folding<T: Compile>(
    writes: Writes,
    premises: Vec<Premise>,
    spelling: Spelling,
) -> Result<T, TypeError> {
    let (writes, premises) = writes.varied(premises);
    let first = || {
        writes
            .iter()
            .find(|(_, write)| write.fold.is_some())
            .map(|(_, write)| write.the().to_string())
            .unwrap_or_default()
    };
    if matches!(T::KIND, RuleKind::Inductive) {
        return Err(TypeError::WriteFold {
            the: first(),
            reason: "an induction cannot: it writes for each match, and a fold is of a group"
                .to_string(),
        });
    }
    let (unfolded, _) = writes.unfolded();
    if unfolded.subject().is_none() {
        return Err(TypeError::WriteFold {
            the: first(),
            reason: "needs every write of its head about one entity, each other value a                      variable of its own: those are the group"
                .to_string(),
        });
    }
    // The entity becomes `this`, as a concept's head's does; a variable
    // already named so moves aside.
    let mut map = unfolded.operands();
    let (premises, writes) = if map.is_empty() {
        (premises, writes)
    } else {
        let mut taken = deductive::rename::variables(&premises);
        taken.extend(writes.variables());
        let targets: BTreeSet<String> = map.values().cloned().collect();
        let mut aside = deductive::rename::Rename::new();
        for variable in &taken {
            if targets.contains(variable) && !map.contains_key(variable) {
                let fresh = deductive::rename::fresh_name(variable, &taken, &map);
                aside.insert(variable.clone(), fresh);
            }
        }
        map.extend(aside);
        let premises = deductive::rename::rename_premises(&premises, &map)?;
        let writes = writes.map_terms(|term| deductive::rename::rename_term(term, &map));
        (premises, writes)
    };
    let (unfolded, reduce) = writes.unfolded();
    let conclusion = unfolded
        .concept()
        .expect("a head of one subject is a concept's")?;
    compile_rule_as::<T>(conclusion, premises, reduce, spelling, Some((writes, true)))
}

/// When a compiled rule takes its canonical spelling, and whether that
/// spelling is one a body may store.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Spelling {
    /// As it compiles, for a rule its writer compiles: one a commit
    /// stores, or one decoded from a stored body. Its canonical spelling
    /// is what the body holds, so it is planned as the reader will plan
    /// it.
    Stored,
    /// On first ask, for a rule read from its [definition](crate::definition):
    /// a stored rule, checked as one, whose definition names it and spells its
    /// variables, so it runs under those.
    Defined,
    /// As it compiles, for a rule the engine writes for itself while it
    /// reads (a covering, selecting or respelled rule, a head split
    /// from a source): its identity is asked for, but no body stores
    /// it, so its spelling is not planned as a stored one.
    Now,
    /// On first ask: a rule the engine writes for itself, built for
    /// every concept a query reads and rarely stored.
    Deferred,
}

impl Spelling {
    /// Whether a body stores the rule, and so it is checked as one.
    fn is_stored(self) -> bool {
        matches!(self, Spelling::Stored | Spelling::Defined)
    }
}

/// Refuses `premises` where one is a constraint holding a blank in a slot it
/// needs a value of ([`Constraint::blank_input`]). A blank requires no
/// binding, so the planner orders such a premise anywhere, and evaluating it
/// would fail every read of what the premises are of.
pub(crate) fn refuse_blank_inputs(premises: &[Premise]) -> Result<(), TypeError> {
    for premise in premises {
        let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
        if let Proposition::Constraint(constraint) = proposition
            && let Some(input) = constraint.blank_input()
        {
            return Err(TypeError::BlankInput {
                premise: Box::new(premise.clone()),
                input,
            });
        }
    }
    Ok(())
}

/// Refuses `premises` where one is equal to a map, a list or a set that is
/// past a limit as it is written, whatever its variables are bound to
/// ([`Pattern::never_made`]): what holds it would answer nothing, on every
/// read.
///
/// [`Pattern::never_made`]: crate::Pattern::never_made
pub(crate) fn refuse_outgrown(premises: &[Premise]) -> Result<(), TypeError> {
    for premise in premises {
        let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
        if let Proposition::Constraint(Constraint::Equality(equality)) = proposition
            && let Some(limit) = [&equality.this, &equality.is]
                .into_iter()
                .find_map(|side| side.never_made())
        {
            return Err(TypeError::Outgrown { limit });
        }
    }
    Ok(())
}

/// [`compile_rule`] for a rule the engine writes for itself: a
/// concept's implicit rule, a selecting or covering rule, a head
/// split from a source. Such a rule reads a field under whatever
/// cardinality the reader declared, which is how the cardinality
/// reaches the evaluation, so the open-rule check that an author's rule
/// passes does not apply to it.
pub(crate) fn compile_internal<T: Compile>(
    conclusion: ConceptDescriptor,
    premises: Vec<Premise>,
) -> Result<T, TypeError> {
    compile_rule_as::<T>(conclusion, premises, Vec::new(), Spelling::Now, None)
}

/// [`compile_internal`] for a head of a rule read from its definition, which
/// names it and spells its variables. The head runs under those, so its own
/// spelling is taken where somebody asks for it: a rule has a head or more, all
/// of them are made whenever it is read, and few are ever asked. One too
/// symmetric to be spelled is a head all the same
/// ([`CanonicalSpelling::identity`](canonical::CanonicalSpelling::identity)).
pub(crate) fn compile_defined_head(
    conclusion: ConceptDescriptor,
    premises: Vec<Premise>,
) -> Result<DeductiveRule, TypeError> {
    let writes = Writes::of_concept(&conclusion, Polarity::Assert);
    let spelling = Spelling::Deferred;
    let head = compile_rule_as::<DeductiveRule>(conclusion, premises, Vec::new(), spelling, None)?;
    Ok(head.spelled_later(writes))
}

/// [`compile_internal`] for a selecting rule some of whose fields read a
/// derived relation through a selective aggregator: each such field is
/// folded with its aggregator over the claims the body binds.
pub(crate) fn compile_selective<T: Compile>(
    conclusion: ConceptDescriptor,
    premises: Vec<Premise>,
    reduce: Vec<(String, ReduceSpec)>,
) -> Result<T, TypeError> {
    compile_rule_as::<T>(conclusion, premises, reduce, Spelling::Now, None)
}

/// [`compile_selective`] for a concept's own rule, the rule the engine
/// builds for every concept a query reads: an empty `reduce` for its
/// implicit rule, the folds of a selecting one otherwise. It takes its
/// canonical spelling on first ask, since it is rarely stored, and runs
/// as it was written.
pub(crate) fn compile_concept<T: Compile>(
    conclusion: ConceptDescriptor,
    premises: Vec<Premise>,
    reduce: Vec<(String, ReduceSpec)>,
) -> Result<T, TypeError> {
    compile_rule_as::<T>(conclusion, premises, reduce, Spelling::Deferred, None)
}

#[cfg(test)]
use std::cell::Cell;

#[cfg(test)]
thread_local! {
    /// How many times this thread planned a canonical spelling as one a
    /// body stores (see [`Spelling::Stored`]).
    static STORED_PLANS: Cell<usize> = const { Cell::new(0) };
    /// Whether this thread's compiles add to a rule's working spelling a
    /// negation reading variables nothing binds (see
    /// [`with_unplannable_spelling`]).
    static UNPLANNABLE_SPELLING: Cell<bool> = const { Cell::new(false) };
}

/// How many times this thread planned a canonical spelling as one a body
/// stores.
#[cfg(test)]
pub(crate) fn stored_plans() -> usize {
    STORED_PLANS.with(Cell::get)
}

/// Runs `compile` with every rule's working spelling given a negation
/// that reads variables nothing binds, after the authored spelling has
/// planned: the shape a canonicalisation bug once gave a negated premise
/// (#974), which no canonicalisation in this release produces. It lets a
/// test reach the refusal of a spelling that does not plan.
#[cfg(test)]
pub(crate) fn with_unplannable_spelling<R>(compile: impl FnOnce() -> R) -> R {
    UNPLANNABLE_SPELLING.with(|flag| flag.set(true));
    let result = compile();
    UNPLANNABLE_SPELLING.with(|flag| flag.set(false));
    result
}

/// `canonical`, under [`with_unplannable_spelling`], with its first
/// asserted premise negated over variables of its own.
#[cfg(test)]
fn spoiled(mut canonical: canonical::Canonical) -> Result<canonical::Canonical, TypeError> {
    if !UNPLANNABLE_SPELLING.with(Cell::get) {
        return Ok(canonical);
    }
    let first: Vec<Premise> = canonical
        .premises
        .iter()
        .find(|premise| matches!(premise, Premise::Assert(_)))
        .cloned()
        .into_iter()
        .collect();
    if !first.is_empty() {
        let unbound: deductive::rename::Rename = deductive::rename::variables(&first)
            .into_iter()
            .map(|variable| (variable.clone(), format!("{variable}_unbound")))
            .collect();
        for premise in deductive::rename::rename_premises(&first, &unbound)? {
            if let Premise::Assert(proposition) = premise {
                canonical
                    .premises
                    .push(Premise::Unless(Negation::not(proposition)));
                canonical.renames = None;
            }
        }
    }
    Ok(canonical)
}

/// The shared pipeline. `head` is the rule's set of writes and whether
/// `conclusion` is its concept (see [`compile_writes`]); `None` for a
/// rule the engine writes for itself, whose writes are its concept's
/// when it folds nothing.
fn compile_rule_as<T: Compile>(
    conclusion: ConceptDescriptor,
    premises: Vec<Premise>,
    reduce: Vec<(String, ReduceSpec)>,
    spelling: Spelling,
    head: Option<(Writes, bool)>,
) -> Result<T, TypeError> {
    let shaped = head.as_ref().is_none_or(|(_, shaped)| *shaped);
    // A rule the engine writes for itself (no `head`) is a concept's head,
    // whose writes are its fields'; they are spelled out only where its
    // identity is asked for.
    let writes: Option<Writes> = head.map(|(writes, _)| writes);
    // The writes the analysis reads the head by, for a head that is no
    // concept's.
    let unshaped = writes.as_ref().filter(|_| !shaped);
    // A concept with no required (`with`) attributes is
    // unconstructable (see `ConceptDescriptor`'s `TryFrom` /
    // `Deserialize` and the `#[derive(Concept)]` compile-time
    // assertion), so `conclusion` is guaranteed non-degenerate
    // here; no explicit emptiness check is needed.

    // An inductive rule wakes by the relations its premises read, and a
    // direct read of a relation that is not a constant names none: a
    // write it would match could never wake the rule. It is refused
    // here, before it is stored, rather than left to fire on its other
    // premises only.
    if matches!(T::KIND, RuleKind::Inductive)
        && let Some(premise) = premises.iter().find_map(|premise| {
            let proposition = match premise {
                Premise::Assert(proposition) | Premise::Unless(Negation(proposition)) => {
                    proposition
                }
            };
            let direct = matches!(
                proposition,
                Proposition::Attribute(_) | Proposition::OptionalAttribute(_)
            );
            (direct && statement::direct_reach(proposition).is_none()).then(|| premise.to_string())
        })
    {
        return Err(TypeError::UnnamedRelation { premise });
    }

    // Analyze first: inference + narrowing + required-head /
    // Coalesce / reduce checks + dependency graph, all from the
    // premises, before any execution order is chosen. The original
    // premises are kept for the error-path display rule.
    // A concept premise reads the fields it names and the required
    // ones: an optional field it leaves out decides nothing, and
    // selecting it could put the concept on a cycle with the rules
    // deriving that field (see `ConceptQuery::narrowed`). An optional
    // field bound to a variable the rule reads nowhere else is one it
    // leaves out: the variable binds nothing, and a blank there is how
    // the rule's identity spells it (`canonical::once_used`).
    // Counted only for a rule that applies a concept with an optional
    // field, which is the only place the count narrows anything.
    // A concept premise binding a name its concept does not have is a
    // misspelled field. It is refused once the analysis has run, so a
    // variable the misspelling leaves unbound is refused as unbound.
    let stray: Option<String> = premises.iter().find_map(|premise| match premise {
        Premise::Assert(Proposition::Concept(query))
        | Premise::Unless(Negation(Proposition::Concept(query))) => query.stray().map(String::from),
        _ => None,
    });
    let reads_optional = premises.iter().any(|premise| match premise {
        Premise::Assert(Proposition::Concept(query))
        | Premise::Unless(Negation(Proposition::Concept(query))) => query
            .predicate
            .with()
            .iter()
            .any(|(_, field)| field.is_optional()),
        _ => false,
    });
    // A premise written twice is the premise once, as the identity
    // reads it: counted twice, a variable each copy uses once would be
    // read as a join, and an optional field bound to it kept, which
    // under `unless` leaves the variable unbound.
    let premises = if reads_optional {
        canonical::distinct(premises)?
    } else {
        premises
    };
    let mut once = if reads_optional {
        canonical::once_used(
            &conclusion,
            &premises,
            &reduce,
            &deductive::rename::variables(&premises),
        )
    } else {
        BTreeSet::new()
    };
    if let Some(writes) = writes.as_ref().filter(|_| !once.is_empty()) {
        for name in writes.variables() {
            once.remove(&name);
        }
    }
    let premises: Vec<Premise> = premises
        .into_iter()
        .map(|premise| match premise {
            Premise::Assert(Proposition::Concept(query)) => {
                Premise::Assert(Proposition::Concept(query.narrowed_by(&once)))
            }
            Premise::Unless(Negation(Proposition::Concept(query))) => {
                Premise::Unless(Negation(Proposition::Concept(query.narrowed_by(&once))))
            }
            other => other,
        })
        .collect();
    // A concept premise that holds a map or a list of terms
    // reads the whole value into a variable, and an equality between
    // that variable and the pattern follows it, so everything that
    // analyses or evaluates the body meets terms only.
    let display_premises = premises.clone();
    // A shaped premise and a write holding a pattern, or retracting what
    // a cell holds, are kept as written (`written`) for the rule's
    // identity and its body, and run as what they lower to. A rule
    // holding neither lowers nothing and keeps nothing apart.
    if let Some(premise) = shaped::negated(&premises) {
        return Err(TypeError::NegatedPattern { premise });
    }
    // What a set's part collected has an order no set has, and is read
    // nowhere but under a run of a set in the head. Asked of every rule
    // its writer compiles, one a peer stored among them, and of none the
    // engine rebuilds of one, whose patterns may be lowered.
    if spelling.is_stored() {
        collected::check(&premises, writes.as_ref(), &reduce)?;
    }
    let mut number = 0u64;
    let premises = pattern::lower_with(premises, pattern::Lowering::Concepts, &mut number);
    // A write's lowering names what it adds apart from a premise's: a
    // whole by its pattern alone, a retracted value by its relation.
    let lowered_writes = writes.as_ref().and_then(|writes| writes.lowered(&mut 0));
    let holds_shaped = premises.iter().any(shaped::lowers);
    let written: Option<Vec<Premise>> =
        (holds_shaped || lowered_writes.is_some()).then(|| premises.clone());
    let premises = if holds_shaped {
        pattern::lower_with(premises, pattern::Lowering::Every, &mut number)
    } else {
        premises
    };
    let (run_writes, write_premises) = match lowered_writes {
        Some((writes, premises)) => (Some(writes), premises),
        None => (None, Vec::new()),
    };
    let premises = if write_premises.is_empty() {
        premises
    } else {
        premises
            .into_iter()
            .chain(write_premises.iter().cloned())
            .collect()
    };
    // The writes the analysis reads the head by, as the rule makes them.
    let unshaped = match &run_writes {
        Some(run) if !shaped => Some(run),
        _ => unshaped,
    };
    let authored_reduce = reduce.clone();
    encodable_constants(&conclusion, &premises, &reduce)?;
    if spelling.is_stored() {
        readable_constants(&premises)?;
    }
    if let Some(writes) = &writes {
        for (_, write) in writes.iter() {
            for term in [Some(&write.of), write.key.as_ref()]
                .into_iter()
                .flatten()
                .chain(write.value_terms())
            {
                if let Term::Constant(value) = term {
                    encodable(value)?;
                }
            }
        }
    }
    let mut analysis =
        match analyzer::analyze_head(conclusion.clone(), premises, T::KIND, reduce, unshaped) {
            Ok(analysis) => analysis,
            Err(err) => {
                let rule = T::in_progress(conclusion, display_premises);
                return Err(match err {
                    AnalysisError::Inference { reason } => TypeError::TypeInference { reason },
                    AnalysisError::RequiredHeadFromOptional { variable } => {
                        TypeError::RequiredHeadFromOptional {
                            rule: Box::new(rule.into()),
                            variable,
                        }
                    }
                    AnalysisError::CoalesceTypeMismatch { reason } => {
                        TypeError::CoalesceTypeMismatch {
                            rule: Box::new(rule.into()),
                            reason,
                        }
                    }
                    AnalysisError::NegatedOptional => TypeError::NegatedOptional {
                        rule: Box::new(rule.into()),
                    },
                    AnalysisError::SuppliedInRule { formula } => {
                        TypeError::SuppliedInRule { formula }
                    }
                    AnalysisError::ReducedFieldCollision { field } => {
                        TypeError::ReducedFieldCollision {
                            rule: Box::new(rule.into()),
                            field,
                        }
                    }
                    AnalysisError::HeadField {
                        field,
                        declared,
                        variable,
                        inferred,
                        reason,
                        bound_by,
                    } => TypeError::HeadField {
                        rule: Box::new(rule.into()),
                        field,
                        declared,
                        variable,
                        inferred,
                        reason,
                        bound_by,
                    },
                    AnalysisError::HeadLayer {
                        field,
                        layer,
                        reason,
                    } => TypeError::HeadLayer {
                        rule: Box::new(rule.into()),
                        field,
                        layer,
                        reason,
                    },
                    // Entry-scoped reduce errors pass through unchanged.
                    AnalysisError::Reduce(error) => *error,
                });
            }
        };

    // A read of blanks alone is feasible as the planner orders by, since a
    // blank requires no binding, and has nothing to look up by in any
    // order. Refused here rather than at every read of the conclusion.
    for premise in &analysis.premises {
        let proposition = match premise {
            Premise::Assert(proposition) => proposition,
            Premise::Unless(Negation(proposition)) => proposition,
        };
        let unconstrained = match proposition {
            Proposition::Attribute(query) => query.is_unconstrained(),
            Proposition::OptionalAttribute(query) => query.query().is_unconstrained(),
            _ => false,
        };
        if unconstrained {
            return Err(TypeError::UnconstrainedRead {
                premise: Box::new(premise.clone()),
            });
        }
    }

    refuse_blank_inputs(&analysis.premises)?;
    refuse_outgrown(&analysis.premises)?;

    // Verify the rule is plannable: ordering at an empty scope
    // surfaces unsatisfiable premises (e.g. a formula whose
    // required input is never bound) as a planning error.
    let binds = Planner::binds(&analysis.premises, &analysis.types)?;
    if spelling.is_stored() {
        unsettled::check(&analysis.premises, &analysis.types)?;
    }

    // Verify that every conclusion parameter is derived by one of
    // the premises; otherwise the rule could never fully bind its
    // output. *Reduced* fields are exempt — the fold defines them,
    // never the body — but each fold's input variable must itself be
    // bound by the body.
    let reduced = |name: &str| analysis.reduce.iter().any(|entry| entry.field == name);
    // A head of writes that is no concept's needs each write's entity and
    // key bound, and the value of each write it makes wherever the body
    // matches.
    let required: Vec<String> = match unshaped {
        Some(writes) => writes
            .iter()
            .flat_map(|(_, write)| {
                let mut names: Vec<String> = Vec::new();
                for term in [Some(&write.of), write.key.as_ref()].into_iter().flatten() {
                    names.extend(term.name().map(String::from));
                }
                if !write.optional {
                    names.extend(write.value().name().map(String::from));
                }
                names
            })
            .collect(),
        None => conclusion.required_operands().collect(),
    };
    let unbound = required
        .into_iter()
        .filter(|name| !reduced(name))
        .find(|name| !binds.contains(name))
        .or_else(|| {
            // A reducing rule's optional non-reduced fields join the
            // derived grouping set, and the fold looks every grouping
            // term up on every row — a never-bound one would fail
            // every evaluation at runtime, where a plain rule simply
            // omits it from the conclusion. Reject it here instead.
            (!analysis.reduce.is_empty())
                .then(|| {
                    conclusion
                        .with()
                        .iter()
                        .filter(|(_, attribute)| attribute.is_optional())
                        .map(|(name, _)| name)
                        .filter(|name| !reduced(name))
                        .find(|name| !binds.contains(name))
                        .map(String::from)
                })
                .flatten()
        })
        .or_else(|| {
            analysis
                .reduce
                .iter()
                .flat_map(|entry| {
                    iter::once(&entry.input)
                        .chain(&entry.by)
                        .chain(&entry.with)
                        .filter_map(Term::name)
                })
                .find(|name| !binds.contains(name))
                .map(String::from)
        });
    if let Some(variable) = unbound {
        let rule = T::in_progress(conclusion, analysis.premises);
        return Err(TypeError::UnboundVariable {
            rule: Box::new(rule.into()),
            variable,
        });
    }
    // A head field writing into a variable layer (`in: ?at`) writes into
    // the layer the body binds the variable to. One the body binds
    // nowhere, or only under `unless`, which binds nothing, names no
    // layer, so the rule is refused rather than written into the primary.
    let unbound_layer = conclusion
        .with()
        .iter()
        .filter_map(|(_, field)| field.descriptor().layer().and_then(Term::name))
        .find(|layer| !binds.contains(layer));
    if let Some(layer) = unbound_layer {
        let mut required = Environment::new();
        required.add(layer);
        return Err(TypeError::RequiredBindings { required });
    }

    // The rule's canonical spelling: variables renamed by the body's
    // structure, a variable used once spelled as a blank and premises
    // sorted, so one body spelled two ways is one rule to everything
    // keyed by its identity. The identity names the head's fields by
    // the same structure, so how a writer labels them does not reach
    // it; the spelling the rule runs under keeps the head's operands
    // (`this`, each field and each keyed field's key) as written, since
    // a query binds the head by them. The narrowed premises are
    // canonicalised and analysed again, which is the same analysis
    // under other names; the authored spelling is kept for display,
    // and the canonical one is what the body stores. A rule the engine
    // writes for itself takes it on first ask (see
    // `DeductiveRule::canonical_spelling`), and runs as it was written.
    // The checks the spelling makes of the rule as such, before it is
    // deferred: a rule whose spelling waits is refused as any other.
    if let Some(field) = stray {
        return Err(TypeError::UnknownField { field });
    }
    canonical::reserved_in_premises(written.as_deref().unwrap_or(&analysis.premises))?;
    if shaped {
        canonical::reserved(&conclusion)?;
    }
    if spelling == Spelling::Deferred {
        return Ok(T::from_analysis(AnalyzedRule {
            shaped,
            writes: writes.map(Arc::new),
            ..analysis
        }));
    }
    // The rule as written, which its identity and its body hold: the
    // premises before a shaped one was lowered, and the writes before one
    // holding a pattern was.
    let spelled: &[Premise] = written.as_deref().unwrap_or(&analysis.premises);
    let canonical = match &writes {
        Some(writes) if spelling == Spelling::Defined => {
            let running = canonical::running(writes, spelled)?;
            let spelled = canonical::CanonicalSpelling::later(writes.clone(), spelled.to_vec());
            let Some(premises) = running else {
                // It runs as it is written, which is analysed already.
                analysis.authored = written.map(|premises| {
                    Arc::new(Authored {
                        premises,
                        reduce: analysis.reduce.clone(),
                        writes: run_writes.as_ref().map(|_| Arc::new(writes.clone())),
                    })
                });
                analysis.writes = Some(Arc::new(run_writes.unwrap_or_else(|| writes.clone())));
                analysis.canonical = Some(Arc::new(spelled));
                return Ok(T::from_analysis(analysis));
            };
            canonical::Canonical {
                premises,
                reduce: authored_reduce.clone(),
                spelled,
                renames: None,
            }
        }
        // A folding write's fold reads only variables its write names,
        // which the working spelling keeps as given.
        Some(writes) if writes.folds() => canonical::Canonical {
            reduce: authored_reduce.clone(),
            ..canonical::canonicalize_writes(writes, spelled)?
        },
        Some(writes) => canonical::canonicalize_writes(writes, spelled)?,
        None if authored_reduce.is_empty() => canonical::canonicalize_writes(
            &Writes::of_concept(&conclusion, Polarity::Assert),
            spelled,
        )?,
        None => canonical::canonicalize(
            &conclusion,
            &analysis.premises,
            &authored_reduce
                .iter()
                .map(|(field, _)| {
                    let entry = analysis
                        .reduce
                        .iter()
                        .find(|entry| entry.field == *field)
                        .expect("an analysed reduce clause keeps every field");
                    (field.clone(), ReduceSpec::from(entry))
                })
                .collect::<Vec<_>>(),
        )?,
    };
    #[cfg(test)]
    let canonical = spoiled(canonical)?;
    let respelled = canonical.premises != spelled;
    let renames = canonical.renames;
    let kept = written.is_some();
    let analyzed = analysis;
    let authored = Authored {
        premises: written.unwrap_or_else(|| analyzed.premises.clone()),
        reduce: analyzed.reduce.clone(),
        writes: run_writes
            .as_ref()
            .and_then(|_| writes.clone())
            .map(Arc::new),
    };
    // The working spelling as the engine runs it: its shaped premises
    // lowered, and the premises its writes need beside them, which name
    // only the head's variables, kept as written.
    let working = if kept {
        let mut working = pattern::lower_with(canonical.premises, pattern::Lowering::Every, &mut 0);
        working.extend(write_premises);
        working
    } else {
        canonical.premises
    };
    // The working spelling is nearly always the premises as they were
    // analyzed with their locals renamed, and then so is its analysis, and it
    // plans as they did.
    let names = renames.and_then(|_| renaming(&analyzed.premises, &working));
    let unheld = analyzed.unheld.clone();
    let renamed = names.is_some();
    let mut analysis = match names {
        Some(names) => {
            let premises = rename_named(&analyzed.premises, &names)?;
            analyzed.respelled(conclusion.clone(), premises, &names)
        }
        None => analyzer::analyze_head(
            conclusion.clone(),
            working,
            T::KIND,
            canonical.reduce,
            unshaped,
        )
        .map_err(|error| TypeError::TypeInference {
            reason: format!("canonical spelling fails analysis: {error:?}"),
        })?,
    };
    if respelled && !renamed {
        // The body stores the canonical spelling, and reading it back
        // plans it: one that does not plan (a variable a negation reads
        // and nothing binds, say) is refused here with the error the
        // reader would give, rather than stored and found unreadable. A
        // rule the engine builds while it reads is never stored, so it
        // does not pay for this plan on every read.
        if spelling.is_stored() {
            #[cfg(test)]
            STORED_PLANS.with(|count| count.set(count.get() + 1));
            Planner::binds(&analysis.premises, &analysis.types)?;
        }
    }
    if respelled || kept {
        analysis.authored = Some(Arc::new(authored));
    }
    analysis.shaped = shaped;
    analysis.unheld = unheld;
    analysis.writes = run_writes.or(writes).map(Arc::new);
    analysis.canonical = Some(Arc::new(canonical.spelled));

    Ok(T::from_analysis(analysis))
}

/// `premises` renamed as `names` says, each that names none of them as it is.
fn rename_named(premises: &[Premise], names: &Rename) -> Result<Vec<Premise>, TypeError> {
    let mut renamed = Vec::with_capacity(premises.len());
    for premise in premises {
        let named = premise.parameters();
        let mut named = named.leaves().filter_map(Term::name);
        if named.any(|name| names.contains_key(name)) {
            renamed.extend(rename_premises(from_ref(premise), names)?);
        } else {
            renamed.push(premise.clone());
        }
    }
    Ok(renamed)
}

/// The renaming that makes `to` of `from`, two lists of premises alike but for
/// what their variables are called: `None` where one name stands for two.
fn renaming(from: &[Premise], to: &[Premise]) -> Option<Rename> {
    if from.len() != to.len() {
        return None;
    }
    let mut names = Rename::new();
    let mut taken: HashMap<String, String> = HashMap::new();
    for (from, to) in from.iter().zip(to) {
        let (from, to) = (from.parameters(), to.parameters());
        let mut others = to.leaves();
        for term in from.leaves() {
            let (Some(one), Some(other)) = (term.name(), others.next()?.name()) else {
                continue;
            };
            let known = names.entry(one.into()).or_insert_with(|| other.into());
            let back = taken.entry(other.into()).or_insert_with(|| one.into());
            if known != other || back != one {
                return None;
            }
        }
    }
    names.retain(|from, to| from != to);
    Some(names)
}

/// Refuse a constant no stored body can carry (see
/// [`encodable_constants`]).
fn encodable(value: &Value) -> Result<(), TypeError> {
    let reason = match value {
        Value::Float(float) if float.is_nan() => "NaN is not a value",
        Value::Float(float) if float.is_infinite() => "a stored rule holds finite floats",
        Value::UnsignedInt(natural) if *natural > u128::from(u64::MAX) => {
            "a stored rule holds integers of at most 64 bits"
        }
        Value::SignedInt(integer) if i64::try_from(*integer).is_err() => {
            "a stored rule holds integers of at most 64 bits"
        }
        _ => return Ok(()),
    };
    Err(TypeError::UnencodableConstant {
        value: format!("{value:?}"),
        reason: reason.to_string(),
    })
}

/// Refuse a constant no stored body can carry, before the rule is
/// analysed: a body holds integers of at most 64 bits (a natural up to
/// `u64::MAX`, an integer in `i64`'s range, which is what the reader's
/// JSON detour admits), finite floats and decimals within the place
/// limit, and NaN is not a value.
/// Checked here so a rule that compiles always stores, where the
/// storage path cannot report an error.
fn encodable_constants(
    conclusion: &ConceptDescriptor,
    premises: &[Premise],
    reduce: &[(String, ReduceSpec)],
) -> Result<(), TypeError> {
    fn unencodable(value: &Value) -> Option<&'static str> {
        const INTEGERS: &str = "a stored rule holds integers of at most 64 bits";
        const PLACES: &str = "a decimal has at most 271291 places after the point";
        const _: () = assert!(dialog_number::MAX_DECIMAL_PLACES == 271_291);
        match value {
            Value::Float(float) if float.is_nan() => Some("NaN is not a value"),
            Value::Float(float) if float.is_infinite() => Some("a stored rule holds finite floats"),
            Value::UnsignedInt(natural) if *natural > u128::from(u64::MAX) => Some(INTEGERS),
            Value::SignedInt(integer) if i64::try_from(*integer).is_err() => Some(INTEGERS),
            // A rule's constant past the place limit would be refused by
            // every commit that fires it, and no decimal read sees it.
            Value::Decimal(decimal) if decimal.exceeds_decimal_places() => Some(PLACES),
            _ => None,
        }
    }
    let refuse = |value: &Value| -> Result<(), TypeError> {
        match unencodable(value) {
            Some(reason) => Err(TypeError::UnencodableConstant {
                value: format!("{value:?}"),
                reason: reason.to_string(),
            }),
            None => Ok(()),
        }
    };
    let listed = |concept: &ConceptDescriptor| -> Result<(), TypeError> {
        concept
            .with()
            .iter()
            .flat_map(|(_, field)| field.descriptor().among())
            .try_for_each(refuse)
    };
    // A type whose bounds no value of it lies within is refused: its
    // interval is advisory, so it would admit every value of its members.
    // So is a type bounded by a float that is not finite and left (an
    // infinity at the end of its side bounds nothing and is no longer
    // there): it has no spelling a body reads back (see
    // `wire::unspellable`), and is refused as a constant no body can carry
    // is. Emptiness first, so `{int} >= inf` is named for what it is.
    let spelled = |kind: Option<Kind>| -> Result<(), TypeError> {
        if let Some(bounds) = kind.as_ref().and_then(uninhabited) {
            return Err(TypeError::EmptyInterval { bounds });
        }
        match kind.as_ref().and_then(unspellable) {
            Some((bound, reason)) => Err(TypeError::UnencodableConstant {
                value: format!("{bound:?}"),
                reason: reason.to_string(),
            }),
            None => Ok(()),
        }
    };
    listed(conclusion)?;
    for premise in premises {
        for (_, term) in premise.parameters().iter() {
            match term {
                Term::Constant(value) => refuse(value)?,
                variable => spelled(variable.kind())?,
            }
        }
        if let Premise::Assert(Proposition::Constraint(Constraint::TypeOf(type_of)))
        | Premise::Unless(Negation(Proposition::Constraint(Constraint::TypeOf(type_of)))) =
            premise
        {
            spelled(Some(type_of.is.clone()))?;
        }
        // A constant or a type inside a map or a list of terms is stored as
        // one is anywhere else.
        for (_, pattern) in premise.parameters().shapes() {
            for term in pattern.terms() {
                match term {
                    Term::Constant(value) => refuse(value)?,
                    variable => spelled(variable.kind())?,
                }
            }
        }
        if let Premise::Assert(Proposition::Concept(query))
        | Premise::Unless(Negation(Proposition::Concept(query))) = premise
        {
            listed(&query.predicate)?;
        }
    }
    for (_, spec) in reduce {
        if let Term::Constant(value) = &spec.of {
            refuse(value)?;
        }
    }
    Ok(())
}

/// Refuse a premise holding a constant that names nothing to read
/// ([`Proposition::slots`]): evaluating it fails, which would fail every
/// read of what the rule concludes, and every commit that wakes the rule.
/// Of several, the one named is the least, so the order the premises are
/// written in does not choose it.
fn readable_constants(premises: &[Premise]) -> Result<(), TypeError> {
    let mut unreadable: BTreeSet<(String, String, &str)> = BTreeSet::new();
    for premise in premises {
        let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
        for slot in proposition.slots() {
            if let Some(value) = slot.misread() {
                let spelled = Term::<Any>::Constant(value.clone());
                let value = serde_json::to_string(&spelled).unwrap_or_else(|_| spelled.to_string());
                unreadable.insert((slot.name.to_string(), value, slot.expected()));
            }
        }
    }
    match unreadable.pop_first() {
        Some((slot, value, expected)) => Err(TypeError::UnreadableConstant {
            slot,
            value,
            expected: expected.to_string(),
        }),
        None => Ok(()),
    }
}

/// Helper for the [`Display`] impls on [`DeductiveRule`] and
/// [`InductiveRule`]; both render their schema the same way.
pub(crate) fn fmt_rule_schema(conclusion: &ConceptDescriptor, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "{} {{", conclusion.this())?;
    write!(f, "this: {},", Type::Entity)?;
    for (name, attribute) in conclusion.with().iter() {
        match attribute.content_type() {
            Some(ty) => write!(f, "{}: {},", name, ty)?,
            None => write!(f, "{}: Any,", name)?,
        }
    }
    write!(f, "}}")
}

/// Macro for creating When collections with clean array-like syntax
///
/// This macro provides the most concise way to create rule conditions:
///
/// ```rust
/// use dialog_query::{when, When, Term, Any, corpus::Value, the};
/// use dialog_query::AttributeQuery;
///
/// fn example() -> impl When {
///     let r1 = AttributeQuery::new(
///         Term::from(the!("ns/attr1")),
///         Term::var("entity"),
///         Term::<Any>::constant("value1".to_string()),
///         Term::blank(),
///         None,
///     );
///     let r2 = AttributeQuery::new(
///         Term::from(the!("ns/attr2")),
///         Term::var("entity"),
///         Term::<Any>::var("value2"),
///         Term::blank(),
///         None,
///     );
///
///     when![r1, r2]
/// }
/// ```
#[macro_export]
macro_rules! when {
    [$($item:expr),* $(,)?] => {
        $crate::rule::Premises::from(vec![$($item),*])
    };
}

#[cfg(test)]
mod tests {
    extern crate self as dialog_query;

    use core::option::Option as Maybe;

    use super::*;
    use crate::concept::descriptor::ConceptDescriptor;
    use crate::corpus::{Entity, Type};
    use crate::session::RuleRegistry;
    use crate::term::Term;
    use crate::{AttributeStatement, Concept, Query};

    // Define a Person concept for testing via `#[derive(Concept)]`.
    // The newtypes live in a module named `person` so the attribute
    // domain defaults to `person`, yielding `person/name` and
    // `person/age` to match the facts the scaffold previously asserted.
    mod person {
        use crate::Attribute;

        /// Name of the person
        #[derive(Attribute, Clone, PartialEq)]
        pub struct Name(pub String);

        /// Age of the person
        #[derive(Attribute, Clone, PartialEq)]
        pub struct Age(pub u32);
    }

    /// A person concept used by the rule scaffold tests below.
    #[derive(Concept, Debug, Clone)]
    pub struct Person {
        pub this: Entity,
        /// Name of the person (`person/name`)
        pub name: person::Name,
        /// Age of the person (`person/age`)
        pub age: person::Age,
    }

    #[dialog_common::test]
    async fn it_installs_rule() {
        // Define a rule function using the clean API
        fn person_rule(person: Query<Person>) -> impl When {
            (Query::<Person> {
                this: person.this,
                name: person.name,
                age: person.age,
            },)
        }

        // Verify rule installs into registry
        let mut rules = RuleRegistry::new();
        let concept = Person::descriptor().clone();
        let premises = person_rule(Query::<Person>::default())
            .into_premises()
            .into_vec();
        let rule = DeductiveRule::new(concept, premises).unwrap();
        let result = rules.register(rule);
        assert!(result.is_ok(), "register should work");
    }

    mod macro_person {
        use crate::Attribute;

        /// Name of the person
        #[derive(Attribute, Clone, PartialEq)]
        pub struct Name(pub String);

        /// Birthday of the person
        #[derive(Attribute, Clone, PartialEq)]
        pub struct Birthday(pub u32);
    }

    #[derive(Concept, Debug, Clone)]
    pub struct MacroPerson {
        /// Person entity
        pub this: Entity,

        /// Name of the person
        pub name: macro_person::Name,

        /// Birthday of the person
        pub birthday: macro_person::Birthday,
    }

    #[dialog_common::test]
    fn it_generates_derived_rule_types() {
        // Test that the generated module and types exist
        let entity = Term::var("person_entity");

        // Test the generated Query struct
        let _person_match = Query::<MacroPerson> {
            this: entity.clone(),
            name: Term::var("person_name"),
            birthday: Term::var("person_birthday"),
        };

        // Test that MacroPerson implements Concept
        let concept: ConceptDescriptor = MacroPerson::descriptor().clone();
        // Operator is now a computed URI
        assert!(
            concept.this().to_string().starts_with("concept:"),
            "Operator should be a concept URI"
        );

        // Test the attributes() method. `with()` iterates sorted by
        // field name (BTreeMap), so look fields up by name rather
        // than positionally.
        let attrs = concept.with().iter().collect::<Vec<_>>();
        assert_eq!(attrs.len(), 2);

        let name = attrs
            .iter()
            .find(|(field, _)| *field == "name")
            .map(|(_, f)| f)
            .expect("name field present");
        assert_eq!(name.domain(), "macro-person");
        assert_eq!(name.name(), Some("name"));
        assert_eq!(name.description(), "Name of the person");
        assert_eq!(name.content_type(), Some(Type::String));

        let birthday = attrs
            .iter()
            .find(|(field, _)| *field == "birthday")
            .map(|(_, f)| f)
            .expect("birthday field present");
        assert_eq!(birthday.domain(), "macro-person");
        assert_eq!(birthday.name(), Some("birthday"));
        assert_eq!(birthday.description(), "Birthday of the person");
        assert_eq!(birthday.content_type(), Some(Type::U32));

        // Test that MacroPerson implements Rule
        let test_match = Query::<MacroPerson> {
            this: Term::var("person"),
            name: Term::var("name"),
            birthday: Term::var("birthday"),
        };

        let when_result = MacroPerson::when(test_match);
        assert_eq!(when_result.len(), 2); // Should have 2 field statements
    }

    #[dialog_common::test]
    fn it_exposes_attribute_descriptors() {
        // Test that attribute descriptors are accessible via inherent methods
        let name_desc = macro_person::Name::descriptor();
        let birthday_desc = macro_person::Birthday::descriptor();
        assert_eq!(name_desc.domain(), "macro-person");
        assert_eq!(name_desc.name(), Some("name"));
        assert_eq!(birthday_desc.domain(), "macro-person");
        assert_eq!(birthday_desc.name(), Some("birthday"));
    }

    mod macro_employee {
        use crate::Attribute;

        /// Person's first name
        #[derive(Attribute, Clone, PartialEq)]
        pub struct GivenName(pub String);

        /// Person's preferred nickname
        #[derive(Attribute, Clone, PartialEq)]
        pub struct Nickname(pub String);

        /// Person's age in years
        #[derive(Attribute, Clone, PartialEq)]
        pub struct Age(pub u32);
    }

    /// Concept with both required and optional fields. Exercises the
    /// `Option<T>` branch of the `#[derive(Concept)]` macro: typed
    /// `Term<Option<U>>` query field, optional field flagged in the
    /// unified `with` map, and optional realize via `Binding`.
    #[derive(Concept, Debug, Clone)]
    pub struct MacroEmployee {
        /// Employee entity
        pub this: Entity,
        /// Required given name
        pub given_name: macro_employee::GivenName,
        /// Optional preferred nickname
        pub nickname: Option<macro_employee::Nickname>,
        /// Optional age
        pub age: Option<macro_employee::Age>,
    }

    #[dialog_common::test]
    fn it_emits_typed_optional_terms_in_macro() {
        // The query struct must accept `Term<Option<String>>` and
        // `Term<Option<u32>>` for the optional fields. Constructing the
        // query with these types is itself a compile-time test.
        let _query = Query::<MacroEmployee> {
            this: Term::var("emp"),
            given_name: Term::<String>::var("emp_given"),
            nickname: Term::<Option<String>>::var("emp_nickname"),
            age: Term::<Option<u32>>::var("emp_age"),
        };

        // Default-constructed query: every field is a named variable
        // including the optional ones.
        let default = Query::<MacroEmployee>::default();
        assert!(matches!(default.this, Term::Variable { .. }));
        assert!(matches!(default.given_name, Term::Variable { .. }));
        assert!(matches!(default.nickname, Term::Variable { .. }));
        assert!(matches!(default.age, Term::Variable { .. }));

        // Concept descriptor: all fields live in a single `with`
        // map, with optionality carried per-field. The required
        // field is flagged required; the optional ones are flagged
        // optional. Iteration is sorted by field name.
        let concept: ConceptDescriptor = MacroEmployee::descriptor().clone();
        assert_eq!(concept.with().iter().count(), 3);

        let required: Vec<&str> = concept
            .with()
            .iter()
            .filter(|(_, field)| !field.is_optional())
            .map(|(name, _)| name)
            .collect();
        assert_eq!(required, vec!["given-name"]);

        let optional: Vec<&str> = concept
            .with()
            .iter()
            .filter(|(_, field)| field.is_optional())
            .map(|(name, _)| name)
            .collect();
        // Sorted by name: "age" < "nickname".
        assert_eq!(optional, vec!["age", "nickname"]);

        // Rule body emits one attribute query per field (required
        // *and* optional), with the resolution derived from each
        // field's `<F as ConceptField>::OPTIONAL` const. For
        // MacroEmployee (1 required + 2 optional fields), `when()`
        // returns 3 attribute queries.
        let when_result = MacroEmployee::when(Query::<MacroEmployee>::default());
        assert_eq!(when_result.len(), 3);
    }

    #[dialog_common::test]
    fn it_persists_only_some_optional_values() {
        // IntoIterator emits a relation per field: required always,
        // optional only when `Some(_)`. With one Some and one None,
        // we should see exactly two statements (1 required + 1 Some).
        let entity = Entity::new().unwrap();
        let employee = MacroEmployee {
            this: entity,
            given_name: macro_employee::GivenName("Ada".into()),
            nickname: Some(macro_employee::Nickname("AL".into())),
            age: None,
        };

        let statements: Vec<AttributeStatement> = employee.into_iter().collect();
        assert_eq!(statements.len(), 2);
    }

    /// Aliasing `Option` to another name still routes through the
    /// `ConceptField` impl for `Option<N>`. Proves the macro does
    /// not depend on syntactic detection of the literal `Option`
    /// identifier; Rust's type system resolves the alias to the
    /// underlying `Option<N>` shape at type-check time, picking
    /// up the right blanket impl.
    #[dialog_common::test]
    fn it_routes_optional_through_alias_via_concept_field() {
        #[derive(Concept, Debug, Clone)]
        #[allow(dead_code)]
        pub struct AliasedConcept {
            /// Entity
            pub this: Entity,
            /// Required name
            pub given_name: macro_employee::GivenName,
            /// Optional nickname, spelled via an aliased Option
            pub nickname: Maybe<macro_employee::Nickname>,
        }

        // Concept descriptor must flag `nickname` optional in the
        // unified `with` map. If the macro were doing syntactic
        // Option detection by ident name, `Maybe` would not match
        // and `nickname` would land as required: wrong.
        let concept: ConceptDescriptor = AliasedConcept::descriptor().clone();
        assert_eq!(concept.with().iter().count(), 2);

        let required: Vec<&str> = concept
            .with()
            .iter()
            .filter(|(_, field)| !field.is_optional())
            .map(|(name, _)| name)
            .collect();
        assert_eq!(required, vec!["given-name"]);

        let optional: Vec<&str> = concept
            .with()
            .iter()
            .filter(|(_, field)| field.is_optional())
            .map(|(name, _)| name)
            .collect();
        assert_eq!(optional, vec!["nickname"]);
    }
}
