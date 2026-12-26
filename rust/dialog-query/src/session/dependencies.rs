//! Program-level dependency analysis over the installed rule set.
//!
//! Rules live in the database and can be installed concurrently on
//! multiple replicas, each install fully valid in isolation, so
//! stratification is a *whole-set* property, not an install-time
//! one: [`RuleRegistry::register`](super::rule_registry::RuleRegistry::register)
//! accepts every rule unconditionally (replicas must converge on the
//! merged rule set regardless of stratifiability) and the merged set
//! is analyzed here, after the fact.
//!
//! The analysis builds the Apt-Blair-Walker dependency graph over
//! concepts: one node per concept, an edge from a rule's conclusion
//! to each concept its body references, tagged with the polarity of
//! the reference (`unless` premises are negative, a set-widened read
//! of an attribute concept or of an optional field is optional, and
//! every positive premise of a *reducing* rule is aggregating — its
//! fold reads the complete relation). Tarjan's algorithm computes the
//! strongly connected components; a concept is *recursive* when its
//! component is non-trivial.
//!
//! Outside a component, negation, optional reads and folds have
//! stratified semantics: the premise reads a relation derived in full
//! before the rule runs. Inside a component such a premise would read a
//! set the cycle is still deriving, which has no stratified meaning. A
//! cardinality-one read inside its own component is an absence test
//! only when the rule decides on the value read (see [`decides`]) or, in an
//! attribute premise, makes another value of it (see [`passes_along`]): a
//! rule passing the value along reads every candidate the fixpoint
//! derives, and its readers elect the newest at the exit, so the
//! component stays positive.
//!
//! A merge of rule sets each fine on its own can close a cycle through
//! an absence test, so it is never refused at install: the analysis
//! *quarantines* a rule of the cycle instead
//! ([`ProgramAnalysis::quarantined`]), and evaluation leaves it out.
//! A rule that tests for what it concludes closes a cycle by itself, and is
//! chosen first, whatever else is installed. Else the rule chosen is the
//! first of the cycle, as they were installed
//! ([`Installed`]), to close it: every read was well defined before it
//! arrived. A rule of the cycle that it is there without, as one that only
//! passes along what another concludes, stays, whenever it was installed.
//! Among rules installed together it is the one inside the cycle
//! deriving what the cycle's plainest absence test reads (an `unless`,
//! an optional read or a fold before a decided read), so the test keeps
//! the meaning it had over everything outside the cycle; when the
//! test's own rule derives what it tests, that rule. Then the greatest
//! identity. Install order comes from the commits indexing the rules,
//! which every replica sees the same, so replicas with the same history
//! quarantine the same rules, and a quarantine lifts by itself once a
//! rule of the cycle is retracted.
//! An aggregating edge inside a component is an absence test like any
//! other, as plain as an `unless`: a fold has no reading over a set
//! still growing, so a rule of the cycle is quarantined. One left over
//! in a cycle with no rule to set aside is a violation.
//!
//! Callers consume the analysis three ways:
//!
//! - [`RuleRegistry::validate`](super::rule_registry::RuleRegistry::validate)
//!   returns every [`AggregationViolation`] in the program, for
//!   callers that want immediate feedback after an install or a merge.
//! - [`ProgramAnalysis::quarantined`] lists the rules set aside and the
//!   cycle each closed, for the same callers.
//! - [`RuleRegistry::acquire`](super::rule_registry::RuleRegistry::acquire)
//!   runs the targeted [`ProgramAnalysis::check`] over the queried
//!   concept's dependency closure, so a recursive region of the
//!   program is evaluated by the fixpoint and an aggregating one no
//!   quarantine could break fails the queries that touch it (and only
//!   those).

use crate::Cardinality;
use crate::Entity;
use crate::attribute::{Relation, The};
use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::rules::held_as;
use crate::concept::query::{ConceptQuery, ConceptRules, Installed};
use crate::constraint::Constraint;
use crate::corpus::CorpusRelation;
use crate::error::EvaluationError;
use crate::negation::Negation;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::{Selected, Shaped};
use crate::rule::deductive::DeductiveRule;
use crate::rule::statement::{Reach, half_name, on_entity};
use crate::term::Term;
use crate::types::{Any, Type};
use dialog_corpus::NameShape;
use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::{iter, mem};
use typed_loops::{Added, Twice, TypedLoops};

mod deepening;
mod typed_loops;

pub use deepening::Deepening;

/// Polarity of a dependency edge: whether the rule body references
/// the concept positively (an ordinary premise), under `unless`,
/// set-widened, from a *reducing* rule whose fold must read the
/// complete relation, or under cardinality one. A negative, optional,
/// aggregating or deciding edge inside a dependency cycle is an absence
/// test the analysis quarantines a rule over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Polarity {
    /// The body asserts the concept.
    Positive,
    /// The body negates the concept (`unless`).
    Negative,
    /// The body reads the concept set-widened: an attribute concept
    /// whose value term admits `Nothing`, or a selecting rule's read
    /// of an optional field, which yields the absent row where
    /// nothing matched.
    Optional,
    /// The body asserts the concept from a rule with a `reduce`
    /// clause: the rule's folds consume the premise's full
    /// relation, so the reference demands a complete lower stratum.
    Aggregating,
    /// The body reads the relation under cardinality one: the newest
    /// candidate, and nothing newer. `decides` when the rule decides on
    /// the value read rather than passing it along to its head (see
    /// [`decides`]).
    Electing {
        /// Whether the rule decides on the value the read returns.
        decides: bool,
    },
    /// An attribute premise reads the relation under cardinality one, and
    /// the rule only passes the value along ([`passes_along`]). On a cycle
    /// where some rule makes another value of what it reads, it is judged as
    /// one that decides ([`judged`]): passed on round such a cycle, values
    /// may be made without end.
    Passing,
    /// The body reads the entries of a keyed collection through an
    /// attribute read no rewrite turned into a read of the collection's
    /// attribute concept (see [`attribute_edges`]): evaluated top-down
    /// whatever cycle it is on, so inside the collection's own cycle it
    /// would read the collection anew at every step, without end.
    Opaque,
}

impl Polarity {
    /// Whether the edge tests for something's absence inside a cycle: a
    /// negation, an optional read, a fold, or a cardinality-one read
    /// whose value the rule decides on. A cardinality-one read whose
    /// value the rule only passes along is not: inside its cycle it reads every
    /// candidate, each derivation stands by the candidate it carried,
    /// and its readers elect the newest once the cycle is derived in
    /// full. A rule deciding on the value would act on a candidate no
    /// reader elects, and its conclusion would outlive the election.
    fn tests_absence(self) -> bool {
        matches!(
            self,
            Polarity::Negative
                | Polarity::Optional
                | Polarity::Aggregating
                | Polarity::Electing { decides: true }
                | Polarity::Opaque
        )
    }

    /// How the edge tests for absence, when it does.
    fn absence(self) -> Option<Absence> {
        match self {
            Polarity::Negative => Some(Absence::Negated),
            Polarity::Optional => Some(Absence::Optional),
            Polarity::Electing { decides: true } => Some(Absence::Decided),
            Polarity::Aggregating => Some(Absence::Folded),
            Polarity::Opaque => Some(Absence::Opaque),
            Polarity::Electing { .. } | Polarity::Passing | Polarity::Positive => None,
        }
    }

    /// How plainly the edge tests for absence: an `unless`, an
    /// optional read or a fold most, a decided read next.
    fn strength(self) -> u8 {
        match self {
            Polarity::Negative | Polarity::Optional | Polarity::Aggregating => 2,
            polarity if polarity.tests_absence() => 1,
            _ => 0,
        }
    }
}

/// How a rule tests for absence: by negating a concept or by reading
/// it set-widened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Absence {
    /// An `unless` premise.
    Negated,
    /// A set-widened (optional) read.
    Optional,
    /// A cardinality-one read whose value the rule decides on.
    Decided,
    /// A read a `reduce` clause folds over.
    Folded,
    /// An attribute read of a keyed collection's entries, which reads
    /// the collection top-down (see [`Polarity::Opaque`]).
    Opaque,
}

/// The absence test a quarantined rule's cycle ran through: what made
/// the cycle one with no stratified meaning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tested {
    /// The rule making the test; `None` for a concept's selecting read.
    pub by: Option<Entity>,
    /// The relation or concept tested, inside the cycle.
    pub target: Entity,
    /// How it is tested.
    pub absence: Absence,
}

/// A rule the analysis set aside, and why ([`QuarantineReason`]):
/// evaluation leaves it out until what set it aside is retracted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Quarantine {
    /// The identity of the rule left out, as it is installed for the
    /// concept: a head of the rule held, or the rule rewritten to read a
    /// keyed collection, has an identity of its own.
    pub rule: Entity,
    /// The identities the rule is held under, sorted: what a report names
    /// it by. One, unless rules held apart have one head.
    pub held: Vec<Entity>,
    /// The concept the rule concludes.
    pub concept: Entity,
    /// Why the rule is set aside.
    pub reason: QuarantineReason,
}

/// Why the analysis set a rule aside.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QuarantineReason {
    /// The rule closed a cycle through an absence test or an election,
    /// which has no stratified meaning.
    Cycle {
        /// The concepts of the cycle it closed, sorted.
        cycle: Vec<Entity>,
        /// The cycle's plainest absence test, the one the rule was set
        /// aside over: which rule tests what, and how.
        tested: Option<Tested>,
    },
    /// The rule concludes or reads a relation on a cycle of rules that
    /// the cycle concludes or reads under two types. A cycle's rules are
    /// evaluated together, one table a relation, so a relation on a
    /// cycle takes one type. The rules are taken in the order they were
    /// installed ([`Installed`]), those of one install in the order of
    /// their identities, and each that gives such a relation a second type
    /// beside those kept before it is set aside: a rule that answered is
    /// not set aside for a later one. Integer and float are two types here,
    /// though a read of one reads the other. Every replica holding the
    /// rules sets aside the same ones, whatever order they arrived in.
    ///
    /// The limit counts every rule concluding into the cycle's relation,
    /// one reading nothing on the cycle included: the fixpoint's join
    /// binds a member table's rows without checking their type, so a row
    /// of another type would reach a read of this one unconverted. Issue
    /// #1200 (type-check the recursive fixpoint's join) lifts it.
    TypedRecursion {
        /// The relation the cycle types twice.
        relation: Entity,
        /// The concepts of the cycle, sorted.
        cycle: Vec<Entity>,
        /// The lesser, by the fixed order of types ([`Type`]'s `Ord`), of
        /// the two types named: the two the relation would have with the
        /// rule, or, where this says why a rule is refused
        /// ([`TypedCycle::caused`]), the least it adds and the least
        /// other.
        expected: Type,
        /// The greater of the two.
        found: Type,
    },
}

impl Quarantine {
    /// The absence test a rule set aside for closing a cycle was set
    /// aside over, if any.
    pub fn tested(&self) -> Option<&Tested> {
        match &self.reason {
            QuarantineReason::Cycle { tested, .. } => tested.as_ref(),
            QuarantineReason::TypedRecursion { .. } => None,
        }
    }
}

/// An absence test inside a dependency cycle: some rule concluding
/// `concept` negates, reads set-widened or elects among `target`, and
/// both live in the same cycle, so the test reads a set the cycle is
/// still deriving. The analysis quarantines a rule of every such cycle;
/// one left over is a cycle with no rule to set aside, reported here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbsenceInCycle {
    /// The concluding concept whose rule tests absence in its own
    /// cycle.
    pub concept: Entity,
    /// The concept tested, inside the same cycle.
    pub target: Entity,
    /// How the rule tests it.
    pub absence: Absence,
}

/// A stratification violation: some *reducing* rule concluding
/// `concept` folds over `aggregated`, and both live in the same
/// dependency cycle, so the fold reads a relation the cycle itself
/// is still deriving. No stratified semantics exists for such a
/// program, and a fold has no deterministic reading over a set still
/// growing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregationViolation {
    /// The concluding concept whose reducing rule folds into its
    /// own cycle.
    pub concept: Entity,
    /// The aggregated concept inside the same cycle.
    pub aggregated: Entity,
}

/// A dependency edge a rule's body contributes: the concept a premise
/// reads, what the premise reads it by, and how.
type Edge = (ConceptDescriptor, By, Polarity);

/// What a premise reads the concept of its [`Edge`] by.
#[derive(Clone, Debug)]
enum By {
    /// A concept premise.
    Concept,
    /// The key it reads a keyed collection's entry at ([`read_key`]).
    Key(Term<Any>),
    /// An attribute premise naming the relation. Where some rule concludes
    /// the relation and some rule entries of the collection it is an entry
    /// of, it reads the collection when none of the relation's rules is in
    /// force ([`AttributeQuery::evaluate`](crate::AttributeQuery)).
    Attribute,
}

impl By {
    fn key(&self) -> Option<&Term<Any>> {
        match self {
            By::Key(key) => Some(key),
            By::Concept | By::Attribute => None,
        }
    }
}

/// The dependency edges a rule's body contributes: one per concept
/// premise — negative when the premise sits under `unless`, optional
/// when it reads an attribute concept set-widened, aggregating when
/// the rule carries a `reduce` clause (its folds read each positive
/// premise's complete relation). The target's full descriptor rides
/// along so concepts that never got a registry entry still
/// contribute their structural edges, and so does the key a read of a
/// keyed collection's attribute concept binds ([`read_key`]): a read at
/// a text key reads that entry alone (see [`Entries`]).
fn rule_edges(rule: &DeductiveRule) -> Vec<Edge> {
    let positive = if rule.reduce().is_empty() {
        Polarity::Positive
    } else {
        Polarity::Aggregating
    };
    rule.analysis()
        .premises()
        .enumerate()
        .flat_map(|(index, premise)| match premise {
            Premise::Assert(Proposition::Concept(query)) if query.widens() => [
                Some((query.predicate.clone(), read_key(query), Polarity::Optional)),
                None,
            ],
            Premise::Assert(Proposition::Concept(query)) => {
                let one = query
                    .predicate
                    .attribute_field()
                    .is_some_and(|(_, field)| field.cardinality() == Cardinality::One);
                // A concept of several fields is read through its
                // selecting rule, which elects each field's claim: a
                // premise deciding on one of them tests an election
                // the concept made.
                let several = query.predicate.attribute_field().is_none();
                let polarity = if positive != Polarity::Positive {
                    positive
                } else if one {
                    Polarity::Electing {
                        decides: decides(rule, index, query),
                    }
                } else if several && decides(rule, index, query) {
                    Polarity::Electing { decides: true }
                } else {
                    positive
                };
                [
                    Some((query.predicate.clone(), read_key(query), polarity)),
                    None,
                ]
            }
            Premise::Unless(Negation(Proposition::Concept(query))) => [
                Some((query.predicate.clone(), read_key(query), Polarity::Negative)),
                None,
            ],
            // An attribute premise reads what rules deduce into its
            // relation as the relation's attribute concept does, so it
            // depends on that concept as a premise over it would. Under
            // one it is an absence test of its cycle unless the rule only
            // passes the value it elects along.
            Premise::Assert(Proposition::Attribute(read)) => {
                let one = positive == Polarity::Positive && read.cardinality() == Cardinality::One;
                let polarity = match one {
                    true => Polarity::Electing { decides: true },
                    false => positive,
                };
                let [mut relation, collection] = attribute_edges(read, polarity);
                if one
                    && let Some((_, _, polarity)) = &mut relation
                    && let Some(query) = read.occurrence()
                {
                    *polarity = match passes_along(rule, index, &query) {
                        true => Polarity::Passing,
                        false => Polarity::Electing { decides: true },
                    };
                }
                [relation, collection]
            }
            Premise::Assert(Proposition::OptionalAttribute(read)) => {
                attribute_edges(read.query(), Polarity::Optional)
            }
            Premise::Unless(Negation(Proposition::Attribute(read))) => {
                attribute_edges(read, Polarity::Negative)
            }
            _ => [None, None],
        })
        .flatten()
        .collect()
}

/// The concepts the edges of `rule` lead to ([`rule_edges`]) that a premise
/// reads under a type, each with the type.
fn typed_reads(rule: &DeductiveRule) -> Vec<(Entity, Type)> {
    let mut reads = Vec::new();
    let mut read = |target: &ConceptDescriptor| {
        if let Some(kind) = read_type(target) {
            reads.push((ProgramAnalysis::node(target), kind));
        }
    };
    for premise in rule.analysis().premises() {
        let query = match premise {
            Premise::Assert(Proposition::Concept(query))
            | Premise::Unless(Negation(Proposition::Concept(query))) => {
                read(&query.predicate);
                continue;
            }
            Premise::Assert(Proposition::Attribute(query))
            | Premise::Unless(Negation(Proposition::Attribute(query))) => query,
            Premise::Assert(Proposition::OptionalAttribute(query)) => query.query(),
            _ => continue,
        };
        let edges = attribute_edges(query, Polarity::Positive);
        edges.iter().flatten().for_each(|(target, ..)| read(target));
    }
    reads
}

/// The edges of an attribute premise, read under `polarity`: one to its
/// relation's attribute concept where it names a relation, which the
/// read gathers derived candidates of as that concept does, and one to
/// the attribute concept of the keyed collection it reads an entry of,
/// which it reads where some rule concludes entries of the collection
/// ([`AttributeQuery::evaluate`](crate::AttributeQuery)), where it is a
/// read no rewrite turns into a concept premise
/// ([`unrewritten_collection_read`](crate::AttributeQuery::unrewritten_collection_read)).
///
/// A read of a collection is evaluated top-down, whatever cycle it is
/// on: the fixpoint joins a recursive occurrence from its answer table
/// only where the premise reads a concept, which a rule reading the
/// collection is rewritten to wherever it can be
/// ([`DeductiveRule::reading_derived`]). One left an attribute read
/// would read the collection anew at every step of its own cycle, so
/// its edge is [`Polarity::Opaque`], an absence test a rule of that
/// cycle is set aside over, unless it already tests absence.
fn attribute_edges(read: &crate::AttributeQuery, polarity: Polarity) -> [Option<Edge>; 2] {
    let relation = read
        .relation_read()
        .map(|(query, _)| (query.predicate, By::Attribute, polarity));
    let collection = read.unrewritten_collection_read().map(|(query, _, _)| {
        let polarity = if polarity.tests_absence() {
            polarity
        } else {
            Polarity::Opaque
        };
        let key = read_key(&query);
        (query.predicate, key, polarity)
    });
    [relation, collection]
}

/// The key a read of a keyed collection's attribute concept binds its
/// entry's key to: a text constant where it reads one entry, a variable
/// where it reads any. [`By::Concept`] for a read of any other concept.
fn read_key(query: &ConceptQuery) -> By {
    let key = query
        .predicate
        .attribute_field()
        .filter(|(_, field)| matches!(field.the(), The::Collection { .. }))
        .and_then(|(name, _)| query.terms.get(&The::key_operand(name)));
    key.cloned().map_or(By::Concept, By::Key)
}

/// Whether `rule` decides on the value its premise `index`, a read of
/// an attribute concept under cardinality one, returns, rather than
/// passing the value along.
///
/// A rule passes a value along when the value reaches its head and
/// nothing else: bound to a head field, or fed to a formula or an
/// equality whose result is. A rule decides on it when the read is
/// pinned to a constant, or the value (or anything computed from it)
/// is compared, joined on by another read, negated over, or checked
/// against a constant.
///
/// The distinction matters inside a recursive component only. There a
/// read sees every candidate the fixpoint derives, so a rule passing a
/// value along derives one candidate per candidate read, each standing
/// by the one it carried, and the election at the component's exit
/// picks the same one a stratified read would have. A rule deciding on
/// the value fires for a candidate no reader elects, and nothing at
/// the exit takes its conclusion back.
///
/// One decision is exempt: a rule reading the cell it concludes (its
/// own relation, of its own entity) is a rewrite. Its conclusion
/// succeeds the value it read, and the exit ranks the cell's candidates
/// by those successions.
///
/// A premise reading a concept of several fields decides when it
/// decides on any field the concept reads one claim of: a field of
/// cardinality one, or one that declares a selective aggregator. It
/// has no cell of its own to rewrite.
fn decides(rule: &DeductiveRule, index: usize, query: &ConceptQuery) -> bool {
    let named = |term: &Term<Any>| term.name().map(str::to_string);
    let Some((name, _)) = query.predicate.attribute_field() else {
        return query.predicate.with().iter().any(|(name, field)| {
            (field.pick().is_some() || field.cardinality() == Cardinality::One)
                && decides_on(rule, index, query.terms.get(name))
        });
    };
    let this = query.terms.get("this").and_then(named);
    let node = ProgramAnalysis::node(&query.predicate);
    let rewrites = this.as_deref() == Some("this")
        && rule.conclusion().with().iter().any(|(_, field)| {
            ProgramAnalysis::node(&ConceptDescriptor::of_attribute(field)) == node
        });
    if rewrites {
        return false;
    }
    decides_on(rule, index, query.terms.get(name))
}

/// Whether `rule` decides on the value `term` binds in its premise
/// `index` (see [`decides`]).
fn decides_on(rule: &DeductiveRule, index: usize, term: Option<&Term<Any>>) -> bool {
    let named = |term: &Term<Any>| term.name().map(str::to_string);
    let mut carried: HashSet<String> = match term {
        None => return false,
        Some(Term::Constant(_)) => return true,
        Some(term) => match named(term) {
            Some(variable) => HashSet::from([variable]),
            None => return false,
        },
    };
    let premises: Vec<&Premise> = rule.analysis().premises().collect();
    loop {
        let before = carried.len();
        for (other, premise) in premises.iter().enumerate() {
            if other == index {
                continue;
            }
            let carries = |term: &Term<Any>| term.name().is_some_and(|name| carried.contains(name));
            match premise {
                Premise::Assert(Proposition::Formula(_)) => {
                    let parameters = premise.parameters();
                    let schema = premise.schema();
                    let derived = |operand: &str| {
                        schema
                            .get(operand)
                            .is_some_and(|field| !field.requirement().is_required())
                    };
                    let feeds = parameters
                        .iter()
                        .any(|(operand, term)| !derived(operand) && carries(term));
                    let checks = parameters
                        .iter()
                        .any(|(operand, term)| derived(operand) && carries(term));
                    // The carried value standing in for a result is a
                    // check of what the formula computes.
                    if !feeds && checks {
                        return true;
                    }
                    if !feeds {
                        continue;
                    }
                    let mut results = Vec::new();
                    for (operand, term) in parameters.iter() {
                        if !derived(operand) {
                            continue;
                        }
                        // A result the body pins is a check.
                        if matches!(term, Term::Constant(_)) {
                            return true;
                        }
                        results.extend(named(term));
                    }
                    carried.extend(results);
                }
                Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) => {
                    let mut aliases = Vec::new();
                    for (one, other) in [
                        (&equality.this, &equality.is),
                        (&equality.is, &equality.this),
                    ] {
                        if !one.terms().iter().any(|term| carries(term)) {
                            continue;
                        }
                        if other.is_constant() {
                            return true;
                        }
                        aliases.extend(other.variables().into_iter().map(str::to_string));
                    }
                    carried.extend(aliases);
                }
                Premise::Assert(Proposition::Constraint(Constraint::Coalesce(coalesce))) => {
                    let feeds = carries(&coalesce.source) || carries(&coalesce.fallback);
                    if feeds {
                        carried.extend(named(&coalesce.is));
                    }
                }
                other => {
                    if other.parameters().iter().any(|(_, term)| carries(term)) {
                        return true;
                    }
                }
            }
        }
        if carried.len() == before {
            return false;
        }
    }
}

/// Whether `rule` only passes along what its premise `index`, an attribute
/// premise reading `query` under cardinality one, binds: it neither decides
/// on the value ([`decides_on`]) nor makes another of it
/// ([`makes_another`]).
fn passes_along(rule: &DeductiveRule, index: usize, query: &ConceptQuery) -> bool {
    let Some((name, _)) = query.predicate.attribute_field() else {
        return false;
    };
    let value = query.terms.get(name);
    let read = [query.terms.get("this"), value];
    !decides_on(rule, index, value) && !makes_another(rule, index, read.into_iter().flatten())
}

/// Whether `rule` makes another value of what its premise `index` binds to
/// the variables of `read`: gives it to a formula, or puts it in a value that
/// holds it deeper than the read did.
///
/// Such a rule, a count of one more say, may go on making values without end
/// round its cycle, and then the relation has no answer at all
/// ([`growth`](crate::concept::query::growth)). It is set aside with the
/// rules that decide, so the relation answers without it. One that takes a
/// record apart and writes it again makes none, and neither does one that
/// writes the entity it read.
///
/// This is about one rule, not its cycle: two rules of which one wraps the
/// value and the other unwraps it make no value without end, and the first is
/// one that makes another all the same.
fn makes_another<'a>(
    rule: &DeductiveRule,
    index: usize,
    read: impl IntoIterator<Item = &'a Term<Any>>,
) -> bool {
    // How much deeper than what the premise binds the deepest value of each
    // variable holds it.
    let mut depths: HashMap<String, isize> = read
        .into_iter()
        .filter_map(|term| Some((term.name()?.to_string(), 0)))
        .collect();
    loop {
        let mut found: Vec<(String, isize)> = Vec::new();
        for (other, premise) in rule.analysis().premises().enumerate() {
            let depth = |term: &Term<Any>| depths.get(term.name()?).copied();
            match premise {
                Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) => {
                    for (one, other) in [
                        (&equality.this, &equality.is),
                        (&equality.is, &equality.this),
                    ] {
                        let whole = (one.depths().into_iter())
                            .filter_map(|leaf| Some(depth(leaf.term)? + leaf.builds as isize))
                            .max();
                        let Some(whole) = whole else { continue };
                        found.extend(other.depths().into_iter().filter_map(|leaf| {
                            Some((leaf.term.name()?.to_string(), whole - leaf.takes as isize))
                        }));
                    }
                }
                Premise::Assert(Proposition::Constraint(Constraint::Coalesce(coalesce))) => {
                    let source = depth(&coalesce.source).max(depth(&coalesce.fallback));
                    found.extend(source.and_then(|it| Some((coalesce.is.name()?.to_string(), it))));
                }
                Premise::Assert(
                    Proposition::Formula(_) | Proposition::Resolver(_) | Proposition::Shaped(_),
                ) if other != index
                    && premise
                        .parameters()
                        .iter()
                        .any(|(_, term)| depth(term).is_some()) =>
                {
                    return true;
                }
                _ => {}
            }
        }
        let mut moved = false;
        for (name, depth) in found {
            // Deeper than it was read: each time round may nest it again.
            if depth > 0 {
                return true;
            }
            let known = depths.entry(name).or_insert(isize::MIN);
            moved |= *known < depth;
            *known = depth.max(*known);
        }
        if !moved {
            return false;
        }
    }
}

/// Whether `rule` makes another value ([`makes_another`]) of what a premise
/// reading a concept `among` says binds.
fn makes_another_of(rule: &DeductiveRule, among: impl Fn(&Entity) -> bool) -> bool {
    let premises = rule.analysis().premises().enumerate();
    premises.into_iter().any(|(index, premise)| {
        let read = match premise {
            Premise::Assert(Proposition::Concept(query)) => {
                among(&ProgramAnalysis::node(&query.predicate))
            }
            Premise::Assert(Proposition::Attribute(read)) => {
                let edges = attribute_edges(read, Polarity::Positive);
                (edges.iter().flatten()).any(|(read, _, _)| among(&ProgramAnalysis::node(read)))
            }
            Premise::Assert(Proposition::OptionalAttribute(read)) => {
                let edges = attribute_edges(read.query(), Polarity::Positive);
                (edges.iter().flatten()).any(|(read, _, _)| among(&ProgramAnalysis::node(read)))
            }
            _ => false,
        };
        read && makes_another(
            rule,
            index,
            premise.parameters().iter().map(|(_, term)| term),
        )
    })
}

/// The dependency edges a concept contributes with no rules of its own:
/// one edge to the attribute concept of every field whose attribute
/// `derived` holds, since the concept's selecting rule reads it there,
/// optional for an optional field and positive otherwise, plus its
/// structural edges.
fn selecting_edges(
    descriptor: &ConceptDescriptor,
    derived: &HashSet<Entity>,
) -> Vec<(ConceptDescriptor, Polarity)> {
    let mut edges = structural_edges(descriptor);
    if descriptor.attribute_field().is_some() {
        return edges;
    }
    for (_, field) in descriptor.with().iter() {
        let attribute = ConceptDescriptor::of_attribute(field);
        if derived.contains(&ProgramAnalysis::node(&attribute)) {
            // A field that declares a selective aggregator folds every
            // claim of the relation, so it needs the relation derived
            // in full, as any fold does.
            let polarity = if field.pick().is_some() {
                Polarity::Aggregating
            } else if field.is_optional() {
                Polarity::Optional
            } else if field.cardinality() == Cardinality::One {
                Polarity::Electing { decides: false }
            } else {
                Polarity::Positive
            };
            edges.push((attribute, polarity));
        }
    }
    edges
}

/// The dependency edges a concept contributes with no rules
/// installed: its implicit rule applies the target concept of every
/// concept-typed field, so each `conforms` target is a positive
/// edge.
fn structural_edges(descriptor: &ConceptDescriptor) -> Vec<(ConceptDescriptor, Polarity)> {
    descriptor
        .with()
        .iter()
        .filter_map(|(_, field)| field.conforms().map(|t| (t.clone(), Polarity::Positive)))
        .collect()
}

/// The relations a rule leads from and to, by name, as
/// [`ProgramAnalysis::names`] gives them: a relation under its own
/// (`domain/name`), a keyed collection under the half of its domain it is
/// (`domain/_symbol`, `domain/_position`). Each is what an entity of the
/// rule indexes (`on:<name>`) is spelled with.
///
/// Kept as one list, which a clone shares, since a commit names every rule
/// it writes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleNames {
    /// What it concludes, then what it waits for, then what it reads, each
    /// sorted: a name once under each type it is given, and once under none
    /// where it is given without.
    names: Arc<[Named]>,
    /// How many of `names` it concludes.
    concluded: usize,
    /// How many it concludes or waits for.
    needed: usize,
    /// Whether it says how what it concludes elects.
    elects: bool,
    /// Whether it puts a value in a map or a list.
    builds: bool,
}

impl RuleNames {
    /// What the rule concludes. One given several types is repeated, here
    /// and in [`reads`](Self::reads), next to itself.
    pub fn concludes(&self) -> impl Iterator<Item = &Arc<str>> {
        self.names[..self.concluded].iter().map(|(name, _)| name)
    }

    /// The relations the rule waits for ([`DeductiveRule::needs`]).
    pub fn needs(&self) -> impl Iterator<Item = &Arc<str>> {
        let needs = self.names[self.concluded..self.needed].iter();
        needs.map(|(name, _)| name)
    }

    /// What its body reads, through the concepts it reads as well.
    pub fn reads(&self) -> impl Iterator<Item = &Arc<str>> {
        self.names[self.needed..].iter().map(|(name, _)| name)
    }

    /// Whether the rule says how what it concludes elects by what its
    /// candidates hold (the `elect` of its write).
    pub fn elects(&self) -> bool {
        self.elects
    }

    /// What it concludes and what it reads.
    pub fn every(&self) -> impl Iterator<Item = &Arc<str>> {
        self.concludes().chain(self.reads())
    }

    /// Whether the rule puts a value in a map or a list. A cycle of rules
    /// none of which does makes no value deeper
    /// ([`ProgramAnalysis::deepening`]).
    pub fn builds(&self) -> bool {
        self.builds
    }

    /// Each type the rule, or a concept it reads, gives a name of these:
    /// at least every one the analysis can find it to give on a cycle
    /// ([`ProgramAnalysis::typed_cycles`]). An attribute premise gives none.
    pub fn types(&self) -> impl Iterator<Item = (&Arc<str>, Type)> {
        let names = self.names.iter();
        names.filter_map(|(name, kind)| Some((name, (*kind)?)))
    }
}

/// A name of a rule, and the type it is given.
pub type Named = (Arc<str>, Option<Type>);

/// Sort the names of `list` from `first` on, leave one of each, and answer
/// how many `list` then holds.
fn settle(list: &mut Vec<Named>, first: usize) -> usize {
    list[first..].sort_unstable();
    let mut kept = first;
    for at in first..list.len() {
        if kept == first || list[at] != list[kept - 1] {
            list.swap(kept, at);
            kept += 1;
        }
    }
    list.truncate(kept);
    kept
}

/// Collects the [`RuleNames`] of a rule in `list`, each name as `share`
/// gives it.
struct Naming<'a> {
    list: &'a mut Vec<Named>,
    share: &'a mut Share<'a>,
}

/// Gives a name as it is kept: the relation of the first name or, where
/// there is a second, that half (`_symbol`, `_position`) of the domain the
/// first is, spelled `domain/half`.
type Share<'a> = dyn FnMut(&str, Option<&str>) -> Arc<str> + 'a;

impl Naming<'_> {
    /// The name of `the`.
    fn name(&mut self, the: &The) -> Arc<str> {
        match the {
            The::Relation(name) => (self.share)(name.as_str(), None),
            The::Collection { domain, keyed } => self.half(domain.as_str(), (*keyed).into()),
        }
    }

    /// The name of one half of `domain`, as the rule indexes spell it.
    fn half(&mut self, domain: &str, shape: NameShape) -> Arc<str> {
        (self.share)(domain, Some(half_name(shape)))
    }

    /// Read the relation `name`: also the entry under its name of a keyed
    /// collection over its domain.
    fn relation(&mut self, name: &str, kind: Option<Type>) {
        let read = (self.share)(name, None);
        self.list.push((read, kind));
        if let Some((domain, key)) = name.split_once('/') {
            let shape = match key.starts_with(|first: char| first.is_ascii_uppercase()) {
                true => NameShape::Position,
                false => NameShape::Symbol,
            };
            let entry = self.half(domain, shape);
            self.list.push((entry, kind));
        }
    }

    /// Read what `the` names, under the type `kind`.
    fn attribute(&mut self, the: &The, kind: Option<Type>) {
        match the {
            The::Relation(name) => self.relation(name.as_str(), kind),
            The::Collection { .. } => {
                let name = self.name(the);
                self.list.push((name, kind));
            }
        }
    }

    /// Read what the attribute premise `read` does.
    fn premise(&mut self, read: &crate::AttributeQuery) {
        if !read.written_only() {
            self.term(read.the(), read.collection().map(|(the, _)| the));
        }
    }

    /// Read the relation `the` names, or, where it is a variable, the
    /// entries of `collection`. A variable held to no collection is an edge
    /// to nothing ([`rule_edges`]), whatever it binds.
    fn term(&mut self, the: &Term<Relation>, collection: Option<The>) {
        if let Term::Constant(name) = the
            && let Ok(name) = Relation::try_from(name.clone())
        {
            self.relation(name.as_str(), None);
        } else if let Some(the) = collection {
            self.attribute(&the, None);
        }
    }

    /// Read every field of `concept`, and of the concepts its fields
    /// conform to, however deep.
    fn concept(&mut self, concept: &ConceptDescriptor) {
        for (_, field) in concept.with().iter() {
            self.attribute(field.the(), field.content_type());
            if let Some(target) = field.conforms() {
                self.concept(target);
            }
        }
    }
}

/// A snapshot of the program's dependency structure: edges,
/// strongly connected components, the recursive concept set, the
/// rules quarantined, the absence tests left over, and every
/// stratification violation. Computed by
/// [`ProgramAnalysis::analyze`] from a registry's rule map and
/// cached until the next install.
#[derive(Clone, Debug, Default)]
pub struct ProgramAnalysis {
    /// Adjacency: node -> the nodes its rules reference. An attribute
    /// concept's node is its relation (see [`ProgramAnalysis::node`]),
    /// and a keyed collection analysed by its entries holds a node per
    /// concluded entry and one for variable-key conclusions.
    edges: HashMap<Node, Vec<(Node, Polarity)>>,
    /// The node of every concept the analysis saw, by the concept's
    /// own entity, so a question asked by concept entity reaches the
    /// relation's node.
    aliases: HashMap<Entity, Entity>,
    /// Concepts whose strongly connected component is non-trivial
    /// (more than one member, or a self-edge).
    recursive: HashSet<Entity>,
    /// Strongly connected component id per concept. Two recursive
    /// concepts with the same id are on the same cycle.
    component: HashMap<Entity, usize>,
    /// Every negative, optional or electing edge that lands inside its
    /// own component once the quarantined rules are left out: none,
    /// unless a cycle had no rule to quarantine.
    absences: Vec<AbsenceInCycle>,
    /// The rules set aside, in the order they were.
    quarantined: Vec<Quarantine>,
    /// Every aggregating edge that lands inside its own component.
    violations: Vec<AggregationViolation>,
    /// The attribute concepts some rule derives, by entity: what an
    /// unregistered concept's selecting rule reads through.
    derived: HashSet<Entity>,
    /// The entries kept off the cycle of the collection they are of (see
    /// [`Entries`]), by the entity of the entry's relation.
    apart: HashSet<Entity>,
}

/// The shape of a queried concept's dependency closure, as
/// classified by [`ProgramAnalysis::check`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Closure {
    /// No dependency cycle anywhere in the closure: ordinary
    /// top-down evaluation applies.
    Acyclic,
    /// The closure contains at least one cycle (all of them
    /// stratified): recursive concepts in it evaluate via the
    /// semi-naive fixpoint.
    Recursive,
}

/// A node of the dependency graph: a concept or relation
/// ([`ProgramAnalysis::node`]), one text-keyed entry of a keyed collection,
/// or the variable-key conclusions of one.
///
/// An entry and the *any* node are kept apart from plain relation nodes
/// (`Node::Concept`), so that a recursion of the rules of `domain/key`
/// alone neither meets nor folds the collection, whichever read walks the
/// graph, and `Node::Any` never collides with any relation or fails to
/// parse as an entity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Node {
    /// A concept, a plain relation (`on:domain/name`), or a keyed
    /// collection read whole (`on:domain/_symbol`).
    Concept(Entity),
    /// One text-keyed entry of a keyed collection: `collection` is the
    /// collection's node (`on:domain/_symbol`) and `key` is the entry's
    /// relation node (`on:domain/key`).
    Entry { collection: Entity, key: Entity },
    /// The variable-key conclusions of the keyed collection `Entity`.
    Any(Entity),
}

impl Node {
    /// The entity a cycle or violation is reported by: the concept or
    /// relation itself, the entry's relation, or the collection for its
    /// any node.
    fn shown(&self) -> Entity {
        match self {
            Node::Concept(entity) => entity.clone(),
            Node::Entry { key, .. } => key.clone(),
            Node::Any(collection) => collection.clone(),
        }
    }

    /// Whether this is an entry, or the any node, of the collection `whole`
    /// is the node of: what a read of the collection whole reads.
    fn is_entry_of(&self, whole: &Node) -> bool {
        matches!(
            (self, whole),
            (Node::Entry { collection, .. } | Node::Any(collection), Node::Concept(entity))
                if collection == entity
        )
    }

    /// Whether a read of the concept `read` may be one of this node: the
    /// concept, or a collection or a relation this is an entry of.
    fn is_read_by(&self, read: &Entity) -> bool {
        match self {
            Node::Concept(concept) => concept == read,
            Node::Entry { collection, key } => collection == read || key == read,
            Node::Any(collection) => collection == read,
        }
    }
}

/// One rule's dependency edges: the identity it can be quarantined by
/// ([`rule`](RuleEdges::rule)), when it was installed, the node it
/// concludes, and the nodes its body reads.
struct RuleEdges<'a> {
    /// Whether the rule is one of the installed rules of its concept.
    of_installed: bool,
    /// The rule's identity, once asked for.
    identity: OnceCell<Option<Entity>>,
    installed: Installed,
    /// The rules the rule was split or rewritten from
    /// ([`ConceptRules::held`]).
    held: &'a [DeductiveRule],
    concept: Node,
    /// The node of the concept whose rule set holds the rule: `concept`,
    /// or the keyed collection whose entry `concept` is.
    bundle: Entity,
    edges: Vec<Read>,
    /// The entries of `concept` the rule concludes.
    part: Part,
    /// Whether the rule's write says how those entries elect.
    elects: bool,
    /// The rule itself, where the edges are one rule's: what it
    /// concludes and reads under a type is read from it where its node
    /// is on a cycle ([`Graph::typed_recursion`]).
    source: Option<&'a DeductiveRule>,
    /// What [`read_types`](RuleEdges::read_types) answers, once asked.
    read_under: OnceCell<Vec<(Node, Type)>>,
}

/// What a rule's body reads: a node, which of its entries, and how.
#[derive(Clone)]
struct Read {
    node: Node,
    part: Part,
    polarity: Polarity,
}

/// Which entries of a node a read reads, or a rule says the elector of.
/// The entries of a collection analysed whole share its node, and an
/// elector is still each entry's own. Any other node is all of itself.
#[derive(Clone)]
enum Part {
    /// All of it.
    Whole,
    /// The entry at a text key, by its relation's entity.
    Entry(Entity),
}

/// The entries of a node some rule in force says the elector of.
#[derive(Default)]
struct Elected {
    /// All of them: a rule says it of every entry.
    whole: bool,
    /// These.
    entries: HashSet<Entity>,
}

impl RuleEdges<'_> {
    /// The identity the rule can be quarantined by; `None` for a concept's
    /// implicit rule. Computed when first asked: only a rule of a cycle is
    /// asked, or any once some rule is set aside, and most programs have
    /// neither.
    fn rule(&self) -> Option<&Entity> {
        self.identity
            .get_or_init(|| match self.of_installed {
                true => self.source.and_then(DeductiveRule::compiled_identity),
                false => None,
            })
            .as_ref()
    }

    /// The type an installed rule's head gives the relation it concludes,
    /// where it declares one; a concept's implicit rule concludes none.
    fn concluded_type(&self) -> Option<Type> {
        self.source
            .and_then(concluded_type)
            .filter(|_| self.rule().is_some())
    }

    /// Each relation the rule reads under a type, with the type. A read
    /// whose edge is left out of the graph is none here.
    fn read_types(&self) -> &[(Node, Type)] {
        self.read_under.get_or_init(|| {
            let Some(source) = self.source else {
                return Vec::new();
            };
            typed_reads(source)
                .into_iter()
                .filter_map(|(target, kind)| {
                    let node = Node::Concept(target);
                    let drawn = self.edges.iter().any(|read| read.node == node);
                    drawn.then_some((node, kind))
                })
                .collect()
        })
    }
}

/// When the first of `rules` concluding each node was installed.
fn first_installs<'r>(rules: &'r [RuleEdges<'_>]) -> HashMap<&'r Node, &'r Installed> {
    let mut first: HashMap<&Node, &Installed> = HashMap::new();
    for rule in rules.iter().filter(|rule| rule.of_installed) {
        let earliest = first.entry(&rule.concept).or_insert(&rule.installed);
        *earliest = (*earliest).min(&rule.installed);
    }
    first
}

/// Since which install `rule` is in force: its own, or, where that is
/// later, the first of a rule deriving a relation it needs derived, as
/// `first` answers it.
fn in_force_since(rule: &RuleEdges<'_>, first: &HashMap<&Node, &Installed>) -> Installed {
    let needs = rule.source.map_or(&[][..], DeductiveRule::needs);
    let derived = needs.iter().filter_map(|need| {
        let need = on_entity(&need.parse::<CorpusRelation>().ok()?)?;
        first.get(&Node::Concept(need)).copied()
    });
    let since = derived.fold(&rule.installed, |since, derived| since.max(derived));
    since.clone()
}

/// The identities the rule `rule` of `rules` is held under, sorted.
fn held_in(rules: &[RuleEdges<'_>], rule: &Entity) -> Vec<Entity> {
    let held: BTreeSet<Entity> = rules
        .iter()
        .filter(|edges| edges.rule() == Some(rule))
        .flat_map(|edges| held_as(rule, edges.held))
        .collect();
    held.into_iter().collect()
}

/// How the analysis tells the entries of a keyed collection apart.
///
/// A rule concluding the entry at a text key (a head `{"c" ?t}`)
/// concludes that collection's entry node (`Node::Entry`), distinct from
/// the plain relation node `Node::Concept(on:domain/key)` whose own rules
/// live in a separate bundle, and a read of the entry at a text key reads
/// it there: the two meet at that entry alone. A rule concluding entries
/// at a key it binds may conclude any entry, so it concludes the
/// collection's *any* node (`Node::Any`), which every read of an entry
/// reads beside the entry's own. A read at a key it binds reads the
/// collection whole (`Node::Concept(whole)`), which reads every entry
/// some rule concludes and the any node. Evaluation keeps to the same
/// entries: a read at a text key evaluates no head concluding another
/// text key ([`Recall`](crate::recall::Recall)).
///
/// A collection an entry, the any node or the node of which is on a cycle
/// is analysed whole, as one node every read and every rule of it meets
/// at, as the fixpoint evaluates every rule of a concept on a cycle
/// together. Because entry and any nodes are distinct from plain relation
/// nodes, only cycles through the collection's own rules fold it: a
/// recursion of a plain relation `domain/key` alone never does, whichever
/// read walks the graph.
///
/// Some entries are kept apart from their collection there: one a rule says
/// the elector of, which reads nothing that reaches the cycle, and each
/// entry read by what so elects, of a collection or not. What they hold is known before the cycle is
/// evaluated, so a rule on the cycle may read them, and reads them top-down
/// as it reads any relation off the cycle. In the collection's node that
/// read would be of a set the cycle is still deriving, and an elector
/// arriving by a sync would set aside a rule that answered without it.
struct Entries<'a> {
    /// The collections analysed whole, by their node, each with its
    /// entries kept apart.
    whole: &'a HashMap<Entity, HashSet<Entity>>,
    /// The entries some rule concludes at a text key, and whether some
    /// rule concludes entries at a key it binds, by the collection's node.
    concluded: HashMap<Entity, (BTreeSet<Entity>, bool)>,
}

impl Part {
    /// The part of the node of `concept` that a read, or a head, of it at
    /// `key` is: the entry, where `concept` is of a keyed collection and
    /// `key` is a text constant.
    fn of(concept: &ConceptDescriptor, key: Option<&Term<Any>>) -> Self {
        match Entries::entry(concept, key) {
            Some(entry) => Part::Entry(entry),
            None => Part::Whole,
        }
    }

    /// What `rule` concludes of `node`, the node it concludes: the whole
    /// of an entry's own node, and the entry its head names of a node
    /// every entry shares.
    fn concluded(rule: &DeductiveRule, node: &Node) -> Self {
        let key = rule.origin().and_then(|origin| origin.key.as_ref());
        match node {
            Node::Concept(_) => Self::of(rule.conclusion(), key),
            Node::Entry { .. } | Node::Any(_) => Part::Whole,
        }
    }

    /// Whether this part and `other`, of one node, have an entry in
    /// common.
    fn meets(&self, other: &Part) -> bool {
        match (self, other) {
            (Part::Entry(one), Part::Entry(other)) => one == other,
            _ => true,
        }
    }
}

impl<'a> Entries<'a> {
    fn new(whole: &'a HashMap<Entity, HashSet<Entity>>) -> Self {
        Entries {
            whole,
            concluded: HashMap::new(),
        }
    }

    /// The node of the keyed collection `concept` is the attribute concept
    /// of, where it is analysed by its entries.
    fn collection(&self, concept: &ConceptDescriptor) -> Option<Entity> {
        let (_, field) = concept.attribute_field()?;
        if !matches!(field.the(), The::Collection { .. }) {
            return None;
        }
        let node = ProgramAnalysis::node(concept);
        (!self.whole.contains_key(&node)).then_some(node)
    }

    /// Whether `entry` of the collection `whole`, analysed whole, is kept
    /// apart from it.
    fn apart(&self, whole: &Entity, entry: &Entity) -> bool {
        self.whole
            .get(whole)
            .is_some_and(|apart| apart.contains(entry))
    }

    /// The node `rule`, of the collection `node` analysed whole with some
    /// entry kept apart, concludes: such an entry's own node, the any node
    /// of a rule concluding entries at a key it binds, which every entry
    /// kept apart reads, or the collection's.
    fn concludes_beside(&mut self, node: &Entity, rule: &DeductiveRule) -> Node {
        let key = rule.origin().and_then(|origin| origin.key.as_ref());
        let entry = Self::entry(rule.conclusion(), key);
        if entry.as_ref().is_some_and(|entry| !self.apart(node, entry)) {
            return Node::Concept(node.clone());
        }
        let (entries, any) = self.concluded.entry(node.clone()).or_default();
        match entry {
            Some(entry) => {
                entries.insert(entry.clone());
                Node::Entry {
                    collection: node.clone(),
                    key: entry,
                }
            }
            None => {
                *any = true;
                Node::Any(node.clone())
            }
        }
    }

    /// The relation entity of the entry of the keyed collection `concept`
    /// reads at `key`, where `key` is text the collection can hold.
    fn entry(concept: &ConceptDescriptor, key: Option<&Term<Any>>) -> Option<Entity> {
        let Some(Term::Constant(crate::Value::String(key))) = key else {
            return None;
        };
        let (_, field) = concept.attribute_field()?;
        on_entity(&field.the().entry(key).ok()?)
    }

    /// The node `rule`, of the rule set of the concept whose node is
    /// `node`, concludes: the entry its head names, the any node of a
    /// rule concluding entries at a key it binds, or `Node::Concept(node)`.
    /// A concept's `implicit` rule concludes `Node::Concept(node)`.
    fn concludes(&mut self, node: &Entity, rule: &DeductiveRule, implicit: bool) -> Node {
        let Some(whole) = self.collection(rule.conclusion()) else {
            if !implicit && self.whole.get(node).is_some_and(|apart| !apart.is_empty()) {
                return self.concludes_beside(node, rule);
            }
            return Node::Concept(node.clone());
        };
        if implicit || whole != *node {
            return Node::Concept(node.clone());
        }
        let key = rule.origin().and_then(|origin| origin.key.as_ref());
        let (entries, any) = self.concluded.entry(whole.clone()).or_default();
        match Self::entry(rule.conclusion(), key) {
            Some(entry) => {
                entries.insert(entry.clone());
                Node::Entry {
                    collection: whole,
                    key: entry,
                }
            }
            None => {
                *any = true;
                Node::Any(whole)
            }
        }
    }

    /// Push the nodes a read of `whole` at text key `entry` reads onto
    /// `out` with `polarity`: the entry itself, and the collection's any
    /// node where some rule concludes entries at a variable key.
    fn push_entry_reads(
        &self,
        whole: Entity,
        entry: Entity,
        polarity: Polarity,
        out: &mut Vec<Read>,
    ) {
        let has_any = self.concluded.get(&whole).is_some_and(|(_, any)| *any);
        out.push(Read {
            node: Node::Entry {
                collection: whole.clone(),
                key: entry,
            },
            part: Part::Whole,
            polarity,
        });
        if has_any {
            out.push(Read {
                node: Node::Any(whole),
                part: Part::Whole,
                polarity,
            });
        }
    }

    /// The keyed collection some rule concludes entries of, an entry of
    /// which the plain relation `target` reads is under its name.
    fn named_entry(&self, target: &ConceptDescriptor) -> Option<Entity> {
        let (_, field) = target.attribute_field()?;
        if !matches!(field.the(), The::Relation(_)) {
            return None;
        }
        let whole = Reach::of(field.the()).half()?.on_entity()?;
        (self.whole.contains_key(&whole) || self.concluded.contains_key(&whole)).then_some(whole)
    }

    /// Push the nodes a read of `target`, binding the key of a keyed
    /// collection's entry to `key`, reads onto `out` with `polarity`: the
    /// entry and the any node of the collection where `key` is a text
    /// constant, else the node of `target`.
    ///
    /// A read of a plain relation `domain/key` runs none of the rules
    /// concluding entries of a collection over the domain: an attribute
    /// premise that reads them is rewritten to read the collection before
    /// it is analysed, or, left as it is where the relation has rules held,
    /// reads the collection when none of those is in force
    /// ([`By::Attribute`]). Such a premise is drawn to both: whether a rule
    /// is in force is decided by what the graph is drawn for.
    /// That a concept read of the relation leaves those rules out is a
    /// fault (#1082) this draws as it stands: the read that runs them
    /// brings the edge with it.
    /// But the entry under its name is the same relation. Where `Draw` is
    /// [`Named`](Draw::Named), the read is drawn to that entry (or the
    /// collection whole, once folded) too, and to the relation's own rules
    /// where it has some, so that a cycle through an absence test between
    /// the two is caught whichever end is read.
    fn push_reads(
        &self,
        target: &ConceptDescriptor,
        by: &By,
        own_rules: Option<&HashSet<Entity>>,
        polarity: Polarity,
        out: &mut Vec<Read>,
    ) {
        let node = ProgramAnalysis::node(target);
        let read = |node: Entity, part: Part| Read {
            node: Node::Concept(node),
            part,
            polarity,
        };
        if let Some(whole) = self.collection(target) {
            let Some(entry) = Self::entry(target, by.key()) else {
                out.push(read(node, Part::Whole));
                return;
            };
            self.push_entry_reads(whole, entry, polarity, out);
            return;
        }
        let attribute = matches!(by, By::Attribute);
        if (attribute || own_rules.is_some())
            && let Some(whole) = self.named_entry(target)
        {
            // A relation with rules of its own runs them when read, and the
            // entry under its name is the same relation: it reads both.
            let own = attribute || own_rules.is_some_and(|own| own.contains(&node));
            if own {
                out.push(read(node.clone(), Part::Whole));
            }
            if self.whole.contains_key(&whole) && !self.apart(&whole, &node) {
                out.push(read(whole, Part::Entry(node)));
            } else {
                self.push_entry_reads(whole, node, polarity, out);
            }
            return;
        }
        // A collection analysed whole is read at a text key as that entry,
        // by the entry's own node where it is kept apart.
        let part = Part::of(target, by.key());
        if let Part::Entry(entry) = &part
            && self.apart(&node, entry)
        {
            self.push_entry_reads(node, entry.clone(), polarity, out);
            return;
        }
        out.push(read(node, part));
    }

    /// Each collection's whole read: from its node, to every entry some
    /// rule concludes and to its any node.
    fn wholes(&self) -> Vec<RuleEdges<'static>> {
        let mut wholes: Vec<RuleEdges<'static>> = self
            .concluded
            .iter()
            .map(|(whole, (entries, any))| RuleEdges {
                of_installed: false,
                identity: OnceCell::new(),
                read_under: OnceCell::new(),
                installed: Installed::Builtin,
                held: &[],
                concept: Node::Concept(whole.clone()),
                bundle: whole.clone(),
                source: None,
                edges: entries
                    .iter()
                    .map(|key| Node::Entry {
                        collection: whole.clone(),
                        key: key.clone(),
                    })
                    .chain(any.then(|| Node::Any(whole.clone())))
                    .map(|node| Read {
                        node,
                        part: Part::Whole,
                        polarity: Polarity::Positive,
                    })
                    .collect(),
                part: Part::Whole,
                elects: false,
            })
            .collect();
        wholes.sort_by(|a, b| a.concept.cmp(&b.concept));
        wholes
    }

    /// The collections not analysed whole yet, an entry, the any node or the
    /// node of which is in `recursive`.
    fn on(&self, recursive: &HashSet<Node>) -> HashSet<Entity> {
        let mut folded = HashSet::new();
        for node in recursive {
            match node {
                Node::Concept(entity)
                    if self.concluded.contains_key(entity) && !self.whole.contains_key(entity) =>
                {
                    folded.insert(entity.clone());
                }
                Node::Entry { collection, .. } | Node::Any(collection)
                    if !self.whole.contains_key(collection) =>
                {
                    folded.insert(collection.clone());
                }
                _ => {}
            }
        }
        folded
    }

    /// The collections `graph`, whose nodes on a cycle are `recursive`, says
    /// to analyse whole, each with the entries to keep apart from it; none
    /// once the program is drawn as it is evaluated.
    fn folding(
        &self,
        graph: &Graph,
        recursive: &HashSet<Node>,
    ) -> HashMap<Entity, HashSet<Entity>> {
        let mut folds: HashMap<Entity, HashSet<Entity>> = self
            .on(recursive)
            .into_iter()
            .map(|collection| (collection, HashSet::new()))
            .collect();
        if !folds.is_empty() {
            // What elects off every cycle stays off: an entry that does is
            // kept apart from its collection's, and so is each entry off
            // every cycle that is read, by whatever rules, by what does.
            // Read as one of the collection's node it would put its reader
            // on the cycle. None is where a rule elects at a key it binds:
            // it ranks every entry, so each read of one on the cycle reads
            // what it elects, which is seen where the collection is one node.
            let off = |node: &&Node| !recursive.contains(*node);
            let electing = graph.elected.keys().filter(off).cloned().collect();
            for node in graph.read_from(electing).iter().filter(off) {
                if let Node::Entry { collection, key } = node
                    && !(graph.elected).contains_key(&Node::Any(collection.clone()))
                    && let Some(apart) = folds.get_mut(collection)
                {
                    apart.insert(key.clone());
                }
            }
            return narrower(self.whole, folds);
        }
        // What is left on a cycle is of collections analysed whole. One with
        // an entry or the any node there keeps none apart.
        let left = recursive
            .iter()
            .filter_map(|node| match node {
                Node::Entry { collection, .. } | Node::Any(collection) => {
                    Some((collection.clone(), HashSet::new()))
                }
                Node::Concept(_) => None,
            })
            .collect();
        narrower(self.whole, left)
    }
}

/// What of `folds` changes `whole`, the collections analysed whole with the
/// entries each keeps apart: one not whole yet, and one that keeps fewer
/// apart, with the entries it keeps still.
///
/// A collection taken whole stays so and only ever keeps fewer apart. The
/// program is drawn again for what this answers alone, so it is drawn a
/// bounded number of times whatever its rules are.
fn narrower(
    whole: &HashMap<Entity, HashSet<Entity>>,
    folds: HashMap<Entity, HashSet<Entity>>,
) -> HashMap<Entity, HashSet<Entity>> {
    let changed = folds.into_iter().filter_map(|(collection, mut apart)| {
        if let Some(kept) = whole.get(&collection) {
            apart.retain(|entry| kept.contains(entry));
            if apart.len() == kept.len() {
                return None;
            }
        }
        Some((collection, apart))
    });
    changed.collect()
}

/// An absence test inside a cycle: the rule making it (`None` for a
/// concept's selecting read), the node it reads, and how.
struct AbsenceTest {
    owner: Option<Entity>,
    target: Node,
    /// The entries of `target` the test reads, where what makes it one is
    /// that a rule says how they elect.
    elected: Option<Part>,
    polarity: Polarity,
}

/// The dependency graph of the rules not quarantined, with its strongly
/// connected components.
struct Graph {
    edges: HashMap<Node, Vec<(Node, Polarity)>>,
    nodes: Vec<Node>,
    index_of: HashMap<Node, usize>,
    adjacency: Vec<Vec<usize>>,
    component: Vec<usize>,
    /// What a rule in force says elects by what its candidates hold.
    elected: HashMap<Node, Elected>,
}

impl Graph {
    /// The polarity `read` has. A relation that elects by what its
    /// candidates hold is read as a fold reads: which candidate is elected
    /// is known once every one is derived, whichever rule derives it. So
    /// no rule may read it on its own cycle, one that names no elector
    /// itself included.
    fn polarity(elected: &HashMap<Node, Elected>, read: &Read) -> Polarity {
        match read.polarity {
            Polarity::Positive | Polarity::Electing { .. } | Polarity::Passing
                if Self::elects(elected, &read.node, &read.part) =>
            {
                Polarity::Aggregating
            }
            polarity => polarity,
        }
    }

    /// Whether some rule says how an entry of `part` of `node` elects.
    fn elects(elected: &HashMap<Node, Elected>, node: &Node, part: &Part) -> bool {
        elected.get(node).is_some_and(|by| match part {
            Part::Whole => by.whole || !by.entries.is_empty(),
            Part::Entry(entry) => by.whole || by.entries.contains(entry),
        })
    }

    /// The entries of each node that some rule of `rules` says the elector
    /// of.
    fn electing<'r, 'a: 'r>(
        rules: impl IntoIterator<Item = &'r RuleEdges<'a>>,
    ) -> HashMap<Node, Elected> {
        let mut elected: HashMap<Node, Elected> = HashMap::new();
        for rule in rules.into_iter().filter(|rule| rule.elects) {
            let by = elected.entry(rule.concept.clone()).or_default();
            match &rule.part {
                Part::Whole => by.whole = true,
                Part::Entry(entry) => {
                    by.entries.insert(entry.clone());
                }
            }
        }
        elected
    }

    fn of(
        rules: &[RuleEdges<'_>],
        selecting: &HashMap<Node, Vec<Read>>,
        set_aside: &HashSet<Entity>,
        concluded: &HashSet<Node>,
    ) -> Self {
        let mut edges: HashMap<Node, Vec<(Node, Polarity)>> = concluded
            .iter()
            .map(|node| (node.clone(), Vec::new()))
            .collect();
        let in_force = |rule: &RuleEdges<'_>| {
            set_aside.is_empty() || rule.rule().is_none_or(|id| !set_aside.contains(id))
        };
        let elected = Self::electing(rules.iter().filter(|rule| in_force(rule)));
        for rule in rules {
            if !in_force(rule) {
                continue;
            }
            edges.entry(rule.concept.clone()).or_default().extend(
                rule.edges
                    .iter()
                    .map(|read| (read.node.clone(), Self::polarity(&elected, read))),
            );
        }
        for (node, out) in selecting {
            let out = out
                .iter()
                .map(|read| (read.node.clone(), Self::polarity(&elected, read)))
                .collect();
            edges.insert(node.clone(), out);
        }

        // Index the node set (keys plus any edge target) for Tarjan.
        // Sorted so component numbering and quarantine order are
        // deterministic regardless of hash-map iteration order.
        let mut nodes: Vec<Node> = edges
            .iter()
            .flat_map(|(node, out)| {
                iter::once(node.clone()).chain(out.iter().map(|(target, _)| target.clone()))
            })
            .collect();
        nodes.sort();
        nodes.dedup();
        let index_of: HashMap<Node, usize> = nodes
            .iter()
            .enumerate()
            .map(|(i, e)| (e.clone(), i))
            .collect();
        let adjacency: Vec<Vec<usize>> = nodes
            .iter()
            .map(|node| {
                edges
                    .get(node)
                    .map(|out| out.iter().map(|(target, _)| index_of[target]).collect())
                    .unwrap_or_default()
            })
            .collect();
        let component = components(&adjacency);
        Graph {
            edges,
            nodes,
            index_of,
            adjacency,
            component,
            elected,
        }
    }

    /// Every absence test inside `members`: from a rule not quarantined,
    /// owned by its identity, or from a concept's selecting read.
    fn absence_tests(
        &self,
        members: &HashSet<&Node>,
        rules: &[RuleEdges<'_>],
        quarantined: &[Quarantine],
    ) -> Vec<AbsenceTest> {
        let mut tests = Vec::new();
        for rule in rules {
            if !members.contains(&rule.concept)
                || rule
                    .rule()
                    .is_some_and(|id| quarantined.iter().any(|set_aside| set_aside.rule == *id))
            {
                continue;
            }
            for read in &rule.edges {
                let polarity = Self::polarity(&self.elected, read);
                if polarity.tests_absence() && members.contains(&read.node) {
                    tests.push(AbsenceTest {
                        owner: rule.rule().cloned(),
                        target: read.node.clone(),
                        elected: (polarity != read.polarity).then(|| read.part.clone()),
                        polarity,
                    });
                }
            }
        }
        for node in members {
            if rules.iter().any(|rule| rule.concept == **node) {
                continue;
            }
            for (target, polarity) in self.edges.get(*node).map(Vec::as_slice).unwrap_or(&[]) {
                if polarity.tests_absence() && members.contains(target) {
                    tests.push(AbsenceTest {
                        owner: None,
                        target: target.clone(),
                        elected: None,
                        polarity: *polarity,
                    });
                }
            }
        }
        tests
    }

    /// The collections of `whole` that keep an entry apart and have an
    /// entry or any node in a component with the collection's own, each
    /// with no entry to keep apart.
    fn beside_their_whole(
        &self,
        whole: &HashMap<Entity, HashSet<Entity>>,
    ) -> HashMap<Entity, HashSet<Entity>> {
        let beside = self
            .nodes
            .iter()
            .filter_map(|node| match node {
                Node::Entry { collection, .. } | Node::Any(collection) => {
                    let own = self.index_of.get(&Node::Concept(collection.clone()))?;
                    (whole.contains_key(collection)
                        && self.component[self.index_of[node]] == self.component[*own])
                        .then(|| (collection.clone(), HashSet::new()))
                }
                Node::Concept(_) => None,
            })
            .collect();
        narrower(whole, beside)
    }

    /// The rules to set aside for giving a relation on a cycle a second
    /// type ([`QuarantineReason::TypedRecursion`]), of the rules not set
    /// aside.
    ///
    /// A relation on a cycle is given a type by each rule of the
    /// program concluding it under one, and by each premise reading it
    /// under one in a rule concluding a relation of the same cycle (a
    /// concept's selecting read among them). A head or a read declaring
    /// no type gives it none. The rules of a cycle are evaluated together,
    /// one table a relation, so two types there would put the rows of one
    /// where a read of the other joins them unconverted, or leave one
    /// type's rules out of the cycle. Integer and float are two types
    /// here.
    ///
    /// The rules are taken in the order they were installed
    /// ([`Installed`]), and of one install in the order of the identities
    /// they are stored under, and each that would give a relation a second type on a
    /// cycle it makes with those kept before it is set aside. So a rule
    /// that answered is not set aside for one installed after it, a rule
    /// installed later that gives no second type is kept whatever was set
    /// aside before it, and every replica holding the rules sets aside the
    /// same ones, whatever order they arrived in. A rule needing a relation
    /// derived is in force once a rule deriving it is, and is taken then,
    /// where that is later than its own install.
    ///
    /// Only the rules of a cycle typed twice are taken so, of which most
    /// programs have none.
    fn typed_recursion(
        &self,
        rules: &[RuleEdges<'_>],
        selecting_typed: &[(Node, Node, Type)],
        quarantined: &[Quarantine],
    ) -> Vec<Quarantine> {
        // A graph with no cycle, which most programs are, has no relation
        // on one: an edge between two nodes of one component is what a
        // cycle has, and this asks nothing else of the graph.
        let on_cycle = self.adjacency.iter().enumerate().any(|(from, out)| {
            out.iter()
                .any(|&to| self.component[to] == self.component[from])
        });
        if !on_cycle {
            return Vec::new();
        }
        let set_aside: HashSet<&Entity> = quarantined.iter().map(|aside| &aside.rule).collect();
        let out = |rule: &RuleEdges<'_>| rule.rule().is_some_and(|id| set_aside.contains(id));
        let given = self.given_on_cycles(rules, selecting_typed, &out);
        // The cycles typed twice: no other holds a rule to set aside.
        let twice: HashSet<usize> = given
            .iter()
            .filter(|(_, types)| types.iter().any(|kind| *kind != types[0]))
            .map(|(relation, _)| self.component[*relation])
            .collect();
        if twice.is_empty() {
            return Vec::new();
        }

        let first = OnceCell::new();
        // Each rule of one, as far as it reads its own cycle.
        let mut always: Vec<Added> = Vec::new();
        type Place<'r> = (Installed, Option<Entity>, &'r Entity);
        let mut taken: BTreeMap<Place<'_>, Vec<Added>> = BTreeMap::new();
        for rule in rules {
            let Some(&concludes) = self.index_of.get(&rule.concept) else {
                continue;
            };
            let component = self.component[concludes];
            if !twice.contains(&component) || out(rule) {
                continue;
            }
            let near = |node: &Node| {
                let index = self.index_of.get(node).copied();
                index.filter(|index| self.component[*index] == component)
            };
            let typed = rule.read_types().iter();
            let added = Added {
                concludes,
                under: rule.concluded_type(),
                reads: rule
                    .edges
                    .iter()
                    .filter_map(|read| near(&read.node))
                    .collect(),
                typed: typed
                    .filter_map(|(to, kind)| Some((near(to)?, *kind)))
                    .collect(),
            };
            match rule.rule() {
                Some(id) if rule.installed != Installed::Builtin => {
                    let waits = rule.source.is_some_and(|rule| !rule.needs().is_empty());
                    let since = match waits {
                        true => in_force_since(rule, first.get_or_init(|| first_installs(rules))),
                        false => rule.installed.clone(),
                    };
                    // A head of a rule has an identity of its own, which no
                    // replica stores.
                    let stored = held_as(id, rule.held).into_iter().next();
                    taken.entry((since, stored, id)).or_default().push(added);
                }
                _ => always.push(added),
            }
        }
        let known: HashSet<&Node> = rules.iter().map(|rule| &rule.concept).collect();
        for (from, out) in self.nodes.iter().zip(&self.adjacency) {
            let concludes = self.index_of[from];
            let component = self.component[concludes];
            if known.contains(from) || !twice.contains(&component) {
                continue;
            }
            let near = |to: &usize| self.component[*to] == component;
            always.push(Added {
                concludes,
                under: None,
                reads: out.iter().copied().filter(near).collect(),
                typed: Vec::new(),
            });
        }
        for (from, to, kind) in selecting_typed {
            if let (Some(&concludes), Some(&to)) = (self.index_of.get(from), self.index_of.get(to))
                && twice.contains(&self.component[concludes])
                && self.component[concludes] == self.component[to]
            {
                always.push(Added {
                    concludes,
                    typed: vec![(to, *kind)],
                    ..Added::default()
                });
            }
        }

        let mut found: BTreeMap<&Entity, Twice> = BTreeMap::new();
        let mut order: Vec<&Entity> = Vec::new();
        'again: loop {
            let mut loops = TypedLoops::over(self.nodes.len());
            for rule in &always {
                loops.hold(rule.clone());
            }
            for ((_, _, id), added) in &taken {
                if found.contains_key(id) {
                    continue;
                }
                for (at, rule) in added.iter().enumerate() {
                    let Some(twice) = loops.keep(rule.clone()) else {
                        continue;
                    };
                    found.insert(id, twice);
                    order.push(id);
                    // One held under several concepts, some of which were
                    // kept: it is out of all of them.
                    if at > 0 {
                        continue 'again;
                    }
                    break;
                }
            }
            break;
        }
        order
            .into_iter()
            .filter_map(|id| {
                let twice = found.remove(id)?;
                let bundles = rules.iter().filter(|rule| rule.rule() == Some(id));
                let mut cycle: Vec<Entity> = twice
                    .cycle
                    .iter()
                    .map(|node| self.nodes[*node].shown())
                    .collect();
                cycle.sort();
                cycle.dedup();
                let [expected, found] = twice.types;
                Some(Quarantine {
                    held: held_in(rules, id),
                    rule: id.clone(),
                    concept: bundles.map(|rule| &rule.bundle).min()?.clone(),
                    reason: QuarantineReason::TypedRecursion {
                        relation: self.nodes[twice.relation].shown(),
                        cycle,
                        expected,
                        found,
                    },
                })
            })
            .collect()
    }

    /// Each type a relation on a cycle is given, by the place of its node:
    /// by each rule concluding it under one, and
    /// by each premise reading it under one in a rule, or a concept's
    /// selecting read, on the same cycle. A rule `set_aside` names is left
    /// out.
    fn given_on_cycles(
        &self,
        rules: &[RuleEdges<'_>],
        selecting_typed: &[(Node, Node, Type)],
        set_aside: &dyn Fn(&RuleEdges<'_>) -> bool,
    ) -> BTreeMap<usize, Vec<Type>> {
        let mut size = vec![0usize; self.nodes.len()];
        for &component in &self.component {
            size[component] += 1;
        }
        // The node at `index` is on a cycle: its component has more than
        // one member, or it reads itself.
        let cyclic = |index: usize| {
            size[self.component[index]] > 1 || self.adjacency[index].contains(&index)
        };
        let mut given: BTreeMap<usize, Vec<Type>> = BTreeMap::new();
        for rule in rules {
            let Some(&at) = self.index_of.get(&rule.concept) else {
                continue;
            };
            if !cyclic(at) || set_aside(rule) {
                continue;
            }
            let component = self.component[at];
            if let Some(kind) = rule.concluded_type() {
                given.entry(at).or_default().push(kind);
            }
            for (node, kind) in rule.read_types() {
                let to = self.index_of.get(node).copied();
                if let Some(to) = to.filter(|to| self.component[*to] == component) {
                    given.entry(to).or_default().push(*kind);
                }
            }
        }
        for (from, target, kind) in selecting_typed {
            let (Some(&at), Some(&to)) = (self.index_of.get(from), self.index_of.get(target))
            else {
                continue;
            };
            if cyclic(at) && self.component[at] == self.component[to] {
                given.entry(to).or_default().push(*kind);
            }
        }
        given
    }

    /// The relations on a cycle that the cycle types (see
    /// [`TypedCycle`]), by their nodes, over every rule of `rules`.
    fn typed_cycles(
        &self,
        rules: &[RuleEdges<'_>],
        selecting_typed: &[(Node, Node, Type)],
    ) -> Vec<TypedCycle> {
        let given = self.given_on_cycles(rules, selecting_typed, &|_| false);
        // The relations of one cycle share the list of its concepts: a
        // list each would take the square of the cycle's length.
        let mut cycles: HashMap<usize, Arc<[Entity]>> = HashMap::new();
        let mut given: Vec<(&Node, Vec<Type>)> = given
            .into_iter()
            .map(|(relation, types)| (&self.nodes[relation], types))
            .collect();
        given.sort_by_key(|(relation, _)| *relation);
        given
            .into_iter()
            .map(|(relation, types)| {
                let component = self.component[self.index_of[relation]];
                let cycle = cycles
                    .entry(component)
                    .or_insert_with(|| self.shown_with(relation).into());
                TypedCycle {
                    cycle: cycle.clone(),
                    given: types.into_iter().collect(),
                    relation: relation.shown(),
                }
            })
            .collect()
    }

    /// The cycles that read a relation they elect (see [`ElectedCycle`]),
    /// by their least node.
    fn elected_cycles(&self, edges: &Edges<'_, '_>) -> Vec<ElectedCycle> {
        if self.elected.is_empty() {
            return Vec::new();
        }
        let place = |node: &Node| self.component[self.index_of[node]];
        // What each cycle reads of what it elects, by its component.
        let mut read: BTreeMap<usize, Vec<(&Node, &Part)>> = BTreeMap::new();
        let rules = edges.rules.iter().map(|rule| (&rule.concept, &rule.edges));
        for (from, reads) in rules.chain(&edges.selecting) {
            for to in reads {
                if place(from) == place(&to.node) && Self::elects(&self.elected, &to.node, &to.part)
                {
                    read.entry(place(from))
                        .or_default()
                        .push((&to.node, &to.part));
                }
            }
        }
        let mut cycles: Vec<ElectedCycle> = read
            .into_iter()
            .filter_map(|(component, read)| {
                let (node, _) = read.first()?;
                // An entry of a collection taken whole by its own name.
                let shown = read.iter().map(|(node, part)| match part {
                    Part::Whole => node.shown(),
                    Part::Entry(entry) => entry.clone(),
                });
                let relation = shown.min()?;
                let on = edges.rules.iter().filter(|rule| {
                    place(&rule.concept) == component
                        && (rule.edges.iter().any(|to| place(&to.node) == component)
                            || rule.elects
                                && read.iter().any(|(node, part)| {
                                    **node == rule.concept && part.meets(&rule.part)
                                }))
                });
                let mut cycle = ElectedCycle {
                    relation,
                    cycle: self.shown_with(node),
                    rules: BTreeSet::new(),
                    concepts: BTreeSet::new(),
                };
                for rule in on {
                    if let Some(id) = rule.rule() {
                        cycle.rules.extend(held_as(id, rule.held));
                        cycle.concepts.insert(rule.bundle.clone());
                    }
                }
                Some(cycle)
            })
            .collect();
        cycles.sort_by(|a, b| (&a.relation, &a.cycle).cmp(&(&b.relation, &b.cycle)));
        cycles
    }

    /// `from` and every node read from one of them, by whatever rules.
    fn read_from(&self, from: Vec<Node>) -> HashSet<Node> {
        let known = from.iter().filter_map(|node| self.index_of.get(node));
        let mut next: Vec<usize> = known.copied().collect();
        let mut read = HashSet::new();
        while let Some(at) = next.pop() {
            if read.insert(self.nodes[at].clone()) {
                next.extend(&self.adjacency[at]);
            }
        }
        read
    }

    /// The nodes on a cycle: those of a component of more than one, and
    /// those reading themselves.
    fn recursive(&self) -> HashSet<Node> {
        let mut size = vec![0usize; self.nodes.len()];
        for &component in &self.component {
            size[component] += 1;
        }
        self.nodes
            .iter()
            .enumerate()
            .filter(|(index, _)| {
                size[self.component[*index]] > 1 || self.adjacency[*index].contains(index)
            })
            .map(|(_, node)| node.clone())
            .collect()
    }

    /// The concepts of the component `node` is in, as they are shown,
    /// sorted.
    fn shown_with(&self, node: &Node) -> Vec<Entity> {
        let component = self.component[self.index_of[node]];
        let mut cycle: Vec<Entity> = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(index, _)| self.component[*index] == component)
            .map(|(_, node)| node.shown())
            .collect();
        cycle.sort();
        cycle.dedup();
        cycle
    }

    /// The members, sorted, of the first component (by its least node)
    /// that reads itself through a negation, an optional read or an
    /// election.
    fn first_unstratified(&self) -> Option<Vec<Node>> {
        self.reading_themselves(|_| true)
            .next()
            .map(|component| self.members(component))
    }

    /// Every component that does, each once, by its least node.
    fn unstratified(&self) -> Vec<usize> {
        let mut met = HashSet::new();
        self.reading_themselves(|_| true)
            .filter(|component| met.insert(*component))
            .collect()
    }

    /// The component of each node `of` takes, in order, that reads its own
    /// through an absence test.
    fn reading_themselves(&self, of: impl Fn(&Node) -> bool) -> impl Iterator<Item = usize> {
        let nodes = self.nodes.iter().filter(move |node| of(node));
        nodes.filter_map(|node| {
            let out = self.edges.get(node)?;
            let here = self.component[self.index_of[node]];
            let reads_itself = out.iter().any(|(target, polarity)| {
                polarity.tests_absence() && self.component[self.index_of[target]] == here
            });
            reads_itself.then_some(here)
        })
    }

    /// The nodes of `component`, sorted.
    fn members(&self, component: usize) -> Vec<Node> {
        let nodes = self.nodes.iter().zip(&self.component);
        nodes
            .filter(|(_, at)| **at == component)
            .map(|(node, _)| node.clone())
            .collect()
    }
}

/// Which reads a graph of a program draws.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Draw {
    /// Those evaluation makes: what is recursive, and which types meet on
    /// a cycle, is asked of these.
    Evaluated,
    /// Those, and a read of a relation `domain/key` as one of the entry
    /// under its name, the same relation, of a keyed collection over the
    /// domain: what a cycle through an absence test is looked for in.
    Named,
}

/// The reads of `rules` that only pass a value along, each by the place of
/// its rule and of its edge, in order.
fn passing(rules: &[RuleEdges<'_>]) -> Vec<(usize, usize)> {
    let places = rules.iter().enumerate().flat_map(|(at, rule)| {
        let edges = rule.edges.iter().enumerate();
        edges
            .filter(|(_, read)| read.polarity == Polarity::Passing)
            .map(move |(edge, _)| (at, edge))
    });
    places.collect()
}

/// The graph of `rules` without those `set_aside`, each read of `passing`
/// judged by the cycle it is on: as one that decides where a rule of the
/// cycle makes another value of what it reads of it, else as [`Passing`].
///
/// Judged anew each time, since a cycle is smaller with a rule set aside.
///
/// [`Passing`]: Polarity::Passing
fn judged(
    rules: &mut [RuleEdges<'_>],
    passing: &[(usize, usize)],
    selecting: &HashMap<Node, Vec<Read>>,
    set_aside: &HashSet<Entity>,
    concluded: &HashSet<Node>,
) -> Graph {
    for &(rule, edge) in passing {
        rules[rule].edges[edge].polarity = Polarity::Passing;
    }
    let graph = Graph::of(rules, selecting, set_aside, concluded);
    let on = |node: &Node| graph.index_of.get(node).map(|at| graph.component[*at]);
    let live = |rule: &RuleEdges<'_>| {
        set_aside.is_empty() || rule.rule().is_none_or(|id| !set_aside.contains(id))
    };
    let mut on_cycle: Vec<(usize, usize, usize)> = Vec::new();
    for &(at, edge) in passing {
        let rule = &rules[at];
        if let Some(cycle) = on(&rule.concept)
            && on(&rule.edges[edge].node) == Some(cycle)
            && live(rule)
        {
            on_cycle.push((at, edge, cycle));
        }
    }
    if on_cycle.is_empty() {
        return graph;
    }
    let cycles: BTreeSet<usize> = on_cycle.iter().map(|(_, _, cycle)| *cycle).collect();
    let making: BTreeSet<usize> = cycles
        .into_iter()
        .filter(|cycle| {
            let members: Vec<&Node> = (graph.nodes.iter())
                .filter(|node| on(node) == Some(*cycle))
                .collect();
            let of_cycle = |read: &Entity| members.iter().any(|node| node.is_read_by(read));
            rules.iter().any(|rule| {
                on(&rule.concept) == Some(*cycle)
                    && live(rule)
                    && (rule.source).is_some_and(|source| makes_another_of(source, of_cycle))
            })
        })
        .collect();
    on_cycle.retain(|(_, _, cycle)| making.contains(cycle));
    if on_cycle.is_empty() {
        return graph;
    }
    for (rule, edge, _) in on_cycle {
        rules[rule].edges[edge].polarity = Polarity::Electing { decides: true };
    }
    Graph::of(rules, selecting, set_aside, concluded)
}

/// The rules `quarantined` sets aside.
fn out_of(quarantined: &[Quarantine]) -> HashSet<Entity> {
    quarantined.iter().map(|aside| aside.rule.clone()).collect()
}

/// The first rule of `order`, which together make a cycle that does not
/// settle, to make one with those before it. `unsettled` says whether one is
/// left without the rules it is given, the last of the order.
///
/// A cycle a few rules make is there with more, so it is searched for by
/// halves: a cycle of many rules is not judged once for each.
fn closing(order: &[Entity], mut unsettled: impl FnMut(&[Entity]) -> bool) -> Option<Entity> {
    let (mut settled, mut closed) = (0, order.len());
    while closed - settled > 1 {
        let kept = settled + (closed - settled) / 2;
        match unsettled(&order[kept..]) {
            true => closed = kept,
            false => settled = kept,
        }
    }
    order.get(settled).cloned()
}

/// The edges a program's rules and concepts contribute, before any rule
/// is set aside.
struct Edges<'a, 'w> {
    /// Each rule's edges.
    rules: Vec<RuleEdges<'a>>,
    /// The edges of the concepts read but never resolved.
    selecting: HashMap<Node, Vec<Read>>,
    /// The relations a concept's selecting read reads under a type: the
    /// concept, the relation, the type.
    selecting_typed: Vec<(Node, Node, Type)>,
    /// The nodes the program resolved rules for.
    concluded: HashSet<Node>,
    /// See [`ProgramAnalysis::aliases`].
    aliases: HashMap<Entity, Entity>,
    /// How the keyed collections are told apart.
    entries: Entries<'w>,
    /// Whether some rule concludes entries of a keyed collection.
    has_collections: bool,
    /// Whether some rule reads a relation that is an entry of one by name
    /// ([`Draw::Named`]).
    has_named: bool,
}

impl<'a, 'w> Edges<'a, 'w> {
    /// The edges of the program `bundles` hold, the keyed collections in
    /// `whole` drawn as one node each.
    fn of(
        bundles: &[(&Entity, &'a ConceptRules)],
        derived: &HashSet<Entity>,
        whole: &'w HashMap<Entity, HashSet<Entity>>,
        draw: Draw,
    ) -> Self {
        // Each rule's edges, by the node it concludes. An installed rule
        // carries its identity, by which it can be quarantined; a
        // concept's implicit rule cannot be.
        let rule_count: usize = bundles
            .iter()
            .map(|(_, bundle)| bundle.rules().count())
            .sum();
        let has_collections = bundles.iter().any(|(_, bundle)| {
            !bundle.installed().is_empty()
                && bundle.installed()[0]
                    .conclusion()
                    .attribute_field()
                    .is_some_and(|(_, field)| matches!(field.the(), The::Collection { .. }))
        });

        let mut rules: Vec<RuleEdges<'_>> = Vec::with_capacity(rule_count);
        let mut aliases: HashMap<Entity, Entity> = HashMap::with_capacity(bundles.len() * 2);
        // Each concept read, with its node.
        let mut pending: VecDeque<(Node, ConceptDescriptor)> = VecDeque::new();
        let mut concluded: HashSet<Node> = HashSet::with_capacity(bundles.len());
        let mut entries = Entries::new(whole);
        let mut has_named = false;

        if has_collections {
            // Relations that have rules of their own, which a read of them
            // runs.
            let own_rules: Option<HashSet<Entity>> = (draw == Draw::Named).then(|| {
                let installed = bundles
                    .iter()
                    .filter(|(_, bundle)| !bundle.installed().is_empty())
                    .map(|(entity, _)| *entity);
                derived.iter().chain(installed).cloned().collect()
            });

            // The node each rule concludes, first: a read of an entry reaches
            // the rules concluding entries at a variable key, which are known
            // once every rule is.
            let mut concluding: Vec<Vec<Node>> = Vec::with_capacity(bundles.len());
            for &(entity, bundle) in bundles {
                concluded.insert(Node::Concept(entity.clone()));
                let implicit = bundle.rules().count() - bundle.installed().len();
                let nodes: Vec<Node> = bundle
                    .rules()
                    .enumerate()
                    .map(|(position, rule)| entries.concludes(entity, rule, position < implicit))
                    .collect();
                concluded.extend(nodes.iter().cloned());
                concluding.push(nodes);
            }

            for (&(entity, bundle), nodes) in bundles.iter().zip(concluding) {
                let installed = bundle.installed().len();
                let implicit = bundle.rules().count() - installed;
                for ((position, rule), node) in bundle.rules().enumerate().zip(nodes) {
                    aliases.insert(
                        rule.conclusion().this(),
                        ProgramAnalysis::node(rule.conclusion()),
                    );
                    let raw = rule_edges(rule);
                    let mut out = Vec::with_capacity(raw.len());
                    for (target, by, polarity) in raw {
                        let target_node = ProgramAnalysis::node(&target);
                        aliases.insert(target.this(), target_node.clone());
                        // An attribute premise is drawn to the entry in
                        // every graph.
                        has_named = has_named
                            || !matches!(by, By::Attribute)
                                && entries.named_entry(&target).is_some();
                        let own_rules = own_rules.as_ref();
                        entries.push_reads(&target, &by, own_rules, polarity, &mut out);
                        pending.push_back((Node::Concept(target_node), target));
                    }
                    let part = Part::concluded(rule, &node);
                    let elects = rule.write_elect().is_some();
                    let index = position.checked_sub(implicit);
                    let installed = index
                        .and_then(|index| bundle.installs().get(index).cloned())
                        .unwrap_or(Installed::Builtin);
                    let held = index
                        .and_then(|index| bundle.held().get(index))
                        .map_or(&[][..], Vec::as_slice);
                    rules.push(RuleEdges {
                        of_installed: position >= implicit,
                        identity: OnceCell::new(),
                        read_under: OnceCell::new(),
                        installed,
                        held,
                        concept: node,
                        bundle: entity.clone(),
                        edges: out,
                        part,
                        elects,
                        source: Some(rule),
                    });
                }
            }
            // A collection read whole reads every entry some rule concludes.
            rules.extend(entries.wholes());
        } else {
            for &(entity, bundle) in bundles {
                let node = Node::Concept(entity.clone());
                concluded.insert(node.clone());
                let installed = bundle.installed().len();
                let implicit = bundle.rules().count() - installed;
                for (position, rule) in bundle.rules().enumerate() {
                    aliases.insert(
                        rule.conclusion().this(),
                        ProgramAnalysis::node(rule.conclusion()),
                    );
                    let raw = rule_edges(rule);
                    let mut out = Vec::with_capacity(raw.len());
                    for (target, _, polarity) in raw {
                        let target_node = ProgramAnalysis::node(&target);
                        aliases.insert(target.this(), target_node.clone());
                        let target_node = Node::Concept(target_node);
                        out.push(Read {
                            node: target_node.clone(),
                            part: Part::Whole,
                            polarity,
                        });
                        pending.push_back((target_node, target));
                    }
                    let part = Part::concluded(rule, &node);
                    let elects = rule.write_elect().is_some();
                    let index = position.checked_sub(implicit);
                    let installed = index
                        .and_then(|index| bundle.installs().get(index).cloned())
                        .unwrap_or(Installed::Builtin);
                    let held = index
                        .and_then(|index| bundle.held().get(index))
                        .map_or(&[][..], Vec::as_slice);
                    rules.push(RuleEdges {
                        of_installed: position >= implicit,
                        identity: OnceCell::new(),
                        read_under: OnceCell::new(),
                        installed,
                        held,
                        concept: node.clone(),
                        bundle: entity.clone(),
                        edges: out,
                        part,
                        elects,
                        source: Some(rule),
                    });
                }
            }
        }

        // Concepts referenced by premises but never registered still
        // constrain the graph through their embedded descriptors.
        let mut selecting: HashMap<Node, Vec<Read>> = HashMap::new();
        // The relations a concept's selecting read reads under a type:
        // the concept, the relation, the type.
        let mut selecting_typed: Vec<(Node, Node, Type)> = Vec::new();
        while let Some((node, descriptor)) = pending.pop_front() {
            if concluded.contains(&node) || selecting.contains_key(&node) {
                continue;
            }
            let mut out = Vec::new();
            for (target, polarity) in selecting_edges(&descriptor, derived) {
                let target_node = ProgramAnalysis::node(&target);
                aliases.insert(target.this(), target_node.clone());
                let target_node = Node::Concept(target_node);
                if let Some(kind) = read_type(&target) {
                    selecting_typed.push((node.clone(), target_node.clone(), kind));
                }
                out.push(Read {
                    node: target_node.clone(),
                    part: Part::Whole,
                    polarity,
                });
                pending.push_back((target_node, target));
            }
            selecting.insert(node, out);
        }

        Edges {
            rules,
            selecting,
            selecting_typed,
            concluded,
            aliases,
            entries,
            has_collections,
            has_named,
        }
    }

    /// These edges without those that test for absence
    /// ([`Polarity::tests_absence`]), those that read what some rule says
    /// the elector of ([`Graph::polarity`]) left out too.
    fn stratified(mut self) -> Self {
        let elected = Graph::electing(&self.rules);
        let tests_absence = |read: &Read| Graph::polarity(&elected, read).tests_absence();
        let mut absent: HashSet<(Node, Node)> = HashSet::new();
        for rule in &mut self.rules {
            rule.edges.retain(|read| !tests_absence(read));
        }
        for (node, out) in &mut self.selecting {
            out.retain(|read| {
                let keep = !tests_absence(read);
                if !keep {
                    absent.insert((node.clone(), read.node.clone()));
                }
                keep
            });
        }
        self.selecting_typed
            .retain(|(node, target, _)| !absent.contains(&(node.clone(), target.clone())));
        self
    }
}

/// A relation on a cycle of rules, with the types the cycle gives it: what
/// a commit is judged by ([`TypedCycle::caused`]).
///
/// Counted over every rule of the program it is asked of, one the analysis
/// sets aside included (a caller leaves out those that
/// [`typing_twice`](ProgramAnalysis::typing_twice) names first), and over
/// the cycles that pass through no absence test: a cycle through one is
/// broken whatever it types, and which of its rules is set aside depends on
/// when each was installed, which no verdict on a commit may. Every relation the analysis would set a rule aside over
/// ([`QuarantineReason::TypedRecursion`]) is among these with two types,
/// as leaving rules out only breaks cycles.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedCycle {
    /// The relation.
    relation: Entity,
    /// The concepts of the cycle, sorted.
    cycle: Arc<[Entity]>,
    /// Each type given.
    given: BTreeSet<Type>,
}

impl TypedCycle {
    /// The relation the cycle types.
    pub fn relation(&self) -> &Entity {
        &self.relation
    }

    /// Whether the cycle gives the relation more than one type.
    pub fn is_typed_twice(&self) -> bool {
        self.given.len() > 1
    }

    /// The typed recursion that rules cause, if they cause one: `after`
    /// is the cycles of the program holding them, and `before` of the
    /// program without them, what is withdrawn with them left out of both.
    ///
    /// One is caused where a relation on a cycle has two types after,
    /// one of which no cycle gave it before. So a relation typed twice
    /// already, by a peer's rules or an older release's, is caused by
    /// nothing written since, unless it is given one type more; writing
    /// another rule of a type it has causes nothing, whichever rule is
    /// then set aside; and withdrawing rules alone never does. It is a
    /// function of the two sets of rules, so it depends on no order, and
    /// it only grows with `after`: of rules added one at a time, there is
    /// one from which on it is caused.
    ///
    /// Of the relations typed so, the first in `after` is named, with the
    /// least type it was newly given and the least other.
    pub fn caused(after: &[TypedCycle], before: &[TypedCycle]) -> Option<QuarantineReason> {
        let before: HashMap<&Entity, &BTreeSet<Type>> = before
            .iter()
            .map(|known| (&known.relation, &known.given))
            .collect();
        after
            .iter()
            .filter(|typed| typed.is_typed_twice())
            .find_map(|typed| {
                let known = before.get(&typed.relation);
                let gained = typed
                    .given
                    .iter()
                    .find(|kind| known.is_none_or(|known| !known.contains(kind)))?;
                let other = typed.given.iter().find(|kind| *kind != gained)?;
                Some(QuarantineReason::TypedRecursion {
                    relation: typed.relation.clone(),
                    cycle: typed.cycle.to_vec(),
                    expected: *gained.min(other),
                    found: *gained.max(other),
                })
            })
    }
}

/// A cycle of rules that reads a relation electing by what its candidates
/// hold (`max` or `min` in some rule's head): which candidate is elected is
/// known once every one is derived, and here one is derived from what was
/// elected. What a commit is judged by, beside [`TypedCycle`].
///
/// Counted over every rule of the program it is asked of, one the analysis
/// sets aside included, and over every read, one that tests for absence
/// included. So it is a function of the rules alone, not of when any was
/// installed, and it only grows with them. Every cycle the analysis would
/// set a rule aside over for an elector is in one of these.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ElectedCycle {
    /// The least relation the cycle elects and reads.
    pub relation: Entity,
    /// The concepts of the cycle, sorted.
    pub cycle: Vec<Entity>,
    /// The rules on it, by the identities they are stored under: each that
    /// concludes a relation of the cycle and reads one, and each that says
    /// how a relation the cycle reads elects.
    pub rules: BTreeSet<Entity>,
    /// The concepts those rules are held for.
    pub concepts: BTreeSet<Entity>,
}

impl ProgramAnalysis {
    /// Analyze the program formed by the given per-concept rule
    /// sets: every implicit and installed rule contributes edges,
    /// and concepts referenced by premises without a registry entry
    /// of their own contribute their structural (`conforms`) edges.
    pub fn analyze<'a>(entries: impl IntoIterator<Item = (&'a Entity, &'a ConceptRules)>) -> Self {
        Self::analyze_with(entries, HashSet::new())
    }

    /// [`analyze`](Self::analyze), told which attribute concepts
    /// (by entity) some rule derives: a concept referenced by a premise
    /// but never resolved reads each such attribute through its
    /// attribute concept, and contributes that edge beside its
    /// structural ones.
    pub fn analyze_with<'a>(
        entries: impl IntoIterator<Item = (&'a Entity, &'a ConceptRules)>,
        derived: HashSet<Entity>,
    ) -> Self {
        let bundles: Vec<(&Entity, &ConceptRules)> = entries.into_iter().collect();
        let (mut analysis, has_named) =
            Self::settled(&bundles, &derived, Draw::Evaluated, Vec::new());
        if has_named {
            // A cycle through an absence test is looked for over the reads
            // by name too, first, and the rest is asked of the reads made
            // once its rules are left out. Each turn sets a rule aside or
            // is the last.
            let mut set_aside = Vec::new();
            loop {
                let (named, _) = Self::settled(&bundles, &derived, Draw::Named, set_aside);
                let known = named.quarantined.len();
                let evaluated = named.quarantined.clone();
                (analysis, _) = Self::settled(&bundles, &derived, Draw::Evaluated, evaluated);
                if analysis.quarantined.len() == known {
                    analysis.edges = named.edges;
                    analysis.absences = named.absences;
                    analysis.violations = named.violations;
                    break;
                }
                set_aside = analysis.quarantined;
            }
        }
        ProgramAnalysis {
            derived,
            ..analysis
        }
    }

    /// The analysis of the program `bundles` hold, over the reads `draw`
    /// says, once the rules `set_aside` are left out, and whether it has
    /// reads by name ([`Draw::Named`]).
    ///
    /// Every keyed collection is analysed by its entries until one is
    /// found on a cycle; that one is analysed whole from then on, and the
    /// program again (see [`Entries`]). Each pass folds at least one more
    /// collection, so the passes end. A collection analysed whole keeps
    /// apart the entries that elect off its cycle, and none once a pass
    /// finds one of them on it: a collection's entries kept apart are only
    /// ever taken back, so the passes still end.
    ///
    /// The rules a pass sets aside over an elector stay so in the ones after
    /// it: a cycle through the entries themselves is one whichever way they
    /// are analysed.
    fn settled(
        bundles: &[(&Entity, &ConceptRules)],
        derived: &HashSet<Entity>,
        draw: Draw,
        set_aside: Vec<Quarantine>,
    ) -> (Self, bool) {
        let mut whole: HashMap<Entity, HashSet<Entity>> = HashMap::new();
        let mut set_aside = set_aside;
        loop {
            match Self::analyze_entries(bundles, derived, &whole, draw, &mut set_aside) {
                Ok(analysis) => return analysis,
                Err(folded) => whole.extend(folded),
            }
        }
    }

    /// Every relation on a cycle of the program that the cycle types, as
    /// [`analyze_with`](Self::analyze_with) takes a program, by relation
    /// (see [`TypedCycle`]).
    pub fn typed_cycles<'a>(
        entries: impl IntoIterator<Item = (&'a Entity, &'a ConceptRules)>,
        derived: &HashSet<Entity>,
    ) -> Vec<TypedCycle> {
        let bundles: Vec<(&Entity, &ConceptRules)> = entries.into_iter().collect();
        Self::on_cycles(&bundles, derived, Draw::Evaluated, true, |graph, edges| {
            graph.typed_cycles(&edges.rules, &edges.selecting_typed)
        })
    }

    /// The rules left out of the cycles [`typed_cycles`](Self::typed_cycles)
    /// answers for being typed twice, taken in the order they were
    /// installed as [`analyze_with`](Self::analyze_with) takes them: no
    /// relation on a cycle of the others is typed twice.
    pub fn typing_twice<'a>(
        entries: impl IntoIterator<Item = (&'a Entity, &'a ConceptRules)>,
        derived: &HashSet<Entity>,
    ) -> Vec<Quarantine> {
        let bundles: Vec<(&Entity, &ConceptRules)> = entries.into_iter().collect();
        Self::on_cycles(&bundles, derived, Draw::Evaluated, true, |graph, edges| {
            graph.typed_recursion(&edges.rules, &edges.selecting_typed, &[])
        })
    }

    /// The rules of the program that move values round and by some way round
    /// leave one deeper, in cycles that read themselves through an absence
    /// test, of which reads set rules aside.
    pub fn deepening<'a>(
        entries: impl IntoIterator<Item = (&'a Entity, &'a ConceptRules)>,
        derived: &HashSet<Entity>,
    ) -> Vec<Deepening> {
        let bundles: Vec<(&Entity, &ConceptRules)> = entries.into_iter().collect();
        Self::on_cycles(&bundles, derived, Draw::Evaluated, false, |graph, edges| {
            let unstratified = graph.unstratified().into_iter();
            unstratified
                .flat_map(|at| deepening::deepening(&graph.members(at), &edges.rules))
                .collect()
        })
    }

    /// Every cycle of the program that reads a relation it elects (see
    /// [`ElectedCycle`]), over the reads evaluation makes and those by name
    /// too, as [`analyze_with`](Self::analyze_with) looks for one.
    pub fn elected_cycles<'a>(
        entries: impl IntoIterator<Item = (&'a Entity, &'a ConceptRules)>,
        derived: &HashSet<Entity>,
    ) -> Vec<ElectedCycle> {
        let bundles: Vec<(&Entity, &ConceptRules)> = entries.into_iter().collect();
        let elects = |rule: &DeductiveRule| rule.write_elect().is_some();
        if !bundles.iter().any(|(_, bundle)| bundle.rules().any(elects)) {
            return Vec::new();
        }
        let drawn = |draw| {
            Self::on_cycles(&bundles, derived, draw, false, |graph, edges| {
                (graph.elected_cycles(edges), edges.has_named)
            })
        };
        let (mut cycles, has_named) = drawn(Draw::Evaluated);
        if has_named {
            for named in drawn(Draw::Named).0 {
                if !cycles.contains(&named) {
                    cycles.push(named);
                }
            }
        }
        cycles
    }

    /// What `ask` answers of the program's graph over the reads `draw`
    /// says, those that test for absence left out where `stratified`, a
    /// keyed collection on a cycle drawn whole, as the analysis draws it.
    fn on_cycles<T>(
        bundles: &[(&Entity, &ConceptRules)],
        derived: &HashSet<Entity>,
        draw: Draw,
        stratified: bool,
        ask: impl Fn(&Graph, &Edges<'_, '_>) -> T,
    ) -> T {
        let mut whole: HashMap<Entity, HashSet<Entity>> = HashMap::new();
        loop {
            let mut edges = Edges::of(bundles, derived, &whole, draw);
            let passing = passing(&edges.rules);
            if !passing.is_empty() {
                judged(
                    &mut edges.rules,
                    &passing,
                    &edges.selecting,
                    &HashSet::new(),
                    &edges.concluded,
                );
            }
            if stratified {
                edges = edges.stratified();
            }
            let graph = Graph::of(
                &edges.rules,
                &edges.selecting,
                &HashSet::new(),
                &edges.concluded,
            );
            if edges.has_collections {
                let mut folds = graph.beside_their_whole(&whole);
                if folds.is_empty() {
                    folds = edges.entries.folding(&graph, &graph.recursive());
                }
                if !folds.is_empty() {
                    whole.extend(folds);
                    continue;
                }
            }
            return ask(&graph, &edges);
        }
    }

    /// [`analyze_with`](Self::analyze_with), the keyed collections in
    /// `whole` analysed as one node each and every other one by its
    /// entries; `Err` with the collections to analyse whole, each with the
    /// entries to keep apart, that the pass found on a cycle once the rules
    /// it set aside, `set_aside` first among them, are left out. `set_aside`
    /// is given those the pass set aside over an elector. A relation typed
    /// twice is looked for over the reads evaluation makes alone.
    fn analyze_entries(
        bundles: &[(&Entity, &ConceptRules)],
        derived: &HashSet<Entity>,
        whole: &HashMap<Entity, HashSet<Entity>>,
        draw: Draw,
        set_aside: &mut Vec<Quarantine>,
    ) -> Result<(Self, bool), HashMap<Entity, HashSet<Entity>>> {
        let Edges {
            mut rules,
            selecting,
            selecting_typed,
            concluded,
            aliases,
            entries,
            has_collections,
            has_named,
        } = Edges::of(bundles, derived, whole, draw);
        let passing = passing(&rules);
        let typed_recursion =
            |rules: &[RuleEdges<'_>], graph: &Graph, aside: &[Quarantine]| match draw {
                Draw::Evaluated => graph.typed_recursion(rules, &selecting_typed, aside),
                Draw::Named => Vec::new(),
            };

        let mut quarantined: Vec<Quarantine> = set_aside.clone();
        // One rule at a time, until no cycle reads a set it is still
        // deriving through a negation, an optional read or an election.
        let mut asked_apart = whole.values().all(HashSet::is_empty);
        let graph = loop {
            let aside = out_of(&quarantined);
            let graph = judged(&mut rules, &passing, &selecting, &aside, &concluded);
            // An entry kept apart that its collection's cycle reaches, and
            // which reaches the cycle, is not off it: that collection
            // keeps none apart. Asked before any rule is set aside, as the
            // graph this pass draws would set aside more than either.
            if !mem::replace(&mut asked_apart, true) {
                let reached = graph.beside_their_whole(whole);
                if !reached.is_empty() {
                    return Err(reached);
                }
            }
            let Some(cycle) = graph.first_unstratified() else {
                // No cycle reads itself so; then each relation a cycle
                // concludes or reads under two types.
                let typed = typed_recursion(&rules, &graph, &quarantined);
                if typed.is_empty() {
                    break graph;
                }
                // Without them no cycle is typed twice, and there is none
                // that was not there with them.
                quarantined.extend(typed);
                break Graph::of(&rules, &selecting, &out_of(&quarantined), &concluded);
            };
            let members: HashSet<&Node> = cycle.iter().collect();
            let live = |rule: &RuleEdges<'_>| -> Option<Entity> {
                let id = rule.rule().cloned()?;
                (!quarantined.iter().any(|set_aside| set_aside.rule == id)).then_some(id)
            };
            // The rules that make the cycle, by the node each concludes:
            // those that read it, and those that say how a relation of it
            // elects, which may read nothing of it and still be what it
            // does not settle for.
            let feeding: Vec<(Entity, &RuleEdges<'_>)> = rules
                .iter()
                .filter(|rule| members.contains(&rule.concept))
                .filter(|rule| {
                    rule.elects || rule.edges.iter().any(|read| members.contains(&read.node))
                })
                .filter_map(|rule| Some((live(rule)?, rule)))
                .collect();
            // The cycle's plainest absence test, from a rule or from a
            // concept's selecting read. The relation it reads keeps the
            // meaning it had over everything outside the cycle once the
            // rule deriving it from inside is set aside; the test's own
            // rule is set aside instead when it derives what it tests.
            let mut tests = graph.absence_tests(&members, &rules, &quarantined);
            // A rule that tests for what it concludes closes a cycle with no
            // other rule, so it is set aside whatever else is installed, and
            // it goes first: a rule it shares the relation with is then judged
            // without it, not set aside for a cycle that is not its own. One
            // that passes a value along tests for it only while another rule
            // is on the cycle ([`judged`]), so it is not one of these.
            let alone: HashSet<Entity> = rules
                .iter()
                .enumerate()
                .filter(|(_, rule)| members.contains(&rule.concept))
                .filter(|(at, rule)| {
                    rule.edges.iter().enumerate().any(|(edge, read)| {
                        read.node == rule.concept
                            && read.polarity.tests_absence()
                            && passing.binary_search(&(*at, edge)).is_err()
                    })
                })
                .filter_map(|(_, rule)| live(rule))
                .collect();
            if !alone.is_empty() {
                tests.retain(|test| test.owner.as_ref().is_some_and(|it| alone.contains(it)));
            }
            let test = tests.into_iter().max_by(|a, b| {
                (a.polarity.strength(), &a.target, &a.owner).cmp(&(
                    b.polarity.strength(),
                    &b.target,
                    &b.owner,
                ))
            });
            // The rule that closes the cycle over the rules feeding it which
            // were installed before: those evaluated without one. A rule no
            // cycle needs, as one that only passes along what another
            // concludes, is not lost with it, wherever it stands in the order.
            //
            // It is not any rule whose removal ends the fault. Where an old
            // rule makes one cycle with a second rule and another with a
            // third, only the old one is in both, and the install of the
            // third would set it aside; so the second goes, and then the
            // third.
            //
            // Among rules of one install, the one the test would lose: its
            // own rule when it derives what it tests, else the rule deriving
            // what it reads. Then the greatest identity.
            let preferred = |id: &Entity, rule: &RuleEdges<'_>| -> bool {
                test.as_ref().is_some_and(|test| {
                    let derives = feeding.iter().any(|(owner, rule)| {
                        Some(owner) == test.owner.as_ref() && rule.concept == test.target
                    });
                    if derives {
                        test.owner.as_ref() == Some(id)
                    } else {
                        rule.concept == test.target
                    }
                })
            };
            // A cycle over an elector that is left once a collection is
            // analysed whole is one of its entries taken together, which no
            // entry is on by itself: the pass before set aside the rule of
            // every other. What is on it for no more than being of that
            // collection is not chosen, only what concludes the entries that
            // elect, or reads them.
            let elected = test
                .as_ref()
                .filter(|_| !whole.is_empty())
                .and_then(|test| Some((&test.target, test.elected.as_ref()?)));
            let concerned = |rule: &RuleEdges| {
                let Some((node, tested)) = elected else {
                    return true;
                };
                let of = |other: &Node, part: &Part| {
                    (other == node
                        && part.meets(tested)
                        && Graph::elects(&graph.elected, node, part))
                        || node.is_entry_of(other)
                };
                of(&rule.concept, &rule.part)
                    || rule.edges.iter().any(|read| of(&read.node, &read.part))
            };
            let any_concerned = feeding.iter().any(|(_, rule)| concerned(rule));
            let mut candidates: Vec<&(Entity, &RuleEdges<'_>)> = feeding
                .iter()
                .filter(|(id, rule)| match alone.is_empty() {
                    true => !any_concerned || concerned(rule),
                    false => alone.contains(id),
                })
                .collect();
            candidates.sort_by(|(a, rule_a), (b, rule_b)| {
                (&rule_a.installed, preferred(a, rule_a), a).cmp(&(
                    &rule_b.installed,
                    preferred(b, rule_b),
                    b,
                ))
            });
            // A rule held under several concepts is one rule, where the
            // last of them stands.
            let mut met = HashSet::with_capacity(candidates.len());
            let newest_first = candidates.into_iter().rev().map(|(id, _)| id);
            let mut order: Vec<Entity> =
                newest_first.filter(|id| met.insert(*id)).cloned().collect();
            order.reverse();
            let chosen = match alone.is_empty() {
                true => closing(&order, |later| {
                    let aside = aside.iter().chain(later).cloned().collect();
                    judged(&mut rules, &passing, &selecting, &aside, &concluded)
                        .reading_themselves(|node| members.contains(node))
                        .next()
                        .is_some()
                }),
                false => order.last().cloned(),
            };
            let Some(rule) = chosen else {
                // A cycle with no rule to set aside: it stays, and its
                // absence tests are reported.
                let typed = typed_recursion(&rules, &graph, &quarantined);
                if typed.is_empty() {
                    break graph;
                }
                quarantined.extend(typed);
                continue;
            };
            let concept = rules
                .iter()
                .filter(|edges| edges.rule() == Some(&rule))
                .map(|edges| &edges.bundle)
                .min()
                .expect("the chosen rule is one of the program's")
                .clone();
            let over_elector = test.as_ref().is_some_and(|test| test.elected.is_some());
            let tested = test.and_then(|test| {
                Some(Tested {
                    absence: test.polarity.absence()?,
                    by: test.owner,
                    target: test.target.shown(),
                })
            });
            let mut cycle: Vec<Entity> = cycle.iter().map(Node::shown).collect();
            cycle.sort();
            cycle.dedup();
            let aside = Quarantine {
                held: held_in(&rules, &rule),
                rule,
                concept,
                reason: QuarantineReason::Cycle { cycle, tested },
            };
            if over_elector {
                set_aside.push(aside.clone());
            }
            quarantined.push(aside);
        };

        // A concept is recursive when its component has more than
        // one member, or when it has a self-edge.
        let recursive = graph.recursive();
        // A keyed collection an entry of which is on a cycle is analysed
        // whole: the fixpoint evaluates a concept's rules together.
        if has_collections {
            let folds = entries.folding(&graph, &recursive);
            if !folds.is_empty() {
                return Err(folds);
            }
        }

        let Graph {
            edges,
            nodes,
            index_of,
            component,
            ..
        } = graph;

        // A negative, optional, electing or aggregating edge whose
        // endpoints share a component reads a set the cycle is still
        // deriving.
        let mut absences = Vec::new();
        let mut violations = Vec::new();
        for node in &nodes {
            let Some(out) = edges.get(node) else { continue };
            for (target, polarity) in out {
                if component[index_of[node]] != component[index_of[target]] {
                    continue;
                }
                if *polarity == Polarity::Aggregating {
                    violations.push(AggregationViolation {
                        concept: node.shown(),
                        aggregated: target.shown(),
                    });
                    continue;
                }
                let Some(absence) = polarity.absence() else {
                    continue;
                };
                absences.push(AbsenceInCycle {
                    concept: node.shown(),
                    target: target.shown(),
                    absence,
                });
            }
        }

        // Every recursive node here is a `Node::Concept`: any recursive
        // `Node::Entry` or `Node::Any` returned `Err` above.
        let recursive: HashSet<Entity> = recursive
            .into_iter()
            .filter_map(|node| match node {
                Node::Concept(entity) => Some(entity),
                Node::Entry { .. } | Node::Any(_) => None,
            })
            .collect();

        let component = nodes
            .iter()
            .enumerate()
            .filter_map(|(i, node)| match node {
                Node::Concept(entity) => Some((entity.clone(), component[i])),
                Node::Entry { .. } | Node::Any(_) => None,
            })
            .collect();

        let analysis = ProgramAnalysis {
            edges,
            aliases,
            recursive,
            component,
            absences,
            quarantined,
            violations,
            apart: whole.values().flatten().cloned().collect(),
            // The caller's, which it gives the analysis it keeps.
            derived: HashSet::new(),
        };
        Ok((analysis, has_named))
    }

    /// Whether `query` reads one entry of a keyed collection on a cycle,
    /// by its text key, that is kept off the cycle (see [`Entries`]): such
    /// a read is evaluated top-down, and not from the cycle's fixpoint.
    pub(crate) fn reads_apart(&self, query: &ConceptQuery) -> bool {
        if self.apart.is_empty() {
            return false;
        }
        let key = query
            .predicate
            .attribute_field()
            .and_then(|(name, _)| query.terms.get(&The::key_operand(name)));
        Entries::entry(&query.predicate, key).is_some_and(|entry| self.apart.contains(&entry))
    }

    /// The rules set aside because each closed a cycle through an
    /// absence test or an election, in the order they were. Evaluation
    /// leaves them out; see [`ConceptRules::without`].
    pub fn quarantined(&self) -> &[Quarantine] {
        &self.quarantined
    }

    /// The rule to set aside over a cycle evaluation went round and the
    /// analysis did not see ([`EvaluationError::ReadsItself`]): `cycle`
    /// is the concepts the read named, `bundles` the rule sets of those
    /// concepts, and `set_aside` the rules set aside over such cycles
    /// already, which are not chosen again.
    ///
    /// The choice is the analysis's, over what is known of the cycle:
    /// among the installed rules concluding a concept of it, a rule whose
    /// body reads a concept of the cycle first, then the newest
    /// ([`Installed`]), then the greatest identity. It does not depend on
    /// which concept of the cycle a read entered it by, so every read
    /// going round the cycle sets aside the same rule. `None` where no
    /// installed rule concludes a concept of the cycle: nothing can be
    /// set aside.
    pub fn set_aside_over<'a>(
        cycle: &[Entity],
        bundles: impl IntoIterator<Item = &'a ConceptRules>,
        set_aside: &[Quarantine],
    ) -> Option<Quarantine> {
        let bundles: Vec<&ConceptRules> = bundles.into_iter().collect();
        // The cycle's concepts, by their entities and by the nodes the
        // analysis names them by.
        let mut members: HashSet<Entity> = cycle.iter().cloned().collect();
        // The node the analysis names each concept of the cycle by, by
        // the entity a read names it by.
        let mut nodes: HashMap<Entity, Entity> = HashMap::new();
        for bundle in &bundles {
            if let Some(implicit) = bundle.rules().next() {
                let node = Self::node(implicit.conclusion());
                nodes.insert(implicit.conclusion().this(), node.clone());
                members.insert(implicit.conclusion().this());
                members.insert(node);
            }
        }
        let reads_cycle = |rule: &DeductiveRule| {
            rule_edges(rule).iter().any(|(target, _, _)| {
                members.contains(&target.this()) || members.contains(&Self::node(target))
            })
        };
        let (rule, concept, _) = bundles
            .iter()
            .flat_map(|bundle| bundle.installed().iter().zip(bundle.installs()))
            .filter_map(|(rule, installed)| {
                let id = rule.compiled_identity()?;
                (!set_aside.iter().any(|aside| aside.rule == id)).then_some((rule, installed, id))
            })
            .map(|(rule, installed, id)| (reads_cycle(rule), installed.clone(), id, rule))
            .max_by(|a, b| (a.0, &a.1, &a.2).cmp(&(b.0, &b.1, &b.2)))
            .map(|(_, installed, id, rule)| (id, Self::node(rule.conclusion()), installed))?;
        // Named as the analysis names a cycle: a relation's attribute
        // concept by the relation, whatever a read spelled it as.
        let mut cycle: Vec<Entity> = cycle
            .iter()
            .map(|concept| nodes.get(concept).unwrap_or(concept).clone())
            .collect();
        cycle.sort();
        cycle.dedup();
        let held: BTreeSet<Entity> = bundles
            .iter()
            .filter(|bundle| {
                bundle
                    .installed()
                    .iter()
                    .any(|installed| installed.compiled_identity().as_ref() == Some(&rule))
            })
            .flat_map(|bundle| bundle.held_as(&rule))
            .collect();
        Some(Quarantine {
            rule,
            held: held.into_iter().collect(),
            concept,
            reason: QuarantineReason::Cycle {
                cycle,
                tested: None,
            },
        })
    }

    /// Every stratification violation in the program, in
    /// deterministic (concept-sorted) order.
    pub fn violations(&self) -> &[AggregationViolation] {
        &self.violations
    }

    /// Every absence test still inside its own dependency cycle once the
    /// quarantined rules are left out, in deterministic (concept-sorted)
    /// order: none, unless a cycle had no rule to set aside.
    pub fn absences(&self) -> &[AbsenceInCycle] {
        &self.absences
    }

    /// The node a concept is analysed as: an attribute concept is its
    /// relation, `on:<domain>/<name>`, whatever type or cardinality it
    /// reads the relation under, since every rule deriving the relation
    /// and every read of it meet there; any other concept is itself.
    pub fn node(concept: &ConceptDescriptor) -> Entity {
        match concept.attribute_field() {
            Some((_, field)) => Reach::of(field.the())
                .on_entity()
                .unwrap_or_else(|| concept.this()),
            _ => concept.this(),
        }
    }

    /// The relations `rule` leads from and to, by name: at least every one
    /// by which the edges of the analysis ([`reads`](Self::reads)) go from
    /// a rule to another, whatever rules derive. An attribute premise that
    /// binds its relation to a variable is an edge to no rule, and names
    /// nothing, unless the variable holds the entries of one collection.
    /// A field a concept declares to conform to another is read through
    /// both by the rule reading that concept, and by no other rule that
    /// reads or concludes the field's relation.
    ///
    /// `share` gives each name as it is kept, so a caller naming many rules
    /// keeps one of each: the relation it is handed or, handed a half of a
    /// domain beside it (`_symbol`, `_position`), `domain/half`. The names
    /// are gathered in `list`, which is left empty, so such a caller also
    /// grows one list for all.
    pub fn names<'a>(
        rule: &DeductiveRule,
        list: &mut Vec<Named>,
        share: &'a mut (dyn FnMut(&str, Option<&str>) -> Arc<str> + 'a),
    ) -> RuleNames {
        list.clear();
        let mut naming = Naming { list, share };
        for (_, field) in rule.conclusion().with().iter() {
            let name = naming.name(field.the());
            naming.list.push((name, field.content_type()));
        }
        let concluded = settle(naming.list, 0);
        for need in rule.needs() {
            let need = (naming.share)(need, None);
            naming.list.push((need, None));
        }
        let needed = settle(naming.list, concluded);
        for premise in rule.analysis().premises() {
            let (Premise::Assert(read) | Premise::Unless(Negation(read))) = premise;
            match read {
                Proposition::Concept(query) => naming.concept(&query.predicate),
                Proposition::Attribute(read) => naming.premise(read),
                Proposition::OptionalAttribute(read) => naming.premise(read.query()),
                Proposition::Shaped(shaped) => match &**shaped {
                    Shaped::Read(read) => match &read.the {
                        Selected::Relation(the) => naming.term(the, None),
                        Selected::Collection(the) => naming.attribute(the, None),
                    },
                    Shaped::Formula(_) => {}
                },
                Proposition::Formula(_) | Proposition::Constraint(_) | Proposition::Resolver(_) => {
                }
            }
        }
        settle(list, needed);
        RuleNames {
            names: list.drain(..).collect(),
            concluded,
            needed,
            elects: rule.write_elect().is_some(),
            builds: deepening::builds(rule),
        }
    }

    /// The concepts `rule`'s body reads, each once per premise reading
    /// it: the targets of the edges the analysis draws
    /// from the rule ([`rule_edges`]), concept premises and attribute
    /// premises alike. A concept premise reads its concept, whatever
    /// derives it. An attribute premise reads its
    /// relation's attribute concept where `relation` says some rule
    /// derives the relation (by its name), and the attribute concept of
    /// the keyed collection it reads an entry of where it stays an
    /// attribute read (a derived relation read by name among them) and
    /// `derived` says some rule concludes entries of the collection. A
    /// relation whose node `known` holds is left out, so a walk that
    /// reached it builds no read of it again. A walk of the
    /// program that resolves these reaches every rule an evaluation of
    /// `rule` can reach, so an analysis rooted anywhere on a cycle sees
    /// the whole cycle; what no rule derives is read as written and
    /// reaches no rule, and no read of it is built.
    pub fn reads(
        rule: &DeductiveRule,
        relation: &dyn Fn(&str) -> bool,
        derived: &dyn Fn(&The) -> bool,
        known: &dyn Fn(&Entity) -> bool,
    ) -> Vec<ConceptDescriptor> {
        let mut reads = Vec::new();
        for premise in rule.analysis().premises() {
            let read = match premise {
                Premise::Assert(Proposition::Concept(query))
                | Premise::Unless(Negation(Proposition::Concept(query))) => {
                    reads.push(query.predicate.clone());
                    continue;
                }
                Premise::Assert(Proposition::Attribute(read))
                | Premise::Unless(Negation(Proposition::Attribute(read))) => &**read,
                Premise::Assert(Proposition::OptionalAttribute(read)) => read.query(),
                _ => continue,
            };
            // A read of written facts alone reaches no rule.
            if read.written_only() {
                continue;
            }
            if let Term::Constant(crate::Value::Symbol(name)) = read.the()
                && relation(name.as_str())
            {
                if on_entity(name).is_some_and(|node| !known(&node))
                    && let Some((query, _)) = read.relation_read()
                {
                    reads.push(query.predicate);
                }
                // A derived relation is also the entry under its name of a
                // keyed collection over its domain, which a read of it is
                // not rewritten to: the collection's rules concluding that
                // entry are read too, so a cycle through them is seen from
                // either end.
                if let Some((query, _, _)) = read.collection_read()
                    && query
                        .predicate
                        .attribute_field()
                        .is_some_and(|(_, field)| derived(field.the()))
                    && !known(&Self::node(&query.predicate))
                {
                    reads.push(query.predicate);
                }
            }
            if let Some((query, _, _)) = read.unrewritten_collection_read()
                && query
                    .predicate
                    .attribute_field()
                    .is_some_and(|(_, field)| derived(field.the()))
            {
                reads.push(query.predicate);
            }
        }
        reads
    }

    /// Whether some premise of `rule` may reach a rule deriving what it
    /// reads, as [`reads`](Self::reads) would draw an edge to it: a
    /// concept premise over a concept a field of which `derived` says
    /// some rule derives, or a field of the concept a field of it conforms
    /// to, however deep, an attribute premise reading a relation
    /// `relation` says some rule derives, or the keyed collection it reads
    /// an entry of where `derived` says so. A rule for which this is `false` is on
    /// no cycle of rules. Nothing is built to answer it.
    pub fn reads_derived(
        rule: &DeductiveRule,
        relation: &dyn Fn(&str) -> bool,
        derived: &dyn Fn(&The) -> bool,
    ) -> bool {
        rule.analysis().premises().any(|premise| {
            let read = match premise {
                Premise::Assert(Proposition::Concept(query))
                | Premise::Unless(Negation(Proposition::Concept(query))) => {
                    return reads_derived_field(&query.predicate, derived);
                }
                Premise::Assert(Proposition::Attribute(read))
                | Premise::Unless(Negation(Proposition::Attribute(read))) => &**read,
                Premise::Assert(Proposition::OptionalAttribute(read)) => read.query(),
                _ => return false,
            };
            if read.written_only() {
                return false;
            }
            if let Term::Constant(crate::Value::Symbol(name)) = read.the()
                && relation(name.as_str())
            {
                return true;
            }
            read.unrewritten_collection_read()
                .is_some_and(|(query, _, _)| {
                    query
                        .predicate
                        .attribute_field()
                        .is_some_and(|(_, field)| derived(field.the()))
                })
        })
    }

    /// Whether some premise of `rule` reads a relation as an attribute
    /// read that may reach a rule: one [`reads`](Self::reads) asks its
    /// `relation` and `derived` of. A rule whose attribute premises all
    /// read written facts alone, or that has none, asks neither, so a
    /// caller need not learn what rules derive to walk it.
    pub fn reads_relations(rule: &DeductiveRule) -> bool {
        rule.analysis().premises().any(|premise| match premise {
            Premise::Assert(Proposition::Attribute(read))
            | Premise::Unless(Negation(Proposition::Attribute(read))) => !read.written_only(),
            Premise::Assert(Proposition::OptionalAttribute(read)) => !read.query().written_only(),
            _ => false,
        })
    }

    /// The node a question about `concept` is asked of: the concept's
    /// node when the analysis saw it, else the entity itself.
    fn key<'a>(&'a self, concept: &'a Entity) -> &'a Entity {
        self.aliases.get(concept).unwrap_or(concept)
    }

    /// Whether the concept participates in a dependency cycle.
    pub fn is_recursive(&self, concept: &Entity) -> bool {
        self.recursive.contains(self.key(concept))
    }

    /// Whether `proposition` reads a concept or a relation derived on a
    /// cycle of rules: a concept read of a recursive concept, or an
    /// attribute read of a relation whose attribute concept is one. Such
    /// a read is evaluated by its cycle's fixpoint, whose rows keep no
    /// layer.
    pub(crate) fn reads_cycle(&self, proposition: &Proposition) -> bool {
        let node = match proposition {
            Proposition::Concept(query) if self.reads_apart(query) => None,
            Proposition::Concept(query) => Some(Self::node(&query.predicate)),
            Proposition::Attribute(read) => relation_node(read.the()),
            Proposition::OptionalAttribute(read) => relation_node(read.query().the()),
            Proposition::Shaped(shaped) => match &**shaped {
                Shaped::Read(read) => match &read.the {
                    Selected::Relation(the) => relation_node(the),
                    Selected::Collection(the) => Reach::of(the).on_entity(),
                },
                _ => None,
            },
            _ => None,
        };
        node.is_some_and(|node| self.is_recursive(&node))
    }

    /// Whether the two concepts sit on the *same* dependency cycle:
    /// both recursive and in the same strongly connected component.
    /// This is the membership test the fixpoint evaluator uses to
    /// tell recursive occurrences (evaluated from the answer table)
    /// from base premises (evaluated top-down).
    pub fn in_same_cycle(&self, a: &Entity, b: &Entity) -> bool {
        let (a, b) = (self.key(a), self.key(b));
        self.recursive.contains(a)
            && self.recursive.contains(b)
            && match (self.component.get(a), self.component.get(b)) {
                (Some(x), Some(y)) => x == y,
                _ => false,
            }
    }

    /// Check the queried concept's dependency closure: a closure
    /// that folds inside a cycle fails with
    /// [`EvaluationError::AggregationThroughRecursion`]; otherwise
    /// the closure is classified [`Closure::Recursive`] when it
    /// contains a cycle (the fixpoint evaluator's cue) or
    /// [`Closure::Acyclic`] for ordinary top-down evaluation, over the
    /// program without the quarantined rules (see [`Self::quarantined`]).
    ///
    /// Takes the descriptor rather than the entity because the
    /// queried concept may be unknown to the analysis (never
    /// registered); its embedded `conforms` targets seed the walk.
    pub fn check(&self, descriptor: &ConceptDescriptor) -> Result<Closure, EvaluationError> {
        self.check_from(&Self::node(descriptor), descriptor)
    }

    /// [`check`](Self::check) of a concept whose [`node`](Self::node) the
    /// caller has.
    pub fn check_from(
        &self,
        node: &Entity,
        descriptor: &ConceptDescriptor,
    ) -> Result<Closure, EvaluationError> {
        // Closure over the analysis edges, seeded with the queried
        // concept's structural closure for the unregistered case.
        let mut order: Vec<Node> = Vec::new();
        let mut seen: HashSet<Node> = HashSet::new();
        let mut structural = VecDeque::from([(node.clone(), descriptor.clone())]);
        while let Some((node, descriptor)) = structural.pop_front() {
            let node = Node::Concept(node);
            if !seen.insert(node.clone()) {
                continue;
            }
            order.push(node.clone());
            if !self.edges.contains_key(&node) {
                for (target, _) in selecting_edges(&descriptor, &self.derived) {
                    structural.push_back((Self::node(&target), target));
                }
            }
        }
        let mut queue: VecDeque<Node> = order.iter().cloned().collect();
        while let Some(node) = queue.pop_front() {
            for (target, _) in self.edges.get(&node).map(Vec::as_slice).unwrap_or(&[]) {
                if seen.insert(target.clone()) {
                    order.push(target.clone());
                    queue.push_back(target.clone());
                }
            }
        }

        if let Some(aggregation) = self
            .violations
            .iter()
            .find(|aggregation| seen.contains(&Node::Concept(aggregation.concept.clone())))
        {
            return Err(EvaluationError::AggregationThroughRecursion {
                concept: aggregation.concept.to_string(),
                aggregated: aggregation.aggregated.to_string(),
            });
        }
        if order
            .iter()
            .any(|node| matches!(node, Node::Concept(entity) if self.recursive.contains(entity)))
        {
            Ok(Closure::Recursive)
        } else {
            Ok(Closure::Acyclic)
        }
    }
}

/// Whether a read of `concept` reads a field `derived` says some rule
/// derives: one of its own, or one of the concept a field of it conforms
/// to, which its implicit rule reads too ([`structural_edges`]). Asks of
/// each field in turn until one is.
fn reads_derived_field(concept: &ConceptDescriptor, derived: &dyn Fn(&The) -> bool) -> bool {
    concept.with().iter().any(|(_, field)| {
        derived(field.the())
            || field
                .conforms()
                .is_some_and(|target| reads_derived_field(target, derived))
    })
}

/// The type the head of `rule` gives the one attribute it concludes,
/// where it declares one.
fn concluded_type(rule: &DeductiveRule) -> Option<Type> {
    rule.conclusion()
        .attribute_field()
        .and_then(|(_, field)| field.content_type())
}

/// The type a read of the attribute concept `target` reads its relation
/// under, where it declares one.
fn read_type(target: &ConceptDescriptor) -> Option<Type> {
    target
        .attribute_field()
        .and_then(|(_, field)| field.content_type())
}

/// Iterative Tarjan: returns the component id per node index.
pub(crate) fn components(adjacency: &[Vec<usize>]) -> Vec<usize> {
    struct Frame {
        node: usize,
        edge: usize,
    }

    let n = adjacency.len();
    let mut index = vec![usize::MAX; n];
    let mut lowlink = vec![0usize; n];
    let mut on_stack = vec![false; n];
    let mut stack = Vec::new();
    let mut component = vec![usize::MAX; n];
    let mut next_index = 0;
    let mut next_component = 0;

    for start in 0..n {
        if index[start] != usize::MAX {
            continue;
        }
        index[start] = next_index;
        lowlink[start] = next_index;
        next_index += 1;
        stack.push(start);
        on_stack[start] = true;
        let mut frames = vec![Frame {
            node: start,
            edge: 0,
        }];

        while let Some(frame) = frames.last_mut() {
            let v = frame.node;
            if frame.edge < adjacency[v].len() {
                let w = adjacency[v][frame.edge];
                frame.edge += 1;
                if index[w] == usize::MAX {
                    index[w] = next_index;
                    lowlink[w] = next_index;
                    next_index += 1;
                    stack.push(w);
                    on_stack[w] = true;
                    frames.push(Frame { node: w, edge: 0 });
                } else if on_stack[w] {
                    lowlink[v] = lowlink[v].min(index[w]);
                }
            } else {
                frames.pop();
                if let Some(parent) = frames.last() {
                    lowlink[parent.node] = lowlink[parent.node].min(lowlink[v]);
                }
                if lowlink[v] == index[v] {
                    while let Some(w) = stack.pop() {
                        on_stack[w] = false;
                        component[w] = next_component;
                        if w == v {
                            break;
                        }
                    }
                    next_component += 1;
                }
            }
        }
    }

    component
}

/// The node an attribute read of `the` meets the rules deriving it at:
/// its relation's attribute concept, for a relation named by a constant.
fn relation_node(the: &Term<Relation>) -> Option<Entity> {
    match the {
        Term::Constant(crate::Value::Symbol(name)) => on_entity(name),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::{AttributeDescriptor, Cardinality, Type};
    use crate::concept::query::ConceptQuery;
    use crate::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
    use crate::session::RuleRegistry;
    use crate::types::Any;
    use crate::types::Type as ValueType;
    use crate::{ConceptFieldDescriptor, Parameters, Term};

    /// A one-field concept in the given domain: `{domain}/name` as
    /// text. Distinct domains produce distinct concept identities.
    fn concept(domain: &str) -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                format!("{domain}/name").parse().expect("valid selector"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .expect("concept builds")
    }

    /// [`concept`] read under `all`: a read of it is positive, so a cycle
    /// through it is plain recursion.
    fn collection(domain: &str) -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                format!("{domain}/name").parse().expect("valid selector"),
                "",
                Cardinality::Many,
                Some(Type::String),
            ),
        )])
        .expect("concept builds")
    }

    /// A rule concluding `conclusion` whose body asserts each
    /// `positive` concept (binding `this` and `name`) and negates
    /// each `negative` one (joined on `this`).
    fn rule(
        conclusion: &ConceptDescriptor,
        positive: &[&ConceptDescriptor],
        negative: &[&ConceptDescriptor],
    ) -> DeductiveRule {
        let mut premises: Vec<Premise> = Vec::new();
        for target in positive {
            let mut terms = Parameters::new();
            terms.insert("this".to_string(), Term::<Entity>::var("this").into());
            terms.insert("name".to_string(), Term::<Any>::var("name"));
            premises.push(Premise::Assert(Proposition::Concept(ConceptQuery {
                terms,
                predicate: (*target).clone(),
            })));
        }
        for target in negative {
            let mut terms = Parameters::new();
            terms.insert("this".to_string(), Term::<Entity>::var("this").into());
            premises.push(Premise::Unless(Negation(Proposition::Concept(
                ConceptQuery {
                    terms,
                    predicate: (*target).clone(),
                },
            ))));
        }
        DeductiveRule::new(conclusion.clone(), premises).expect("rule compiles")
    }

    fn var(name: &str) -> serde_json::Value {
        serde_json::json!({ "?": { "name": name } })
    }

    fn text(value: &str) -> serde_json::Value {
        serde_json::json!({ "text:": value })
    }

    /// A read of `relation` of `of` as `is`.
    fn fact(relation: &str, of: &str, is: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "assert": { "the": { "symbol:": relation }, "cardinality": "many" },
            "where": { "of": var(of), "is": is }
        })
    }

    /// A read of the entry of the dictionary `app.list` of `?list` under
    /// `key`, as `?item`.
    fn entry(key: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "assert": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
            "where": { "of": var("list"), "is": var("item"), "key": key }
        })
    }

    /// A rule concluding the entry of `?list` under `key` as `?item`
    /// from `when`.
    fn concluding(key: serde_json::Value, when: Vec<serde_json::Value>) -> DeductiveRule {
        let rule = serde_json::json!({
            "deduce": [{
                "attribute": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
                "of": var("list"),
                "key": key,
                "is": var("item")
            }],
            "when": when
        });
        serde_json::from_value::<DeduceDescriptor>(rule)
            .expect("a rule")
            .compile()
            .expect("the rule compiles")
    }

    /// A rule concluding `relation` of `?list` as `?item` from `when`.
    fn deriving(relation: &str, when: Vec<serde_json::Value>) -> DeductiveRule {
        let rule = serde_json::json!({
            "deduce": [{
                "attribute": { "the": relation, "cardinality": "many" },
                "of": var("list"),
                "is": var("item")
            }],
            "when": when
        });
        serde_json::from_value::<DeduceDescriptor>(rule)
            .expect("a rule")
            .compile()
            .expect("the rule compiles")
    }

    fn on(name: &str) -> Entity {
        format!("on:{name}").parse().expect("an entity")
    }

    /// The nodes the analysis draws an edge to from `node`.
    fn targets(analysis: &ProgramAnalysis, node: &Node) -> BTreeSet<Node> {
        analysis
            .edges
            .get(node)
            .into_iter()
            .flatten()
            .map(|(target, _)| target.clone())
            .collect()
    }

    /// A rule set concluding the entries under `"b"` and `"c"` and entries
    /// at a key it binds, and reading the collection at `"b"` and at a key
    /// it binds.
    fn entries_registry() -> RuleRegistry {
        let mut registry = RuleRegistry::new();
        let on_list = fact("app/on", "item", var("list"));
        let rules = [
            concluding(text("b"), vec![on_list.clone()]),
            concluding(text("c"), vec![on_list.clone()]),
            concluding(
                var("title"),
                vec![on_list, fact("app/title", "item", var("title"))],
            ),
            deriving("app/at-b", vec![entry(text("b"))]),
            deriving("app/at-any", vec![entry(var("k"))]),
        ];
        for rule in rules {
            registry.register(rule).expect("registered");
        }
        registry
    }

    /// Unit test of `Entries`: `wholes()`, `on()`, `Node::Any` distinctness
    /// and reporting, and fold termination (a collection already in `whole`
    /// is never returned by `on()`, so the pass loop strictly progresses).
    #[dialog_common::test]
    fn it_builds_variable_key_edges_and_terminates_folding() {
        let whole = on("app.list/_symbol");
        let entry_b = Node::Entry {
            collection: whole.clone(),
            key: on("app.list/b"),
        };
        let entry_c = Node::Entry {
            collection: whole.clone(),
            key: on("app.list/c"),
        };
        let any = Node::Any(whole.clone());
        assert_ne!(any, Node::Concept(whole.clone()));
        assert_ne!(any, entry_b);
        assert_ne!(entry_b, Node::Concept(on("app.list/b")));
        assert_eq!(any.shown(), whole, "any is reported as the collection");
        assert_eq!(
            entry_b.shown(),
            on("app.list/b"),
            "an entry is reported as its relation"
        );

        let unfolded = HashMap::new();
        let mut entries = Entries::new(&unfolded);
        entries.concluded.insert(
            whole.clone(),
            (BTreeSet::from([on("app.list/b"), on("app.list/c")]), true),
        );

        let wholes = entries.wholes();
        assert_eq!(wholes.len(), 1);
        assert_eq!(wholes[0].concept, Node::Concept(whole.clone()));
        let whole_targets: BTreeSet<Node> = wholes[0]
            .edges
            .iter()
            .map(|read| read.node.clone())
            .collect();
        assert_eq!(
            whole_targets,
            BTreeSet::from([entry_b.clone(), entry_c.clone(), any.clone()])
        );

        // `on()` folds the collection when its whole node, any node, or an
        // entry node is recursive, and never for a plain relation node.
        assert_eq!(
            entries.on(&HashSet::from([Node::Concept(whole.clone())])),
            HashSet::from([whole.clone()])
        );
        assert_eq!(
            entries.on(&HashSet::from([any.clone()])),
            HashSet::from([whole.clone()])
        );
        assert_eq!(
            entries.on(&HashSet::from([entry_b.clone()])),
            HashSet::from([whole.clone()])
        );
        assert!(
            entries
                .on(&HashSet::from([Node::Concept(on("app.list/b"))]))
                .is_empty(),
            "a plain relation node alone never folds the collection"
        );

        // Once folded into `whole`, `Entries` creates no entry/any nodes
        // and records nothing in `concluded`, so `on()` returns empty and
        // the fold loop terminates.
        let folded = HashMap::from([(whole.clone(), HashSet::new())]);
        let after_fold = Entries::new(&folded);
        assert!(after_fold.wholes().is_empty());
        assert!(
            after_fold
                .on(&HashSet::from([Node::Concept(whole.clone())]))
                .is_empty(),
            "an already-folded collection is never folded a second time"
        );

        // End-to-end variable-key edges on the registry.
        let analysis = entries_registry().analysis().expect("analysed");
        assert_eq!(
            targets(&analysis, &Node::Concept(whole.clone())),
            BTreeSet::from([entry_b.clone(), entry_c, any.clone()]),
            "the whole collection reads every entry concluded and any"
        );
        assert_eq!(
            targets(&analysis, &Node::Concept(on("app/at-any"))),
            BTreeSet::from([Node::Concept(whole.clone())])
        );
        assert_eq!(
            targets(&analysis, &Node::Concept(on("app/at-b"))),
            BTreeSet::from([entry_b, any]),
            "a read at \"b\" reaches no rule concluding \"c\""
        );
        assert!(analysis.quarantined().is_empty());
        assert!(!analysis.is_recursive(&whole));
    }

    /// A rule of the collection concluding the entry under `"a"` from the
    /// entry under `"a"` puts the collection on a cycle: it is analysed
    /// whole, its entries one node, and the fold terminates.
    #[dialog_common::test]
    fn it_analyses_a_collection_whole_where_its_rule_recurses() {
        let mut registry = entries_registry();
        registry
            .register(concluding(
                text("a"),
                vec![entry(text("a")), fact("app/next", "list", var("other"))],
            ))
            .expect("registered");
        let analysis = registry.analysis().expect("analysed");
        let whole = on("app.list/_symbol");
        assert!(analysis.is_recursive(&whole));
        assert_eq!(
            targets(&analysis, &Node::Concept(on("app/at-b"))),
            BTreeSet::from([Node::Concept(whole.clone())]),
            "every read of the collection reads it whole"
        );
        assert!(!analysis.edges.contains_key(&Node::Entry {
            collection: whole,
            key: on("app.list/b"),
        }));
        assert!(analysis.quarantined().is_empty());
    }

    /// A recursion of the rules of the relation `app.list/tag` alone, or a
    /// rule of `app.list/tag` reading the whole collection, folds nothing:
    /// the collection's entry under `"tag"` is a node apart from the plain
    /// relation `app.list/tag`, so every read reaching it analyses it alike.
    #[dialog_common::test]
    fn it_analyses_a_collection_by_entries_beside_rules_of_an_entry_relation() {
        let mut registry = entries_registry();
        registry
            .register(concluding(text("tag"), vec![entry(text("b"))]))
            .expect("registered");
        registry
            .register(deriving(
                "app.list/tag",
                vec![
                    fact("app/parent", "list", var("parent")),
                    fact("app.list/tag", "parent", var("item")),
                ],
            ))
            .expect("registered");
        registry
            .register(deriving("app.list/tag", vec![entry(var("k"))]))
            .expect("registered");
        let analysis = registry.analysis().expect("analysed");
        let whole = on("app.list/_symbol");
        assert!(analysis.is_recursive(&on("app.list/tag")));
        assert!(!analysis.is_recursive(&whole));
        assert!(
            targets(&analysis, &Node::Concept(whole.clone())).contains(&Node::Entry {
                collection: whole.clone(),
                key: on("app.list/tag"),
            })
        );
        assert_eq!(
            targets(&analysis, &Node::Concept(on("app/at-b"))),
            BTreeSet::from([
                Node::Entry {
                    collection: whole.clone(),
                    key: on("app.list/b"),
                },
                Node::Any(whole),
            ])
        );
        assert!(analysis.quarantined().is_empty());
    }

    /// A well-stratified recursive closure is rejected with a
    /// structured error until the fixpoint evaluator lands, rather
    /// than evaluated unboundedly.
    #[dialog_common::test]
    fn it_marks_recursive_closures_for_fixpoint_evaluation() {
        let same = collection("same");
        let mut registry = RuleRegistry::new();
        registry.register(rule(&same, &[&same], &[])).unwrap();

        assert!(registry.validate().unwrap().is_empty(), "stratified");
        assert!(registry.is_recursive(&same.this()).unwrap());
        let rules = registry.acquire(&same).expect("recursive concepts answer");
        assert!(
            rules.recursion().is_some(),
            "the rules carry the analysis so evaluation runs the fixpoint"
        );
    }

    /// Mutual recursion across two concepts and a transitive
    /// three-concept cycle are both detected, and each member's
    /// rules carry the recursion context.
    #[dialog_common::test]
    fn it_detects_mutual_and_transitive_recursion() {
        let a = collection("aaa");
        let b = collection("bbb");
        let c = collection("ccc");

        let mut mutual = RuleRegistry::new();
        mutual.register(rule(&a, &[&b], &[])).unwrap();
        mutual.register(rule(&b, &[&a], &[])).unwrap();
        assert!(mutual.is_recursive(&a.this()).unwrap());
        assert!(mutual.is_recursive(&b.this()).unwrap());
        assert!(mutual.acquire(&a).unwrap().recursion().is_some());
        let analysis = mutual.analysis().unwrap();
        assert!(analysis.in_same_cycle(&a.this(), &b.this()));

        let mut transitive = RuleRegistry::new();
        transitive.register(rule(&a, &[&b], &[])).unwrap();
        transitive.register(rule(&b, &[&c], &[])).unwrap();
        transitive.register(rule(&c, &[&a], &[])).unwrap();
        for concept in [&a, &b, &c] {
            assert!(transitive.is_recursive(&concept.this()).unwrap());
            assert!(transitive.acquire(concept).unwrap().recursion().is_some());
        }
        let analysis = transitive.analysis().unwrap();
        assert!(analysis.in_same_cycle(&a.this(), &c.this()));
        assert!(
            !analysis.in_same_cycle(&a.this(), &concept("ddd").this()),
            "concepts outside the cycle are not members"
        );
    }

    /// "A merge can close a cycle through a negation; the analysis
    /// quarantines a rule of it instead of refusing the program", the
    /// newest, since the rules before it evaluated without one. `b := c,
    /// unless a` registered, then `a := b`, which closes the cycle: `a :=
    /// b` is set aside, so `unless a` keeps the meaning it had. Nothing is
    /// left recursive, nothing is reported as an absence test, and the
    /// bundle of `a` comes without the rule. Registered the other way
    /// round, the negating rule is the newest and goes.
    #[dialog_common::test]
    fn it_quarantines_the_newest_rule_of_a_cycle_through_a_negation() {
        let a = collection("aaa");
        let b = collection("bbb");
        let c = collection("ccc");
        let closing = rule(&a, &[&b], &[]);
        let negating = rule(&b, &[&c], &[&a]);
        let mut registry = RuleRegistry::new();
        registry.register(negating.clone()).unwrap();
        registry.register(closing.clone()).unwrap();

        let analysis = registry.analysis().unwrap();
        let mut cycle = vec![ProgramAnalysis::node(&a), ProgramAnalysis::node(&b)];
        cycle.sort();
        assert_eq!(
            analysis.quarantined(),
            &[Quarantine {
                rule: closing.this(),
                held: vec![closing.this()],
                concept: ProgramAnalysis::node(&a),
                reason: QuarantineReason::Cycle {
                    cycle,
                    tested: Some(Tested {
                        by: Some(negating.this()),
                        target: ProgramAnalysis::node(&a),
                        absence: Absence::Negated,
                    }),
                },
            }]
        );
        assert!(analysis.absences().is_empty(), "no cycle is left to report");
        assert_eq!(analysis.check(&a).unwrap(), Closure::Acyclic);
        assert!(
            registry.acquire(&a).unwrap().installed().is_empty(),
            "the quarantined rule is left out of the bundle"
        );
        assert_eq!(
            registry.acquire(&b).unwrap().installed().len(),
            1,
            "the negating rule stays"
        );

        let mut reversed = RuleRegistry::new();
        reversed.register(closing).unwrap();
        reversed.register(negating.clone()).unwrap();
        assert_eq!(
            reversed
                .analysis()
                .unwrap()
                .quarantined()
                .iter()
                .map(|set_aside| set_aside.rule.clone())
                .collect::<Vec<_>>(),
            vec![negating.this()],
            "registered last, the negating rule goes"
        );
    }

    /// Every order of three rules.
    const ORDERS: [[usize; 3]; 6] = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];

    /// `b := c, unless a` and `a := b` close the cycle, and `a := a` is on it
    /// and closes nothing: the later of the two is set aside, and the third
    /// never, also where it is the newest (#1687).
    #[dialog_common::test]
    fn it_keeps_a_rule_of_the_cycle_that_does_not_close_it() {
        let [a, b, c] = ["aaa", "bbb", "ccc"].map(collection);
        let negating = rule(&b, &[&c], &[&a]);
        let closing = rule(&a, &[&b], &[]);
        let passing = rule(&a, &[&a], &[]);
        for order in ORDERS {
            let rules = order.map(|at| [&negating, &closing, &passing][at]);
            let aside: Vec<Entity> = set_aside(&rules).into_iter().map(|it| it.rule).collect();
            let later = rules.iter().rfind(|rule| **rule != &passing);
            assert_eq!(aside, vec![later.unwrap().this()], "{order:?}");
        }
    }

    /// Two rules each close a cycle with `b := c, unless a`. A rule installed
    /// later sets aside none installed before it: where the negating rule was
    /// first it stays, and both others go; else it goes, and both stay.
    #[dialog_common::test]
    fn it_sets_aside_no_rule_for_one_installed_after_it() {
        let [a, b, c, d] = ["aaa", "bbb", "ccc", "ddd"].map(collection);
        let negating = rule(&b, &[&c], &[&a]);
        let closing = [rule(&a, &[&b], &[]), rule(&a, &[&b, &d], &[])];
        for order in ORDERS {
            let rules = order.map(|at| [&negating, &closing[0], &closing[1]][at]);
            let aside: BTreeSet<Entity> = set_aside(&rules).into_iter().map(|it| it.rule).collect();
            let expected = match order[0] {
                0 => closing.iter().map(DeductiveRule::this).collect(),
                _ => BTreeSet::from([negating.this()]),
            };
            assert_eq!(aside, expected, "{order:?}");
        }
    }

    /// "A quarantine lifts by itself once a rule of the cycle is
    /// retracted." Without the rule closing the cycle, the negation is
    /// stratified and nothing is set aside.
    #[dialog_common::test]
    fn it_lifts_a_quarantine_once_the_cycle_is_broken() {
        let a = collection("aaa");
        let b = collection("bbb");
        let c = collection("ccc");
        let mut registry = RuleRegistry::new();
        registry.register(rule(&b, &[&c], &[&a])).unwrap();

        let analysis = registry.analysis().unwrap();
        assert!(analysis.quarantined().is_empty());
        assert_eq!(registry.acquire(&b).unwrap().installed().len(), 1);
    }

    /// `same := same`, reading `same` under `last`, recurses through the
    /// newest candidate: inside the cycle the read sees every candidate,
    /// and readers elect once the cycle is derived. Nothing is set aside.
    #[dialog_common::test]
    fn it_recurses_through_a_last_read_of_its_own_conclusions() {
        let same = concept("same");
        let electing = rule(&same, &[&same], &[]);
        let mut registry = RuleRegistry::new();
        registry.register(electing).unwrap();

        let analysis = registry.analysis().unwrap();
        assert!(analysis.quarantined().is_empty());
        assert!(analysis.absences().is_empty());
        assert!(registry.is_recursive(&same.this()).unwrap());
    }

    /// A negation between concepts on no common cycle is stratified
    /// and reported as nothing.
    #[dialog_common::test]
    fn it_reports_nothing_for_a_stratified_negation() {
        let a = collection("aaa");
        let b = collection("bbb");
        let mut registry = RuleRegistry::new();
        registry.register(rule(&a, &[&a], &[])).unwrap();
        registry.register(rule(&b, &[&b], &[&a])).unwrap();

        let analysis = registry.analysis().unwrap();
        assert!(analysis.absences().is_empty());
        assert!(analysis.quarantined().is_empty());
        assert_eq!(analysis.check(&b).unwrap(), Closure::Recursive);
    }

    /// Concept-typed fields contribute structural edges: a concept
    /// whose field conforms to a target participates in cycles the
    /// target's rules close, even when the outer concept itself has
    /// no registry entry.
    #[dialog_common::test]
    fn it_walks_conformance_edges_structurally() {
        let inner = concept("inner");
        let outer = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    "outer/name".parse().expect("valid selector"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "peer".to_string(),
                ConceptFieldDescriptor::conforming(
                    AttributeDescriptor::new(
                        "outer/peer".parse().expect("valid selector"),
                        "",
                        Cardinality::One,
                        Some(Type::Entity),
                    ),
                    inner.clone(),
                )
                .expect("entity-valued"),
            ),
        ])
        .unwrap();

        // inner's installed rule references outer, closing the
        // cycle outer -> inner -> outer.
        let mut registry = RuleRegistry::new();
        registry.register(rule(&inner, &[&outer], &[])).unwrap();

        assert!(
            registry
                .acquire(&outer)
                .expect("recursive concepts answer")
                .recursion()
                .is_some(),
            "the conformance cycle is visible from the unregistered end"
        );
        assert!(
            registry
                .acquire(&inner)
                .expect("recursive concepts answer")
                .recursion()
                .is_some(),
            "the cycle is visible from both ends"
        );
    }

    /// `x/v` derived from `x/<from>`, typed `as`.
    fn typed(from: &str, as_: &str) -> DeductiveRule {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "v": { "the": "x/v", "as": as_ } } },
            "when": [{
                "assert": { "with": { "value": { "the": format!("x/{from}"), "as": as_ } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "v" } }
                }
            }]
        }))
        .expect("a rule descriptor");
        descriptor.compile().expect("the rule compiles")
    }

    /// The attribute concept of `x/v` read under `as_`, or under no type.
    fn read_of(as_: Option<&str>) -> ConceptDescriptor {
        let mut field = serde_json::json!({ "the": "x/v" });
        if let Some(as_) = as_ {
            field["as"] = serde_json::json!(as_);
        }
        serde_json::from_value(serde_json::json!({ "with": { "value": field } }))
            .expect("a concept descriptor")
    }

    /// The identities of the rules `registry` gives a read of `x/v` under
    /// `as_`, sorted.
    fn found(registry: &RuleRegistry, as_: Option<&str>) -> Vec<Entity> {
        let bundle = registry.acquire(&read_of(as_)).expect("the read acquires");
        let mut found: Vec<Entity> = bundle
            .installed()
            .iter()
            .filter_map(DeductiveRule::compiled_identity)
            .collect();
        found.sort();
        found
    }

    /// A `{:v integer}` head and a `{:v text}` head of one relation are
    /// two attributes: whichever was registered first, neither is set
    /// aside, a read under each type finds its own rule alone, a read
    /// under no type finds both, and a read under another number type
    /// finds the integer rule, numbers being one band.
    #[dialog_common::test]
    fn it_finds_each_rule_typing_a_relation_by_the_type_read() {
        let (integer, text) = (typed("n", "integer:"), typed("s", "text:"));
        let field = |rule: &DeductiveRule| {
            rule.conclusion()
                .with()
                .iter()
                .map(|(_, field)| field.content_type())
                .collect::<Vec<_>>()
        };
        assert_eq!(field(&integer), vec![Some(Type::SignedInt)]);
        assert_eq!(field(&text), vec![Some(Type::String)]);

        for (first, second) in [(&integer, &text), (&text, &integer)] {
            let mut registry = RuleRegistry::new();
            registry.register(first.clone()).unwrap();
            registry.register(second.clone()).unwrap();
            let analysis = registry.analysis().unwrap();
            assert!(
                analysis.quarantined().is_empty(),
                "{:?}",
                analysis.quarantined()
            );
            assert_eq!(found(&registry, Some("integer:")), vec![integer.this()]);
            assert_eq!(found(&registry, Some("text:")), vec![text.this()]);
            assert_eq!(found(&registry, Some("float:")), vec![integer.this()]);
            assert_eq!(found(&registry, Some("boolean:")), Vec::<Entity>::new());
            let mut both = vec![integer.this(), text.this()];
            both.sort();
            assert_eq!(found(&registry, None), both);
        }
    }

    /// `to` of an entity copied from its `from`, the head typed `to_as`
    /// and the premise read `from_as`, each untyped where `None`.
    fn copy(to: &str, to_as: Option<&str>, from: &str, from_as: Option<&str>) -> DeductiveRule {
        let field = |the: &str, as_: Option<&str>| match as_ {
            Some(as_) => serde_json::json!({ "the": the, "as": as_ }),
            None => serde_json::json!({ "the": the }),
        };
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "v": field(to, to_as) } },
            "when": [{
                "assert": { "with": { "value": field(from, from_as) } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "v" } }
                }
            }]
        }))
        .expect("a rule descriptor");
        descriptor.compile().expect("the rule compiles")
    }

    /// What `rules`, registered in order, set aside, sorted by rule.
    fn set_aside(rules: &[&DeductiveRule]) -> Vec<Quarantine> {
        let mut registry = RuleRegistry::new();
        for rule in rules {
            registry.register((*rule).clone()).unwrap();
        }
        let mut quarantined = registry.analysis().unwrap().quarantined().to_vec();
        quarantined.sort_by(|a, b| a.rule.cmp(&b.rule));
        quarantined
    }

    /// Program (a): `x/v` an integer from `x/n` (I1) and from `y/w` (I2),
    /// `y/w` from `x/v` as an integer (R), `x/v` as text from `x/s` (T),
    /// `y/w` from `x/v` as text (R2). Its cycle types `x/v` twice: in
    /// whatever order the rules are registered, those that give the
    /// relation a second type beside the ones registered before are set
    /// aside, each as `TypedRecursion` naming `x/v` and its two types, and
    /// every other rule is kept. Without R2 and T it is one type, and
    /// nothing is set aside; two types of `x/v` off any cycle set nothing
    /// aside either.
    #[dialog_common::test]
    fn it_sets_aside_the_rules_typing_a_cycles_relation_otherwise() {
        let i1 = copy("x/v", Some("integer:"), "x/n", Some("integer:"));
        let i2 = copy("x/v", Some("integer:"), "y/w", None);
        let r = copy("y/w", None, "x/v", Some("integer:"));
        let t = copy("x/v", Some("text:"), "x/s", Some("text:"));
        let r2 = copy("y/w", None, "x/v", Some("text:"));
        let relation = on("x/v");

        let mut two_least = [ValueType::SignedInt, ValueType::String];
        two_least.sort();
        let sorted = |rules: &[&DeductiveRule]| {
            let mut ids: Vec<Entity> = rules.iter().map(|rule| rule.this()).collect();
            ids.sort();
            ids
        };
        for (order, last) in [
            // The cycle is of integers before a rule of text comes.
            (vec![&i1, &i2, &r, &t, &r2], vec![&t, &r2]),
            (vec![&i2, &r, &r2, &i1, &t], vec![&r2, &t]),
            // R closes the cycle over both T and I2, and I1 is no more
            // than I2: without R they type no cycle.
            (vec![&t, &i1, &i2, &r], vec![&r]),
            // The cycle R2 and I2 would close has both types; without R2
            // it is R's, of integers, and then T is one too many.
            (vec![&i2, &r2, &r, &i1, &t], vec![&r2, &t]),
            // T, then the cycle: R2 closes none, and R is the first to.
            (vec![&r2, &t, &r, &i1, &i2], vec![&i2]),
        ] {
            let quarantined = set_aside(&order);
            let found: Vec<Entity> = quarantined.iter().map(|q| q.rule.clone()).collect();
            assert_eq!(found, sorted(&last), "of {:?}", sorted(&order));
            for quarantine in &quarantined {
                assert!(
                    matches!(
                        &quarantine.reason,
                        QuarantineReason::TypedRecursion { relation: typed, cycle, expected, found }
                            if *typed == relation
                                && cycle.contains(&relation)
                                && [*expected, *found] == two_least
                    ),
                    "{quarantine:?}"
                );
            }
        }

        assert!(set_aside(&[&i1, &i2, &r]).is_empty());
        let untyped = copy("y/w", None, "x/v", None);
        assert!(set_aside(&[&i1, &i2, &untyped]).is_empty());
        let numbers = copy("z/a", None, "x/v", Some("integer:"));
        let words = copy("z/b", None, "x/v", Some("text:"));
        assert!(set_aside(&[&i1, &t, &numbers, &words]).is_empty());

        // An integer and a float on one cycle are two types.
        let float = copy("y/w", None, "x/v", Some("float:"));
        let quarantined = set_aside(&[&i2, &r, &float]);
        let found: Vec<Entity> = quarantined.iter().map(|q| q.rule.clone()).collect();
        assert_eq!(found, vec![float.this()]);
        assert!(
            quarantined.iter().any(|q| matches!(
                &q.reason,
                QuarantineReason::TypedRecursion { expected, found, .. }
                    if (*expected).min(*found) == ValueType::SignedInt.min(ValueType::Float)
                        && (*expected).max(*found) == ValueType::SignedInt.max(ValueType::Float)
            )),
            "{quarantined:?}"
        );
    }
}
