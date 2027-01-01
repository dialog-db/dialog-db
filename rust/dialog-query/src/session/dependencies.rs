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
use crate::attribute::layer::HeadLayer;
use crate::attribute::{LayersRead, Relation, The};
use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::rules::held_as;
use crate::concept::query::{ConceptQuery, ConceptRules, Installed};
use crate::constraint::Constraint;
use crate::corpus::CorpusRelation;
use crate::error::EvaluationError;
use crate::negation::Negation;
use crate::notation::is_gathered;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::{Selected, Shaped};
use crate::rule::deductive::DeductiveRule;
use crate::rule::statement::{Reach, half_name, on_entity};
use crate::term::Term;
use crate::types::{Any, Type};
use dialog_corpus::NameShape;
#[cfg(test)]
use std::cell::Cell;
use std::cell::{LazyCell, OnceCell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt::{self, Display, Formatter};
use std::iter;
use std::mem::take;
use std::ops::Deref;
use std::rc::Rc;
use std::sync::Arc;
use typed_loops::{Added, Twice, TypedLoops};

mod alone;
mod deepening;
mod typed_loops;

pub use alone::SelfTest;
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
    /// The body asks of the relation what the rows of a cycle do not keep:
    /// a fact's cause, a pick, or whether it was deduced
    /// ([`FactDetail`]). Inside the relation's own cycle there is no row to read
    /// it from, so the rule is set aside ([`QuarantineReason::Unkept`]).
    Unkept,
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
                | Polarity::Unkept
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
            Polarity::Unkept => Some(Absence::Unkept),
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

/// What a read asks of a fact that no row of a cycle of rules keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FactDetail {
    /// Its cause.
    Cause,
    /// One value, picked by an order among all.
    Pick,
    /// Whether it was deduced.
    Deduced,
}

impl Display for FactDetail {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            FactDetail::Cause => f.write_str("what caused its facts"),
            FactDetail::Pick => f.write_str("which of its values comes first in an order"),
            FactDetail::Deduced => f.write_str("whether its facts were deduced"),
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
    /// A read asking what the rows of a cycle do not keep (see
    /// [`Polarity::Unkept`]).
    Unkept,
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
    /// The rule concludes a relation on a cycle of rules that the cycle
    /// concludes under two types. A cycle's rules are evaluated together,
    /// one table a relation, so a relation on a cycle takes one type. A
    /// premise that reads it under another gives it none: it takes the
    /// values of the table its type reads. The rules are taken in the order they were
    /// installed ([`Installed`]), those of one install in the order of
    /// their identities, and each that gives such a relation a second type
    /// beside those kept before it is set aside: a rule that answered is
    /// not set aside for a later one. Integer and float are two types here,
    /// though a read of one reads the other. Every replica holding the
    /// rules sets aside the same ones, whatever order they arrived in.
    ///
    /// The limit counts every rule concluding into the cycle's relation,
    /// one reading nothing on the cycle included. Issue #1200 is to lift it.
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
    /// A rule reads a relation on its own cycle of rules, and asks of its facts
    /// what the rows of a cycle do not keep, so every read of what it concludes
    /// would fail.
    ///
    /// The last installed of the cycle is set aside, and of one install the
    /// one of the greatest identity: a rule that answered is not set aside for
    /// a later one.
    Unkept {
        /// The relation read.
        relation: Entity,
        /// What is asked of it.
        asked: FactDetail,
        /// The concepts of the relation's cycle, sorted.
        cycle: Vec<Entity>,
        /// The identities the rule that asks is held under, sorted. None where
        /// the rule set aside asks itself.
        by: Vec<Entity>,
    },
    /// The rule makes values, and an evaluation of its recursion left it out
    /// as more rows were made than a read may
    /// ([`Unsettled`](crate::source::Unsettled)). Other facts may let it
    /// answer.
    Unsettled {
        /// The concepts of the recursion, sorted.
        cycle: Vec<Entity>,
    },
}

impl Quarantine {
    /// The concepts of the cycle the rule was set aside over.
    fn cycle(&self) -> &[Entity] {
        match &self.reason {
            QuarantineReason::Cycle { cycle, .. }
            | QuarantineReason::TypedRecursion { cycle, .. }
            | QuarantineReason::Unkept { cycle, .. }
            | QuarantineReason::Unsettled { cycle } => cycle,
        }
    }

    /// The absence test a rule set aside for closing a cycle was set
    /// aside over, if any.
    pub fn tested(&self) -> Option<&Tested> {
        match &self.reason {
            QuarantineReason::Cycle { tested, .. } => tested.as_ref(),
            QuarantineReason::TypedRecursion { .. }
            | QuarantineReason::Unkept { .. }
            | QuarantineReason::Unsettled { .. } => None,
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
    /// The one relation it names, as an attribute premise or as a concept of
    /// one field. Where some rule concludes the relation and some rule
    /// entries of the collection it is an entry of, it reads the collection
    /// when none of the relation's rules is in force
    /// ([`AttributeQuery::evaluate`](crate::AttributeQuery),
    /// [`ConceptRules::reads_an_entry`]).
    Relation,
}

impl By {
    fn key(&self) -> Option<&Term<Any>> {
        match self {
            By::Key(key) => Some(key),
            By::Concept | By::Relation => None,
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
                // A row of the cycle does not hold the layers the fields of a
                // concept of several are in.
                let layered =
                    several && LayersRead::of(&query.predicate, Some(&query.terms)).binds();
                let polarity = if positive != Polarity::Positive {
                    positive
                } else if layered {
                    Polarity::Opaque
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
    let relation = read.relation_read().map(|(query, ranking)| {
        let polarity = if polarity.tests_absence() || query.asks(ranking.as_ref()).is_none() {
            polarity
        } else {
            Polarity::Unkept
        };
        (query.predicate, By::Relation, polarity)
    });
    let collection = read
        .unrewritten_collection_read()
        .map(|(query, ranking, _)| {
            let asks = query.asks(ranking.as_ref()).is_some();
            let polarity = match polarity.tests_absence() {
                true => polarity,
                false if asks => Polarity::Unkept,
                false => Polarity::Opaque,
            };
            let key = read_key(&query);
            (query.predicate, key, polarity)
        });
    [relation, collection]
}

/// What a rule asks of a relation, or of a keyed collection, that no row of a
/// cycle keeps.
struct Unkept {
    /// The concept of the relation or the collection read.
    read: Entity,
    /// The entry read, where it is read at a text key or by its name.
    entry: Option<Entity>,
    /// The collection the entry is one of, where it is read by its name.
    collection: Option<Entity>,
    asked: FactDetail,
}

impl Unkept {
    fn new(read: &ConceptQuery, asked: FactDetail) -> Self {
        let node = ProgramAnalysis::node(&read.predicate);
        let named = read.predicate.attribute_field().and_then(|(_, field)| {
            let named = matches!(field.the(), The::Relation(_));
            named.then(|| Reach::of(field.the()).half()?.on_entity())?
        });
        let entry = match &named {
            Some(_) => Some(node.clone()),
            None => Entries::entry(&read.predicate, read_key(read).key()),
        };
        Self {
            read: node,
            entry,
            collection: named,
            asked,
        }
    }

    /// Whether `node`, one the rule reads, is one it asks this of: the entry it
    /// reads, or one a rule concludes at any key, or the whole it reads.
    fn asks_of(&self, node: &Node) -> bool {
        match node {
            Node::Concept(concept) => *concept == self.read,
            Node::Entry { collection, key } => match &self.entry {
                Some(entry) => key == entry,
                None => *collection == self.read,
            },
            Node::Any(any) => *any == self.read || self.collection.as_ref() == Some(any),
        }
    }
}

/// What `rule` asks of the relations and the keyed collections it reads that no
/// row of a cycle keeps, were the rule one of its cycle. A read of an entry that
/// asks is one of the entry's relation and of the collection.
fn unkept(rule: &DeductiveRule) -> Vec<Unkept> {
    rule.analysis()
        .premises()
        .filter_map(|premise| match premise {
            Premise::Assert(Proposition::Attribute(read))
            | Premise::Unless(Negation(Proposition::Attribute(read))) => Some(&**read),
            Premise::Assert(Proposition::OptionalAttribute(read)) => Some(read.query()),
            _ => None,
        })
        .flat_map(|read| {
            let collection = read.unrewritten_collection_read();
            let collection = collection.map(|(query, ranking, _)| (query, ranking));
            [read.relation_read(), collection]
        })
        .flatten()
        .filter_map(|(query, ranking)| {
            let asked = query.asks(ranking.as_ref())?;
            Some(Unkept::new(&query, asked))
        })
        .collect()
}

/// The key a read of a keyed collection's attribute concept binds its
/// entry's key to: a text constant where it reads one entry, a variable
/// where it reads any. [`By::Relation`] for a read of one relation, and
/// [`By::Concept`] for a read of any other concept.
fn read_key(query: &ConceptQuery) -> By {
    let Some((name, field)) = query.predicate.attribute_field() else {
        return By::Concept;
    };
    match field.the() {
        The::Relation(_) => By::Relation,
        The::Collection { .. } => {
            let key = query.terms.get(&The::key_operand(name));
            key.cloned().map_or(By::Concept, By::Key)
        }
    }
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
/// One decision is exempt: a rule reading the cell it concludes
/// ([`rewrites`]) is a rewrite. Its conclusion succeeds the value it
/// read, and the exit ranks the cell's candidates by those successions.
///
/// A premise reading a concept of several fields decides when it
/// decides on any field the concept reads one claim of: a field of
/// cardinality one, or one that declares a selective aggregator. It
/// has no cell of its own to rewrite.
fn decides(rule: &DeductiveRule, index: usize, query: &ConceptQuery) -> bool {
    decides_by(rule, index, query, Among::Handed)
}

/// Whether `rule` decides on a value that a premise reading a concept `among`
/// says reads as one, on a cycle that makes other values. Two things are a
/// decision there that are none elsewhere ([`decides`]), as one no reader
/// elects may meet what is asked where the elected does not: a pattern the
/// value is taken apart by, and what a rule asks of the cell it concludes.
fn decides_among_made(rule: &DeductiveRule, among: impl Fn(&Entity) -> bool) -> bool {
    let mut premises = rule.analysis().premises().enumerate();
    premises.any(|(index, premise)| match premise {
        Premise::Assert(Proposition::Concept(query)) => {
            among(&ProgramAnalysis::node(&query.predicate))
                && reads_one(&query.predicate)
                && decides_by(rule, index, query, Among::Made)
        }
        _ => false,
    })
}

/// What the candidates are that a rule on a cycle reads one of
/// ([`decides_by`]).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Among {
    /// Those that are handed on.
    Handed,
    /// Those that a rule of the cycle makes of others, too.
    Made,
}

/// [`decides`], where what is read is one `among` such candidates.
fn decides_by(rule: &DeductiveRule, index: usize, query: &ConceptQuery, among: Among) -> bool {
    let Some((name, _)) = query.predicate.attribute_field() else {
        return query.predicate.with().iter().any(|(name, field)| {
            (field.pick().is_some() || field.cardinality() == Cardinality::One)
                && decides_on(rule, index, query.terms.get(name), among)
        });
    };
    (among == Among::Made || !rewrites(rule, query))
        && decides_on(rule, index, query.terms.get(name), among)
}

/// Whether `query`, a premise of `rule` over an attribute's concept, reads
/// the cell the rule concludes: its own relation, of its own entity and, in
/// a keyed collection, at its own key.
fn rewrites(rule: &DeductiveRule, query: &ConceptQuery) -> bool {
    let node = ProgramAnalysis::node(&query.predicate);
    let own = (rule.conclusion().with().iter())
        .find(|(_, field)| ProgramAnalysis::node(&ConceptDescriptor::of_attribute(field)) == node);
    let (Some((own, _)), Some((name, _))) = (own, query.predicate.attribute_field()) else {
        return false;
    };
    // What the rule was split from says what its head writes there: a
    // constant, or a variable. A variable of the head is renamed in the
    // body to the first operand it stands for, and the body's others are
    // numbered anew, so one name in both need not be one variable.
    let origin = rule.origin();
    // The head and the read may name the relation's field each its own way.
    let (own, key) = (The::key_operand(own), The::key_operand(name));
    let key_concluded = rule.concluded_key();
    let written = |operand: &str| match operand {
        "this" => origin.map(|origin| &origin.entity),
        ConceptDescriptor::VALUE => origin.map(|origin| &origin.value),
        _ => key_concluded.as_ref(),
    };
    let called = |variable: &str| {
        ["this", ConceptDescriptor::VALUE]
            .into_iter()
            .find(|operand| written(operand).and_then(Term::name) == Some(variable))
    };
    let same = |concluded: &str, read: Option<&Term<Any>>| match (read, written(concluded)) {
        (Some(Term::Constant(read)), Some(Term::Constant(head))) => read.same_number(head),
        (Some(read), head) => {
            let head = head.map_or(Some(concluded), |head| {
                head.name().map(|name| called(name).unwrap_or(concluded))
            });
            read.name().is_some() && read.name() == head
        }
        (None, head) => head.is_none(),
    };
    // A stored rule names the key it reads and the one it concludes by
    // variables a premise equates.
    let at_key = || match query.terms.get(&key) {
        Some(at) => (rule.equated(at).into_iter()).any(|read| same(&own, Some(read))),
        None => same(&own, None),
    };
    same("this", query.terms.get("this")) && at_key()
}

/// Whether `rule` decides on the value `term` binds in its premise
/// `index` (see [`decides`]).
fn decides_on(rule: &DeductiveRule, index: usize, term: Option<&Term<Any>>, among: Among) -> bool {
    let named = |term: &Term<Any>| term.name().map(str::to_string);
    let mut carried: HashSet<String> = match term {
        None => return false,
        Some(Term::Constant(_)) => return true,
        // No other premise is there to decide.
        _ if rule.analysis().premises.len() == 1 => return false,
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
                        // A pattern that holds what is carried builds a value.
                        let taken = matches!(one, Pattern::Term(_))
                            && !matches!(other, Pattern::Term(_))
                            && !other.terms().iter().any(|term| carries(term));
                        if other.is_constant() || taken && among == Among::Made {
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
/// on the value ([`decides`], which a rewrite does not) nor makes another of
/// it ([`makes_another`]).
fn passes_along(rule: &DeductiveRule, index: usize, query: &ConceptQuery) -> bool {
    let Some((name, _)) = query.predicate.attribute_field() else {
        return false;
    };
    let value = query.terms.get(name);
    let read = [query.terms.get("this"), value];
    !decides(rule, index, query) && !makes_another(rule, index, read.into_iter().flatten())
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
    // No other premise is there to make one.
    if rule.analysis().premises.len() == 1 {
        return false;
    }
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
    // No other premise is there to make one.
    if rule.analysis().premises.len() == 1 {
        return false;
    }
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
    /// What it concludes, then what it waits for, then what it reads, then
    /// what it reads by a test for absence ([`tests`]), each sorted: a name
    /// once under each type it is given, and once under none where it is
    /// given without.
    names: Arc<[Named]>,
    /// How many of `names` it concludes.
    concluded: usize,
    /// How many it concludes or waits for.
    needed: usize,
    /// How many it concludes, waits for or reads.
    read: usize,
    /// Whether it puts a value in a map or a list.
    builds: bool,
    /// Whether it asks of a relation what no row of a cycle keeps.
    asks: bool,
    /// How it may test for absence on a cycle.
    testing: Testing,
}

/// How a rule, by itself, may make a cycle it is on one through an absence
/// test ([`Polarity::tests_absence`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Testing {
    /// It folds: every read of it tests for absence.
    folds: bool,
    /// A read of it does where a keyed collection is on the cycle
    /// ([`Polarity::Opaque`]).
    opaque: bool,
    /// A read of it does where a rule of the cycle makes another value of
    /// what it reads ([`Polarity::Passing`]).
    passes: bool,
    /// A read of it does where the way round the cycle makes a value deeper:
    /// it reads one value through a concept, and decides on none
    /// ([`judged`]).
    elects: bool,
    /// It makes another value of something it reads ([`makes_another`]).
    makes: bool,
    /// It decides on a value it reads through a concept as one, where a rule
    /// of the cycle makes another ([`decides_among_made`]).
    judges: bool,
}

impl Testing {
    /// How `rule` may, but for each of its premises
    /// ([`premise`](Self::premise)).
    fn of(rule: &DeductiveRule) -> Self {
        if !rule.reduce().is_empty() {
            return Self {
                folds: true,
                ..Self::default()
            };
        }
        Self {
            makes: makes_another_of(rule, |_| true),
            judges: decides_among_made(rule, |_| true),
            ..Self::default()
        }
    }

    /// Add how `premise`, one of the rule's, may, where it `tests` for
    /// absence by itself or not.
    fn premise(&mut self, premise: &Premise, tests: bool) {
        if self.folds {
            return;
        }
        match premise {
            Premise::Assert(Proposition::Attribute(read)) => {
                self.opaque |= read.unrewritten_collection_read().is_some();
                self.passes |= read.cardinality() == Cardinality::One && !tests;
            }
            Premise::Assert(Proposition::Concept(query)) => {
                self.elects |= reads_one(&query.predicate) && !tests;
            }
            _ => {}
        }
    }
}

/// Whether `premise`, that of `rule` at `index`, tests for absence wherever
/// what it reads is on a cycle with the rule.
fn tests(rule: &DeductiveRule, index: usize, premise: &Premise) -> bool {
    match premise {
        Premise::Unless(Negation(Proposition::Concept(_) | Proposition::Attribute(_)))
        | Premise::Assert(Proposition::OptionalAttribute(_)) => true,
        Premise::Assert(Proposition::Concept(query)) => {
            query.widens()
                || selecting_tests(&query.predicate)
                || reads_one(&query.predicate) && decides(rule, index, query)
        }
        Premise::Assert(Proposition::Attribute(read)) => {
            read.cardinality() == Cardinality::One
                && !(read.occurrence()).is_some_and(|query| passes_along(rule, index, &query))
        }
        _ => false,
    }
}

/// Whether a read of `concept` reads one claim of a field of it.
fn reads_one(concept: &ConceptDescriptor) -> bool {
    let mut fields = concept.with().iter();
    fields.any(|(_, field)| field.pick().is_some() || field.cardinality() == Cardinality::One)
}

/// Whether what selects `concept`, or a concept a field of it conforms to,
/// however deep, may test for absence ([`selecting_edges`]).
fn selecting_tests(concept: &ConceptDescriptor) -> bool {
    let several = concept.attribute_field().is_none();
    concept.with().iter().any(|(_, field)| {
        several && (field.pick().is_some() || field.is_optional())
            || field.conforms().is_some_and(selecting_tests)
    })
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
        let reads = self.names[self.needed..self.read].iter();
        reads.map(|(name, _)| name)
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

    /// Whether the rule asks of a relation it reads what the rows of a cycle
    /// do not keep, were the relation on one ([`QuarantineReason::Unkept`]).
    pub fn asks(&self) -> bool {
        self.asks
    }

    /// Whether a cycle of `rules` may be one through an absence test, over
    /// which the analysis sets a rule aside ([`QuarantineReason::Cycle`]):
    /// `false` only where none of them can make it one. `names` are those on
    /// it, which `on` tells of any name: a rule of the cycle that tests for
    /// something else, such as the stored state of what it reads, makes it
    /// none.
    pub fn test_absence<'a>(
        rules: impl IntoIterator<Item = &'a RuleNames>,
        names: impl IntoIterator<Item = &'a str>,
        on: impl Fn(&str) -> bool,
    ) -> bool {
        let halves = [NameShape::Symbol, NameShape::Position].map(half_name);
        let collected = |name: &str| {
            let half = name.split_once('/').map(|(_, half)| half);
            half.is_some_and(|half| halves.contains(&half))
        };
        let opaque = names.into_iter().any(collected);
        let (mut passes, mut makes) = (false, false);
        let (mut elects, mut builds) = (false, false);
        let mut judges = false;
        rules.into_iter().any(|rule| {
            passes |= rule.testing.passes;
            makes |= rule.testing.makes;
            elects |= rule.testing.elects;
            builds |= rule.builds;
            judges |= rule.testing.judges;
            rule.tests(&on)
                || opaque && rule.testing.opaque
                || (passes || judges) && makes
                || elects && builds
        })
    }

    /// Whether it reads a name that is `on` the cycle by a test for absence.
    fn tests(&self, on: impl Fn(&str) -> bool) -> bool {
        let mut tested = self.names[self.read..].iter();
        self.testing.folds || tested.any(|(name, _)| on(name))
    }

    /// Each type the rule, or a concept it reads, gives a name of these:
    /// at least every one the analysis can find it to give on a cycle
    /// ([`ProgramAnalysis::typed_cycles`]). An attribute premise gives none.
    pub fn types(&self) -> impl Iterator<Item = (&Arc<str>, Type)> {
        let names = self.names[..self.read].iter();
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
    /// Drop the relations gathers are read by from the names after `at`: no
    /// rule is filed under one.
    fn list_without_steps(&mut self, at: usize) {
        let mut place = 0;
        self.list.retain(|(name, _)| {
            place += 1;
            place <= at || !is_gathered(name)
        });
    }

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

    /// Read what `premise` does.
    fn reads(&mut self, premise: &Premise) {
        let (Premise::Assert(read) | Premise::Unless(Negation(read))) = premise;
        match read {
            Proposition::Concept(query) => self.concept(&query.predicate),
            Proposition::Attribute(read) => self.premise(read),
            Proposition::OptionalAttribute(read) => self.premise(read.query()),
            Proposition::Shaped(shaped) => match &**shaped {
                Shaped::Read(read) => match &read.the {
                    Selected::Relation(the) => self.term(the, None),
                    Selected::Collection(the) => self.attribute(the, None),
                },
                Shaped::Formula(_) => {}
            },
            Proposition::Formula(_) | Proposition::Constraint(_) | Proposition::Resolver(_) => {}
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
    /// The layers the rules of each recursive relation conclude in.
    heads: HeadLayers,
    /// Since when each rule that needs a relation derived is in force, by
    /// the rule ([`in_force_since`](Self::in_force_since)).
    waited: HashMap<Entity, Installed>,
    /// The cycles the entries of each keyed collection taken apart are on
    /// ([`Apart`]), by the collection's node: one evaluated whole, or none
    /// of whose entries is on a cycle, has no place here.
    loops: HashMap<Entity, EntryLoops>,
}

/// The cycles the entries of one keyed collection are on. Each is a
/// component, and evaluated by a fixpoint of its own; an entry on none is
/// evaluated top-down, whichever cycles it reads or is read by.
#[derive(Clone, Debug, Default)]
struct EntryLoops {
    /// The entries some rule concludes at a text key that are on a cycle,
    /// by their relation.
    entries: HashMap<Entity, usize>,
    /// The cycle of the rules concluding entries at a key they bind.
    any: Option<usize>,
    /// The cycle that reads the collection whole.
    whole: Option<usize>,
    /// The other nodes of the collection each cycle reads, however far.
    read: HashSet<(usize, Node)>,
}

impl EntryLoops {
    /// The cycle that yields the entry `entry`: the one it is on or, where
    /// the rules concluding entries at a key they bind are on one that
    /// reads the entry, theirs. One that reads the collection whole reads
    /// every entry, those no rule names among them.
    fn of(&self, entry: &Entity, collection: &Entity) -> Option<usize> {
        let beside = || {
            self.any.filter(|on| {
                let node = Node::Entry {
                    collection: collection.clone(),
                    key: entry.clone(),
                };
                self.whole == Some(*on) || self.read.contains(&(*on, node))
            })
        };
        self.entries.get(entry).copied().or_else(beside)
    }

    /// Every cycle an entry of the collection is on, each once.
    fn all(&self) -> Vec<usize> {
        let on: BTreeSet<usize> = self.entries.values().copied().chain(self.any).collect();
        on.into_iter().collect()
    }
}

/// Where a read is evaluated, by the cycles of rules it is on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Yielded {
    /// Top-down: what it reads is on no cycle.
    TopDown,
    /// By the fixpoint of this cycle.
    By(usize),
    /// A keyed collection read whole, some entries of which these cycles
    /// yield, and none of them the rest.
    InPart(Vec<usize>),
}

/// The layers the rules of each relation conclude in, by its node.
#[derive(Clone, Debug, Default)]
struct HeadLayers(HashMap<Entity, Vec<HeadLayer>>);

impl HeadLayers {
    fn of(bundles: &[(&Entity, &ConceptRules)]) -> Self {
        let mut heads: HashMap<Entity, Vec<HeadLayer>> = HashMap::new();
        for (node, bundle) in bundles {
            for rule in bundle.installed() {
                let layers = heads.entry((*node).clone()).or_default();
                let layer = HeadLayer::of(rule);
                if !layers.contains(&layer) {
                    layers.push(layer);
                }
            }
        }
        HeadLayers(heads)
    }

    /// These of `nodes` alone.
    fn of_nodes(&self, nodes: &HashSet<Entity>) -> Self {
        let kept = self.0.iter().filter(|(node, _)| nodes.contains(*node));
        HeadLayers(kept.map(|(node, at)| (node.clone(), at.clone())).collect())
    }

    /// Whether some rule may conclude in a layer that a read of `concept`, a
    /// relation read as it is described, finds. A read of stored facts alone
    /// depends on no rule. `true` too where nothing is known of its rules.
    fn reach(&self, concept: &ConceptDescriptor) -> bool {
        let named = concept
            .attribute_field()
            .is_some_and(|(_, field)| field.descriptor().layer().is_some());
        if !named {
            return true;
        }
        let Some(heads) = self.0.get(&ProgramAnalysis::node(concept)) else {
            return true;
        };
        let read = LayersRead::of(concept, None);
        heads.iter().any(|head| read.may_find(head))
    }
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

    /// Whether the node is what a step of a rule that gathers concludes,
    /// which is no relation its author named.
    fn is_step(&self) -> bool {
        matches!(self, Node::Concept(on) if on.as_str().strip_prefix("on:").is_some_and(is_gathered))
    }

    /// The concept whose rules conclude this node.
    fn concept(&self) -> &Entity {
        match self {
            Node::Concept(entity) => entity,
            Node::Entry { collection, .. } | Node::Any(collection) => collection,
        }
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
#[derive(Clone)]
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
    edges: Vec<(Node, Polarity)>,
    /// The rule itself, where the edges are one rule's: the type it
    /// concludes under is read from it where its node is on a cycle
    /// ([`Graph::typed_recursion`]).
    source: Option<&'a DeductiveRule>,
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

/// Whether `rule` needs a relation derived.
fn waits(rule: &RuleEdges<'_>) -> bool {
    rule.source.is_some_and(|rule| !rule.needs().is_empty())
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

/// Where a rule stands among those typing a relation of a cycle: since when
/// it is in force, the identity it is stored under and its own.
type Place<'r> = (Installed, Option<Entity>, &'r Entity);

/// The place of `rule`, one of `rules`, or `None` for one no install brought.
/// `first` holds what [`first_installs`] answers, once asked.
fn place<'r>(
    rule: &'r RuleEdges<'_>,
    rules: &'r [RuleEdges<'_>],
    first: &OnceCell<HashMap<&'r Node, &'r Installed>>,
) -> Option<Place<'r>> {
    let id = rule.rule()?;
    if rule.installed == Installed::Builtin {
        return None;
    }
    let since = match waits(rule) {
        true => in_force_since(rule, first.get_or_init(|| first_installs(rules))),
        false => rule.installed.clone(),
    };
    // A head of a rule has an identity of its own, which no replica stores.
    let stored = held_as(id, rule.held).into_iter().next();
    Some((since, stored, id))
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
/// One taken `apart` is never folded: each cycle of its entries is evaluated
/// by itself, with the rules concluding what is on it, and an entry on none is
/// read as any relation off a cycle is ([`EntryLoops`]).
#[derive(Clone)]
struct Entries {
    /// The collections analysed whole, by their node.
    whole: HashSet<Entity>,
    /// The entries some rule concludes at a text key, and whether some
    /// rule concludes entries at a key it binds, by the collection's node.
    concluded: HashMap<Entity, (BTreeSet<Entity>, bool)>,
}

impl Entries {
    fn new(whole: &HashSet<Entity>) -> Self {
        Entries {
            whole: whole.clone(),
            concluded: HashMap::new(),
        }
    }

    /// The node of the keyed collection `concept` is the attribute concept
    /// of, where it is analysed by its entries.
    fn collection(&self, concept: &ConceptDescriptor) -> Option<Entity> {
        Self::keyed(concept).filter(|node| !self.whole.contains(node))
    }

    /// The node of the keyed collection `concept` is the attribute concept of.
    fn keyed(concept: &ConceptDescriptor) -> Option<Entity> {
        let (_, field) = concept.attribute_field()?;
        matches!(field.the(), The::Collection { .. }).then(|| ProgramAnalysis::node(concept))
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
            return Node::Concept(node.clone());
        };
        if implicit || whole != *node {
            return Node::Concept(node.clone());
        }
        let key = rule.concluded_key();
        let (entries, any) = self.concluded.entry(whole.clone()).or_default();
        match Self::entry(rule.conclusion(), key.as_ref()) {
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
        out: &mut Vec<(Node, Polarity)>,
    ) {
        let has_any = self.concluded.get(&whole).is_some_and(|(_, any)| *any);
        out.push((
            Node::Entry {
                collection: whole.clone(),
                key: entry,
            },
            polarity,
        ));
        if has_any {
            out.push((Node::Any(whole), polarity));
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
        (self.whole.contains(&whole) || self.concluded.contains_key(&whole)).then_some(whole)
    }

    /// Push the nodes a read of `target`, binding the key of a keyed
    /// collection's entry to `key`, reads onto `out` with `polarity`: the
    /// entry and the any node of the collection where `key` is a text
    /// constant, else the node of `target`.
    ///
    /// A read of a plain relation `domain/key` ([`By::Relation`]) reads the
    /// collection where no rule of the relation is in force, so it is drawn
    /// to both: whether a rule is in force is decided by what the graph is
    /// drawn for, and a rule that is written or withdrawn later is not to
    /// change what a cycle was judged by.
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
        out: &mut Vec<(Node, Polarity)>,
    ) {
        let node = ProgramAnalysis::node(target);
        if let Some(whole) = self.collection(target) {
            let Some(entry) = Self::entry(target, by.key()) else {
                out.push((Node::Concept(node), polarity));
                return;
            };
            self.push_entry_reads(whole, entry, polarity, out);
            return;
        }
        let relation = matches!(by, By::Relation);
        if (relation || own_rules.is_some())
            && let Some(whole) = self.named_entry(target)
        {
            // A relation with rules of its own runs them when read, and the
            // entry under its name is the same relation: it reads both.
            let own = relation || own_rules.is_some_and(|own| own.contains(&node));
            if own {
                out.push((Node::Concept(node.clone()), polarity));
            }
            if self.whole.contains(&whole) {
                out.push((Node::Concept(whole), polarity));
            } else {
                self.push_entry_reads(whole, node, polarity, out);
            }
            return;
        }
        out.push((Node::Concept(node), polarity));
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
                installed: Installed::Builtin,
                held: &[],
                concept: Node::Concept(whole.clone()),
                bundle: whole.clone(),
                source: None,
                edges: entries
                    .iter()
                    .map(|key| {
                        (
                            Node::Entry {
                                collection: whole.clone(),
                                key: key.clone(),
                            },
                            Polarity::Positive,
                        )
                    })
                    .chain(any.then(|| (Node::Any(whole.clone()), Polarity::Positive)))
                    .collect(),
            })
            .collect();
        wholes.sort_by(|a, b| a.concept.cmp(&b.concept));
        wholes
    }

    /// The collections an entry, the any node or the node of which is in
    /// `recursive`, but for those taken `apart`. Every collection already in
    /// `self.whole` has neither entry nor any nodes and is absent from
    /// `self.concluded`, so each non-empty result adds at least one new
    /// collection to fold and the pass loop terminates.
    fn on(&self, recursive: &HashSet<Node>, apart: &Apart) -> HashSet<Entity> {
        let mut folded = HashSet::new();
        for node in recursive {
            match node {
                Node::Concept(entity) if self.concluded.contains_key(entity) => {
                    folded.insert(entity.clone());
                }
                Node::Entry { collection, .. } | Node::Any(collection) => {
                    folded.insert(collection.clone());
                }
                Node::Concept(_) => {}
            }
        }
        folded.retain(|collection| !apart.contains(collection));
        folded
    }
}

/// An absence test inside a cycle: the rule making it (`None` for a
/// concept's selecting read), the node it reads, and how.
struct AbsenceTest {
    owner: Option<Entity>,
    target: Node,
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
}

impl Graph {
    fn of(
        rules: &[RuleEdges<'_>],
        selecting: &HashMap<Node, Vec<(Node, Polarity)>>,
        set_aside: &HashSet<Entity>,
        concluded: &HashSet<Node>,
    ) -> Self {
        let mut edges: HashMap<Node, Vec<(Node, Polarity)>> = concluded
            .iter()
            .map(|node| (node.clone(), Vec::new()))
            .collect();
        for rule in rules {
            if !set_aside.is_empty() && rule.rule().is_some_and(|id| set_aside.contains(id)) {
                continue;
            }
            edges
                .entry(rule.concept.clone())
                .or_default()
                .extend(rule.edges.iter().cloned());
        }
        for (node, out) in selecting {
            edges.insert(node.clone(), out.clone());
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
            for (target, polarity) in &rule.edges {
                if polarity.tests_absence() && members.contains(target) {
                    tests.push(AbsenceTest {
                        owner: rule.rule().cloned(),
                        target: target.clone(),
                        polarity: *polarity,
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
                        polarity: *polarity,
                    });
                }
            }
        }
        tests
    }

    /// The rules that ask of a relation of their own cycle what no row of it
    /// keeps ([`QuarantineReason::Unkept`]), of those not `set_aside`. The
    /// newest last, and of one install the one of the greatest identity.
    fn asking(&self, rules: &[RuleEdges<'_>], set_aside: &HashSet<Entity>) -> Vec<Asking> {
        let recursive = self.recursive();
        if recursive.is_empty() {
            return Vec::new();
        }
        let component = |node: &Node| self.index_of.get(node).map(|at| self.component[*at]);
        let mut found: BTreeMap<(&Installed, &Entity), (Node, FactDetail)> = BTreeMap::new();
        for rule in rules {
            // A read is of a relation some rule derives where it has an edge.
            if !rule.edges.iter().any(|(read, _)| recursive.contains(read)) {
                continue;
            }
            let (Some(source), Some(id)) = (rule.source, rule.rule()) else {
                continue;
            };
            if set_aside.contains(id) {
                continue;
            }
            let here = component(&rule.concept);
            let on_cycle: Vec<&Node> = (rule.edges.iter().map(|(read, _)| read))
                .filter(|read| recursive.contains(read) && component(read) == here)
                .collect();
            let asks = unkept(source).into_iter().find_map(|unkept| {
                let read = on_cycle.iter().find(|read| unkept.asks_of(read))?;
                Some(((*read).clone(), unkept.asked))
            });
            if let Some(asks) = asks {
                found.entry((&rule.installed, id)).or_insert(asks);
            }
        }
        let asking = |((_, id), (relation, asked)): ((&Installed, &Entity), (Node, FactDetail))| {
            let on = component(&relation);
            let nodes = self.nodes.iter().filter(|node| component(node) == on);
            Asking {
                rule: id.clone(),
                held: held_in(rules, id),
                cycle: nodes.cloned().collect(),
                relation,
                asked,
            }
        };
        found.into_iter().map(asking).collect()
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
        set_aside: &HashSet<Entity>,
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
        let out = |rule: &RuleEdges<'_>| rule.rule().is_some_and(|id| set_aside.contains(id));
        // No other cycle holds a rule to set aside.
        let twice = self.typed_twice(rules, selecting_typed, set_aside);
        if twice.is_empty() {
            return Vec::new();
        }

        let first = OnceCell::new();
        // Each rule of one, as far as it reads its own cycle.
        let mut always: Vec<Added> = Vec::new();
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
            let added = Added {
                concludes,
                under: rule.concluded_type(),
                reads: rule.edges.iter().filter_map(|(to, _)| near(to)).collect(),
                typed: Vec::new(),
            };
            match place(rule, rules, &first) {
                Some(place) => taken.entry(place).or_default().push(added),
                None => always.push(added),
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

    /// The cycles typed twice, by their component, the rules `set_aside`
    /// left out.
    fn typed_twice(
        &self,
        rules: &[RuleEdges<'_>],
        selecting_typed: &[(Node, Node, Type)],
        set_aside: &HashSet<Entity>,
    ) -> HashSet<usize> {
        let out = |rule: &RuleEdges<'_>| rule.rule().is_some_and(|id| set_aside.contains(id));
        self.given_on_cycles(rules, selecting_typed, &out)
            .iter()
            .filter(|(_, types)| types.iter().any(|kind| *kind != types[0]))
            .map(|(relation, _)| self.component[*relation])
            .collect()
    }

    /// The rules of the cycles typed twice but those `set_aside`, in the
    /// order [`typed_recursion`](Self::typed_recursion) takes them.
    fn typing_in_turn(
        &self,
        rules: &[RuleEdges<'_>],
        selecting_typed: &[(Node, Node, Type)],
        set_aside: &HashSet<Entity>,
    ) -> Vec<Entity> {
        let twice = self.typed_twice(rules, selecting_typed, set_aside);
        let first = OnceCell::new();
        let places: BTreeSet<Place<'_>> = rules
            .iter()
            .filter(|rule| {
                let at = self.index_of.get(&rule.concept);
                at.is_some_and(|at| twice.contains(&self.component[*at]))
            })
            .filter_map(|rule| place(rule, rules, &first))
            .filter(|(_, _, id)| !set_aside.contains(id))
            .collect();
        places.into_iter().map(|(_, _, id)| id.clone()).collect()
    }

    /// Each type a relation on a cycle is given, by the place of its node:
    /// by each rule concluding it under one, and by a concept's selecting
    /// read on the same cycle. A premise reading it under a type gives it
    /// none: the cycle holds each value as it was concluded, and the premise
    /// takes those its type reads. A rule `set_aside` names is left out.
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
            if let Some(kind) = rule.concluded_type() {
                given.entry(at).or_default().push(kind);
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
                    concept: relation.concept().clone(),
                }
            })
            .collect()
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

    /// The cycles the entries of each keyed collection are on, of the nodes
    /// `recursive`.
    fn entry_loops(&self, recursive: &HashSet<Node>) -> HashMap<Entity, EntryLoops> {
        let mut loops: HashMap<Entity, EntryLoops> = HashMap::new();
        for node in recursive {
            let on = Some(self.component[self.index_of[node]]);
            match node {
                Node::Entry { collection, key } => {
                    let entries = &mut loops.entry(collection.clone()).or_default().entries;
                    entries.extend(on.map(|on| (key.clone(), on)));
                }
                Node::Any(collection) => {
                    loops.entry(collection.clone()).or_default().any = on;
                }
                Node::Concept(_) => {}
            }
        }
        for (collection, of) in &mut loops {
            let whole = Node::Concept(collection.clone());
            of.whole = recursive
                .contains(&whole)
                .then(|| self.component[self.index_of[&whole]]);
            for on in of.all() {
                of.read
                    .extend(self.read_by(on).into_iter().filter_map(|at| {
                        let node = &self.nodes[at];
                        match node {
                            Node::Entry { collection: of, .. } | Node::Any(of) => {
                                (of == collection).then(|| (on, node.clone()))
                            }
                            Node::Concept(_) => None,
                        }
                    }));
            }
        }
        loops
    }

    /// Every node the component `on` reads, however far, that is not in it.
    fn read_by(&self, on: usize) -> HashSet<usize> {
        let mut read = HashSet::new();
        let within = (0..self.nodes.len()).filter(|at| self.component[*at] == on);
        let mut queue: Vec<usize> = within.collect();
        while let Some(at) = queue.pop() {
            for &to in &self.adjacency[at] {
                if self.component[to] != on && read.insert(to) {
                    queue.push(to);
                }
            }
        }
        read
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

    /// The component of each node [`testing_themselves`](Self::testing_themselves)
    /// answers.
    fn reading_themselves(&self, of: impl Fn(&Node) -> bool) -> impl Iterator<Item = usize> {
        self.testing_themselves(of)
            .map(|node| self.component[self.index_of[node]])
    }

    /// Each node `of` takes, in order, that reads its own component through an
    /// absence test.
    fn testing_themselves(&self, of: impl Fn(&Node) -> bool) -> impl Iterator<Item = &Node> {
        self.nodes.iter().filter(move |node| {
            let here = self.component[self.index_of[*node]];
            of(node)
                && self.edges.get(*node).is_some_and(|out| {
                    out.iter().any(|(target, polarity)| {
                        polarity.tests_absence() && self.component[self.index_of[target]] == here
                    })
                })
        })
    }

    /// The nodes of [`testing_themselves`](Self::testing_themselves), as
    /// `apart` tells them apart ([`Apart::stands`]).
    fn nodes_testing_themselves(&self, apart: &Apart) -> HashSet<Node> {
        self.testing_themselves(|_| true)
            .map(|node| apart.stands(node))
            .collect()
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

/// The keyed collections an analysis takes apart by their entries where one of
/// those is on a cycle. Every other is analysed, and evaluated, whole there.
///
/// A collection is whole unless that costs a rule. Whole, its entries share one
/// cycle, where by themselves they are on several or on none. That one can go
/// through an absence test, or give a relation two types, where none of theirs
/// does ([`ProgramAnalysis::analyze_with`]).
#[derive(Clone, Debug, PartialEq, Eq)]
enum Apart {
    /// Every one.
    Every,
    /// These, by their node.
    These(BTreeSet<Entity>),
}

impl Apart {
    fn contains(&self, collection: &Entity) -> bool {
        match self {
            Apart::Every => true,
            Apart::These(these) => these.contains(collection),
        }
    }

    /// What `node` is one of where its collection is whole: the collection,
    /// unless it is taken apart.
    fn stands(&self, node: &Node) -> Node {
        match node {
            Node::Entry { collection, .. } | Node::Any(collection)
                if !self.contains(collection) =>
            {
                Node::Concept(collection.clone())
            }
            _ => node.clone(),
        }
    }
}

/// Which reads a graph of a program draws.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Draw {
    /// Those evaluation makes: what is recursive, and which types meet on
    /// a cycle, is asked of these.
    Evaluated,
    /// Those, and a read of a relation `domain/key` as one of the entry
    /// under its name, the same relation, of a keyed collection over the
    /// domain: what a cycle through an absence test is looked for in.
    Named,
}

/// Which reads a cycle is looked for over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reads {
    /// Every one.
    Every,
    /// Those that do not test for absence.
    Stratified,
}

/// Why a pass of the analysis is not the last ([`ProgramAnalysis::settled`]).
enum Again {
    /// Keyed collections found on a cycle, to be analysed whole.
    Whole(HashSet<Entity>),
    /// The rules set aside so far, one of them with a collection whole.
    Aside(Vec<Quarantine>),
}

/// A rule that asks of a relation on its cycle what the rows do not keep.
struct Asking {
    /// The rule, as it is installed for the concept it concludes.
    rule: Entity,
    /// The identities it is held under, sorted.
    held: Vec<Entity>,
    /// The relation or collection it asks of.
    relation: Node,
    /// What it asks.
    asked: FactDetail,
    /// The nodes of the relation's cycle.
    cycle: Vec<Node>,
}

impl Asking {
    /// Why `other`, a rule of the cycle, is set aside, or the rule itself.
    fn reason(self, other: Option<&Entity>) -> QuarantineReason {
        let mut cycle: Vec<Entity> = self.cycle.iter().map(Node::shown).collect();
        cycle.sort();
        cycle.dedup();
        QuarantineReason::Unkept {
            relation: self.relation.shown(),
            asked: self.asked,
            cycle,
            by: match other {
                Some(other) if *other != self.rule => self.held,
                _ => Vec::new(),
            },
        }
    }
}

/// The reads of `rules` that decide on no value, whose cycle says how they are
/// judged ([`judged`]): each by the place of its rule and of its edge, in
/// order, with what it is by itself.
///
/// A read of an attribute's concept is one only where some rule builds a
/// value, as no cycle makes one deeper else.
fn passing(rules: &[RuleEdges<'_>]) -> Vec<(usize, usize, Polarity)> {
    let builds = LazyCell::new(|| {
        let mut sources = rules.iter().filter_map(|rule| rule.source);
        sources.any(deepening::builds)
    });
    let places = rules.iter().enumerate().flat_map(|(at, rule)| {
        let edges = rule.edges.iter().enumerate();
        edges
            .filter(|(_, (_, polarity))| match polarity {
                Polarity::Passing => true,
                Polarity::Electing { decides: false } => *builds,
                _ => false,
            })
            .map(move |(edge, (_, polarity))| (at, edge, *polarity))
    });
    places.collect()
}

/// The graph of `rules` without those `set_aside`, each read of `passing`
/// judged by the cycle it is on. An attribute premise is one that decides
/// where a rule of the cycle makes another value of what it reads of it, else
/// [`Passing`]. A premise over the attribute's concept is one that decides
/// where the way round the cycle makes a value deeper
/// ([`deepening`](mod@deepening)), of which there is no last: a rule that
/// counts to a bound comes to an end. So does one that wraps a value another
/// takes out again, but the other decides on what it takes apart
/// ([`decides_among_made`]).
///
/// Judged anew each time, since a cycle is smaller with a rule set aside.
///
/// [`Passing`]: Polarity::Passing
fn judged(
    rules: &mut [RuleEdges<'_>],
    passing: &[(usize, usize, Polarity)],
    selecting: &HashMap<Node, Vec<(Node, Polarity)>>,
    set_aside: &HashSet<Entity>,
    concluded: &HashSet<Node>,
) -> Graph {
    #[cfg(test)]
    WORK.with(|work| work.set((work.get().0, work.get().1 + 1)));
    for &(rule, edge, itself) in passing {
        rules[rule].edges[edge].1 = itself;
    }
    let graph = Graph::of(rules, selecting, set_aside, concluded);
    let on = |node: &Node| graph.index_of.get(node).map(|at| graph.component[*at]);
    let live = |rule: &RuleEdges<'_>| {
        set_aside.is_empty() || rule.rule().is_none_or(|id| !set_aside.contains(id))
    };
    let mut on_cycle: Vec<(usize, usize, usize)> = Vec::new();
    let mut of_concepts: Vec<(usize, usize, usize)> = Vec::new();
    for &(at, edge, itself) in passing {
        let rule = &rules[at];
        if let Some(cycle) = on(&rule.concept)
            && on(&rule.edges[edge].0) == Some(cycle)
            && live(rule)
        {
            match itself {
                Polarity::Passing => on_cycle.push((at, edge, cycle)),
                _ => of_concepts.push((at, edge, cycle)),
            }
        }
    }
    if on_cycle.is_empty() && of_concepts.is_empty() {
        return graph;
    }
    let deeper: BTreeSet<Entity> = (of_concepts.iter())
        .map(|(_, _, cycle)| *cycle)
        .collect::<BTreeSet<usize>>()
        .into_iter()
        .flat_map(|cycle| {
            let rules = rules.iter().filter(|rule| live(rule));
            deepening::deepening(&graph.members(cycle), rules)
        })
        .flat_map(|deepening| deepening.rules)
        .collect();
    let reads_cycle = |cycle: usize, read: &Entity| {
        let mut nodes = graph.nodes.iter();
        nodes.any(|node| on(node) == Some(cycle) && node.is_read_by(read))
    };
    let judging: HashSet<usize> = (of_concepts.iter())
        .filter(|(rule, _, cycle)| {
            let source = rules[*rule].source;
            source
                .is_some_and(|source| decides_among_made(source, |read| reads_cycle(*cycle, read)))
        })
        .map(|(rule, _, _)| *rule)
        .collect();
    let cycles: BTreeSet<usize> = (on_cycle.iter())
        .chain(
            of_concepts
                .iter()
                .filter(|(rule, _, _)| judging.contains(rule)),
        )
        .map(|(_, _, cycle)| *cycle)
        .collect();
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
    of_concepts.retain(|(rule, _, cycle)| {
        judging.contains(rule) && making.contains(cycle)
            || rules[*rule].rule().is_some_and(|id| deeper.contains(id))
    });
    on_cycle.retain(|(_, _, cycle)| making.contains(cycle));
    on_cycle.append(&mut of_concepts);
    if on_cycle.is_empty() {
        return graph;
    }
    for (rule, edge, _) in on_cycle {
        rules[rule].edges[edge].1 = Polarity::Electing { decides: true };
    }
    Graph::of(rules, selecting, set_aside, concluded)
}

/// The rules `quarantined` sets aside.
fn out_of(quarantined: &[Quarantine]) -> HashSet<Entity> {
    quarantined.iter().map(|aside| aside.rule.clone()).collect()
}

/// The concept `rule`, one of `rules`, is held for: the least, where it is
/// held for several.
fn held_for(rules: &[RuleEdges<'_>], rule: &Entity) -> Entity {
    let held = rules.iter().filter(|edges| edges.rule() == Some(rule));
    let least = held.map(|edges| &edges.bundle).min();
    least
        .expect("the chosen rule is one of the program's")
        .clone()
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
#[derive(Clone)]
struct Edges<'a> {
    /// Each rule's edges.
    rules: Vec<RuleEdges<'a>>,
    /// The edges of the concepts read but never resolved.
    selecting: HashMap<Node, Vec<(Node, Polarity)>>,
    /// The relations a concept's selecting read reads under a type: the
    /// concept, the relation, the type.
    selecting_typed: Vec<(Node, Node, Type)>,
    /// The nodes the program resolved rules for.
    concluded: HashSet<Node>,
    /// See [`ProgramAnalysis::aliases`].
    aliases: HashMap<Entity, Entity>,
    /// The layers the rules conclude in.
    heads: HeadLayers,
    /// How the keyed collections are told apart.
    entries: Entries,
    /// Whether some rule concludes entries of a keyed collection.
    has_collections: bool,
    /// Whether some rule reads a relation that is an entry of one by name
    /// ([`Draw::Named`]).
    has_named: bool,
}

impl<'a> Edges<'a> {
    /// The edges of the program `bundles` hold, the keyed collections in
    /// `whole` drawn as one node each.
    fn of(
        bundles: &[(&Entity, &'a ConceptRules)],
        derived: &HashSet<Entity>,
        whole: &HashSet<Entity>,
        draw: Draw,
    ) -> Self {
        #[cfg(test)]
        WORK.with(|work| work.set((work.get().0 + 1, work.get().1)));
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
        let heads = HeadLayers::of(bundles);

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
                        let named = entries.named_entry(&target).is_some();
                        if !named && !heads.reach(&target) {
                            continue;
                        }
                        // A read of one relation is drawn to the entry in
                        // every graph.
                        has_named = has_named || !matches!(by, By::Relation) && named;
                        let own_rules = own_rules.as_ref();
                        entries.push_reads(&target, &by, own_rules, polarity, &mut out);
                        pending.push_back((Node::Concept(target_node), target));
                    }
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
                        installed,
                        held,
                        concept: node,
                        bundle: entity.clone(),
                        edges: out,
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
                        if !heads.reach(&target) {
                            continue;
                        }
                        let target_node = Node::Concept(target_node);
                        out.push((target_node.clone(), polarity));
                        pending.push_back((target_node, target));
                    }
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
                        installed,
                        held,
                        concept: node.clone(),
                        bundle: entity.clone(),
                        edges: out,
                        source: Some(rule),
                    });
                }
            }
        }

        // Concepts referenced by premises but never registered still
        // constrain the graph through their embedded descriptors.
        let mut selecting: HashMap<Node, Vec<(Node, Polarity)>> = HashMap::new();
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
                // A field read in a layer no rule concludes in reads what is
                // stored there, as a premise of the relation alone does.
                if entries.named_entry(&target).is_none() && !heads.reach(&target) {
                    continue;
                }
                let target_node = Node::Concept(target_node);
                if let Some(kind) = read_type(&target) {
                    selecting_typed.push((node.clone(), target_node.clone(), kind));
                }
                out.push((target_node.clone(), polarity));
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
            heads,
            entries,
            has_collections,
            has_named,
        }
    }

    /// These edges without those that test for absence
    /// ([`Polarity::tests_absence`]).
    fn stratified(mut self) -> Self {
        let mut absent: HashSet<(Node, Node)> = HashSet::new();
        for rule in &mut self.rules {
            rule.edges.retain(|(_, polarity)| !polarity.tests_absence());
        }
        for (node, out) in &mut self.selecting {
            out.retain(|(target, polarity)| {
                let keep = !polarity.tests_absence();
                if !keep {
                    absent.insert((node.clone(), target.clone()));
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
    /// The relation, or the entry of a keyed collection.
    relation: Entity,
    /// The concept whose rules conclude it: of an entry, the collection.
    concept: Entity,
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

    /// The concept whose rules conclude the relation: of an entry of a keyed
    /// collection, the collection's.
    pub fn concept(&self) -> &Entity {
        &self.concept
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

#[cfg(test)]
thread_local! {
    /// How often this thread has drawn a program's edges, and how often it has
    /// judged the graph of one.
    static WORK: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

/// A program's edges as they are drawn with some keyed collections whole.
struct Drawn<'a> {
    draw: Draw,
    whole: HashSet<Entity>,
    /// The edges, their reads of `passing` as [`judged`] left them.
    edges: RefCell<Edges<'a>>,
    /// The reads that only pass a value along ([`passing`]).
    passing: Vec<(usize, usize, Polarity)>,
}

/// One of the drawings a [`Program`] keeps.
enum Kept<'k, 'a> {
    /// With no collection whole.
    ByEntries(&'k Drawn<'a>),
    /// With some whole.
    Whole(Rc<Drawn<'a>>),
}

impl<'a> Deref for Kept<'_, 'a> {
    type Target = Drawn<'a>;

    fn deref(&self) -> &Drawn<'a> {
        match self {
            Kept::ByEntries(drawn) => drawn,
            Kept::Whole(drawn) => drawn,
        }
    }
}

/// A program under analysis, with what each question about it asks again.
///
/// The edges a program's rules contribute depend on which collections are
/// whole and not on which rules are set aside, and an analysis asks of the
/// same ones with many sets of rules left out. Drawing them reads every rule,
/// so they are kept.
struct Program<'a, 'p> {
    bundles: &'p [(&'p Entity, &'a ConceptRules)],
    derived: &'p HashSet<Entity>,
    apart: Apart,
    /// The edges drawn with no collection whole, by [`Draw`]: most programs
    /// need no others. They are the same whichever are taken apart.
    by_entries: Rc<[OnceCell<Drawn<'a>>; 2]>,
    /// Those drawn with some whole, the last asked for last, at most
    /// [`Self::KEPT`].
    drawn: RefCell<Vec<Rc<Drawn<'a>>>>,
    /// The nodes that read themselves through an absence test by each rule
    /// alone, by the rule, a collection standing for its entries unless it is
    /// taken apart.
    alone: RefCell<HashMap<(Draw, Entity), HashSet<Node>>>,
}

impl<'a, 'p> Program<'a, 'p> {
    /// How many drawings are kept. Collections that are each whole for a rule
    /// of their own are whole in as many sets as there are such rules, and a
    /// drawing is as large as the program.
    const KEPT: usize = 8;

    fn new(
        bundles: &'p [(&'p Entity, &'a ConceptRules)],
        derived: &'p HashSet<Entity>,
        apart: Apart,
    ) -> Self {
        Program {
            bundles,
            derived,
            apart,
            by_entries: Rc::default(),
            drawn: RefCell::default(),
            alone: RefCell::default(),
        }
    }

    /// The same program, the collections `apart` says taken apart.
    fn taking(&self, apart: Apart) -> Self {
        Program {
            by_entries: self.by_entries.clone(),
            ..Program::new(self.bundles, self.derived, apart)
        }
    }

    /// The keyed collections some rule concludes entries of that are on a
    /// cycle one of `quarantined` was set aside over.
    fn keyed(&self, quarantined: &[Quarantine]) -> Vec<Entity> {
        if quarantined.is_empty() {
            return Vec::new();
        }
        let drawn = self.edges(&HashSet::new(), Draw::Evaluated);
        let concluded = &drawn.edges.borrow().entries.concluded;
        let on = quarantined.iter().flat_map(Quarantine::cycle);
        on.filter(|it| concluded.contains_key(it))
            .cloned()
            .collect()
    }

    /// The program's edges, the collections in `whole` drawn as one node each.
    fn edges(&self, whole: &HashSet<Entity>, draw: Draw) -> Kept<'_, 'a> {
        let new = || {
            let edges = Edges::of(self.bundles, self.derived, whole, draw);
            Drawn {
                draw,
                whole: whole.clone(),
                passing: passing(&edges.rules),
                edges: RefCell::new(edges),
            }
        };
        if whole.is_empty() {
            let [evaluated, named] = &*self.by_entries;
            let drawing = match draw {
                Draw::Evaluated => evaluated,
                Draw::Named => named,
            };
            return Kept::ByEntries(drawing.get_or_init(new));
        }
        let mut kept = self.drawn.borrow_mut();
        let known = kept
            .iter()
            .position(|it| it.draw == draw && it.whole == *whole);
        let drawn = match known {
            Some(at) => kept.remove(at),
            None => {
                if kept.len() == Self::KEPT {
                    kept.remove(0);
                }
                Rc::new(new())
            }
        };
        kept.push(drawn.clone());
        Kept::Whole(drawn)
    }

    /// Whether `rule`, with every other rule of `rules` set aside, has one of
    /// `members` read itself through an absence test, a collection there
    /// standing for its entries. The same whichever rules are set aside
    /// already, so each rule is judged once.
    fn tests_itself(
        &self,
        rule: &Entity,
        rules: &[RuleEdges<'_>],
        draw: Draw,
        members: &HashSet<&Node>,
    ) -> bool {
        let mut alone = self.alone.borrow_mut();
        let own = alone.entry((draw, rule.clone())).or_insert_with(|| {
            let others = rules.iter().filter_map(RuleEdges::rule);
            let others = others.filter(|other| *other != rule).cloned().collect();
            ProgramAnalysis::by_themselves(self, draw, &others, Reads::Every, |graph, _| {
                graph.nodes_testing_themselves(&self.apart)
            })
        });
        members.iter().any(|node| own.contains(*node))
    }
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
    ///
    /// A keyed collection an entry of which is on a cycle is analysed, and
    /// evaluated, whole, unless that sets aside a rule that stands where every
    /// such collection is taken apart by its entries. Then the collections on
    /// the cycles that rule was set aside over are taken apart, and no other
    /// ([`Apart`]). So the rules set aside are always those a cycle of the
    /// entries themselves costs, and which collections are taken apart follows
    /// from the rules alone, not from what was analysed before.
    pub fn analyze_with<'a>(
        entries: impl IntoIterator<Item = (&'a Entity, &'a ConceptRules)>,
        derived: HashSet<Entity>,
    ) -> Self {
        let bundles: Vec<(&Entity, &ConceptRules)> = entries.into_iter().collect();
        let program = Program::new(&bundles, &derived, Apart::These(BTreeSet::new()));
        let mut chosen = Self::judging(&program);
        if !program.keyed(&chosen.quarantined).is_empty() {
            let every = Self::judging(&program.taking(Apart::Every));
            let least = out_of(&every.quarantined);
            let mut apart = BTreeSet::new();
            // Each turn takes another collection apart, or is the last.
            while out_of(&chosen.quarantined) != least {
                let known = apart.len();
                let (_, lost): (Vec<_>, Vec<_>) = (chosen.quarantined.iter().cloned())
                    .partition(|aside| least.contains(&aside.rule));
                apart.extend(program.keyed(&lost));
                if apart.len() == known {
                    chosen = every;
                    break;
                }
                chosen = Self::judging(&program.taking(Apart::These(apart.clone())));
            }
        }
        ProgramAnalysis { derived, ..chosen }
    }

    /// The analysis of `program`, the collections it says taken apart.
    fn judging(program: &Program<'_, '_>) -> Self {
        let (mut analysis, has_named) = Self::settled(program, Draw::Evaluated, Vec::new());
        if has_named {
            // A cycle through an absence test is looked for over the reads
            // by name too, first, and the rest is asked of the reads made
            // once its rules are left out. Each turn sets a rule aside or
            // is the last.
            let mut set_aside = Vec::new();
            loop {
                let (named, _) = Self::settled(program, Draw::Named, set_aside);
                let known = named.quarantined.len();
                let evaluated = named.quarantined.clone();
                (analysis, _) = Self::settled(program, Draw::Evaluated, evaluated);
                if analysis.quarantined.len() == known {
                    analysis.edges = named.edges;
                    analysis.absences = named.absences;
                    analysis.violations = named.violations;
                    break;
                }
                set_aside = analysis.quarantined;
            }
        }
        analysis
    }

    /// The analysis of `program`, over the reads `draw`
    /// says, once the rules `set_aside` are left out, and whether it has
    /// reads by name ([`Draw::Named`]).
    ///
    /// Every keyed collection is analysed by its entries until one is
    /// found on a cycle; that one is analysed whole, and the program again
    /// (see [`Entries`]). Which are whole is a matter of the rules in force:
    /// once a rule is set aside with some collection whole, the rest are
    /// analysed by their entries anew, since it may have been the one that
    /// put the collection on a cycle. Each pass folds at least one more
    /// collection or sets aside at least one more rule, so the passes end.
    fn settled(program: &Program<'_, '_>, draw: Draw, set_aside: Vec<Quarantine>) -> (Self, bool) {
        let mut whole: HashSet<Entity> = HashSet::new();
        let mut set_aside = set_aside;
        loop {
            match Self::analyze_entries(program, &whole, draw, &set_aside) {
                Ok(settled) => return settled,
                Err(Again::Whole(folded)) => whole.extend(folded),
                Err(Again::Aside(quarantined)) => {
                    set_aside = quarantined;
                    whole.clear();
                }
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
        Self::on_cycles(entries, derived, |graph, edges| {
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
        let program = Program::new(&bundles, derived, Apart::Every);
        let mut found: Vec<Quarantine> = Vec::new();
        loop {
            let typed = Self::typing(&program, &out_of(&found), Reads::Stratified);
            if typed.is_empty() {
                return found;
            }
            found.extend(typed);
        }
    }

    /// The rules of the program that move values round and by some way round
    /// leave one deeper, in cycles that read themselves through an absence
    /// test, of which reads set rules aside.
    pub fn deepening<'a>(
        entries: impl IntoIterator<Item = (&'a Entity, &'a ConceptRules)>,
        derived: &HashSet<Entity>,
    ) -> Vec<Deepening> {
        let bundles: Vec<(&Entity, &ConceptRules)> = entries.into_iter().collect();
        let (none, every) = (HashSet::new(), Reads::Every);
        Self::by_themselves(
            &Program::new(&bundles, derived, Apart::Every),
            Draw::Evaluated,
            &none,
            every,
            |graph, edges| {
                let unstratified = graph.unstratified().into_iter();
                unstratified
                    .flat_map(|at| deepening::deepening(&graph.members(at), edges.rules.iter()))
                    .collect()
            },
        )
    }

    /// What `ask` answers of the program's graph without the edges that
    /// test for absence, a keyed collection on a cycle drawn whole, as the
    /// analysis draws it.
    fn on_cycles<'a, T>(
        entries: impl IntoIterator<Item = (&'a Entity, &'a ConceptRules)>,
        derived: &HashSet<Entity>,
        ask: impl Fn(&Graph, &Edges<'_>) -> T,
    ) -> T {
        let bundles: Vec<(&Entity, &ConceptRules)> = entries.into_iter().collect();
        let (none, reads) = (HashSet::new(), Reads::Stratified);
        let program = Program::new(&bundles, derived, Apart::Every);
        Self::by_themselves(&program, Draw::Evaluated, &none, reads, ask)
    }

    /// What `ask` answers of the graph of the program's rules but those
    /// `set_aside`, as they are by themselves: a keyed collection is drawn
    /// whole only where they put it on a cycle, not where a rule set aside
    /// does.
    fn by_themselves<T>(
        program: &Program<'_, '_>,
        draw: Draw,
        set_aside: &HashSet<Entity>,
        reads: Reads,
        ask: impl Fn(&Graph, &Edges<'_>) -> T,
    ) -> T {
        let mut whole: HashSet<Entity> = HashSet::new();
        loop {
            let drawn = program.edges(&whole, draw);
            let mut edges = drawn.edges.borrow_mut();
            let every = (reads == Reads::Every || !drawn.passing.is_empty()).then(|| {
                let Edges {
                    rules,
                    selecting,
                    concluded,
                    ..
                } = &mut *edges;
                judged(rules, &drawn.passing, selecting, set_aside, concluded)
            });
            let stratified;
            let (graph, edges) = match every {
                Some(graph) if reads == Reads::Every => (graph, &*edges),
                _ => {
                    stratified = edges.clone().stratified();
                    let Edges {
                        rules,
                        selecting,
                        concluded,
                        ..
                    } = &stratified;
                    let graph = Graph::of(rules, selecting, set_aside, concluded);
                    (graph, &stratified)
                }
            };
            if edges.has_collections {
                let folded = edges.entries.on(&graph.recursive(), &program.apart);
                if !folded.is_empty() {
                    whole.extend(folded);
                    continue;
                }
            }
            return ask(&graph, edges);
        }
    }

    /// Rules to set aside of the program without those `set_aside`, for
    /// typing a relation of a cycle twice; none where none is.
    ///
    /// Where a keyed collection is whole for it, that is one rule: the first,
    /// in the order they are taken, that types one twice with those before
    /// it, which are judged by themselves. The rest are to be asked for
    /// without it, as the collection may be whole for that rule alone.
    fn typing(
        program: &Program<'_, '_>,
        set_aside: &HashSet<Entity>,
        reads: Reads,
    ) -> Vec<Quarantine> {
        let draw = Draw::Evaluated;
        let (typed, order) =
            Self::by_themselves(program, draw, set_aside, reads, |graph, edges| {
                let (rules, selecting) = (&edges.rules, &edges.selecting_typed);
                let typed = graph.typed_recursion(rules, selecting, set_aside);
                let order = match typed.is_empty() || edges.entries.whole.is_empty() {
                    true => Vec::new(),
                    false => graph.typing_in_turn(rules, selecting, set_aside),
                };
                (typed, order)
            });
        let without = |later: &[Entity]| set_aside.iter().chain(later).cloned().collect();
        let Some(rule) = closing(&order, |later| {
            let aside: HashSet<Entity> = without(later);
            Self::by_themselves(program, draw, &aside, reads, |graph, edges| {
                let twice = graph.typed_twice(&edges.rules, &edges.selecting_typed, &aside);
                !twice.is_empty()
            })
        }) else {
            return typed;
        };
        // Why, as the rules up to it say it.
        let after = order
            .iter()
            .position(|id| *id == rule)
            .map_or(0, |at| at + 1);
        let aside: HashSet<Entity> = without(&order[after..]);
        let found = Self::by_themselves(program, draw, &aside, reads, |graph, edges| {
            let typed = graph.typed_recursion(&edges.rules, &edges.selecting_typed, &aside);
            let own = typed.iter().find(|it| it.rule == rule).or(typed.first())?;
            let of = edges.rules.iter().filter(|it| it.rule() == Some(&rule));
            Some(Quarantine {
                held: held_in(&edges.rules, &rule),
                rule: rule.clone(),
                concept: of.map(|it| &it.bundle).min()?.clone(),
                reason: own.reason.clone(),
            })
        });
        found.map_or(typed, |found| vec![found])
    }

    /// [`analyze_with`](Self::analyze_with), the keyed collections in
    /// `whole` analysed as one node each and every other one by its
    /// entries, the rules `set_aside` left out. The pass says so instead
    /// where another collection is to be analysed whole, or a rule it set
    /// aside may leave one that need not be ([`Again`]). A relation typed
    /// twice is looked for over the reads evaluation makes alone.
    fn analyze_entries(
        program: &Program<'_, '_>,
        whole: &HashSet<Entity>,
        draw: Draw,
        set_aside: &[Quarantine],
    ) -> Result<(Self, bool), Again> {
        let drawn = program.edges(whole, draw);
        // With no collection whole nothing below asks the program about other
        // rules, so the pass reads the drawing itself; else it needs a copy, as
        // those questions judge the drawing's reads anew.
        let (mut held, mut copy);
        let edges: &mut Edges<'_> = match whole.is_empty() {
            true => {
                held = drawn.edges.borrow_mut();
                &mut held
            }
            false => {
                let kept = drawn.edges.borrow();
                // Each copy has the identities, not one of its own to compute.
                for rule in &kept.rules {
                    rule.rule();
                }
                copy = kept.clone();
                &mut copy
            }
        };
        let Edges {
            rules,
            selecting,
            selecting_typed,
            concluded,
            aliases,
            heads,
            entries,
            has_collections,
            has_named,
        } = edges;
        let (selecting, selecting_typed, concluded) = (&*selecting, &*selecting_typed, &*concluded);
        let (has_collections, has_named) = (*has_collections, *has_named);
        let passing = &drawn.passing;
        let typed_recursion = |rules: &[RuleEdges<'_>], graph: &Graph, aside: &HashSet<Entity>| {
            if draw == Draw::Named {
                return Vec::new();
            }
            let typed = graph.typed_recursion(rules, selecting_typed, aside);
            match typed.is_empty() || whole.is_empty() {
                true => typed,
                false => Self::typing(program, aside, Reads::Every),
            }
        };

        // Whether some node of `members`, a cycle found with `whole` whole,
        // reads itself through an absence test in the program without the
        // rules `aside`, as that program is by itself.
        let by_itself = |aside: &HashSet<Entity>, members: &HashSet<&Node>| {
            let of = |node: &Node| members.contains(&program.apart.stands(node));
            Self::by_themselves(program, draw, aside, Reads::Every, |graph, _| {
                graph.reading_themselves(of).next().is_some()
            })
        };

        // The rules that ask their own cycle what its rows do not keep, in the
        // program without the rules `aside`, as that program is by itself where
        // some collection is whole.
        let asking = |rules: &mut [RuleEdges<'_>], aside: &HashSet<Entity>| {
            if whole.is_empty() {
                let graph = judged(rules, passing, selecting, aside, concluded);
                return graph.asking(rules, aside);
            }
            Self::by_themselves(program, draw, aside, Reads::Every, |graph, edges| {
                graph.asking(&edges.rules, aside)
            })
        };

        let mut quarantined: Vec<Quarantine> = set_aside.to_vec();
        // One rule at a time, until no cycle reads a set it is still
        // deriving through a negation, an optional read or an election.
        let graph = loop {
            let aside = out_of(&quarantined);
            let graph = judged(rules, passing, selecting, &aside, concluded);
            // A keyed collection an entry of which is on a cycle is analysed
            // whole: the fixpoint evaluates a concept's rules together. No
            // rule is set aside before every such one is, as the rule that
            // closes a cycle may close it there.
            if has_collections {
                let folded = entries.on(&graph.recursive(), &program.apart);
                if !folded.is_empty() {
                    return Err(Again::Whole(folded));
                }
            }
            let Some(cycle) = graph.first_unstratified() else {
                // No cycle reads itself so; then each relation a cycle
                // concludes or reads under two types.
                let typed = typed_recursion(rules, &graph, &aside);
                if typed.is_empty() {
                    break graph;
                }
                // Without them no cycle is typed twice, and there is none
                // that was not there with them.
                quarantined.extend(typed);
                if !whole.is_empty() {
                    return Err(Again::Aside(quarantined));
                }
                break Graph::of(rules, selecting, &out_of(&quarantined), concluded);
            };
            let members: HashSet<&Node> = cycle.iter().collect();
            let live = |rule: &RuleEdges<'_>| -> Option<Entity> {
                let id = rule.rule().cloned()?;
                (!quarantined.iter().any(|set_aside| set_aside.rule == id)).then_some(id)
            };
            // The rules of the cycle that read the cycle, by the node
            // each concludes.
            let feeding: Vec<(Entity, &RuleEdges<'_>)> = rules
                .iter()
                .filter(|rule| members.contains(&rule.concept))
                .filter(|rule| {
                    rule.edges
                        .iter()
                        .any(|(target, _)| members.contains(target))
                })
                .filter_map(|rule| Some((live(rule)?, rule)))
                .collect();
            // The cycle's plainest absence test, from a rule or from a
            // concept's selecting read. The relation it reads keeps the
            // meaning it had over everything outside the cycle once the
            // rule deriving it from inside is set aside; the test's own
            // rule is set aside instead when it derives what it tests.
            let mut tests = graph.absence_tests(&members, rules, &quarantined);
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
                    rule.edges
                        .iter()
                        .enumerate()
                        .any(|(edge, (target, polarity))| {
                            *target == rule.concept
                                && polarity.tests_absence()
                                && passing
                                    .binary_search_by_key(&(*at, edge), |(at, edge, _)| {
                                        (*at, *edge)
                                    })
                                    .is_err()
                        })
                })
                .filter_map(|(_, rule)| live(rule))
                .filter(|id| {
                    // One rule of a collection that is whole for another may
                    // seem to conclude what it tests for: another entry is.
                    whole.is_empty() || program.tests_itself(id, rules, draw, &members)
                })
                .collect();
            if !alone.is_empty() {
                tests.retain(|test| test.owner.as_ref().is_some_and(|it| alone.contains(it)));
            }
            // An entry counts as its collection here and in what is preferred
            // below, so that of the rules of one loop the same goes whether the
            // collection is taken apart or not.
            let entire = |node: &Node| Node::Concept(node.concept().clone());
            let plainness = |test: &&AbsenceTest| {
                let owner = test.owner.clone();
                (test.polarity.strength(), entire(&test.target), owner)
            };
            let test = tests.iter().max_by_key(plainness);
            let target = test.as_ref().map(|test| entire(&test.target));
            let derives_it = |rule: &RuleEdges<'_>| Some(entire(&rule.concept)) == target;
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
            // By the identity alone where a rule asks what no row keeps.
            let asks = feeding.iter().any(|(_, rule)| {
                let asked = rule.source.map(unkept);
                let mut asked = asked.into_iter().flatten();
                asked.any(|unkept| members.iter().any(|node| unkept.asks_of(node)))
            });
            let preferred = |id: &Entity, rule: &RuleEdges<'_>| -> bool {
                !asks
                    && test.as_ref().is_some_and(|test| {
                        let derives = feeding.iter().any(|(owner, rule)| {
                            Some(owner) == test.owner.as_ref() && derives_it(rule)
                        });
                        if derives {
                            test.owner.as_ref() == Some(id)
                        } else {
                            derives_it(rule)
                        }
                    })
            };
            let mut candidates: Vec<&(Entity, &RuleEdges<'_>)> = feeding
                .iter()
                .filter(|(id, _)| alone.is_empty() || alone.contains(id))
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
            // Those before it are judged as they are by themselves: a
            // collection is whole for them where they put it on a cycle, not
            // where a rule after them does.
            let chosen = match alone.is_empty() {
                true if !whole.is_empty() => closing(&order, |later| {
                    let aside = aside.iter().chain(later).cloned().collect();
                    by_itself(&aside, &members)
                }),
                true => closing(&order, |later| {
                    let aside = aside.iter().chain(later).cloned().collect();
                    judged(rules, passing, selecting, &aside, concluded)
                        .reading_themselves(|node| members.contains(node))
                        .next()
                        .is_some()
                }),
                false => order.last().cloned(),
            };
            let Some(rule) = chosen else {
                // A cycle with no rule to set aside: it stays, and its
                // absence tests are reported.
                let typed = typed_recursion(rules, &graph, &aside);
                if typed.is_empty() {
                    break graph;
                }
                quarantined.extend(typed);
                if !whole.is_empty() {
                    return Err(Again::Aside(quarantined));
                }
                continue;
            };
            // What a rule gathers it reads by a step nothing stores: the rule
            // is said to gather what the step does.
            let gathers = test.filter(|test| test.target.is_step()).and_then(|read| {
                let all = tests.iter().filter(|test| !test.target.is_step());
                let all = all.filter(|test| test.polarity == Polarity::Aggregating);
                Some((read.owner.clone(), all.max_by_key(plainness)?))
            });
            let tested = match gathers {
                Some((by, all)) => Some((by, all)),
                None => test.map(|test| (test.owner.clone(), test)),
            };
            let tested = tested.and_then(|(by, test)| {
                Some(Tested {
                    absence: test.polarity.absence()?,
                    by,
                    target: test.target.shown(),
                })
            });
            let stored = cycle.iter().filter(|node| !node.is_step());
            let mut cycle: Vec<Entity> = stored.map(Node::shown).collect();
            cycle.sort();
            cycle.dedup();
            // A rule that asks its own cycle what no row keeps is named for it,
            // whatever else of the cycle tests for absence.
            // Where it asks nothing, the first to with the rules up to it.
            let asking = asks.then_some(()).and_then(|()| {
                let mut found = graph.asking(rules, &aside);
                found.retain(|it| it.rule == rule);
                if !found.is_empty() || !alone.is_empty() {
                    return found.pop();
                }
                let after = order.iter().position(|id| *id == rule);
                let later = &order[after.map_or(0, |at| at + 1)..];
                let aside = aside.iter().chain(later).cloned().collect();
                let mut found = asking(rules, &aside).into_iter();
                found.find(|it| order.contains(&it.rule))
            });
            quarantined.push(Quarantine {
                held: held_in(rules, &rule),
                concept: held_for(rules, &rule),
                reason: match asking {
                    Some(asking) => asking.reason(Some(&rule)),
                    None => QuarantineReason::Cycle { cycle, tested },
                },
                rule,
            });
            if !whole.is_empty() {
                return Err(Again::Aside(quarantined));
            }
        };

        // A concept is recursive when its component has more than
        // one member, or when it has a self-edge.
        let recursive = graph.recursive();
        let loops = graph.entry_loops(&recursive);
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

        // A keyed collection is recursive where one of its entries is.
        let recursive: HashSet<Entity> = recursive
            .into_iter()
            .map(|node| match node {
                Node::Concept(entity) | Node::Any(entity) => entity,
                Node::Entry { collection, .. } => collection,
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

        let heads = heads.of_nodes(&recursive);

        let mut waited = HashMap::new();
        if rules.iter().any(waits) {
            let first = first_installs(rules);
            for rule in rules.iter().filter(|rule| waits(rule)) {
                if let Some(id) = rule.rule() {
                    waited.insert(id.clone(), in_force_since(rule, &first));
                }
            }
        }
        // An analysis with reads by name asks for its drawings again.
        let aliases = match has_named {
            true => aliases.clone(),
            false => take(aliases),
        };
        let analysis = ProgramAnalysis {
            edges,
            aliases,
            recursive,
            component,
            absences,
            quarantined,
            waited,
            violations,
            loops,
            // The caller's, which it gives the analysis it keeps.
            derived: HashSet::new(),
            heads,
        };
        Ok((analysis, has_named))
    }

    /// What yields the rows of a read of `query`.
    pub(crate) fn yielding(&self, query: &ConceptQuery) -> Yielded {
        let key = query
            .predicate
            .attribute_field()
            .and_then(|(name, _)| query.terms.get(&The::key_operand(name)));
        self.yielded(&query.predicate, key)
    }

    /// What yields the rows of a read of `concept`, at `key` where it is a
    /// keyed collection.
    pub(crate) fn yielded(&self, concept: &ConceptDescriptor, key: Option<&Term<Any>>) -> Yielded {
        let node = Self::node(concept);
        let node = self.key(&node);
        if !self.recursive.contains(node) {
            return Yielded::TopDown;
        }
        let Some(loops) = self.loops.get(node) else {
            let on = self.component.get(node);
            return on.map_or(Yielded::TopDown, |on| Yielded::By(*on));
        };
        match (Entries::entry(concept, key), loops.whole) {
            (Some(entry), _) => {
                let on = loops.of(&entry, node);
                on.map_or(Yielded::TopDown, Yielded::By)
            }
            (None, Some(whole)) => Yielded::By(whole),
            (None, None) => Yielded::InPart(loops.all()),
        }
    }

    /// Whether `rule`, of a concept the cycle `on` reads or concludes, is on
    /// the cycle: of the rules of a keyed collection, those that conclude an
    /// entry on it.
    pub(crate) fn is_on(&self, rule: &DeductiveRule, on: usize) -> bool {
        let Some((loops, entry)) = self.entry_of(rule) else {
            return true;
        };
        match entry {
            Node::Entry { key, .. } => loops.entries.get(&key) == Some(&on),
            _ => loops.any == Some(on),
        }
    }

    /// Whether the cycle `on` reads what `rule`, which is not on it,
    /// concludes together with what is: an entry beside those concluded at a
    /// key a rule of the cycle binds, any entry where the cycle reads the
    /// collection whole, and what is concluded at a key the rule binds.
    pub(crate) fn is_read_with(&self, rule: &DeductiveRule, on: usize) -> bool {
        self.entry_of(rule).is_some_and(|(loops, entry)| {
            let whole = loops.any == Some(on) || loops.whole == Some(on);
            (whole || matches!(entry, Node::Any(_))) && loops.read.contains(&(on, entry))
        })
    }

    /// Whether some keyed collection is taken apart by its entries.
    pub(crate) fn takes_apart(&self) -> bool {
        !self.loops.is_empty()
    }

    /// The node of the entries `rule` concludes, and the cycles of their
    /// collection, where it concludes entries of one that is on some.
    fn entry_of(&self, rule: &DeductiveRule) -> Option<(&EntryLoops, Node)> {
        if !self.takes_apart() {
            return None;
        }
        let collection = Entries::keyed(rule.conclusion())?;
        let loops = self.loops.get(&collection)?;
        let key = rule.origin().and_then(|origin| origin.key.as_ref());
        let node = match Entries::entry(rule.conclusion(), key) {
            Some(key) => Node::Entry { collection, key },
            None => Node::Any(collection),
        };
        Some((loops, node))
    }

    /// Whether the cycle `on` yields the entry at the text `key` of the
    /// collection of `concept`.
    pub(crate) fn yields(&self, concept: &ConceptDescriptor, key: &str, on: usize) -> bool {
        let key = Term::<Any>::Constant(crate::Value::String(key.to_string()));
        self.yielded(concept, Some(&key)) == Yielded::By(on)
    }

    /// The entries of keyed collections the cycle `on` goes through, sorted:
    /// each concluded at a text key by its relation, and those concluded at a
    /// key a rule binds by their collection.
    pub(crate) fn entries_on(&self, on: usize) -> Vec<Entity> {
        let mut entries = Vec::new();
        for (collection, loops) in &self.loops {
            let named = loops.entries.iter().filter(|(_, cycle)| **cycle == on);
            entries.extend(named.map(|(entry, _)| entry.clone()));
            entries.extend(
                loops
                    .any
                    .filter(|any| *any == on)
                    .map(|_| collection.clone()),
            );
        }
        entries.sort();
        entries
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

    /// Whether `rule` asks of a relation it reads what the rows of a cycle do
    /// not keep, were the rule one of the cycle's ([`QuarantineReason::Unkept`]).
    pub fn asks(rule: &DeductiveRule) -> bool {
        !unkept(rule).is_empty()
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
        // What the rule gathers is read by it.
        let gathered = || {
            let steps = rule.steps().iter();
            steps.flat_map(|step| step.analysis().premises())
        };
        for premise in rule.analysis().premises().chain(gathered()) {
            naming.reads(premise);
        }
        naming.list_without_steps(needed);
        let read = settle(naming.list, needed);
        let mut testing = Testing::of(rule);
        for (index, premise) in rule.analysis().premises().enumerate() {
            let tests = tests(rule, index, premise);
            testing.premise(premise, tests);
            if tests {
                naming.reads(premise);
            }
        }
        // A gather is of all there is, so whatever one reads tests for absence.
        for premise in gathered() {
            naming.reads(premise);
        }
        naming.list_without_steps(read);
        settle(list, read);
        RuleNames {
            names: list.drain(..).collect(),
            concluded,
            needed,
            read,
            builds: deepening::builds(rule),
            testing,
            asks: Self::asks(rule),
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
            Premise::Assert(Proposition::Concept(read))
            | Premise::Unless(Negation(Proposition::Concept(read))) => {
                matches!(read_key(read), By::Relation)
            }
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

    /// Whether a read of `concept`, which is on a cycle, may find what a rule
    /// of it concludes: one naming a layer no rule concludes in reads what is
    /// stored there, and is on no cycle.
    pub(crate) fn reaches(&self, concept: &ConceptDescriptor) -> bool {
        self.heads.reach(concept)
    }

    /// Since which install the rule `rule`, installed at `installed`, is in
    /// force: from then, or from when a rule deriving a relation it needs
    /// derived was installed, where that is later.
    pub fn in_force_since<'s>(&'s self, rule: &Entity, installed: &'s Installed) -> &'s Installed {
        self.waited.get(rule).unwrap_or(installed)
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
            .any(|node| self.recursive.contains(node.concept()))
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
            .compile_unstored()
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

        let unfolded = HashSet::new();
        let mut entries = Entries::new(&unfolded);
        let none = Apart::These(BTreeSet::new());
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
            .map(|(target, _)| target.clone())
            .collect();
        assert_eq!(
            whole_targets,
            BTreeSet::from([entry_b.clone(), entry_c.clone(), any.clone()])
        );

        // `on()` folds the collection when its whole node, any node, or an
        // entry node is recursive, and never for a plain relation node.
        assert_eq!(
            entries.on(&HashSet::from([Node::Concept(whole.clone())]), &none),
            HashSet::from([whole.clone()])
        );
        assert_eq!(
            entries.on(&HashSet::from([any.clone()]), &none),
            HashSet::from([whole.clone()])
        );
        assert_eq!(
            entries.on(&HashSet::from([entry_b.clone()]), &none),
            HashSet::from([whole.clone()])
        );
        assert!(
            entries
                .on(&HashSet::from([Node::Concept(on("app.list/b"))]), &none)
                .is_empty(),
            "a plain relation node alone never folds the collection"
        );

        // Once folded into `whole`, `Entries` creates no entry/any nodes
        // and records nothing in `concluded`, so `on()` returns empty and
        // the fold loop terminates.
        let folded = HashSet::from([whole.clone()]);
        let after_fold = Entries::new(&folded);
        assert!(after_fold.wholes().is_empty());
        assert!(
            after_fold
                .on(&HashSet::from([Node::Concept(whole.clone())]), &none)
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

    /// A long rule whose keys are tied to one another by its premises is
    /// analysed in a time that follows the square of its length at most: four
    /// times as long takes nearer the sixteen of that than the sixty-four a
    /// pass over every premise for every key of every read takes. A peer
    /// writes such a rule, and a plain query waits for it.
    ///
    /// Native only: it reads the clock, which a browser's worker answers
    /// coarsely. The web run of
    /// `it_keeps_a_rule_that_rewrites_an_entry_it_names_by_a_premise` covers
    /// what equated keys mean there.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn it_analyses_a_long_rule_of_equated_keys_in_little_time() {
        use dialog_common::time::Instant;

        let list = serde_json::json!({
            "with": { "is": { "the": { "domain": "app.list", "keyed": "dictionary" }, "as": "text:" } }
        });
        let named = |name: &str, at: usize| var(&format!("{name}{at}"));
        let analysed = |count: usize| {
            let reads = (0..count).map(|at| {
                serde_json::json!({ "assert": list, "where": { "this": var("this"), "is": named("v", at), "is/key": named("k", at) } })
            });
            let ties = (0..count).map(|at| {
                let next = if at + 1 == count { var("is/key") } else { named("k", at + 1) };
                serde_json::json!({ "assert": "==", "where": { "this": named("k", at), "is": next } })
            });
            let head = serde_json::json!({ "assert": "==", "where": { "this": var("is"), "is": var("v0") } });
            let when: Vec<_> = reads.chain(ties).chain([head]).collect();
            let rule = serde_json::json!({ "deduce": list, "when": when });
            let rule = serde_json::from_value::<DeductiveRuleDescriptor>(rule).expect("a rule");
            let rule = rule.compile().expect("compiles");
            (0..3)
                .map(|_| {
                    let mut registry = RuleRegistry::new();
                    registry.register(rule.clone()).expect("registered");
                    let start = Instant::now();
                    registry.analysis().expect("analysed");
                    start.elapsed()
                })
                .min()
                .expect("a time")
        };
        let (few, many) = (analysed(50), analysed(200));
        assert!(many < few * 32, "50 in {few:?}, 200 in {many:?}");
    }

    /// A rule that rewrites the entry it reads is kept however it says which
    /// entry that is, in its head and in its read: by the text, or by a
    /// variable a premise equates with the text.
    #[dialog_common::test]
    fn it_keeps_a_rule_that_rewrites_an_entry_it_names_by_a_premise() {
        let list = serde_json::json!({
            "with": { "is": { "the": { "domain": "app.list", "keyed": "dictionary" }, "as": "text:" } }
        });
        let equal = |this: &str, is: serde_json::Value| serde_json::json!({ "assert": "==", "where": { "this": var(this), "is": is } });
        for (key, is) in [
            (text("a"), text("a")),
            (var("is/key"), text("a")),
            (var("other"), text("a")),
            (var("k"), var("k")),
            (var("k"), var("other")),
        ] {
            let rule = serde_json::json!({
                "deduce": list,
                "when": [
                    { "assert": list, "where": { "this": var("this"), "is": text("open"), "is/key": key } },
                    equal("is", text("shut")),
                    equal("is/key", is.clone()),
                    equal("other", if is == var("other") { key.clone() } else { text("a") })
                ]
            });
            let rule = serde_json::from_value::<DeductiveRuleDescriptor>(rule).expect("a rule");
            let mut registry = RuleRegistry::new();
            registry
                .register(rule.compile().expect("compiles"))
                .expect("registered");
            let analysis = registry.analysis().expect("analysed");
            assert!(
                analysis.quarantined().is_empty(),
                "read at {key}, concluded at {is}"
            );
        }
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

    /// A read of the facts of a relation of `?list` that a rule deduced, as
    /// `?item`: one that reads a cycle it is on as an absence test does.
    fn deduced(relation: &str) -> serde_json::Value {
        let mut read = fact(relation, "list", var("item"));
        read["where"]["deduced"] = true.into();
        read
    }

    /// A random rule that concludes one of three entries of a keyed
    /// collection, entries at a key it binds, or one of three relations, and
    /// reads one or two of those entries, the collection whole or the
    /// relations, some of them under `unless`, for deduced facts alone or for
    /// the greatest value.
    fn drawn(draw: &mut impl FnMut(usize) -> usize) -> DeductiveRule {
        let mut when = vec![fact("base/item", "list", var("item"))];
        let mut unless = Vec::new();
        for at in 0..1 + draw(2) {
            let item = var("item");
            let place = draw(7);
            // A read by key is no one premise to negate: the entry is tested
            // for as the relation it is.
            if draw(3) == 0 && place != 3 {
                let relation = match place {
                    at @ 0..=2 => ["app.list/x", "app.list/y", "app.list/z"][at],
                    at => ["r/a", "r/b", "r/c"][at - 4],
                };
                unless.push(fact(relation, "list", item));
                continue;
            }
            if draw(4) == 0 && place != 3 {
                when.push(match place {
                    at @ 0..=2 => deduced(["app.list/x", "app.list/y", "app.list/z"][at]),
                    at => serde_json::json!({
                        "assert": { "with": { "v": { "the": (["r/a", "r/b", "r/c"][at - 4]), "pick": "max" } } },
                        "where": { "this": (var("list")), "v": item }
                    }),
                });
                continue;
            }
            when.push(match place {
                at @ 0..=2 => entry(text(["x", "y", "z"][at])),
                3 => entry(var(["one", "other"][at])),
                at => fact(["r/a", "r/b", "r/c"][at - 4], "list", item),
            });
        }
        let keyed = |key: serde_json::Value| {
            serde_json::json!({
                "attribute": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
                "of": var("list"),
                "key": key,
                "is": var("item")
            })
        };
        let head = match draw(7) {
            at @ 0..=2 => keyed(text(["x", "y", "z"][at])),
            3 => {
                when.push(fact("base/key", "list", var("k")));
                keyed(var("k"))
            }
            at => serde_json::json!({
                "attribute": { "the": (["r/a", "r/b", "r/c"][at - 4]), "cardinality": "many" },
                "of": var("list"),
                "is": var("item")
            }),
        };
        let mut rule = serde_json::json!({ "deduce": [head], "when": when });
        if !unless.is_empty() {
            rule["unless"] = unless.into();
        }
        serde_json::from_value::<DeduceDescriptor>(rule)
            .expect("a rule")
            .compile()
            .expect("the rule compiles")
    }

    /// The analysis of `rules`, installed one after another, or `None` where
    /// they are refused together.
    fn analysed(rules: &[DeductiveRule]) -> Option<ProgramAnalysis> {
        let (bundles, derived) = bundled(rules)?;
        Some(ProgramAnalysis::analyze_with(&bundles, derived))
    }

    /// The rules, by the concept each is held for, and what they derive.
    fn bundled(
        rules: &[DeductiveRule],
    ) -> Option<(BTreeMap<Entity, ConceptRules>, HashSet<Entity>)> {
        let heads: Vec<_> = (rules.iter())
            .map(|rule| rule.heads().expect("its heads").remove(0))
            .collect();
        let on = |field: &ConceptFieldDescriptor| {
            Reach::of(field.the()).on_entity().expect("a relation")
        };
        let derived: HashSet<Entity> = heads.iter().map(|head| on(&head.field)).collect();
        let reads = |the: &The| {
            let on = Reach::of(the).on_entity();
            on.is_some_and(|on| derived.contains(&on))
        };
        let mut bundles: BTreeMap<Entity, ConceptRules> = BTreeMap::new();
        for ((rule, head), at) in rules.iter().zip(&heads).zip(0..) {
            let read = head.rule.reading_derived(&reads).ok()?;
            let bundle = (bundles.entry(on(&head.field)))
                .or_insert_with(|| ConceptRules::new(head.rule.conclusion()));
            let head = read.unwrap_or_else(|| head.rule.clone());
            bundle.install_head(head, Installed::Registered(at), rule);
        }
        Some((bundles, derived))
    }

    /// Whether each of `rules`, installed one after another, is set aside,
    /// or `None` where they are refused together.
    fn verdicts(rules: &[DeductiveRule]) -> Option<Vec<bool>> {
        let analysis = analysed(rules)?;
        let aside = analysis.quarantined();
        let goes = |rule: &DeductiveRule| {
            let id = rule.this();
            aside
                .iter()
                .any(|it| it.held.contains(&id) || it.rule == id)
        };
        let verdicts: Vec<bool> = rules.iter().map(goes).collect();
        assert_eq!(aside.is_empty(), !verdicts.contains(&true), "{aside:?}");
        Some(verdicts)
    }

    /// Some of the rules that go of `rules`, but not all, that stand beside
    /// those that stay: then the rest would have been enough.
    fn gone_for_nothing(rules: &[DeductiveRule]) -> Option<Vec<usize>> {
        let goes = verdicts(rules).expect("they stand");
        let gone: Vec<usize> = (0..rules.len()).filter(|at| goes[*at]).collect();
        let back = (1..1usize << gone.len()).map(|some| -> Vec<usize> {
            let picked = gone.iter().enumerate();
            picked
                .filter(|(bit, _)| some >> bit & 1 == 1)
                .map(|(_, at)| *at)
                .collect()
        });
        back.into_iter().find(|back| {
            let beside: Vec<DeductiveRule> = (rules.iter().enumerate())
                .filter(|(at, _)| !goes[*at] || back.contains(at))
                .map(|(_, rule)| rule.clone())
                .collect();
            !verdicts(&beside).expect("they stand").contains(&true)
        })
    }

    /// As [`drawn`], but of rules that type what they conclude and read and
    /// test for nothing: a relation's or a collection's values as whole
    /// numbers, as floats, or neither.
    fn drawn_typed(draw: &mut impl FnMut(usize) -> usize) -> DeductiveRule {
        let typed = |attribute: serde_json::Value, draw: &mut dyn FnMut(usize) -> usize| {
            let mut attribute = attribute;
            attribute["cardinality"] = "many".into();
            if let Some(kind) = [None, Some("natural:"), Some("float:")][draw(3)] {
                attribute["as"] = kind.into();
            }
            attribute
        };
        let list = serde_json::json!({ "the": { "domain": "app.list", "keyed": "dictionary" } });
        let relation = |at: usize| serde_json::json!({ "the": (["r/a", "r/b", "r/c"][at - 4]) });
        let mut when = vec![
            fact("base/item", "list", var("item")),
            fact("base/key", "list", var("k")),
        ];
        for at in 0..1 + draw(2) {
            let read = var(["one", "other"][at]);
            when.push(match draw(7) {
                key @ 0..=2 => serde_json::json!({
                    "assert": { "with": { "v": (typed(list.clone(), draw)) } },
                    "where": { "this": (var("list")), "v": read, "v/key": (text(["x", "y", "z"][key])) }
                }),
                3 => serde_json::json!({
                    "assert": { "with": { "v": (typed(list.clone(), draw)) } },
                    "where": { "this": (var("list")), "v": read, "v/key": (var("any")) }
                }),
                at => serde_json::json!({
                    "assert": { "with": { "v": (typed(relation(at), draw)) } },
                    "where": { "this": (var("list")), "v": read }
                }),
            });
        }
        let of = var("list");
        let is = var("item");
        let head = match draw(7) {
            at @ 0..=2 => serde_json::json!({
                "attribute": (typed(list, draw)), "of": of, "is": is, "key": (text(["x", "y", "z"][at]))
            }),
            3 => serde_json::json!({
                "attribute": (typed(list, draw)), "of": of, "is": is, "key": (var("k"))
            }),
            at => {
                serde_json::json!({ "attribute": (typed(relation(at), draw)), "of": of, "is": is })
            }
        };
        serde_json::from_value::<DeduceDescriptor>(
            serde_json::json!({ "deduce": [head], "when": when }),
        )
        .expect("a rule")
        .compile()
        .expect("the rule compiles")
    }

    /// Asserts over `programs` random programs of rules `drawn` gives that
    /// the verdict on each rule is the same whatever is installed after it,
    /// and that at least `least` of them set some rule aside.
    fn judged_once(
        programs: usize,
        least: usize,
        drawn: impl Fn(&mut dyn FnMut(usize) -> usize) -> DeductiveRule,
    ) {
        let mut seed = 1825u64;
        let mut draw = |below: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % below as u64) as usize
        };
        let (mut wrong, mut set_aside) = (Vec::new(), 0);
        let mut for_nothing = Vec::new();
        for program in 0..programs {
            let mut rules: Vec<DeductiveRule> = Vec::new();
            for _ in 0..3 + draw(3) {
                let rule = drawn(&mut draw);
                if rules.iter().any(|held| held.this() == rule.this()) {
                    continue;
                }
                // One that negates what it concludes is refused by itself.
                rules.push(rule);
                if verdicts(&rules).is_none() {
                    rules.pop();
                }
            }
            let mut before: Vec<bool> = Vec::new();
            for upto in 1..=rules.len() {
                let mut now = verdicts(&rules[..upto]).expect("they stand");
                if let Some(nothing) = gone_for_nothing(&rules[..upto]) {
                    for_nothing.push((program, now.clone(), nothing));
                }
                let last = now.pop();
                if now != before {
                    wrong.push((program, before, now));
                    before = vec![true];
                    break;
                }
                before.extend(last);
            }
            set_aside += usize::from(before.contains(&true));
        }
        assert!(set_aside >= least, "{set_aside} programs set a rule aside");
        assert!(
            for_nothing.is_empty(),
            "gone for nothing in {}: {for_nothing:?}",
            for_nothing.len()
        );
        assert!(
            wrong.is_empty(),
            "{} of {set_aside} programs: {wrong:?}",
            wrong.len()
        );
    }

    /// The verdict on a rule is the same whatever is installed after it: of
    /// the rules that do not stand together the last installed goes, also
    /// where they meet in a keyed collection that is analysed whole for the
    /// last of them alone (#1825).
    #[dialog_common::test]
    fn it_judges_no_rule_again_for_one_installed_after_it() {
        judged_once(2_000, 250, |mut draw| drawn(&mut draw));
    }

    /// A rule of a collection that tests another entry of it, here by asking
    /// for deduced facts alone, tests for nothing it concludes: the later rule, which
    /// reads the collection whole and closes the cycle, is the one that goes.
    #[dialog_common::test]
    fn it_keeps_a_rule_that_tests_another_entry_of_its_collection() {
        let tests = concluding(text("y"), vec![deduced("app.list/x")]);
        let closes = concluding(text("x"), vec![entry(var("any"))]);
        assert_eq!(verdicts(&[tests, closes]), Some(vec![false, true]));
    }

    /// [`concluding`], with what the rule negates.
    fn concluding_unless(
        key: serde_json::Value,
        when: Vec<serde_json::Value>,
        unless: Vec<serde_json::Value>,
    ) -> DeductiveRule {
        let rule = serde_json::json!({
            "deduce": [{
                "attribute": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
                "of": var("list"),
                "key": key,
                "is": var("item")
            }],
            "when": when,
            "unless": unless
        });
        serde_json::from_value::<DeduceDescriptor>(rule)
            .expect("a rule")
            .compile()
            .expect("the rule compiles")
    }

    /// Every order of the first `count` numbers.
    fn orders(count: usize) -> Vec<Vec<usize>> {
        let Some(last) = count.checked_sub(1) else {
            return vec![Vec::new()];
        };
        let shorter = orders(last).into_iter();
        shorter
            .flat_map(|order| {
                (0..=last).map(move |at| {
                    let mut order = order.clone();
                    order.insert(at, last);
                    order
                })
            })
            .collect()
    }

    /// Where a rule of a keyed collection is on a cycle of its entries and asks
    /// one of them what no row keeps, the last installed of the cycle goes, and
    /// no other. The report names the rule that asks. One that asks from beside
    /// the cycle is of no cycle, and all of them stay.
    #[dialog_common::test]
    fn it_sets_aside_the_last_installed_of_a_rule_that_asks_an_entry_and_its_cycle() {
        let base = concluding(text("x"), vec![fact("base/item", "list", var("item"))]);
        let on = concluding(text("y"), vec![entry(text("x"))]);
        let of_cause = |the: &str| {
            let mut read = fact(the, "list", var("item"));
            read["where"]["cause"] = var("cause");
            let mut beside = fact("base/item", "list", var("other"));
            beside["where"]["cause"] = var("cause");
            vec![read, beside]
        };
        // By the two entries the rule that asks is of no cycle, and stays. By the
        // whole collection `x` reads the entry of the rule that asks, which is on
        // the cycle then: with what derives `y` where it asks `y`, and without
        // it where it asks `x`.
        for (back, whole) in [(entry(text("y")), false), (entry(var("any")), true)] {
            let back = concluding(text("x"), vec![back]);
            for (what, asks, needs) in [
                (
                    "an entry of its own, deduced",
                    concluding(text("z"), vec![deduced("app.list/x")]),
                    &[2usize, 3][..],
                ),
                (
                    "an entry of its own, cause",
                    concluding(text("z"), of_cause("app.list/y")),
                    &[1, 2, 3],
                ),
            ] {
                let needs = if whole { needs } else { &[] };
                let rules = [&base, &on, &back, &asks];
                for order in orders(rules.len()) {
                    let program: Vec<DeductiveRule> =
                        order.iter().map(|at| rules[*at].clone()).collect();
                    let analysis = analysed(&program).expect("they stand");
                    let aside = analysis.quarantined();
                    let Some(last) = order.iter().rfind(|at| needs.contains(at)) else {
                        assert!(aside.is_empty(), "{what}, {order:?}: {aside:?}");
                        continue;
                    };
                    let last = rules[*last];
                    let asked_by = match last.this() == asks.this() {
                        true => vec![],
                        false => vec![asks.this()],
                    };
                    assert!(
                        matches!(
                            aside,
                            [Quarantine {
                                held,
                                reason: QuarantineReason::Unkept { by, .. },
                                ..
                            }] if *held == [last.this()] && *by == asked_by
                        ),
                        "{what}, {order:?}: {aside:?}"
                    );
                }
            }
        }
    }

    /// A rule that asks an entry goes for no cycle that does not stand by
    /// itself: with a rule of it set aside there is none, and the rule answers.
    #[dialog_common::test]
    fn it_keeps_a_rule_that_asks_an_entry_of_a_cycle_that_does_not_stand() {
        let base = concluding(text("x"), vec![fact("base/item", "list", var("item"))]);
        let derives = deriving("c/n", vec![entry(text("y"))]);
        let closes = concluding_unless(
            text("y"),
            vec![entry(text("x"))],
            vec![fact("c/n", "list", var("item"))],
        );
        for asks in [
            deriving("z/o", vec![deduced("app.list/x")]),
            concluding(text("z"), vec![deduced("app.list/x")]),
            concluding(text("z"), vec![deduced("app.list/y")]),
        ] {
            let rules = [&base, &derives, &closes, &asks];
            for order in orders(rules.len()) {
                let program: Vec<DeductiveRule> =
                    order.iter().map(|at| rules[*at].clone()).collect();
                let gone = verdicts(&program).expect("they stand");
                let gone: Vec<usize> = order
                    .into_iter()
                    .zip(gone)
                    .filter_map(|(rule, gone)| gone.then_some(rule))
                    .collect();
                assert!(matches!(gone[..], [1 | 2]), "{asks}: {gone:?} go");
            }
        }
    }

    /// A keyed collection on a cycle is analysed whole where that sets no rule
    /// aside, else no rule goes but those that go where every collection is
    /// taken apart, whatever order the rules came in.
    #[dialog_common::test]
    fn it_takes_a_collection_apart_only_where_whole_it_costs_a_rule() {
        let mut seed = 2562u64;
        let mut draw = |below: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % below as u64) as usize
        };
        let (mut whole, mut apart) = (0, 0);
        for _ in 0..4_000 {
            let typed = draw(2) == 0;
            let rules: Vec<DeductiveRule> = (0..3 + draw(4))
                .map(|_| match typed {
                    true => drawn_typed(&mut draw),
                    false => drawn(&mut draw),
                })
                .collect();
            let Some((bundles, derived)) = bundled(&rules) else {
                continue;
            };
            let held: Vec<(&Entity, &ConceptRules)> = bundles.iter().collect();
            let taking = |apart| {
                let program = Program::new(&held, &derived, apart);
                ProgramAnalysis::judging(&program)
            };
            let folded = taking(Apart::These(BTreeSet::new()));
            let every = taking(Apart::Every);
            let chosen = ProgramAnalysis::analyze_with(&bundles, derived.clone());
            assert_eq!(out_of(&chosen.quarantined), out_of(&every.quarantined));
            let costs = out_of(&folded.quarantined) != out_of(&every.quarantined);
            if !costs {
                assert!(chosen.loops.is_empty(), "taken apart for nothing");
                assert_eq!(chosen.quarantined, folded.quarantined);
                whole += usize::from(!every.loops.is_empty());
                continue;
            }
            apart += 1;
        }
        assert!(whole > 100 && apart > 100, "{whole} whole, {apart} apart");
    }

    /// The same of rules that type a relation of their cycle twice.
    #[dialog_common::test]
    fn it_judges_no_type_again_for_a_rule_installed_after_it() {
        judged_once(2_000, 100, |mut draw| drawn_typed(&mut draw));
    }

    /// How often the analysis of `rules` draws the program's edges, and how
    /// often it judges a graph of them; `aside` of the rules are set aside.
    fn worked(rules: &[DeductiveRule], aside: usize) -> (usize, usize) {
        WORK.set((0, 0));
        let verdicts = verdicts(rules).expect("they stand");
        assert_eq!(verdicts.iter().filter(|it| **it).count(), aside);
        WORK.get()
    }

    /// Rules a peer wrote, each closing a cycle of its own through one
    /// collection. The program is drawn twice however many they are, and what
    /// is judged grows as they do, but for the halves each is searched for by.
    /// Where each has a collection of its own, that is whole without the
    /// others, so the program is drawn once for each. It is judged once more
    /// with every collection taken apart.
    #[dialog_common::test]
    fn it_draws_a_program_no_oftener_for_the_rules_it_sets_aside() {
        // `b{n}` from `x` unless `c/n{n}` says it, and `c/n{n}` from any entry.
        let made = |rule: serde_json::Value| {
            let rule = serde_json::from_value::<DeduceDescriptor>(rule).expect("a rule");
            rule.compile().expect("the rule compiles")
        };
        let pairs =
            |pairs: usize, each: bool| -> Vec<DeductiveRule> {
                (0..pairs)
                .flat_map(|n| {
                    let list = serde_json::json!({
                        "the": {
                            "domain": if each { format!("app.list{n}") } else { "app.list".into() },
                            "keyed": "dictionary"
                        },
                        "cardinality": "many"
                    });
                    let entry = |key: serde_json::Value| serde_json::json!({
                        "assert": list,
                        "where": { "of": var("list"), "is": var("item"), "key": key }
                    });
                    let relation = format!("c/n{n}");
                    let tests = made(serde_json::json!({
                        "deduce": [{
                            "attribute": list, "of": var("list"), "is": var("item"),
                            "key": text(&format!("b{n}"))
                        }],
                        "when": [entry(text("x"))],
                        "unless": [fact(&relation, "list", var("item"))]
                    }));
                    let derives = made(serde_json::json!({
                        "deduce": [{
                            "attribute": { "the": relation, "cardinality": "many" },
                            "of": var("list"), "is": var("item")
                        }],
                        "when": [entry(var("any"))]
                    }));
                    [tests, derives]
                })
                .collect()
            };
        // Each reads any entry, its own among them, and whether `x` is
        // deduced. No rule concludes `x`, so each stands.
        let lone = |rules: usize| -> Vec<DeductiveRule> {
            (0..rules)
                .map(|n| {
                    let reads = vec![entry(var("any")), deduced("app.list/x")];
                    concluding(text(&format!("b{n}")), reads)
                })
                .collect()
        };
        for n in [8usize, 64] {
            let halves = n.ilog2() as usize;
            for (rules, aside, drawings, judgements) in [
                (pairs(n, false), n, 2, 2 * n * (7 + halves)),
                (pairs(n, true), n, n + 1, 8 * n),
                (lone(n), 0, 2, 4 * n + 6),
            ] {
                let (drawn, judged) = worked(&rules, aside);
                assert!(
                    drawn <= drawings && judged <= judgements,
                    "{aside} of {n} set aside: {drawn} drawings of {drawings}, {judged} graphs of {judgements}"
                );
            }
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
    /// `y/w` from `x/v` as text (R2). Its cycle concludes `x/v` under two
    /// types: in whatever order the rules are registered, those that give the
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
            (vec![&i1, &i2, &r, &t, &r2], vec![&t]),
            (vec![&i2, &r, &r2, &i1, &t], vec![&t]),
            // R closes the cycle over both T and I2, and I1 is no more
            // than I2: without R they type no cycle.
            (vec![&t, &i1, &i2, &r], vec![&r]),
            // R2 closes a cycle that concludes integers alone: that it reads
            // texts gives the relation no second type, and T does.
            (vec![&i2, &r2, &r, &i1, &t], vec![&t]),
            // T, then the cycle: I2 closes it, through R2 and through R.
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

        // What a premise reads gives the relation no type.
        let float = copy("y/w", None, "x/v", Some("float:"));
        assert!(set_aside(&[&i2, &r, &r2, &float]).is_empty());
        // An integer and a float on one cycle are two types.
        let floats = copy("x/v", Some("float:"), "x/f", Some("float:"));
        let quarantined = set_aside(&[&i2, &r, &floats]);
        let found: Vec<Entity> = quarantined.iter().map(|q| q.rule.clone()).collect();
        assert_eq!(found, vec![floats.this()]);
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
