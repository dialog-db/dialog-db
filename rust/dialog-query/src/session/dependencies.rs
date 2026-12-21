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
//! only when the rule decides on the value read (see [`decides`]): a
//! rule passing the value along reads every candidate the fixpoint
//! derives, and its readers elect the newest at the exit, so the
//! component stays positive.
//!
//! A merge of rule sets each fine on its own can close a cycle through
//! an absence test, so it is never refused at install: the analysis
//! *quarantines* a rule of the cycle instead
//! ([`ProgramAnalysis::quarantined`]), and evaluation leaves it out.
//! The rule chosen is the one of the cycle installed last
//! ([`Installed`]): every read was well defined before it arrived.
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
use crate::concept::query::{ConceptQuery, ConceptRules, Installed};
use crate::constraint::Constraint;
use crate::error::EvaluationError;
use crate::negation::Negation;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::{Selected, Shaped};
use crate::rule::deductive::DeductiveRule;
use crate::rule::statement::{Reach, on_entity};
use crate::term::Term;
use crate::types::{Any, Type};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::iter;

/// What separates a typed node's relation from its type
/// ([`ProgramAnalysis::node`]): `on:<domain>/<name>@<code>`, the code the
/// type's number in the value encoding ([`Type`] as `u8`), spelled in
/// decimal: short, since a node is spelled for every read the analysis
/// and the fixpoint meet. A relation's domain and name hold no `@` (a
/// symbol is lowercase letters, digits, `-` and `.`; a position is ASCII
/// alphanumeric). Every byte of the node is one an entity keeps as
/// written, so it is taken without a URL parse, as an `on:` entity is.
const TYPED: &str = "@";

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
            Polarity::Electing { .. } | Polarity::Positive => None,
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
    /// The rule's identity.
    pub rule: Entity,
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
}

impl Quarantine {
    /// The absence test a rule set aside for closing a cycle was set
    /// aside over, if any.
    pub fn tested(&self) -> Option<&Tested> {
        match &self.reason {
            QuarantineReason::Cycle { tested, .. } => tested.as_ref(),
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
/// reads, the key it reads a keyed collection's entry at ([`read_key`]),
/// and how.
type Edge = (ConceptDescriptor, Option<Term<Any>>, Polarity);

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
            // depends on that concept as a premise over it would. A read
            // under one decides on the value it elects.
            Premise::Assert(Proposition::Attribute(read)) => {
                let polarity = if positive != Polarity::Positive {
                    positive
                } else if read.cardinality() == Cardinality::One {
                    Polarity::Electing { decides: true }
                } else {
                    positive
                };
                attribute_edges(read, polarity)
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
    let relation = read
        .relation_read()
        .map(|(query, _)| (query.predicate, None, polarity));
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
/// where it reads any. `None` for a read of any other concept.
fn read_key(query: &ConceptQuery) -> Option<Term<Any>> {
    let (name, field) = query.predicate.attribute_field()?;
    if !matches!(field.the(), The::Collection { .. }) {
        return None;
    }
    query.terms.get(&The::key_operand(name)).cloned()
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
    // The cell is the relation's, whatever type the read declares.
    let read = query
        .predicate
        .attribute_field()
        .map(|(_, field)| field.the());
    let rewrites = this.as_deref() == Some("this")
        && rule
            .conclusion()
            .with()
            .iter()
            .any(|(_, field)| Some(field.the()) == read);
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

/// A snapshot of the program's dependency structure: edges,
/// strongly connected components, the recursive concept set, the
/// rules quarantined, the absence tests left over, and every
/// stratification violation. Computed by
/// [`ProgramAnalysis::analyze`] from a registry's rule map and
/// cached until the next install.
#[derive(Clone, Debug, Default)]
pub struct ProgramAnalysis {
    /// Adjacency: node -> the nodes its rules reference. An attribute
    /// concept's node is its relation read under its type (see
    /// [`ProgramAnalysis::node`]), and a keyed collection analysed by its
    /// entries holds a node per concluded entry and one for variable-key
    /// conclusions.
    edges: HashMap<Node, Vec<(Node, Polarity)>>,
    /// The node of every concept the analysis saw, by the concept's
    /// own entity, so a question asked by concept entity reaches the
    /// node of the relation under the type it reads.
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
/// parse as an entity. A read of `domain/key` reads its entry too (see
/// `Entries::push_reads`): even where the relation's own rules are all a
/// read of it runs, the entry under its name is the same relation, so a
/// cycle through a collection rule concluding that entry is a cycle.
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
}

/// One rule's dependency edges: the identity it can be quarantined by
/// (`None` for a concept's implicit rule), when it was installed, the
/// node it concludes, and the nodes its body reads.
struct RuleEdges {
    rule: Option<Entity>,
    installed: Installed,
    concept: Node,
    /// The node of the concept whose rule set holds the rule: `concept`,
    /// or the keyed collection whose entry `concept` is.
    bundle: Entity,
    edges: Vec<(Node, Polarity)>,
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
struct Entries<'a> {
    /// The collections analysed whole, by their node.
    whole: &'a HashSet<Entity>,
    /// The entries some rule concludes at a text key, and whether some
    /// rule concludes entries at a key it binds, by the collection's node.
    concluded: HashMap<Entity, (BTreeSet<Entity>, bool)>,
}

impl<'a> Entries<'a> {
    fn new(whole: &'a HashSet<Entity>) -> Self {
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
        (!self.whole.contains(&node)).then_some(node)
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
    ///
    /// The collection is the bundle's own node, read under the type its
    /// read declares, which a head of another type the read admits
    /// concludes entries of too.
    fn concludes(&mut self, node: &Entity, rule: &DeductiveRule, implicit: bool) -> Node {
        let Some(concluded) = self.collection(rule.conclusion()) else {
            return Node::Concept(node.clone());
        };
        if implicit
            || self.whole.contains(node)
            || ProgramAnalysis::relation_part(&concluded) != ProgramAnalysis::relation_part(node)
        {
            return Node::Concept(node.clone());
        }
        let whole = node.clone();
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

    /// Push the nodes a read of `target`, binding the key of a keyed
    /// collection's entry to `key`, reads onto `out` with `polarity`: the
    /// entry and the any node of the collection where `key` is a text
    /// constant, else the node of `target`. A plain relation of a domain
    /// some keyed collection over it concludes entries of is the entry
    /// under its name, so it reads that entry (or the collection whole,
    /// once folded) too. With no rules of its own it falls through to the
    /// collection when read; with rules of its own the read runs those
    /// rules alone, but the entry they would read under the same name is
    /// the same relation, so the analysis reads both and a cycle through
    /// the two is caught whichever end is read.
    fn push_reads(
        &self,
        target: &ConceptDescriptor,
        key: Option<&Term<Any>>,
        own_rules: &HashSet<Entity>,
        polarity: Polarity,
        out: &mut Vec<(Node, Polarity)>,
    ) {
        let node = ProgramAnalysis::node(target);
        if let Some(whole) = self.collection(target) {
            let Some(entry) = Self::entry(target, key) else {
                out.push((Node::Concept(node), polarity));
                return;
            };
            self.push_entry_reads(whole, entry, polarity, out);
            return;
        }
        if let Some((_, field)) = target.attribute_field()
            && matches!(field.the(), The::Relation(_))
            && let Some(whole) = Reach::of(field.the())
                .half()
                .and_then(|half| ProgramAnalysis::reach_node(&half, field.content_type()))
        {
            // The collection read under the type this read declares, whose
            // entry under the relation's name is the relation.
            // A relation with rules of its own runs them when read, and the
            // entry under its name is the same relation: it reads both.
            let own = own_rules.contains(&node);
            if self.whole.contains(&whole) {
                if own {
                    out.push((Node::Concept(node), polarity));
                }
                out.push((Node::Concept(whole), polarity));
                return;
            }
            if self.concluded.contains_key(&whole) {
                if own {
                    out.push((Node::Concept(node), polarity));
                }
                let entry = ProgramAnalysis::relation(target);
                self.push_entry_reads(whole, entry, polarity, out);
                return;
            }
        }
        out.push((Node::Concept(node), polarity));
    }

    /// Each collection's whole read: from its node, to every entry some
    /// rule concludes and to its any node.
    fn wholes(&self) -> Vec<RuleEdges> {
        let mut wholes: Vec<RuleEdges> = self
            .concluded
            .iter()
            .map(|(whole, (entries, any))| RuleEdges {
                rule: None,
                installed: Installed::Builtin,
                concept: Node::Concept(whole.clone()),
                bundle: whole.clone(),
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
    /// `recursive`. Every collection already in `self.whole` has neither
    /// entry nor any nodes and is absent from `self.concluded`, so each
    /// non-empty result adds at least one new collection to fold and the
    /// pass loop terminates.
    fn on(&self, recursive: &HashSet<Node>) -> HashSet<Entity> {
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
        rules: &[RuleEdges],
        selecting: &HashMap<Node, Vec<(Node, Polarity)>>,
        quarantined: &[Quarantine],
        concluded: &HashSet<Node>,
    ) -> Self {
        let mut edges: HashMap<Node, Vec<(Node, Polarity)>> = concluded
            .iter()
            .map(|node| (node.clone(), Vec::new()))
            .collect();
        for rule in rules {
            if rule
                .rule
                .as_ref()
                .is_some_and(|id| quarantined.iter().any(|set_aside| set_aside.rule == *id))
            {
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
        rules: &[RuleEdges],
        quarantined: &[Quarantine],
    ) -> Vec<AbsenceTest> {
        let mut tests = Vec::new();
        for rule in rules {
            if !members.contains(&rule.concept)
                || rule
                    .rule
                    .as_ref()
                    .is_some_and(|id| quarantined.iter().any(|set_aside| set_aside.rule == *id))
            {
                continue;
            }
            for (target, polarity) in &rule.edges {
                if polarity.tests_absence() && members.contains(target) {
                    tests.push(AbsenceTest {
                        owner: rule.rule.clone(),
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

    /// The members, sorted, of the first component (by its least node)
    /// that reads itself through a negation, an optional read or an
    /// election.
    fn first_unstratified(&self) -> Option<Vec<Node>> {
        let mut unstratified: Option<usize> = None;
        for node in &self.nodes {
            let Some(out) = self.edges.get(node) else {
                continue;
            };
            let here = self.component[self.index_of[node]];
            let reads_itself = out.iter().any(|(target, polarity)| {
                polarity.tests_absence() && self.component[self.index_of[target]] == here
            });
            if reads_itself {
                unstratified = Some(here);
                break;
            }
        }
        let component = unstratified?;
        Some(
            self.nodes
                .iter()
                .enumerate()
                .filter(|(i, _)| self.component[*i] == component)
                .map(|(_, node)| node.clone())
                .collect(),
        )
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
    pub fn analyze_with<'a>(
        entries: impl IntoIterator<Item = (&'a Entity, &'a ConceptRules)>,
        derived: HashSet<Entity>,
    ) -> Self {
        let bundles: Vec<(&Entity, &ConceptRules)> = entries.into_iter().collect();
        // Every keyed collection is analysed by its entries until one is
        // found on a cycle; that one is analysed whole from then on, and
        // the program again (see [`Entries`]). Each pass folds at least
        // one more collection, so the passes end.
        let mut whole: HashSet<Entity> = HashSet::new();
        loop {
            match Self::analyze_entries(&bundles, &derived, &whole) {
                Ok(analysis) => return analysis,
                Err(folded) => whole.extend(folded),
            }
        }
    }

    /// [`analyze_with`](Self::analyze_with), the keyed collections in
    /// `whole` analysed as one node each and every other one by its
    /// entries; `Err` with the collections, not yet in `whole`, that the
    /// pass found on a cycle once the rules it set aside are left out.
    fn analyze_entries(
        bundles: &[(&Entity, &ConceptRules)],
        derived: &HashSet<Entity>,
        whole: &HashSet<Entity>,
    ) -> Result<Self, HashSet<Entity>> {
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

        let mut rules: Vec<RuleEdges> = Vec::with_capacity(rule_count);
        let mut aliases: HashMap<Entity, Entity> = HashMap::with_capacity(bundles.len() * 2);
        let mut pending: VecDeque<ConceptDescriptor> = VecDeque::new();
        let mut concluded: HashSet<Node> = HashSet::with_capacity(bundles.len());
        let mut entries = Entries::new(whole);

        if has_collections {
            // Relations that have rules of their own: a read of such a
            // relation evaluates its own bundle and never falls through to
            // a keyed collection over its domain.
            let mut own_rules: HashSet<Entity> =
                HashSet::with_capacity(derived.len() + bundles.len());
            own_rules.extend(derived.iter().cloned());
            for &(entity, bundle) in bundles {
                if !bundle.installed().is_empty() {
                    own_rules.insert(entity.clone());
                }
            }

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
                    aliases.insert(rule.conclusion().this(), Self::node(rule.conclusion()));
                    let raw = rule_edges(rule);
                    let mut out = Vec::with_capacity(raw.len());
                    for (target, key, polarity) in raw {
                        aliases.insert(target.this(), Self::node(&target));
                        entries.push_reads(&target, key.as_ref(), &own_rules, polarity, &mut out);
                        pending.push_back(target);
                    }
                    let installed = position
                        .checked_sub(implicit)
                        .and_then(|index| bundle.installs().get(index).cloned())
                        .unwrap_or(Installed::Builtin);
                    rules.push(RuleEdges {
                        rule: (position >= implicit)
                            .then(|| rule.compiled_identity())
                            .flatten(),
                        installed,
                        concept: node,
                        bundle: entity.clone(),
                        edges: out,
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
                    aliases.insert(rule.conclusion().this(), Self::node(rule.conclusion()));
                    let raw = rule_edges(rule);
                    let mut out = Vec::with_capacity(raw.len());
                    for (target, _, polarity) in raw {
                        let target_node = Self::node(&target);
                        aliases.insert(target.this(), target_node.clone());
                        out.push((Node::Concept(target_node), polarity));
                        pending.push_back(target);
                    }
                    let installed = position
                        .checked_sub(implicit)
                        .and_then(|index| bundle.installs().get(index).cloned())
                        .unwrap_or(Installed::Builtin);
                    rules.push(RuleEdges {
                        rule: (position >= implicit)
                            .then(|| rule.compiled_identity())
                            .flatten(),
                        installed,
                        concept: node.clone(),
                        bundle: entity.clone(),
                        edges: out,
                    });
                }
            }
        }

        // Concepts referenced by premises but never registered still
        // constrain the graph through their embedded descriptors.
        let mut selecting: HashMap<Node, Vec<(Node, Polarity)>> = HashMap::new();
        while let Some(descriptor) = pending.pop_front() {
            let entity = Self::node(&descriptor);
            let node = Node::Concept(entity);
            if concluded.contains(&node) || selecting.contains_key(&node) {
                continue;
            }
            let mut out = Vec::new();
            for (target, polarity) in selecting_edges(&descriptor, derived) {
                let target_node = Self::node(&target);
                aliases.insert(target.this(), target_node.clone());
                out.push((Node::Concept(target_node), polarity));
                pending.push_back(target);
            }
            selecting.insert(node, out);
        }

        let mut quarantined: Vec<Quarantine> = Vec::new();
        // One rule at a time, until no cycle reads a set it is still
        // deriving through a negation, an optional read or an election.
        let graph = loop {
            let graph = Graph::of(&rules, &selecting, &quarantined, &concluded);
            let Some(cycle) = graph.first_unstratified() else {
                break graph;
            };
            let members: HashSet<&Node> = cycle.iter().collect();
            let live = |rule: &RuleEdges| -> Option<Entity> {
                let id = rule.rule.clone()?;
                (!quarantined.iter().any(|set_aside| set_aside.rule == id)).then_some(id)
            };
            // The rules of the cycle that read the cycle, by the node
            // each concludes.
            let feeding: Vec<(Entity, &RuleEdges)> = rules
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
            let test = graph
                .absence_tests(&members, &rules, &quarantined)
                .into_iter()
                .max_by(|a, b| {
                    (a.polarity.strength(), &a.target, &a.owner).cmp(&(
                        b.polarity.strength(),
                        &b.target,
                        &b.owner,
                    ))
                });
            // The newest rule feeding the cycle: the rules installed before
            // it evaluated without one. Among rules of one install, the
            // one the test would lose: its own rule when it derives what
            // it tests, else the rule deriving what it reads. Then the
            // greatest identity.
            let preferred = |id: &Entity, rule: &RuleEdges| -> bool {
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
            let chosen = feeding
                .iter()
                .max_by(|(a, rule_a), (b, rule_b)| {
                    (&rule_a.installed, preferred(a, rule_a), a).cmp(&(
                        &rule_b.installed,
                        preferred(b, rule_b),
                        b,
                    ))
                })
                .map(|(id, _)| id.clone());
            let Some(rule) = chosen else {
                // A cycle with no rule to set aside: it stays, and its
                // absence tests are reported.
                break graph;
            };
            let concept = rules
                .iter()
                .find(|edges| edges.rule.as_ref() == Some(&rule))
                .map(|edges| Self::relation_of(&edges.bundle))
                .expect("the chosen rule is one of the program's");
            // Reported by relation, whatever type each node reads it
            // under, so a rule set aside reads the same from every root.
            let tested = test.and_then(|test| {
                Some(Tested {
                    absence: test.polarity.absence()?,
                    by: test.owner,
                    target: Self::relation_of(&test.target.shown()),
                })
            });
            let mut cycle: Vec<Entity> = cycle
                .iter()
                .map(|node| Self::relation_of(&node.shown()))
                .collect();
            cycle.sort();
            cycle.dedup();
            quarantined.push(Quarantine {
                rule,
                concept,
                reason: QuarantineReason::Cycle { cycle, tested },
            });
        };

        let Graph {
            edges,
            nodes,
            index_of,
            adjacency,
            component,
        } = graph;

        // A concept is recursive when its component has more than
        // one member, or when it has a self-edge.
        let mut component_size = vec![0usize; nodes.len()];
        for &c in &component {
            component_size[c] += 1;
        }
        let mut recursive = HashSet::new();
        for (i, node) in nodes.iter().enumerate() {
            let self_edge = adjacency[i].contains(&i);
            if component_size[component[i]] > 1 || self_edge {
                recursive.insert(node.clone());
            }
        }

        // A keyed collection an entry of which is on a cycle is analysed
        // whole: the fixpoint evaluates a concept's rules together.
        if has_collections {
            let folded = entries.on(&recursive);
            if !folded.is_empty() {
                return Err(folded);
            }
        }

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
        // `Node::Entry` or `Node::Any` returned `Err(folded)` above.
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

        Ok(ProgramAnalysis {
            edges,
            aliases,
            recursive,
            component,
            absences,
            quarantined,
            violations,
            derived: derived.clone(),
        })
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
            .map(|(_, installed, id, rule)| (id, Self::relation(rule.conclusion()), installed))?;
        // Named as the analysis names a cycle: a relation's attribute
        // concept by the relation, whatever a read spelled it as and
        // whatever type it read it under.
        let mut cycle: Vec<Entity> = cycle
            .iter()
            .map(|concept| Self::relation_of(nodes.get(concept).unwrap_or(concept)))
            .collect();
        cycle.sort();
        cycle.dedup();
        Some(Quarantine {
            rule,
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
    /// relation read under the type it declares, any other concept is
    /// itself.
    ///
    /// A read of a relation declaring no type is the relation's own
    /// `on:<domain>/<name>` entity, and finds every rule deriving the
    /// relation. A read declaring a type is a node of its own beside it,
    /// `on:<domain>/<name>@<code>` ([`TYPED`]), and finds the rules whose head that
    /// type reads ([`DeductiveRule::concludes_for`]): each node's rules
    /// are exactly those a read of it evaluates, so every edge drawn from
    /// a premise to the node it reads is a dependency evaluation has, and
    /// two types of one relation meet in the graph only where a rule of
    /// one reads the other. A rule whose head several reads admit (its
    /// own type, another number type, no type) is a rule of each of their
    /// nodes. Cardinality and listed values do not split a node: every
    /// read under one type evaluates the same rules.
    pub fn node(concept: &ConceptDescriptor) -> Entity {
        let Some((_, field)) = concept.attribute_field() else {
            return concept.this();
        };
        Self::reach_node(&Reach::of(field.the()), field.content_type())
            .unwrap_or_else(|| concept.this())
    }

    /// The node of a read of `reach` under `kind` ([`node`](Self::node)):
    /// the reach's own `on:` entity under no type, else its typed node,
    /// spelled once into a string of its exact length.
    fn reach_node(reach: &Reach, kind: Option<Type>) -> Option<Entity> {
        let Some(kind) = kind else {
            return reach.on_entity();
        };
        match reach {
            Reach::Relation(the) => Self::spell(&["on:", the.as_str()], kind),
            Reach::Domain { domain, shape } => Self::spell(
                &["on:", domain.as_str(), "/", Reach::cover_name(*shape)],
                kind,
            ),
        }
    }

    /// The typed node `<parts>@<code>` ([`TYPED`]).
    fn spell(parts: &[&str], kind: Type) -> Option<Entity> {
        let code = kind as u8;
        let length: usize = parts.iter().map(|part| part.len()).sum();
        let mut node = String::with_capacity(length + TYPED.len() + 3);
        for part in parts {
            node.push_str(part);
        }
        node.push_str(TYPED);
        // Into the capacity reserved above: no allocation of its own.
        write!(node, "{code}").ok()?;
        node.parse().ok()
    }

    /// The relation a concept reads: an attribute concept's relation,
    /// `on:<domain>/<name>`, whatever type or cardinality it reads it
    /// under, and any other concept itself. What every node of a relation
    /// ([`node`](Self::node)) shares: the stored cell, and the name a
    /// cycle and a rule set aside are reported by.
    pub fn relation(concept: &ConceptDescriptor) -> Entity {
        match concept.attribute_field() {
            Some((_, field)) => Reach::of(field.the())
                .on_entity()
                .unwrap_or_else(|| concept.this()),
            _ => concept.this(),
        }
    }

    /// The relation of a node ([`node`](Self::node)): a typed node's
    /// relation, and any other node itself.
    pub fn relation_of(node: &Entity) -> Entity {
        let relation = Self::relation_part(node);
        if relation.len() == node.as_str().len() {
            return node.clone();
        }
        relation.parse().unwrap_or_else(|_| node.clone())
    }

    /// The spelling of a node's relation ([`relation_of`](Self::relation_of)),
    /// read off the node without building an entity.
    ///
    /// Only an `on:` entity ending in `@` and one or more digits is a
    /// typed node, and only that suffix is taken off. `@` is safe to split
    /// on: no `on:` entity of a relation or a collection holds one (the
    /// domain and name of a relation are symbols or positions, neither of
    /// which admits `@`), so the last `@` is the one [`spell`](Self::spell)
    /// wrote. Any other entity, a concept's own among them, is its own
    /// relation.
    fn relation_part(node: &Entity) -> &str {
        let uri = node.as_str();
        if !uri.starts_with("on:") {
            return uri;
        }
        match uri.rsplit_once(TYPED) {
            Some((relation, code))
                if !code.is_empty() && code.bytes().all(|byte| byte.is_ascii_digit()) =>
            {
                relation
            }
            _ => uri,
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

    /// The concepts `rule`'s body reads, as the analysis draws an edge
    /// to each ([`rule_edges`]): concept premises' concepts, and the
    /// attribute concepts attribute premises read through.
    pub(crate) fn read_targets(rule: &DeductiveRule) -> impl Iterator<Item = ConceptDescriptor> {
        rule_edges(rule).into_iter().map(|(target, _, _)| target)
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

    /// Whether the analysis holds `node` ([`node`](Self::node)) as a node
    /// of its graph: one some rule concludes or reads.
    pub fn knows(&self, node: &Entity) -> bool {
        self.edges.contains_key(&Node::Concept(node.clone()))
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
        // Closure over the analysis edges, seeded with the queried
        // concept's structural closure for the unregistered case.
        let mut order: Vec<Node> = Vec::new();
        let mut seen: HashSet<Node> = HashSet::new();
        let mut structural = VecDeque::from([descriptor.clone()]);
        while let Some(descriptor) = structural.pop_front() {
            let node = Node::Concept(Self::node(&descriptor));
            if !seen.insert(node.clone()) {
                continue;
            }
            order.push(node.clone());
            if !self.edges.contains_key(&node) {
                for (target, _) in selecting_edges(&descriptor, &self.derived) {
                    structural.push_back(target);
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
                concept: Self::relation_of(&aggregation.concept).to_string(),
                aggregated: Self::relation_of(&aggregation.aggregated).to_string(),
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

/// Iterative Tarjan: returns the component id per node index.
fn components(adjacency: &[Vec<usize>]) -> Vec<usize> {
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
/// An attribute read reads that concept declaring no type
/// ([`AttributeQuery::relation_read`](crate::AttributeQuery)), so it
/// meets every rule deriving the relation.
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

        let unfolded = HashSet::new();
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
            .map(|(target, _)| target.clone())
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
        let folded = HashSet::from([whole.clone()]);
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
        // Reported by relation, whatever type each node reads it under.
        let mut cycle = vec![ProgramAnalysis::relation(&a), ProgramAnalysis::relation(&b)];
        cycle.sort();
        assert_eq!(
            analysis.quarantined(),
            &[Quarantine {
                rule: closing.this(),
                concept: ProgramAnalysis::relation(&a),
                reason: QuarantineReason::Cycle {
                    cycle,
                    tested: Some(Tested {
                        by: Some(negating.this()),
                        target: ProgramAnalysis::relation(&a),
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

    /// `relation` read under `kind` (none for `None`), every value, as
    /// the field `name`.
    fn attribute(relation: &str, kind: Option<Type>) -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                relation.parse().expect("valid selector"),
                "",
                Cardinality::Many,
                kind,
            ),
        )])
        .expect("concept builds")
    }

    /// A rule concluding `head` whose `name` is that of `base`, read of
    /// `?this`, where each of `positive` holds of `?this` and none of
    /// `negative` does.
    fn joined(
        head: &ConceptDescriptor,
        base: &ConceptDescriptor,
        positive: &[&ConceptDescriptor],
        negative: &[&ConceptDescriptor],
    ) -> DeductiveRule {
        let this = || {
            let mut terms = Parameters::new();
            terms.insert("this".to_string(), Term::<Entity>::var("this").into());
            terms
        };
        let mut terms = this();
        terms.insert("name".to_string(), Term::<Any>::var("name"));
        let mut premises = vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: base.clone(),
        }))];
        for target in positive {
            premises.push(Premise::Assert(Proposition::Concept(ConceptQuery {
                terms: this(),
                predicate: (*target).clone(),
            })));
        }
        for target in negative {
            premises.push(Premise::Unless(Negation(Proposition::Concept(
                ConceptQuery {
                    terms: this(),
                    predicate: (*target).clone(),
                },
            ))));
        }
        DeductiveRule::new(head.clone(), premises).expect("rule compiles")
    }

    /// "A read declaring a type is a node of its own beside the
    /// relation's": the node of a typed read differs from the relation's
    /// and from another type's, cardinality does not split it, and every
    /// node maps back to its relation.
    #[dialog_common::test]
    fn it_keys_a_typed_read_by_its_relation_and_type() {
        let untyped = attribute("x/v", None);
        let integer = attribute("x/v", Some(Type::SignedInt));
        let text = attribute("x/v", Some(Type::String));
        let one = concept("x");
        let relation = ProgramAnalysis::relation(&integer);
        assert_eq!(ProgramAnalysis::node(&untyped), relation);
        assert_ne!(ProgramAnalysis::node(&integer), relation);
        assert_ne!(
            ProgramAnalysis::node(&integer),
            ProgramAnalysis::node(&text)
        );
        assert_eq!(
            ProgramAnalysis::node(&one),
            ProgramAnalysis::node(&collection("x")),
            "cardinality does not split a node"
        );
        for read in [&untyped, &integer, &text] {
            assert_eq!(
                ProgramAnalysis::relation_of(&ProgramAnalysis::node(read)),
                relation
            );
        }
        let concept = concept("x").this();
        assert_eq!(ProgramAnalysis::relation_of(&concept), concept);
    }

    /// A recursion through `x/v` as an integer and `y/w`, beside a text
    /// rule of `x/v` a rule of `y/w` reads: the text read is no member of
    /// the recursion, and the integer read and `y/w` are.
    #[dialog_common::test]
    fn it_keeps_a_sibling_type_out_of_a_recursion_it_feeds() {
        let integers = attribute("x/n", Some(Type::SignedInt));
        let texts = attribute("x/s", Some(Type::String));
        let integer = attribute("x/v", Some(Type::SignedInt));
        let text = attribute("x/v", Some(Type::String));
        let w = attribute("y/w", Some(Type::SignedInt));
        let mut registry = RuleRegistry::new();
        for rule in [
            joined(&integer, &integers, &[], &[]),
            joined(&integer, &integers, &[&w], &[]),
            joined(&w, &integers, &[&integer], &[]),
            joined(&text, &texts, &[], &[]),
            joined(&w, &integers, &[&text], &[]),
        ] {
            registry.register(rule).unwrap();
        }
        let analysis = registry.analysis().unwrap();
        assert!(analysis.quarantined().is_empty());
        let node = ProgramAnalysis::node;
        assert!(analysis.in_same_cycle(&node(&w), &node(&integer)));
        assert!(!analysis.is_recursive(&node(&text)));
        assert!(registry.acquire(&w).unwrap().recursion().is_some());
        assert!(registry.acquire(&text).unwrap().recursion().is_none());
    }

    /// Two programs whose cycles depend on telling two types of `x/v`
    /// apart, registered in both orders: one stratified only because the
    /// types differ sets nothing aside, and one whose negative cycle runs
    /// through the text rules alone, entered from the integer read, sets
    /// one of them aside.
    #[dialog_common::test]
    fn it_finds_the_cycles_two_types_of_a_relation_make_and_no_others() {
        let integers = attribute("x/n", Some(Type::SignedInt));
        let texts = attribute("x/s", Some(Type::String));
        let flags = attribute("x/b", Some(Type::Boolean));
        let integer = attribute("x/v", Some(Type::SignedInt));
        let text = attribute("x/v", Some(Type::String));
        let q = attribute("x/q", Some(Type::Boolean));

        let stratified = [
            joined(&text, &texts, &[], &[&q]),
            joined(&q, &flags, &[&integer], &[]),
            joined(&integer, &integers, &[], &[]),
        ];
        for reversed in [false, true] {
            let mut registry = RuleRegistry::new();
            let mut rules = stratified.to_vec();
            if reversed {
                rules.reverse();
            }
            for rule in rules {
                registry.register(rule).unwrap();
            }
            let analysis = registry.analysis().unwrap();
            assert!(
                analysis.quarantined().is_empty(),
                "{:?}",
                analysis.quarantined()
            );
            assert!(analysis.absences().is_empty());
            assert_eq!(analysis.check(&text).unwrap(), Closure::Acyclic);
        }

        let gated = joined(&integer, &integers, &[&q], &[]);
        let closing = joined(&q, &flags, &[&text], &[]);
        let negating = joined(&text, &texts, &[], &[&q]);
        for reversed in [false, true] {
            let mut registry = RuleRegistry::new();
            let mut rules = vec![gated.clone(), closing.clone(), negating.clone()];
            if reversed {
                rules.reverse();
            }
            for rule in rules {
                registry.register(rule).unwrap();
            }
            let analysis = registry.analysis().unwrap();
            let aside: Vec<Entity> = analysis
                .quarantined()
                .iter()
                .map(|quarantine| quarantine.rule.clone())
                .collect();
            assert!(
                aside == vec![closing.this()] || aside == vec![negating.this()],
                "{aside:?}"
            );
            let QuarantineReason::Cycle { cycle, .. } = &analysis.quarantined()[0].reason;
            let mut expected = vec![
                ProgramAnalysis::relation(&text),
                ProgramAnalysis::relation(&q),
            ];
            expected.sort();
            assert_eq!(cycle, &expected, "the cycle is reported by relation");
            assert!(!analysis.is_recursive(&ProgramAnalysis::node(&integer)));
        }
    }

    /// A cycle closed through a read of `x/v` declaring no type: an
    /// integer rule negating `x/q` is a rule of the untyped node `x/q`
    /// reads, so the cycle is found and a rule of it set aside.
    #[dialog_common::test]
    fn it_finds_a_cycle_closed_through_an_untyped_read() {
        let integers = attribute("x/n", Some(Type::SignedInt));
        let flags = attribute("x/b", Some(Type::Boolean));
        let integer = attribute("x/v", Some(Type::SignedInt));
        let untyped = attribute("x/v", None);
        let q = attribute("x/q", Some(Type::Boolean));
        let negating = joined(&integer, &integers, &[], &[&q]);
        let closing = joined(&q, &flags, &[&untyped], &[]);
        let mut registry = RuleRegistry::new();
        registry.register(closing.clone()).unwrap();
        registry.register(negating.clone()).unwrap();
        let analysis = registry.analysis().unwrap();
        let aside: Vec<Entity> = analysis
            .quarantined()
            .iter()
            .map(|quarantine| quarantine.rule.clone())
            .collect();
        assert_eq!(aside, vec![negating.this()], "the newest rule of the cycle");
    }

    /// "The registry checks a typed read as the session does": a float
    /// read of `x/v`, which no rule reads and no head concludes as a
    /// float, evaluates the integer rule alone (numbers being one band).
    /// Its closure is that rule's, so a recursion of the text rules of
    /// `x/v` is no part of it: the float read is checked acyclic, where
    /// the text read and the read declaring no type, whose rules the
    /// recursion is, are checked recursive.
    #[dialog_common::test]
    fn it_checks_a_typed_read_of_no_node_by_the_rules_its_type_admits() {
        let integers = attribute("x/n", Some(Type::SignedInt));
        let texts = attribute("x/s", Some(Type::String));
        let read = |kind: Option<Type>| attribute("x/v", kind);
        let mut registry = RuleRegistry::new();
        registry
            .register(joined(&read(Some(Type::SignedInt)), &integers, &[], &[]))
            .unwrap();
        registry
            .register(joined(
                &read(Some(Type::String)),
                &texts,
                &[&read(Some(Type::String))],
                &[],
            ))
            .unwrap();
        // The read declaring no type reaches the recursion through the
        // text rule, and is on no cycle itself.
        for (kind, closure, recursive) in [
            (Some(Type::Float), Closure::Acyclic, false),
            (Some(Type::SignedInt), Closure::Acyclic, false),
            (Some(Type::String), Closure::Recursive, true),
            (None, Closure::Recursive, false),
        ] {
            let analysis = registry.analysis_for(&read(kind)).unwrap();
            assert_eq!(analysis.check(&read(kind)).unwrap(), closure, "{kind:?}");
            assert_eq!(
                registry.acquire(&read(kind)).unwrap().recursion().is_some(),
                recursive,
                "{kind:?}"
            );
        }
        assert!(
            !registry
                .analysis()
                .unwrap()
                .knows(&ProgramAnalysis::node(&read(Some(Type::Float)))),
            "nothing reads or concludes x/v as a float: the float read has a node of its own"
        );
    }
}
