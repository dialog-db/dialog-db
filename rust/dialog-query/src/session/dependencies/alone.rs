//! A rule judged by itself: whether it tests for what it concludes.
//!
//! A rule concluding a relation unless a concept holds that reads the
//! relation takes away what it just gave, whatever other rules there are:
//! the analysis sets it aside in every program that holds it, so it answers
//! nothing. Its author can be told so before it is stored, by the analysis
//! of the program of that one rule. A cycle through an `unless` that takes
//! two rules is not this: neither of them is at fault by itself, and which
//! one is set aside goes by what else a replica holds.
//!
//! The compile refuses the plainest such rule, whose `unless` reads the very
//! concept it concludes ([`TypeError::SelfNegation`](crate::error::TypeError)).
//! This judges every other: a concept holding the concluded relation among
//! others, part of a head of several relations, a relation read by its
//! attribute, or read `:in` a layer, whose read evaluates the rule within
//! the layer.
//!
//! A rule of several relations testing for one of them is judged so too:
//! what it concludes for that one never answers, though the analysis leaves
//! its other heads in force.

use super::{Absence, ProgramAnalysis, QuarantineReason};
use crate::Entity;
use crate::concept::descriptor::ConceptDescriptor;
use crate::negation::Negation;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::deductive::DeductiveRule;
use crate::session::RuleRegistry;

/// How a rule tests for what it concludes
/// ([`ProgramAnalysis::tests_itself`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelfTest {
    /// The relation it concludes and tests for, the least by name where
    /// there are several.
    pub relation: String,
    /// The relations its `unless` reads, as it names them, sorted.
    pub unless: Vec<String>,
}

impl ProgramAnalysis {
    /// How `rule` tests, under `unless`, for a relation it concludes itself,
    /// if it does: whether the analysis of the program holding `rule` alone
    /// sets a head of it aside over an `unless`.
    ///
    /// `None` for a rule on a cycle by itself through another kind of
    /// test (an election, an optional read, a fold), which is set aside
    /// too, or not, as the analysis says.
    pub fn tests_itself(rule: &DeductiveRule) -> Option<SelfTest> {
        let premises = &rule.analysis().premises;
        if !(premises.iter()).any(|premise| matches!(premise, Premise::Unless(_))) {
            return None;
        }
        let mut program = RuleRegistry::new();
        program.register(rule.clone()).ok()?;
        let analysis = program.analysis().ok()?;
        let tests = || {
            premises.iter().filter_map(|premise| match premise {
                Premise::Unless(Negation(proposition)) => Some(proposition),
                Premise::Assert(_) => None,
            })
        };
        // An optional field of the concept an `unless` reads tests as such,
        // and stands under the `unless` all the same.
        let cycle = analysis
            .quarantined()
            .iter()
            .find_map(|aside| match &aside.reason {
                QuarantineReason::Cycle {
                    cycle,
                    tested: Some(tested),
                } => (tested.absence == Absence::Negated
                    || tests().any(|test| reads_one_of(test, cycle)))
                .then_some(cycle),
                _ => None,
            })?;
        let heads = rule.heads().ok()?;
        let relation = heads
            .iter()
            .filter(|head| cycle.contains(&Self::node(head.rule.conclusion())))
            .map(|head| head.field.the().to_string())
            .min()
            .or_else(|| heads.first().map(|head| head.field.the().to_string()))?;
        let first = tests().next()?;
        let tested = tests().find(|test| reads_one_of(test, cycle));
        let mut unless = read_by(tested.unwrap_or(first));
        unless.sort();
        Some(SelfTest { relation, unless })
    }
}

/// Whether `test` reads a concept of `cycle`.
fn reads_one_of(test: &Proposition, cycle: &[Entity]) -> bool {
    let among = |read: &ConceptDescriptor| {
        let mut nodes = vec![ProgramAnalysis::node(read)];
        nodes.extend(
            (read.with().iter())
                .map(|(_, field)| ProgramAnalysis::node(&ConceptDescriptor::of_attribute(field))),
        );
        nodes.iter().any(|node| cycle.contains(node))
    };
    match test {
        Proposition::Concept(query) => among(&query.predicate),
        Proposition::Attribute(read) => read
            .relation_read()
            .is_some_and(|(query, _)| among(&query.predicate)),
        _ => false,
    }
}

/// The relations `test` reads, as it names them.
fn read_by(test: &Proposition) -> Vec<String> {
    match test {
        Proposition::Concept(query) => (query.predicate.with().iter())
            .map(|(_, field)| field.the().to_string())
            .collect(),
        Proposition::Attribute(read) => read
            .relation_read()
            .into_iter()
            .flat_map(|(query, _)| {
                let fields = query.predicate.with().iter();
                fields
                    .map(|(_, field)| field.the().to_string())
                    .collect::<Vec<_>>()
            })
            .collect(),
        _ => Vec::new(),
    }
}
