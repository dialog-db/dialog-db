//! How what a query answers for one entity is found: by the entity, or by
//! computing every answer and keeping that entity's.
//!
//! A maintainer that asks the query again for each entity a change reaches
//! pays for a premise that reads by the entity as much as the entity holds.
//! A resolver or a formula that gives the entity (`tree/entry` gives the
//! entries of a node) cannot be asked for one: each asking runs it over
//! everything, so a change that brings `n` rows would cost `n` times them all.

use std::collections::HashMap;

use dialog_capability::Provider;

use super::{read_slot, reads_of};
use crate::Entity;
use crate::concept::descriptor::ConceptDescriptor;
use crate::error::EvaluationError;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::query::Body;
use crate::source::SelectRules;

/// How the rows about one entity are found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Found {
    /// By the entity: every rule reads something that holds it.
    Read,
    /// By the entity in part, and in part by computing every row.
    Partly,
    /// By computing every row.
    Computed,
}

impl Found {
    /// How rows are found that each of `parts` has a share in.
    fn together(parts: impl IntoIterator<Item = Self>) -> Self {
        let mut parts = parts.into_iter();
        let Some(first) = parts.next() else {
            return Self::Read;
        };
        parts.fold(first, |all, part| match all == part {
            true => all,
            false => Self::Partly,
        })
    }
}

/// How `concept` answers for one entity.
pub async fn found_by_concept<'a, Env>(
    concept: &ConceptDescriptor,
    env: &'a Env,
) -> Result<Found, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let known = known(vec![concept.clone()], env).await?;
    Ok(known.get(&concept.this()).copied().unwrap_or(Found::Read))
}

/// How a body asked with no rule answers for one entity its head binds.
pub async fn found_by_body<'a, Env>(body: Body<'_>, env: &'a Env) -> Result<Found, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let (reads, targets) = Reads::of(body, env).await?;
    Ok(reads.found(&known(targets, env).await?))
}

/// How each concept that `queue` reaches answers for one entity.
async fn known<'a, Env>(
    mut queue: Vec<ConceptDescriptor>,
    env: &'a Env,
) -> Result<HashMap<Entity, Found>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut rules: HashMap<Entity, Vec<Reads>> = HashMap::new();
    while let Some(concept) = queue.pop() {
        let entity = concept.this();
        if rules.contains_key(&entity) {
            continue;
        }
        let bundle = Provider::<SelectRules>::execute(env, concept).await?;
        let mut held = Vec::new();
        for rule in bundle.rules() {
            let (reads, targets) = Reads::of(Body::of(rule), env).await?;
            queue.extend(targets);
            held.push(reads);
        }
        rules.insert(entity, held);
    }
    // From all found by the entity, each step only takes some from there, so
    // this ends, with concepts that read each other too.
    let mut known: HashMap<Entity, Found> =
        rules.keys().map(|it| (it.clone(), Found::Read)).collect();
    loop {
        let next: HashMap<Entity, Found> = rules
            .iter()
            .map(|(it, rules)| {
                let found = Found::together(rules.iter().map(|reads| reads.found(&known)));
                (it.clone(), found)
            })
            .collect();
        if next == known {
            return Ok(known);
        }
        known = next;
    }
}

/// What a body reads by the entity its head binds.
enum Reads {
    /// Nothing: only a resolver or a formula gives the entity.
    None,
    /// The concepts asked for it, whether something else holds it (facts, or
    /// another entity's value), and whether a resolver or a formula gives it
    /// too, which may run before any of those.
    Some {
        concepts: Vec<Entity>,
        facts: bool,
        computed: bool,
    },
}

impl Reads {
    /// What `body` reads, and every concept it asks for its head.
    async fn of<'a, Env>(
        body: Body<'_>,
        env: &'a Env,
    ) -> Result<(Self, Vec<ConceptDescriptor>), EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let premises = body.premises();
        let derived = reads_of(premises, env).await?;
        let (mut concepts, mut targets) = (Vec::new(), Vec::new());
        let (mut facts, mut none, mut computed) = (false, true, false);
        for (at, premise) in premises.iter().enumerate() {
            // A premise that has to fail finds nothing.
            if matches!(premise, Premise::Unless(_)) || !mentions(premise, body.head()) {
                continue;
            }
            if computes(premise) {
                computed = true;
                continue;
            }
            none = false;
            let by_head =
                read_slot(premise).is_some_and(|(this, _, _)| this.name() == Some(body.head()));
            let before = concepts.len();
            for read in derived.iter().filter(|read| by_head && read.premise == at) {
                concepts.push(read.target.concept.this());
                targets.push(read.target.concept.clone());
            }
            facts |= concepts.len() == before;
        }
        let reads = match none {
            true => Self::None,
            false => Self::Some {
                concepts,
                facts,
                computed,
            },
        };
        Ok((reads, targets))
    }

    /// How the body's rows are found, each concept as `known` says.
    fn found(&self, known: &HashMap<Entity, Found>) -> Found {
        match self {
            Self::None => Found::Computed,
            Self::Some {
                concepts,
                facts,
                computed,
            } => Found::together(
                concepts
                    .iter()
                    .map(|it| known.get(it).copied().unwrap_or(Found::Read))
                    .chain(facts.then_some(Found::Read))
                    .chain(computed.then_some(Found::Computed)),
            ),
        }
    }
}

/// Whether `premise` gives what it gives by computing it.
fn computes(premise: &Premise) -> bool {
    matches!(
        premise,
        Premise::Assert(Proposition::Resolver(_) | Proposition::Formula(_))
    )
}

/// Whether the variable `name` is among what `premise` is asked with.
fn mentions(premise: &Premise, name: &str) -> bool {
    premise
        .parameters()
        .iter()
        .any(|(_, term)| term.name() == Some(name))
}
