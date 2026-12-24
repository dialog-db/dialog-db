//! A layer several reads of a body share, `:in ?l`, and what a definition
//! that reads every layer gives of it.
//!
//! A deduction whose every member names its own layer, or is written
//! `:in _`, holds within any one layer a read names. Which layer that is
//! says another read of the body, where one binds `?l`; and which of the two
//! runs first is the plan's choice, so it may not decide the answer. Such a
//! read therefore leaves `?l` unbound where the body has another premise
//! that can bind it, and says beside the row ([`Open`]) which layers the
//! deduction was read from and which it does not hold in. A premise that
//! binds `?l` then binds it. Once none is left that can, and before one that
//! only asks about `?l` runs, the row is settled ([`settle`]): it is dropped
//! where `?l` was bound to a layer it does not hold in, and placed by all the
//! layers its deductions were read from where nothing bound `?l`.
//!
//! What a row holds of this it holds under variables no author can name, so
//! a row that leaves nothing open is as it was, and two rows that leave
//! different things open are two.

use std::collections::BTreeSet;
use std::pin::Pin;

use dialog_capability::Provider;
use dialog_corpus::memory_layer;
use futures_util::StreamExt as _;
use serde::{Deserialize, Serialize};

use super::Plan;
use super::feasibility::Needs;
use crate::concept::descriptor::ConceptDescriptor;
use crate::constraint::Constraint;
use crate::corpus::{Entity, Value};
use crate::error::EvaluationError;
use crate::proposition::Proposition;
use crate::rule::deductive::within::Within;
use crate::rule::statement::Reach;
use crate::selection::{Match, Selection};
use crate::source::{DerivesRelation, LeaveOut, SelectRules, Unplaced};
use crate::types::Any;
use crate::{Environment, Premise, Term};

/// What every variable this module binds begins with.
const OPEN: &str = "~open:";

/// The variable that says the layer `layer` is shared: a read that finds
/// it on a row leaves the layer open. It says how long the name is, so that
/// no name of a layer is taken for the start of another.
pub(crate) fn shared(layer: &str) -> String {
    format!("{OPEN}{}:{layer}", layer.len())
}

/// What one read left open of a row's layer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Open {
    /// The layers each derivation of the deduction was read from but the
    /// primary, by name.
    pub(crate) places: BTreeSet<BTreeSet<Entity>>,
    /// The layers the deduction is not answered in: another value is kept
    /// there, or the same one by a row of its own.
    pub(crate) excluded: BTreeSet<Entity>,
    /// The rule that made the deduction, where it is a stored one.
    pub(crate) rule: Option<Entity>,
    /// The relation deduced.
    pub(crate) relation: String,
}

impl Open {
    /// Say on `row` what `read` left open of `layer`.
    pub(crate) fn leave(
        &self,
        row: &mut Match,
        layer: &str,
        read: &str,
    ) -> Result<(), EvaluationError> {
        let held =
            serde_json::to_vec(self).map_err(|error| EvaluationError::Store(error.to_string()))?;
        row.bind(
            &Term::<Any>::var(format!("{}:{read}", shared(layer))),
            Value::Bytes(held),
        )
    }
}

/// A layer the rows of a plan leave open, and before which step, or at the
/// end, they are settled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Settle {
    pub(crate) at: usize,
    pub(crate) layer: String,
}

/// The layers a body shares while it is planned.
pub(crate) struct Sharing {
    layers: Vec<Shared>,
    /// Where each layer is settled.
    pub(crate) settles: Vec<Settle>,
}

struct Shared {
    layer: String,
    settled: bool,
}

impl Sharing {
    /// The layers more than one of `premises` can bind, one of them a read
    /// `:in` it, that `scope` does not bind; `None` where there is none,
    /// which most plans find without allocating.
    pub(crate) fn of(premises: &[Premise], scope: &Environment) -> Option<Box<Self>> {
        if premises.len() < 2 {
            return None;
        }
        let reads = || {
            premises
                .iter()
                .filter_map(read_in)
                .filter(|layer| !scope.contains(layer))
        };
        reads().next()?;
        let mut layers: Vec<Shared> = Vec::new();
        for layer in reads() {
            if layers.iter().any(|shared| shared.layer == layer)
                || premises.iter().any(|premise| names_layer(premise, layer))
                || premises
                    .iter()
                    .filter(|premise| binds(premise, layer))
                    .nth(1)
                    .is_none()
            {
                continue;
            }
            layers.push(Shared {
                layer: layer.to_string(),
                settled: false,
            });
        }
        (!layers.is_empty()).then(|| {
            Box::new(Sharing {
                layers,
                settles: Vec::new(),
            })
        })
    }

    /// Whether `premise` only asks about a layer that one of `remaining`
    /// can still bind.
    pub(crate) fn waits(&self, premise: &Premise, remaining: &[Premise]) -> bool {
        self.layers.iter().any(|shared| {
            !shared.settled
                && !binds(premise, &shared.layer)
                && mentions(premise, &shared.layer)
                && remaining.iter().any(|other| binds(other, &shared.layer))
        })
    }

    /// `premise` runs as step `at`, over `remaining`: a layer it only asks
    /// about is settled before it.
    pub(crate) fn step(&mut self, premise: &Premise, at: usize) {
        for shared in &mut self.layers {
            if !shared.settled && !binds(premise, &shared.layer) && mentions(premise, &shared.layer)
            {
                shared.settled = true;
                self.settles.push(Settle {
                    at,
                    layer: shared.layer.clone(),
                });
            }
        }
    }

    /// The layers shared, and where each is settled, of a plan of `steps`.
    pub(crate) fn finish(mut self, steps: usize) -> Vec<Settle> {
        for shared in self.layers {
            if !shared.settled {
                self.settles.push(Settle {
                    at: steps,
                    layer: shared.layer,
                });
            }
        }
        self.settles
    }
}

/// The variable `premise` reads its layer by, if it is a positive read.
fn read_in(premise: &Premise) -> Option<&str> {
    let Premise::Assert(proposition) = premise else {
        return None;
    };
    match proposition {
        Proposition::Attribute(query) => query.layer().name(),
        Proposition::Concept(query) => query
            .predicate
            .with()
            .iter()
            .filter_map(|(_, field)| field.descriptor().layer()?.name())
            .find_map(|slot| query.terms.get(slot)?.name()),
        _ => None,
    }
}

/// Whether `premise` says which layer `layer` is.
fn names_layer(premise: &Premise, layer: &str) -> bool {
    matches!(
        premise,
        Premise::Assert(Proposition::Constraint(Constraint::Equality(_)))
    ) && mentions(premise, layer)
        && premise
            .parameters()
            .iter()
            .any(|(_, term)| term.is_constant())
}

/// Whether `premise` holds the variable `name`.
fn mentions(premise: &Premise, name: &str) -> bool {
    premise
        .parameters()
        .iter()
        .any(|(_, term)| term.name() == Some(name))
}

/// Whether `premise` can bind `name`, once every other variable is bound.
fn binds(premise: &Premise, name: &str) -> bool {
    if matches!(premise, Premise::Unless(_)) || !mentions(premise, name) {
        return false;
    }
    if matches!(premise, Premise::Assert(Proposition::OptionalAttribute(_))) {
        return false;
    }
    let mut others = Environment::new();
    for (_, term) in premise.parameters().iter() {
        if let Some(other) = term.name().filter(|other| *other != name) {
            others.add(other);
        }
    }
    Needs::of(premise)
        .feasible(&others)
        .is_ok_and(|bound| bound.contains(name))
}

/// Whether a read of `plan` by a layer that `settles` settles can leave it
/// open: some rule deducing what it reads holds within every layer. The
/// environment answers from the rules it holds, without reading storage.
pub(crate) async fn leaves<'a, Env>(
    steps: &[Plan],
    settles: &[Settle],
    env: &'a Env,
) -> Result<bool, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    for step in steps {
        let premise = step.as_premise();
        if !read_in(&premise)
            .is_some_and(|layer| settles.iter().any(|settle| settle.layer == layer))
        {
            continue;
        }
        let concepts: Vec<ConceptDescriptor> = match &premise {
            Premise::Assert(Proposition::Attribute(query)) => query
                .relation_read()
                .map(|(read, _)| read.predicate)
                .into_iter()
                .chain(query.collection_read().map(|(read, _, _)| read.predicate))
                .collect(),
            Premise::Assert(Proposition::Concept(query)) => vec![query.predicate.clone()],
            _ => continue,
        };
        for concept in concepts {
            let Some((_, field)) = concept.attribute_field() else {
                continue;
            };
            if !Provider::<DerivesRelation>::execute(env, Reach::of(field.the())).await? {
                continue;
            }
            let rules = Provider::<SelectRules>::execute(env, concept.clone()).await?;
            if rules.within_layer(&Within::Each)?.holds_in_every_layer() {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// `rows`, each told that every layer of `settles` is shared.
pub(crate) fn share<'a>(
    rows: Pin<Box<dyn Selection + 'a>>,
    settles: &[Settle],
) -> Pin<Box<dyn Selection + 'a>> {
    let markers: Vec<Term<Any>> = settles
        .iter()
        .map(|settle| Term::<Any>::var(shared(&settle.layer)))
        .collect();
    Box::pin(rows.map(move |row| {
        let mut row = row?;
        for marker in &markers {
            row.bind(marker, Value::Boolean(true))?;
        }
        Ok(row)
    }))
}

/// `rows` with nothing left open of `layer`.
pub(crate) fn settle<'a, Env>(
    rows: Pin<Box<dyn Selection + 'a>>,
    env: &'a Env,
    layer: String,
) -> Pin<Box<dyn Selection + 'a>>
where
    Env: crate::Scope<'a>,
{
    let prefix = format!("{}:", shared(&layer));
    Box::pin(crate::try_stream! {
        for await row in rows {
            let mut row = row?;
            let opens = row.bytes_under(&prefix);
            if opens.is_empty() {
                yield row;
                continue;
            }
            let opens: Vec<Open> = opens
                .into_iter()
                .map(serde_json::from_slice)
                .collect::<Result<_, _>>()
                .map_err(|error| EvaluationError::Store(error.to_string()))?;
            row.forget(&prefix);
            let excluded = |layer: &Entity| opens.iter().any(|open| open.excluded.contains(layer));
            if let Some(Value::Entity(bound)) = row.value_of(&layer) {
                if !excluded(bound) {
                    yield row;
                }
                continue;
            }
            // Every way to read the deductions together, by the layers read.
            let mut places: BTreeSet<BTreeSet<Entity>> = BTreeSet::from([BTreeSet::new()]);
            for open in &opens {
                places = places
                    .iter()
                    .flat_map(|read| {
                        open.places
                            .iter()
                            .map(|more| read.union(more).cloned().collect())
                    })
                    .collect();
            }
            let mut placed = false;
            for place in places.iter().filter(|place| place.len() < 2) {
                let lies = place.first().cloned().unwrap_or_else(memory_layer);
                // Answered there, by this value or another.
                placed = true;
                if excluded(&lies) {
                    continue;
                }
                let mut row = row.clone();
                row.bind(&Term::<Any>::var(layer.as_str()), Value::Entity(lies))?;
                yield row;
            }
            if !placed && let Some(read) = places.first() {
                let left_out: BTreeSet<Unplaced> = opens
                    .iter()
                    .map(|open| Unplaced {
                        rule: open.rule.clone(),
                        relation: open.relation.clone(),
                        layers: read.iter().cloned().collect(),
                    })
                    .collect();
                Provider::<LeaveOut>::execute(env, left_out).await;
            }
        }
    })
}
