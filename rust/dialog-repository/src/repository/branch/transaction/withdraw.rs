//! Retracting a rule withdraws every body stored for it, wherever an
//! earlier release stored it, and the index facts no body left needs.
//!
//! A rule is retracted by the body this release writes for it and by its
//! indexes (see [`dialog_query::rule::statement`]). An earlier release may
//! have stored the same rule in other bytes (an earlier format, or another
//! spelling of one rule that this release writes in one), under the same
//! entity or under the one its identity was then: a rule naming a layer,
//! or typing a variable, has another identity now than it had. Left
//! behind, such a body is what
//! [`Branch::upgrade_rules`](crate::Branch::upgrade_rules) reads and
//! installs again, so a rule a user retracted would come back.
//!
//! At commit, a retraction of a body that reads as the rule belonging
//! under its entity withdraws every body stored for that rule, unless the
//! commit writes a body of the rule there again. Such a body is looked for
//! under the rule's entity and under every entity indexed as concluding
//! what the rule concludes (`dialog.rule/conclusion`, or
//! `dialog.rule/induces` for an inductive rule), which is where an earlier
//! release stored it with its indexes. A body that arrived without them
//! (a sync cut short) is indexed nowhere and is not found: it stays, and
//! `upgrade_rules` installs the retracted rule again from it. That is a
//! known limit; finding such a body would mean reading every body stored
//! on each commit that retracts a rule. Where a body is withdrawn, so is
//! every index fact under its entity that no body left there writes. A
//! body that reads as another rule is left, with the index facts it
//! writes: an earlier release stored rules that differ only in a layer
//! under one entity, and the upgrade moves such a body under its own
//! identity. Under an entity that also holds a body this release does not
//! read, no index fact is withdrawn but those the commit retracts itself.
//!
//! A body a rule's firing retracts is withdrawn the same way, once the
//! rules have run, under every entity whose rule the commit's own writes
//! did not withdraw: one where they retracted only bytes that read as no
//! rule belonging there, or installed the rule again, is read again with
//! the firing's writes. So is one whose rule they withdrew where the firing
//! retracts a body they did not, such as another rule's body the
//! withdrawal left with the index facts it writes: those facts go with
//! it. Only writes to the primary are read: a rule a layer
//! holds is retracted with its indexes there, and a body left beside it
//! is inert, as nothing upgrades a layer.
//!
//! A commit that retracts no rule body pays for two passes over its
//! writes, one before the rules run and one after: the lookups run only
//! for a rule a commit retracts.

use crate::CommitError;
use crate::repository::branch::session::{Erased, select_from_source};
use crate::repository::branch::upgrade::{Decoded, Read};
use crate::repository::source::Source;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Change, Changes, Entity, Relation, Selector, Value};
use dialog_query::rule::statement::{conclusion_attr, induces_attr, source_attr};
use futures_util::TryStreamExt as _;
use std::collections::HashSet;
use std::sync::LazyLock;

/// The relation a rule's body is stored under, built once: every commit
/// looks for it.
static SOURCE: LazyLock<Relation> = LazyLock::new(source_attr);

/// The prefix of every relation a rule is stored under.
const RULE: &str = "dialog.rule/";

/// Each entity `changes` retracts a rule body from, in the order first
/// retracted. A commit retracting no body pays for one pass over its
/// writes and allocates nothing, so a caller awaits
/// [`withdraw_retracted_rules`] only when this is not empty.
pub(crate) fn retracted_rules(changes: &Changes) -> Vec<Entity> {
    let body: &Relation = &SOURCE;
    let mut entities: Vec<Entity> = Vec::new();
    for (of, the, change) in changes.iter() {
        if matches!(change, Change::Retract(Value::Bytes(_)))
            && the == body
            && !entities.contains(of)
        {
            entities.push(of.clone());
        }
    }
    entities
}

/// The bodies `changes` retracts from and asserts under `entity`, each
/// net of the other: a body retracted and then asserted again is
/// asserted, and the other way round.
fn written_bodies(changes: &Changes, entity: &Entity) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let body: &Relation = &SOURCE;
    let mut retracted: Vec<Vec<u8>> = Vec::new();
    let mut asserted: Vec<Vec<u8>> = Vec::new();
    for (of, the, change) in changes.iter() {
        if of != entity || the != body {
            continue;
        }
        let Value::Bytes(bytes) = change.value() else {
            continue;
        };
        retracted.retain(|held| held != bytes);
        asserted.retain(|held| held != bytes);
        match change {
            Change::Retract(_) => retracted.push(bytes.clone()),
            Change::Assert(..) => asserted.push(bytes.clone()),
        }
    }
    (retracted, asserted)
}

/// Every fact `selector` reads from `source`.
async fn stored(
    source: &Source,
    env: &Erased,
    selector: Selector<Constrained>,
) -> Result<Vec<(Relation, Entity, Value)>, CommitError> {
    Ok(select_from_source(source, env, selector)
        .await?
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .filter_map(|row| {
            let fact = row.to_owned().ok()?;
            Some((fact.the, fact.of, fact.is))
        })
        .collect())
}

/// The entities whose rule [`withdraw_retracted_rules`] withdrew, each
/// with the bodies the commit retracted from it once the withdrawal was
/// written. Empty, it holds no allocation.
#[derive(Debug, Default)]
pub(crate) struct Withdrawn(Vec<(Entity, Vec<Vec<u8>>)>);

impl Withdrawn {
    /// Whether the rule under `entity` was withdrawn and `changes`
    /// retract no body from it since. A body a later write (a rule's
    /// firing) retracts there, such as another rule's body the withdrawal
    /// left with the index facts it writes, has the entity read again:
    /// the index facts only that body wrote go with it.
    pub(crate) fn settles(&self, changes: &Changes, entity: &Entity) -> bool {
        let Some((_, then)) = self.0.iter().find(|(of, _)| of == entity) else {
            return false;
        };
        written_bodies(changes, entity)
            .0
            .iter()
            .all(|bytes| then.contains(bytes))
    }
}

/// Withdraw, beside the rule `changes` retracts from each of `entities`
/// (see [`retracted_rules`]), every other body stored for that rule in
/// `source`, under its entity or under the entity an earlier release
/// stored it under, and the index facts no body left there writes. Only
/// the writes bound for the primary, where rules are stored, are read.
///
/// Answers the entities whose rule was withdrawn. An entity whose
/// retracted bodies read as no rule belonging there, or whose rule the
/// commit installs again, is not among them: a later write of the commit
/// (a rule's firing) may still retract its rule. Nor is one a later write
/// retracts another body from (see [`Withdrawn::settles`]).
pub(crate) async fn withdraw_retracted_rules(
    source: &Source,
    entities: &[Entity],
    changes: &mut Changes,
    env: &Erased,
) -> Result<Withdrawn, CommitError> {
    let mut withdrawn = Vec::new();
    for entity in entities {
        let (retracted, asserted) = written_bodies(changes, entity);
        let belongs = |bytes: &[u8]| match Decoded::read(bytes) {
            Read::Rule(rule) if rule.identity() == *entity => Some(rule),
            _ => None,
        };
        // Only a retraction of the rule that belongs here withdraws it:
        // moving another rule's body off the entity leaves this one, and
        // a commit writing a body of the rule here installs it again.
        let Some(rule) = retracted.iter().find_map(|bytes| belongs(bytes)) else {
            continue;
        };
        if asserted.iter().any(|bytes| belongs(bytes).is_some()) {
            continue;
        }
        // Where the rule may be stored: its entity, and each entity
        // indexed as concluding what it concludes.
        let mut places = vec![entity.clone()];
        let mut facts = Changes::new();
        rule.assert_into(&mut facts);
        let (conclusion, induces) = (conclusion_attr(), induces_attr());
        let probes: Vec<(Relation, Value)> = facts
            .iter()
            .filter(|(_, the, _)| **the == conclusion || **the == induces)
            .map(|(_, the, change)| (the.clone(), change.value().clone()))
            .collect();
        for (the, is) in probes {
            for (_, of, _) in stored(source, env, Selector::new().the(the).is(is)).await? {
                if !places.contains(&of) {
                    places.push(of);
                }
            }
        }
        for place in places {
            withdraw_at(source, env, changes, &place, entity).await?;
        }
        withdrawn.push((entity.clone(), written_bodies(changes, entity).0));
    }
    Ok(Withdrawn(withdrawn))
}

/// Withdraw every body stored under `place` that reads as the rule whose
/// identity is `rule`, and, if `place` is the rule's entity or a body was
/// withdrawn from it, every index fact under it that no body left there
/// writes.
async fn withdraw_at(
    source: &Source,
    env: &Erased,
    changes: &mut Changes,
    place: &Entity,
    rule: &Entity,
) -> Result<(), CommitError> {
    let body: &Relation = &SOURCE;
    let (retracted, asserted) = written_bodies(changes, place);
    let held = stored(
        source,
        env,
        Selector::new().the(body.clone()).of(place.clone()),
    )
    .await?;
    let mut withdrawn = place == rule;
    // A body this release does not read: what it needs is not known.
    let mut opaque = false;
    let mut left: Vec<Decoded> = Vec::new();
    let mut withdraw: Vec<Change> = Vec::new();
    for (_, _, is) in held {
        let Value::Bytes(bytes) = is else {
            continue;
        };
        if retracted.contains(&bytes) {
            continue;
        }
        match Decoded::read(&bytes) {
            Read::Rule(decoded) if decoded.identity() == *rule => {
                withdrawn = true;
                withdraw.push(Change::Retract(Value::Bytes(bytes)));
            }
            Read::Rule(decoded) => left.push(decoded),
            Read::Unmapped(_) | Read::Undecodable => opaque = true,
        }
    }
    if !withdrawn {
        return Ok(());
    }
    changes.put_cell(body.clone(), place.clone(), withdraw);
    for bytes in &asserted {
        if let Read::Rule(decoded) = Decoded::read(bytes) {
            left.push(decoded);
        }
    }
    // The index facts a body left under the entity writes, which the
    // withdrawal keeps.
    let mut kept: HashSet<(Relation, Value)> = HashSet::new();
    for decoded in &left {
        let mut facts = Changes::new();
        decoded.assert_into(&mut facts);
        for (_, the, change) in facts.iter() {
            if the != body {
                kept.insert((the.clone(), change.value().clone()));
            }
        }
    }
    // The commit's own retractions of a kept fact are dropped.
    let attributes: HashSet<Relation> = kept.iter().map(|(the, _)| the.clone()).collect();
    for the in attributes {
        let cell = changes.take_cell(&the, place);
        let cell: Vec<Change> = cell
            .into_iter()
            .filter(|change| {
                !matches!(change, Change::Retract(is) if kept.contains(&(the.clone(), is.clone())))
            })
            .collect();
        changes.put_cell(the, place.clone(), cell);
    }
    if opaque {
        return Ok(());
    }
    // Every other index fact under the entity, stored or written by the
    // commit, which no body left there writes, is withdrawn, unless the
    // commit's last write of it retracts it already. The last write of a
    // fact is the one that holds: a commit retracting a rule and
    // installing it again asserts its indexes after it retracts them.
    let mut written: Vec<((Relation, Value), bool)> = Vec::new();
    for (of, the, change) in changes.iter() {
        if of != place || the == body || !the.as_str().starts_with(RULE) {
            continue;
        }
        let fact = (the.clone(), change.value().clone());
        let retracts = matches!(change, Change::Retract(_));
        match written.iter_mut().find(|(held, _)| *held == fact) {
            Some((_, last)) => *last = retracts,
            None => written.push((fact, retracts)),
        }
    }
    let mut facts: Vec<(Relation, Value)> = written
        .iter()
        .filter(|(_, retracts)| !retracts)
        .map(|(fact, _)| fact.clone())
        .collect();
    for (the, _, is) in stored(source, env, Selector::new().of(place.clone())).await? {
        if the == *body || !the.as_str().starts_with(RULE) {
            continue;
        }
        let fact = (the, is);
        if !written.iter().any(|(held, _)| *held == fact) && !facts.contains(&fact) {
            facts.push(fact);
        }
    }
    for (the, is) in facts {
        if kept.contains(&(the.clone(), is.clone())) {
            continue;
        }
        changes.put_cell(the, place.clone(), vec![Change::Retract(is)]);
    }
    Ok(())
}
