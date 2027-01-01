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
//! [`Branch::migrate`](crate::Branch::migrate) reads and
//! installs again, so a rule a user retracted would come back.
//!
//! What a commit promises, once every write is in, its rules' firings
//! too: at each entity where it, or a rule's firing in it, retracts a
//! rule body, every body of a rule whose own body it retracts there is
//! gone unless it writes one back, and the `dialog.rule/*` index facts
//! left are those that were there or that it asserts which a readable
//! body left there writes, with, only where a body this release cannot
//! read is left too, those that were there or that it asserts which it
//! does not retract. So a retraction never takes an index fact a body
//! left needs, and never leaves one no body needs, but beside bytes it
//! cannot read, where what they need is not known.
//!
//! A retraction of a body that reads as the rule belonging under its
//! entity withdraws every body stored for that rule, unless the commit
//! writes a body of the rule there again. Such a body is looked for under
//! the rule's entity, under every entity that holds the body this release
//! writes, whatever else it holds, and under every entity indexed as
//! concluding what the rule concludes (`dialog.rule/conclusion`, or
//! `dialog.rule/induces` for an inductive rule), by the name the concept has
//! now or had in an earlier release, which is where an earlier release stored
//! it with its indexes. A body in the bytes of an earlier release, without
//! them, is not found. An honest replica leaves one: 0.5.0 stored rules that
//! differ only in a layer under one entity, and retracting one of them there
//! took the index they shared. A peer can write one under any entity. It
//! stays, and finding it would mean reading every body stored on each commit
//! that retracts a rule. A migration reads every body, and withdraws it where
//! the rule was uninstalled, which its own body says. Where the rule was
//! retracted nothing says so, and it installs the rule again from it: that is
//! a known limit. A body that reads as another rule is
//! left, with the index facts it writes: an earlier release stored rules
//! that differ only in a layer under one entity, and the upgrade moves
//! such a body under its own identity.
//!
//! Bodies are withdrawn twice: before the rules run, so a rule the
//! commit retracts does not fire in it, and once they have run, for a
//! body a firing retracted. The index facts are settled once, after
//! both, from what every write leaves under each entity: nothing a pass
//! decides before a firing is undone by it. Only writes to the primary
//! are read: a rule a layer holds is retracted with its indexes there,
//! and a body left beside it is inert, as nothing upgrades a layer.
//!
//! An uninstall takes a rule's index facts and leaves its body
//! ([`uninstalled_rules`]). A body that a migration would install again is
//! withdrawn with them: one stored for the rule under another entity, one in an
//! earlier format, and one that is not of the entity uninstalled. The body of
//! another rule goes from the entity uninstalled alone: that rule's own entity
//! keeps it. Withdrawing one body beside the rule's own puts no index fact
//! back, unless a rule's firing installs the rule again.
//!
//! A commit that retracts no rule body pays for two passes over its
//! writes, one before the rules run and one after, and allocates nothing
//! for them: the lookups run only for a rule body a commit retracts.

use crate::CommitError;
use crate::placement::memory_layer;
use crate::repository::branch::session::{Composite, Erased, select_from_source};
use crate::repository::branch::upgrade::{Decoded, Read};
use crate::repository::source::Source;
use crate::rules::is_body;
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::{META_MOVED_FROM, is_rule_storage};
use dialog_corpus::{Change, Changes, Entity, Relation, Selector, Value};
use dialog_query::definition::{NamedDefinition, NamedError};
use dialog_query::rule::body::{FORMAT, format_of};
use dialog_query::rule::source::{maps_at, names_attr};
use dialog_query::rule::statement::{
    conclusion_attr, derives_attr, induces_attr, on_attr, source_attr,
};
use futures_util::TryStreamExt as _;
use futures_util::future::{try_join, try_join_all};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::iter::once;
use std::sync::LazyLock;

/// The relation a rule's body is stored under, built once: every commit
/// looks for it.
static SOURCE: LazyLock<Relation> = LazyLock::new(source_attr);

/// The relation an effect is found by.
static FOUND_BY: LazyLock<Relation> = LazyLock::new(on_attr);

/// The relations that say of an entity that it is a deduction or an effect:
/// what each is found by, and what each concludes, which is all a release
/// before `dialog.rule/derives` stored of a deduction.
static INDEXING: LazyLock<[Relation; 4]> =
    LazyLock::new(|| [derives_attr(), on_attr(), conclusion_attr(), induces_attr()]);

/// Each entity `changes` retracts a rule body from, in the order first
/// retracted. A commit retracting no body pays for one pass over its
/// writes and allocates nothing, so a caller awaits
/// [`withdraw_retracted_rules`] or [`settle_retracted_rules`] only when
/// this is not empty.
pub(crate) fn retracted_rules(changes: &Changes) -> Vec<Entity> {
    let body: &Relation = &SOURCE;
    let mut entities: Vec<Entity> = Vec::new();
    for (of, the, change) in changes.iter() {
        if matches!(change, Change::Retract(was) if is_body(was))
            && the == body
            && !entities.contains(of)
        {
            entities.push(of.clone());
        }
    }
    entities
}

/// Each entity `changes` may uninstall the rule of: it takes a fact a rule is
/// stored as there, an index fact or a body that is not the entity's own, and
/// writes none. One whose own body it takes retracts the rule
/// ([`retracted_rules`]).
pub(crate) fn uninstalled_rules(changes: &Changes) -> Vec<Entity> {
    let mut taken: Vec<Entity> = Vec::new();
    let mut kept: HashSet<Entity> = HashSet::new();
    for (of, the, change) in changes.iter() {
        if !is_rule_storage(the.as_str()) {
            continue;
        }
        if !matches!(change, Change::Retract(_)) || (*the == *SOURCE && belongs(change, of)) {
            kept.insert(of.clone());
        } else if !taken.contains(of) {
            taken.push(of.clone());
        }
    }
    taken.retain(|of| !kept.contains(of));
    taken
}

/// Whether the value `change` writes or takes is a body of the rule `entity`.
fn belongs(change: &Change, entity: &Entity) -> bool {
    let body = change.value();
    is_body(body) && matches!(Decoded::read(body), Read::Rule(rule) if rule.identity() == *entity)
}

/// Withdraw, beside what `changes` takes from each of `entities`
/// (see [`uninstalled_rules`]) that is left with no fact a rule is installed
/// by ([`INDEXING`]), every body a migration would install a rule of again:
/// one under the entity that is not the rule's own as this release writes it,
/// and one stored for the entity's rule elsewhere. Answers the entities left
/// with none, for [`settle_retracted_rules`].
pub(crate) async fn withdraw_uninstalled_rules(
    source: &Source,
    entities: &[Entity],
    changes: &mut Changes,
    env: &Erased<'_>,
) -> Result<Vec<Entity>, CommitError> {
    let body: &Relation = &SOURCE;
    let mut uninstalled = Vec::new();
    for entity in entities {
        let held = stored(source, env, Selector::new().of(entity.clone())).await?;
        // One index fact taken where others stay, as a caller clears one a peer
        // wrote, uninstalls nothing.
        let taken: Vec<(Relation, Value)> = changes
            .iter()
            .filter(|(of, _, change)| *of == entity && matches!(change, Change::Retract(_)))
            .map(|(_, the, change)| (the.clone(), change.value().clone()))
            .collect();
        let taken =
            |the: &Relation, is: &Value| taken.iter().any(|(at, was)| at == the && was == is);
        if (held.iter()).any(|(the, _, is)| INDEXING.contains(the) && !taken(the, is)) {
            continue;
        }
        uninstalled.push(entity.clone());
        let bodies = held.into_iter().filter(|(the, _, _)| the == body);
        let mut withdraw = Vec::new();
        for (_, _, is) in bodies {
            if !is_body(&is) {
                continue;
            }
            let own = match Decoded::read(&is) {
                Read::Rule(rule) => {
                    // A body of another rule, as a peer may store here, says
                    // nothing of where that rule is installed.
                    if rule.identity() == *entity {
                        for place in places(source, env, &rule).await? {
                            if place != *entity {
                                withdraw_at(source, env, changes, &place, entity).await?;
                            }
                        }
                    }
                    rule.identity() == *entity && rule.stored() == is
                }
                // One of a newer release is not this one's to judge: it is no
                // rule here, and no upgrade here installs it.
                Read::Unmapped(_) | Read::Undecodable(_) => match &is {
                    Value::Bytes(bytes) => format_of(bytes).is_some_and(|format| format > FORMAT),
                    _ => matches!(NamedDefinition::of(&is), Err(NamedError::Newer { .. })),
                },
            };
            if !own && !taken(body, &is) {
                withdraw.push(Change::Retract(is));
            }
        }
        if !withdraw.is_empty() {
            // The engine's own retraction, written as machinery.
            changes.mark_recorded(None, body, entity);
            changes.put_cell(body.clone(), entity.clone(), withdraw);
        }
    }
    Ok(uninstalled)
}

/// Whether `changes` writes a body of the rule `entity` under it.
fn installs(changes: &Changes, entity: &Entity) -> bool {
    changes.iter().any(|(of, the, change)| {
        of == entity
            && *the == *SOURCE
            && matches!(change, Change::Assert(..) | Change::AssertThrough(..))
            && belongs(change, entity)
    })
}

/// Where `rule` is stored: its entity, each entity that holds the body this
/// release writes, and each indexed as concluding what it concludes
/// ([`concludes`]) that holds another body of it. What it derives finds none
/// more of these, and the bodies of the other rules that derive it, which may
/// be many, would be read for it.
async fn places(
    source: &Source,
    env: &Erased<'_>,
    rule: &Decoded,
) -> Result<Vec<Entity>, CommitError> {
    let identity = rule.identity();
    let mut probes = concludes(rule);
    probes.retain(|(the, _)| *the != derives_attr());
    probes.push((SOURCE.clone(), rule.stored()));
    let found = try_join_all(
        probes
            .into_iter()
            .map(|(the, is)| stored(source, env, Selector::new().the(the).is(is))),
    )
    .await?;
    let mut others: Vec<Entity> = Vec::new();
    for (_, of, _) in found.into_iter().flatten() {
        if of != identity && !others.contains(&of) {
            others.push(of);
        }
    }
    // Every rule that concludes the concept is among them, so their bodies are
    // read together, and those that hold another rule are left out.
    let bodies = try_join_all(others.iter().map(|of| {
        let bodies = Selector::new().the(SOURCE.clone()).of(of.clone());
        stored(source, env, bodies)
    }))
    .await?;
    let of_it = |bodies: Vec<(Relation, Entity, Value)>| {
        bodies.iter().any(|(_, _, is)| {
            is_body(is)
                && matches!(Decoded::read(is), Read::Rule(held) if held.identity() == identity)
        })
    };
    let mut places = vec![identity.clone()];
    let held = others.into_iter().zip(bodies);
    places.extend(held.filter_map(|(of, bodies)| of_it(bodies).then_some(of)));
    Ok(places)
}

/// Whether `the` says of an entity that a rule is installed there
/// ([`INDEXING`]).
pub(crate) fn installs_by(the: &Relation) -> bool {
    INDEXING.contains(the)
}

/// The index facts, each its relation and its value, that say what `rule`
/// concludes: each relation it derives, and the concept it was written
/// against, by the name that has now or had in an earlier release. A rule may
/// be stored with either alone: a release before `dialog.rule/derives` wrote
/// the concept, and one to come may write no more than the relations (#2358).
/// An entity that holds a body of it and none of these holds the rule
/// uninstalled.
pub(crate) fn concludes(rule: &Decoded) -> Vec<(Relation, Value)> {
    let mut facts = Changes::new();
    rule.assert_into(&mut facts);
    let (conclusion, induces) = (conclusion_attr(), induces_attr());
    let derives = derives_attr();
    let mut probes: Vec<(Relation, Value)> = Vec::new();
    for (_, the, change) in facts.iter() {
        if *the == derives {
            probes.push((the.clone(), change.value().clone()));
        }
        if *the != conclusion && *the != induces {
            continue;
        }
        let earlier = rule.earlier_conclusions().into_iter().map(Value::Entity);
        for is in once(change.value().clone()).chain(earlier) {
            if !probes.contains(&(the.clone(), is.clone())) {
                probes.push((the.clone(), is));
            }
        }
    }
    probes
}

/// The bodies `changes` retracts from and asserts under `entity`, each
/// net of the other: a body retracted and then asserted again is
/// asserted, and the other way round.
fn written_bodies(changes: &Changes, entity: &Entity) -> (Vec<Value>, Vec<Value>) {
    let body: &Relation = &SOURCE;
    let mut retracted: Vec<Value> = Vec::new();
    let mut asserted: Vec<Value> = Vec::new();
    for (of, the, change) in changes.iter() {
        if of != entity || the != body {
            continue;
        }
        let written = change.value();
        if !is_body(written) {
            continue;
        }
        retracted.retain(|held| held != written);
        asserted.retain(|held| held != written);
        match change {
            Change::Retract(_) | Change::RetractThrough(..) => retracted.push(written.clone()),
            Change::Assert(..) | Change::AssertThrough(..) => asserted.push(written.clone()),
        }
    }
    (retracted, asserted)
}

/// The rules `writes` leaves without a body: a body of the rule that belongs
/// under its entity leaves, and none comes back. Each is a body written under
/// an entity, and whether it is asserted, in the order written.
pub(crate) fn withdrawn_rules<'w>(
    writes: impl Iterator<Item = (&'w Entity, &'w Value, bool)>,
) -> BTreeSet<Entity> {
    let mut last: HashMap<(&Entity, &Value), bool> = HashMap::new();
    for (of, is, asserted) in writes {
        if is_body(is) {
            last.insert((of, is), asserted);
        }
    }
    let belongs = |of: &Entity, body: &Value| matches!(Decoded::read(body), Read::Rule(rule) if rule.identity() == *of);
    let (mut gone, mut stays) = (BTreeSet::new(), BTreeSet::new());
    for ((of, body), asserted) in last {
        let seen = if asserted { &mut stays } else { &mut gone };
        if belongs(of, body) {
            seen.insert(of.clone());
        }
    }
    gone.retain(|rule| !stays.contains(rule));
    gone
}

/// Whether `changes` takes a fact an effect is found by.
pub(crate) fn unfiles(changes: &Changes) -> bool {
    let mut writes = changes.iter();
    writes.any(|(_, the, change)| {
        matches!(change, Change::Retract(_) | Change::RetractThrough(..)) && *the == *FOUND_BY
    })
}

/// The effects `writes` takes a fact they are found by from and gives none
/// back, each with those it takes. Each is a `dialog.rule/on` fact, and whether
/// it is asserted, in the order written. One that holds another stays in force,
/// and one that is left with none is uninstalled ([`uninstalled_rules`]).
pub(crate) fn unfiled_effects<'w>(
    writes: impl Iterator<Item = (&'w Entity, &'w Value, bool)>,
) -> BTreeMap<Entity, Vec<Value>> {
    let mut last: BTreeMap<&Entity, Vec<(&Value, bool)>> = BTreeMap::new();
    for (of, is, asserted) in writes {
        let facts = last.entry(of).or_default();
        facts.retain(|(held, _)| *held != is);
        facts.push((is, asserted));
    }
    last.retain(|_, facts| facts.iter().all(|(_, asserted)| !asserted));
    let taken = last.into_iter().map(|(of, facts)| {
        let facts = facts.into_iter().map(|(is, _)| is.clone());
        (of.clone(), facts.collect())
    });
    taken.collect()
}

/// The effects `changes` uninstalls from the line `sources` read: it takes the
/// last fact each is found by there, whether or not the body goes too.
async fn uninstalled_effects(
    sources: &[&Source],
    changes: &Changes,
    env: &Erased<'_>,
) -> Result<BTreeSet<Entity>, CommitError> {
    let on: &Relation = &FOUND_BY;
    let written = changes.iter().filter(|(_, the, _)| *the == on);
    let unfiled = unfiled_effects(written.map(|(of, _, change)| {
        let asserted = matches!(change, Change::Assert(..) | Change::AssertThrough(..));
        (of, change.value(), asserted)
    }));
    let unfiled = unfiled.into_iter().map(async |(effect, taken)| {
        let held = sources.iter().map(|source| {
            let on = Selector::new().the(on.clone()).of(effect.clone());
            stored(source, env, on)
        });
        let held = try_join_all(held).await?;
        let mut held = held.iter().flatten();
        Ok::<_, CommitError>(held.all(|(_, _, is)| taken.contains(is)).then_some(effect))
    });
    Ok(try_join_all(unfiled).await?.into_iter().flatten().collect())
}

/// The rules a commit withdraws, by the layer that held them: from the primary,
/// read at `primary`, by `changes`, and from the layers of `composite` by
/// `shares`. A rule goes with its body, and an effect with the last fact it is
/// found by.
pub(crate) async fn withdrawals(
    changes: &Changes,
    primary: &Source,
    shares: impl Iterator<Item = &(Entity, Changes)>,
    composite: &Composite,
    env: &Erased<'_>,
) -> Result<Vec<(Entity, BTreeSet<Entity>)>, CommitError> {
    let body: &Relation = &SOURCE;
    let bodies = |changes: &Changes| {
        let written = changes.iter().filter(|(_, the, _)| *the == body);
        withdrawn_rules(written.map(|(of, _, change)| {
            let asserted = matches!(change, Change::Assert(..) | Change::AssertThrough(..));
            (of, change.value(), asserted)
        }))
    };
    let mut withdrawn = Vec::new();
    let mut gone = bodies(changes);
    gone.extend(uninstalled_effects(&[primary], changes, env).await?);
    withdrawn.push((memory_layer(), gone));
    for (layer, share) in shares.filter(|(_, share)| share.has_recorded()) {
        let lines = composite.sources.iter().zip(&composite.names);
        let lines = lines.filter(|(_, name)| name.as_ref() == Some(layer));
        let lines: Vec<&Source> = lines.map(|(line, _)| line).collect();
        let mut gone = bodies(share);
        gone.extend(uninstalled_effects(&lines, share, env).await?);
        withdrawn.push((layer.clone(), gone));
    }
    withdrawn.retain(|(_, rules)| !rules.is_empty());
    Ok(withdrawn)
}

/// Every fact `selector` reads from `source`.
async fn stored(
    source: &Source,
    env: &Erased<'_>,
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

/// Withdraw, beside the rule `changes` retracts from each of `entities`
/// (see [`retracted_rules`]), every other body stored for that rule in
/// `source`, under its entity or under the entity an earlier release
/// stored it under. An entity whose retracted bodies read as no rule
/// belonging there, or whose rule the commit installs again, keeps its
/// bodies. Only bodies: the index facts are settled once every write is
/// in (see [`settle_retracted_rules`]). Only the writes bound for the
/// primary, where rules are stored, are read.
pub(crate) async fn withdraw_retracted_rules(
    source: &Source,
    entities: &[Entity],
    changes: &mut Changes,
    env: &Erased<'_>,
) -> Result<(), CommitError> {
    for entity in entities {
        let (retracted, asserted) = written_bodies(changes, entity);
        let belongs = |body: &Value| match Decoded::read(body) {
            Read::Rule(rule) if rule.identity() == *entity => Some(rule),
            _ => None,
        };
        // Only a retraction of the rule that belongs here withdraws it:
        // moving another rule's body off the entity leaves this one, and
        // a commit writing a body of the rule here installs it again.
        let Some(rule) = retracted.iter().find_map(belongs) else {
            continue;
        };
        if asserted.iter().any(|body| belongs(body).is_some()) {
            continue;
        }
        let places = places(source, env, &rule).await?;
        for place in places {
            withdraw_at(source, env, changes, &place, entity).await?;
        }
    }
    Ok(())
}

/// Withdraw every body stored under `place` that reads as the rule whose
/// identity is `rule` and that `changes` does not retract already.
async fn withdraw_at(
    source: &Source,
    env: &Erased<'_>,
    changes: &mut Changes,
    place: &Entity,
    rule: &Entity,
) -> Result<(), CommitError> {
    let body: &Relation = &SOURCE;
    let (retracted, _) = written_bodies(changes, place);
    let held = stored(
        source,
        env,
        Selector::new().the(body.clone()).of(place.clone()),
    )
    .await?;
    let mut withdraw: Vec<Change> = Vec::new();
    for (_, _, is) in held {
        if !is_body(&is) || retracted.contains(&is) {
            continue;
        }
        if let Read::Rule(decoded) = Decoded::read(&is)
            && decoded.identity() == *rule
        {
            withdraw.push(Change::Retract(is));
        }
    }
    // The engine's own retraction, written as machinery where nothing
    // else wrote the cell.
    if !withdraw.is_empty() {
        changes.mark_recorded(None, body, place);
    }
    changes.put_cell(body.clone(), place.clone(), withdraw);
    Ok(())
}

/// Once the rules have run: withdraw every other body of each rule a
/// firing retracted a body of, as [`withdraw_retracted_rules`] does for
/// the commit's own, and then settle the index facts under every entity
/// a body is retracted from, by the commit or by a firing, as the
/// promise above says. One of `uninstalled`
/// (see [`withdraw_uninstalled_rules`]) that no firing installs again keeps
/// the bodies left there, which need no index fact.
pub(crate) async fn settle_retracted_rules(
    source: &Source,
    entities: &[Entity],
    uninstalled: &[Entity],
    changes: &mut Changes,
    env: &Erased<'_>,
) -> Result<(), CommitError> {
    let mut entities = entities.to_vec();
    entities.retain(|of| !uninstalled.contains(of) || installs(changes, of));
    withdraw_retracted_rules(source, &entities, changes, env).await?;
    for place in retracted_rules(changes) {
        let out = uninstalled.contains(&place) && !installs(changes, &place);
        settle_at(source, env, changes, &place, out).await?;
    }
    Ok(())
}

/// Withdraw every source map stored of the rule at `place`
/// ([`dialog_query::rule::source`]), which no body is left at: a map
/// says how a rule was written, and outlives no rule. So does what an
/// earlier release stored the rule under ([`META_MOVED_FROM`]): the same rule
/// written here later was not moved. What the commit
/// retracts itself, as a rule's retraction through its statement
/// withdraws its own map, is not retracted twice.
async fn withdraw_maps(
    source: &Source,
    env: &Erased<'_>,
    changes: &mut Changes,
    place: &Entity,
) -> Result<(), CommitError> {
    let moved: Relation = META_MOVED_FROM.parse()?;
    let held = async |the: Relation, of: Entity| {
        let said = Selector::new().the(the.clone()).of(of.clone());
        let held = stored(source, env, said).await?;
        Ok::<_, CommitError>((the, of, held))
    };
    let (names, moved) = try_join(
        held(names_attr(), maps_at(place)),
        held(moved, place.clone()),
    )
    .await?;
    for (the, of, held) in [names, moved] {
        if held.is_empty() {
            continue;
        }
        let mut cell = changes.take_cell(&the, &of);
        for (_, _, is) in held {
            let retracted = cell
                .iter()
                .any(|change| matches!(change, Change::Retract(held) if *held == is));
            if !retracted {
                cell.push(Change::Retract(is));
            }
        }
        // The engine's own retraction, written as machinery.
        changes.mark_recorded(None, &the, &of);
        changes.put_cell(the, of, cell);
    }
    Ok(())
}

/// Settle the index facts under `place` by the bodies left there once
/// every write is in: those a readable body left writes are kept, the
/// commit's retractions of them dropped, and, unless a body this release
/// cannot read is left too, every other one is withdrawn. Where the rule there
/// is `uninstalled`, no body needs one and the commit's own retractions stand.
async fn settle_at(
    source: &Source,
    env: &Erased<'_>,
    changes: &mut Changes,
    place: &Entity,
    uninstalled: bool,
) -> Result<(), CommitError> {
    let body: &Relation = &SOURCE;
    let (retracted, asserted) = written_bodies(changes, place);
    let held = stored(
        source,
        env,
        Selector::new().the(body.clone()).of(place.clone()),
    )
    .await?;
    // A body this release does not read: what it needs is not known.
    let mut opaque = false;
    let mut left: Vec<Decoded> = Vec::new();
    let held = held.into_iter().map(|(_, _, is)| is);
    let held = held.filter(|is| is_body(is) && !retracted.contains(is));
    for body in held.chain(asserted) {
        match Decoded::read(&body) {
            Read::Rule(decoded) => left.push(decoded),
            Read::Unmapped(_) | Read::Undecodable(_) => opaque = true,
        }
    }
    // No body is left: the rule is gone, and its source maps with it.
    if left.is_empty() && !opaque {
        withdraw_maps(source, env, changes, place).await?;
    }
    if uninstalled && !left.is_empty() {
        return Ok(());
    }
    // The index facts a body left under the entity writes, which stay.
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
    // A fact under `dialog.rule/` that is no rule's storage, a peer's
    // `dialog.rule/x`, is no index of a rule: a commit does not withdraw
    // it. What retires the entity whole, `Branch::migrate`,
    // withdraws it as machinery.
    let index = |the: &Relation| is_rule_storage(the.as_str());
    for (of, the, change) in changes.iter() {
        if of != place || the == body || !index(the) {
            continue;
        }
        let fact = (the.clone(), change.value().clone());
        let retracts = matches!(change, Change::Retract(_) | Change::RetractThrough(..));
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
        if the == *body || !index(&the) {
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
        // The engine's own retraction, written as machinery where
        // nothing else wrote the cell.
        changes.mark_recorded(None, &the, place);
        changes.put_cell(the, place.clone(), vec![Change::Retract(is)]);
    }
    Ok(())
}
