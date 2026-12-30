//! Edits that another device's migration did not know of.
//!
//! A migration writes a reference to a concept anew, under the name the
//! concept has now. That is a claim of its own, newer than an edit another
//! device made before and had not sent. Left at that, the reference would
//! stand over the edit, though nobody chose it again.
//!
//! So a carried claim counts for the one it was carried from. History says
//! which that is: the commit that wrote the reference withdrew the earlier
//! name from the same cell, and the record of it names the claims it took.
//!
//! - Where a side had seen those claims and held them no more, it replaced
//!   them, or took them back. The carried one goes, as they would in a merge.
//! - Where nobody did, and another value of the cell is later than they are,
//!   that value is written again, so it is read, as it would be over them.
//!
//! A reference a person wrote is no carried claim, whatever it names: the
//! commit that wrote it withdrew no earlier name.
//!
//! What is said of a rule, a name or a comment, is carried from the entity the
//! rule had to the one it has now, and is settled alike ([`strays`]). There an
//! edit is no rival in the same cell: it is left on the earlier entity, where
//! nobody reads it, and has to move as well.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{Claim, Context, History as _, Record, Version};
use dialog_corpus::merge::history_scope;
use dialog_corpus::tree::META_NAME;
use dialog_corpus::tree::fetch_spilled;
use dialog_corpus::tree::is_reserved;
use dialog_corpus::{
    DialogCorpusError, Entity, Fact, FactView, Instruction, Relation, Selector, State, Value,
    history_key_version,
};
use dialog_search_tree::{Change, Prefetch};
use futures_util::future::{try_join, try_join_all};
use futures_util::{StreamExt as _, TryStreamExt as _};

use super::{MigrateEnv, holds_many};
use crate::repository::archive::erased;
use crate::repository::branch::context::full_context;
use crate::repository::branch::upgrade::moved_to;
use crate::repository::snapshot::Snapshot;
use crate::rules::{RULE_FACTS, source_attr};
use crate::stack::durable::{standing, unreadable_content};
use crate::{CommitError, Index, Revision};

/// A relation of an entity.
type Cell = (Relation, Entity);

/// What a cell holds: each value, and the versions of its claims.
type Held = Vec<(Value, Vec<Version>)>;

/// The claims that revisions took out of a cell, by revision.
type Taken = Vec<(Version, Vec<Version>)>;

/// What is left to write for the edits a migration did not know of.
#[derive(Default)]
pub(super) struct Settled {
    /// The carried references that go.
    pub(super) withdrawn: Vec<Fact>,
    /// The values written again.
    pub(super) again: Vec<Fact>,
}

/// Settle the references that a migration carried, here or on another device,
/// and the edits that met them in `view`: `arrived` is what came since the
/// rules here last ran, at `mark`, and `renamed` what each name became.
///
/// Reads nothing but `arrived` where no reference came whose earlier name this
/// device did not hold.
pub(super) async fn settle<Env: MigrateEnv>(
    view: &Snapshot,
    mark: Option<&Revision>,
    arrived: &[Instruction],
    renamed: &BTreeMap<Entity, Entity>,
    env: &Env,
) -> Result<Settled, CommitError> {
    let Some(mark) = mark else {
        return Ok(Settled::default());
    };
    // A device that had migrated may hold the reference, and the edit came.
    let moved = has_moved(mark);
    let edits = async {
        if !moved {
            return Ok(BTreeMap::new());
        }
        Box::pin(covered(view, mark, renamed, env)).await
    };
    let came: BTreeSet<Cell> = came(arrived, renamed);
    let covered = edits.await?;
    let cells: BTreeSet<Cell> = came.iter().chain(covered.keys()).cloned().collect();
    if cells.is_empty() {
        return Ok(Settled::default());
    }

    let before = Snapshot::new(view.subject(), mark.clone())?;
    let seen = seen(view, &before, mark, env);
    let held = try_join_all(cells.into_iter().map(async |cell| {
        let (now, was) = try_join(held(view, &cell, env), held(&before, &cell, env)).await?;
        Ok::<_, CommitError>((cell, now, was))
    }));
    let (seen, held) = try_join(seen, held).await?;

    let targets: BTreeSet<&Entity> = renamed.values().collect();
    let settled = held.into_iter().map(async |(cell, now, was)| {
        let mut settled = Settled::default();
        for (value, versions) in &now {
            let Value::Entity(to) = value else { continue };
            if !targets.contains(to) {
                continue;
            }
            let earlier = |is: &Value| match is {
                Value::Entity(name) => name != to && renamed.get(name) == Some(to),
                _ => false,
            };
            let Some(from) = carried_from(view, &cell, earlier, versions, env).await? else {
                continue;
            };
            let fact = |is: &Value| Fact {
                the: cell.0.clone(),
                of: cell.1.clone(),
                is: is.clone(),
            };
            if gone(&seen, &was, &from, versions) || taken(covered.get(&cell), &from, versions) {
                settled.withdrawn.push(fact(value));
                continue;
            }
            // The latest of the others, where it is later than the claim the
            // reference stands for, and not read for the reference alone.
            let others = now.iter().filter(|(other, _)| other != value);
            let latest = others.max_by_key(|(_, versions)| standing(versions));
            if let Some((other, of)) = latest
                && standing(of) > standing(&from)
                && standing(of) < standing(versions)
                && !holds_many(view, &cell.0, env).await?
            {
                settled.again.push(fact(other));
            }
        }
        Ok::<_, CommitError>(settled)
    });
    let mut all = Settled::default();
    for settled in try_join_all(settled).await? {
        all.withdrawn.extend(settled.withdrawn);
        all.again.extend(settled.again);
    }
    Ok(all)
}

/// The cells a reference came into, under the name it has now, where the
/// earlier one did not leave with it: this device did not hold that.
fn came(arrived: &[Instruction], renamed: &BTreeMap<Entity, Entity>) -> BTreeSet<Cell> {
    let mut came = BTreeSet::new();
    let mut left = BTreeSet::new();
    for row in arrived {
        let fact = row.fact();
        let Value::Entity(is) = &fact.is else {
            continue;
        };
        if is_reserved(fact.the.as_str()) {
            continue;
        }
        let cell = (fact.the.clone(), fact.of.clone());
        match row {
            Instruction::Retract(_) => {
                if let Some(to) = renamed.get(is) {
                    left.insert((cell, to.clone()));
                }
            }
            _ => {
                if renamed.values().any(|to| to == is) {
                    came.insert((cell, is.clone()));
                }
            }
        }
    }
    came.difference(&left)
        .map(|(cell, _)| cell.clone())
        .collect()
}

/// The claims that what came since `mark` took out of each cell that holds a
/// reference by a name `renamed` gives, by the revision that took them.
async fn covered<Env: MigrateEnv>(
    view: &Snapshot,
    mark: &Revision,
    renamed: &BTreeMap<Entity, Entity>,
    env: &Env,
) -> Result<BTreeMap<Cell, Taken>, CommitError> {
    let targets: BTreeSet<&Entity> = renamed.values().collect();
    let references = try_join_all(targets.into_iter().map(async |to| {
        let named = Selector::new().is(Value::Entity(to.clone()));
        let facts = view.claims().select(named).to_owned().perform(env).await?;
        let facts: Vec<Fact> = facts.try_collect().await?;
        Ok::<_, CommitError>(facts)
    }));
    let records = came_since(view, mark, env);
    let (references, records) = try_join(references, records).await?;
    let mut covered: BTreeMap<Cell, Taken> = references
        .into_iter()
        .flatten()
        .filter(|fact| !is_reserved(fact.the.as_str()))
        .map(|fact| ((fact.the, fact.of), Vec::new()))
        .collect();
    for (version, record) in records {
        let claim = record.claim();
        let cell = (claim.the.clone(), claim.of.clone());
        if let Some(covered) = covered.get_mut(&cell) {
            covered.push((version, claim.cause.versions().to_vec()));
        }
    }
    covered.retain(|_, records| !records.is_empty());
    Ok(covered)
}

/// The history records that came into `view` since `mark`.
async fn came_since<Env: MigrateEnv>(
    view: &Snapshot,
    mark: &Revision,
    env: &Env,
) -> Result<Vec<(Version, Record)>, CommitError> {
    let store = erased(env);
    let (subject, archive) = (view.subject(), view.archive());
    let tree = |head: &Revision| Index::at(subject.clone(), NodeHash::from(*head.tree.hash()));
    let (then, now) = (tree(mark), tree(&view.revision()));
    let scope = history_scope();
    let mode = Prefetch::Eager;
    let changes = then.differentiate_within_with(&now, &scope[..1], &store, &store, mode);
    let mut changes = Box::pin(changes);
    let mut records = Vec::new();
    while let Some(change) = changes.try_next().await.map_err(DialogCorpusError::from)? {
        let Change::Add(entry) = change else { continue };
        let State::Added(datum) = entry.value else {
            continue;
        };
        // What a peer's record says and this device cannot read takes
        // nothing out.
        let version = history_key_version(&entry.key);
        let spilled = fetch_spilled(&store, &archive, &entry.key).await;
        let (Ok(version), Ok(spilled)) = (version, spilled) else {
            continue;
        };
        let record = Record::try_from_key_datum_with_value(&entry.key, datum, spilled);
        if let Ok(record) = record {
            records.push((version, record));
        }
    }
    Ok(records)
}

/// What the head `mark`, which `before` reads, had seen.
async fn seen<Env: MigrateEnv>(
    view: &Snapshot,
    before: &Snapshot,
    mark: &Revision,
    env: &Env,
) -> Result<Arc<Context>, CommitError> {
    let store = erased(env);
    let (contexts, history) = (view.contexts(), before.history(env));
    let subject = view.subject();
    let known = full_context(mark, &contexts, &subject, &store, &history);
    Ok(Box::pin(known).await?.context)
}

/// What `view` holds in `cell`.
async fn held<Env: MigrateEnv>(
    view: &Snapshot,
    (the, of): &Cell,
    env: &Env,
) -> Result<Held, CommitError> {
    let cell = Selector::new().the(the.clone()).of(of.clone());
    let rows = view.claims().select(cell).perform(env).await?;
    let rows: Vec<FactView> = rows.try_collect().await?;
    let rows = rows.iter().filter_map(|row| {
        let versions = row.versions().copied().collect();
        Some((row.to_owned().ok()?.is, versions))
    });
    Ok(rows.collect())
}

/// The claims that one written into a cell at `versions` was carried from:
/// those of a value that is `earlier` in the cell `was`, which the same commits
/// withdrew. `None` where a person wrote any of it.
async fn carried_from<Env: MigrateEnv>(
    view: &Snapshot,
    (the, of): &Cell,
    earlier: impl Fn(&Value) -> bool,
    versions: &[Version],
    env: &Env,
) -> Result<Option<Vec<Version>>, CommitError> {
    let history = view.history(env);
    let written = versions.iter();
    let written = written.map(async |version| {
        // Of what a peer's record says and this device cannot read, no claim is
        // known to be carried.
        match history.claims_at(version, of, the).await {
            Err(error) if unreadable_content(&error) => Ok(Vec::new()),
            read => read,
        }
    });
    let mut from = Vec::new();
    for claims in try_join_all(written).await? {
        let withdrawn = claims.iter().filter(|claim| earlier(&claim.is));
        let withdrawn = withdrawn.flat_map(|claim| claim.cause.versions());
        let before = from.len();
        from.extend(withdrawn.copied());
        if from.len() == before {
            return Ok(None);
        }
    }
    Ok((!from.is_empty()).then_some(from))
}

/// Whether the claims `from` were gone where a side stood that had `seen` them
/// all and held `was`, and it did not carry them itself, at `versions`.
fn gone(seen: &Context, was: &Held, from: &[Version], versions: &[Version]) -> bool {
    let mut held = was.iter().flat_map(|(_, held)| held);
    from.iter().all(|version| seen.observes(version))
        && !held.any(|held| from.contains(held) || versions.contains(held))
}

/// Whether what came took out all the claims `from`, other than to carry them
/// to the claim that stands at `versions`.
fn taken(came: Option<&Taken>, from: &[Version], versions: &[Version]) -> bool {
    let came = came.into_iter().flatten();
    let came = came.filter(|(by, _)| !versions.contains(by));
    let taken: BTreeSet<&Version> = came.flat_map(|(_, taken)| taken).collect();
    from.iter().all(|version| taken.contains(version))
}

/// What is said of rules that another device moved, and was written where that
/// one did not know of it.
#[derive(Default)]
pub(in crate::repository::branch) struct Strays {
    /// What was carried to a rule and goes.
    pub(in crate::repository::branch) withdrawn: Vec<Fact>,
    /// What was left on the entity a rule had, and the one it has now.
    pub(in crate::repository::branch) left: Vec<(Fact, Entity)>,
}

/// Find what is said of rules that a migration moved, here or on another
/// device, and was written or taken back where that one did not know of it.
/// `arrived` is what came since the rules here last ran, at `mark`.
pub(in crate::repository::branch) async fn strays<Env: MigrateEnv>(
    view: &Snapshot,
    mark: Option<&Revision>,
    arrived: &[Instruction],
    env: &Env,
) -> Result<Strays, CommitError> {
    let Some(mark) = mark else {
        return Ok(Strays::default());
    };
    let mut rules: BTreeMap<Entity, Entity> = arrived
        .iter()
        .filter(|row| matches!(row, Instruction::Retract(_)))
        .filter_map(|row| moves(row.fact()))
        .collect();
    let mut records = Vec::new();
    if has_moved(mark) {
        let (moved, came) = try_join(moved_here(view, env), came_since(view, mark, env)).await?;
        rules.extend(moved);
        records = came;
    }
    if rules.is_empty() {
        return Ok(Strays::default());
    }

    let before = Snapshot::new(view.subject(), mark.clone())?;
    let mut said: BTreeMap<Entity, Vec<Fact>> = BTreeMap::new();
    let (mut came, mut left) = (BTreeSet::new(), BTreeSet::new());
    let names: BTreeMap<&Entity, &Entity> = rules.iter().map(|(old, new)| (new, old)).collect();
    for row in arrived {
        let fact = row.fact();
        if fact.the.as_str().starts_with(RULE_FACTS) {
            continue;
        }
        let key = |of: &Entity| (fact.the.clone(), of.clone(), value(&fact.is));
        match row {
            Instruction::Retract(_) if rules.contains_key(&fact.of) => {
                left.insert(key(&fact.of));
            }
            Instruction::Retract(_) => {}
            _ if rules.contains_key(&fact.of) => {
                let said = said.entry(fact.of.clone()).or_default();
                said.push(fact.clone());
            }
            _ => {
                if let Some(old) = names.get(&fact.of) {
                    came.insert(key(old));
                }
            }
        }
    }
    // What this device said of each before, less what left since.
    let said_of = rules.keys().map(async |old| {
        let of = Selector::new().of(old.clone());
        let facts = before.claims().select(of).perform(env).await?;
        let facts: Vec<FactView> = facts.try_collect().await?;
        let facts = facts.iter().filter_map(|fact| fact.to_owned().ok());
        Ok::<_, CommitError>(facts.collect::<Vec<Fact>>())
    });
    // Its name is Dialog's own, which `arrived` leaves out.
    let name: Relation = META_NAME.parse()?;
    let named = rules.iter().map(async |(old, new)| {
        let of = (name.clone(), new.clone());
        let named = held(view, &of, env).await?;
        Ok::<_, CommitError>((!named.is_empty()).then(|| old.clone()))
    });
    let read = try_join(try_join_all(said_of), try_join_all(named));
    let (said_before, named) = read.await?;
    for fact in said_before.into_iter().flatten() {
        let key = (fact.the.clone(), fact.of.clone(), value(&fact.is));
        if !fact.the.as_str().starts_with(RULE_FACTS) && !left.contains(&key) {
            said.entry(fact.of.clone()).or_default().push(fact);
        }
    }

    let mut covered: BTreeMap<Cell, Taken> = BTreeMap::new();
    for (version, record) in records {
        let claim = record.claim();
        if rules.contains_key(&claim.of) && !claim.the.as_str().starts_with(RULE_FACTS) {
            let cell = (claim.the.clone(), claim.of.clone());
            let taken = claim.cause.versions().to_vec();
            covered.entry(cell).or_default().push((version, taken));
        }
    }
    let written = said.into_values().flatten().map(|fact| (fact.the, fact.of));
    let carried = came.difference(&left);
    let carried = carried.map(|(the, of, _)| (the.clone(), of.clone()));
    let cells: BTreeSet<Cell> = written
        .chain(carried)
        .chain(named.into_iter().flatten().map(|old| (name.clone(), old)))
        .chain(covered.keys().cloned())
        .collect();
    if cells.is_empty() {
        return Ok(Strays::default());
    }

    let seen = seen(view, &before, mark, env);
    let held = try_join_all(cells.into_iter().map(async |cell| {
        let to = (cell.0.clone(), rules[&cell.1].clone());
        let now = try_join(held(view, &to, env), held(view, &cell, env));
        let was = try_join(held(&before, &to, env), held(&before, &cell, env));
        let ((now, left), (mut was, more)) = try_join(now, was).await?;
        was.extend(more);
        Ok::<_, CommitError>((cell, now, left, was))
    }));
    let (seen, held) = try_join(seen, held).await?;
    let mut strays = Strays::default();
    for (cell, now, left, was) in held {
        let to = &rules[&cell.1];
        // What stands for the rule already: when the latest of it was written,
        // where that was carried as what it was carried from.
        let mut latest = None;
        for (is, versions) in &now {
            let same = |earlier: &Value| earlier == is;
            let from = carried_from(view, &cell, same, versions, env).await?;
            let Some(from) = from else {
                // A person said this of the rule as it is now.
                latest = Some(None);
                break;
            };
            if gone(&seen, &was, &from, versions) || taken(covered.get(&cell), &from, versions) {
                strays.withdrawn.push(Fact {
                    the: cell.0.clone(),
                    of: to.clone(),
                    is: is.clone(),
                });
            } else {
                latest = latest.max(Some(standing(&from)));
            }
        }
        for (is, versions) in left {
            let stands = match &latest {
                None => true,
                Some(Some(latest)) => standing(&versions) > Some(*latest),
                Some(None) => false,
            };
            if stands || holds_many(view, &cell.0, env).await? {
                let (the, of) = cell.clone();
                strays.left.push((Fact { the, of, is }, to.clone()));
            }
        }
    }
    Ok(strays)
}

/// A value to tell it from others by.
fn value(is: &Value) -> (u8, Vec<u8>) {
    (is.data_type().into(), is.to_bytes())
}

/// Whether the rules here ran last on this release: the branch was migrated.
fn has_moved(mark: &Revision) -> bool {
    matches!(mark.format.level(), Ok(level) if level > 0)
}

/// The entity a rule had and the one it has now, where `fact` is the body an
/// earlier release stored it as.
fn moves(fact: &Fact) -> Option<(Entity, Entity)> {
    let Value::Bytes(body) = &fact.is else {
        return None;
    };
    if fact.the != source_attr() {
        return None;
    }
    let to = moved_to(body)?;
    (to != fact.of).then(|| (fact.of.clone(), to))
}

/// The entity each rule `view` stores had before a migration, and the one it
/// has: the commit that stored it withdrew the body it was made from.
async fn moved_here<Env: MigrateEnv>(
    view: &Snapshot,
    env: &Env,
) -> Result<Vec<(Entity, Entity)>, CommitError> {
    let bodies = Selector::new().the(source_attr());
    let bodies = view.claims().select(bodies).perform(env).await?;
    let bodies: Vec<FactView> = bodies.try_collect().await?;
    let by: BTreeSet<Version> = bodies
        .iter()
        .flat_map(|body| body.versions().copied())
        .collect();
    let history = view.history(env);
    let moved = by.iter().map(async |version| {
        let mut moved = Vec::new();
        let mut records = Box::pin(history.select(version));
        while let Some(read) = records.next().await {
            match read {
                Ok((_, Record::Retract(claim))) => {
                    let Claim { the, of, is, .. } = claim;
                    moved.extend(moves(&Fact { the, of, is }));
                }
                Ok(_) => {}
                // A peer's, which says nothing here.
                Err(error) if unreadable_content(&error) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok::<_, CommitError>(moved)
    });
    Ok(try_join_all(moved).await?.into_iter().flatten().collect())
}
