//! What another device's migration wrote again over what this one, which had
//! migrated before, has changed since and not sent.
//!
//! A migration writes a value again so that it stays newer than a reference it
//! carries (see [`overruled`](super::overruled)). The value is then newer also
//! than what a device changed that had migrated earlier. That one merges by a
//! pull, and no migration follows it. So the pull weighs the two, and writes the
//! later change again on top of the merge.
//!
//! A migration that is pushed is minted on a line that says what it is. The
//! last commit of each line that comes is looked up by any pull that merges, so
//! that a migration came is known from a record that was read.

use std::collections::BTreeSet;

use dialog_corpus::history::{CausalityCache, Context, ContextCache, Origin, TreeHistory};
use dialog_corpus::tree::{WRITTEN_AGAIN, is_reserved};
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Statement as _, Update as _, Value};
use dialog_search_tree::Cache;
use futures_util::future::{try_join, try_join_all};
use futures_util::stream;
use tokio::sync::oneshot;

use super::carried::{Came, Cell, Names, Unsent, came_since, carried_in, held, written_beyond};
use super::overruled::{Ages, Beside, Moves, Reads, Stored, ages_of, overrule, told};
use super::{Said, holds_many, write_again};
use crate::repository::archive::erased;
use crate::repository::branch::commit::Commit;
use crate::repository::branch::registry::RegistryEnv;
use crate::repository::snapshot::Snapshot;
use crate::repository::source::Caches;
use crate::stack::durable::standing;
use crate::{Branch, CommitError, Revision};

/// What the entity of a migration's line begins with.
const LINE: &str = "dialog:migration/";

/// The lines migrations were minted on.
pub(in crate::repository::branch) type Lines = BTreeSet<Origin>;

/// A line of its own for a migration.
///
/// Random, as a snapshot's is: no two that are given up may share one.
pub(super) fn line() -> Result<Entity, CommitError> {
    let line = Entity::new()?;
    let (_, id) = line.as_str().rsplit_once(':').unwrap_or_default();
    Ok(format!("{LINE}{id}").parse()?)
}

/// Whether what was minted on `line` is a migration's.
pub(in crate::repository::branch) fn migrates_on(line: &Entity) -> bool {
    line.as_str().starts_with(LINE)
}

/// What came of other devices' migrations, and what this one had not sent.
pub(in crate::repository::branch) struct Met {
    came: Vec<Came>,
    lines: Lines,
    unsent: Vec<Unsent>,
    reads: Reads,
}

/// Read what `theirs` brings `branch`, at the head `ours`, of the migrations
/// whose `lines` are told. Each head is given with what it has seen. Reads
/// nothing where no line is told.
pub(in crate::repository::branch) async fn met<Env: RegistryEnv>(
    branch: &Branch,
    (ours, seen): (&Revision, &Context),
    (theirs, their): (&Revision, &Context),
    lines: oneshot::Receiver<Lines>,
    env: &Env,
) -> Result<Option<Met>, CommitError> {
    let mut lines = lines.await.unwrap_or_default();
    if migrates_on(&theirs.branch) {
        lines.insert(theirs.origin());
    }
    if lines.is_empty() {
        return Ok(None);
    }
    let (subject, store) = (branch.subject(), erased(env));
    let history = TreeHistory::from_root(subject.clone(), ours.tree.hash(), store);
    let mut unsent = written_beyond(&history, seen, their).await?;
    unsent.retain(|(_, the, _)| !is_reserved(the.as_str()));
    if unsent.is_empty() {
        return Ok(None);
    }
    let (own, other) = (staged(branch, ours)?, staged(branch, theirs)?);
    // What no rule here reads or concludes, and is no reference, is weighed
    // against nothing.
    let rules = Reads::of(&own, env).await?;
    let cells = unsent.iter().map(|(_, the, of)| (the.clone(), of.clone()));
    let cells: BTreeSet<Cell> = cells.collect();
    let cells = cells.into_iter().map(async |cell| {
        let holds = held(&own, &cell, env).await?;
        let refers = holds.iter().any(|(is, _)| matches!(is, Value::Entity(_)));
        // One that is taken back may have been one.
        let weighs = refers || holds.is_empty() || rules.read(&cell.0) || rules.conclude(&cell.0);
        Ok::<_, CommitError>(weighs.then_some(cell))
    });
    let cells = try_join_all(cells).await?.into_iter().flatten();
    let cells: BTreeSet<Cell> = cells.collect();
    unsent.retain(|(_, the, of)| cells.contains(&(the.clone(), of.clone())));
    if unsent.is_empty() {
        return Ok(None);
    }
    let came = came_since(&subject, ours, theirs, store);
    let (came, theirs) = try_join(came, Reads::of(&other, env)).await?;
    Ok(Some(Met {
        came,
        lines,
        unsent,
        reads: rules.and(theirs),
    }))
}

/// A view of `branch` at `at`, whose commits are a migration's.
fn staged(branch: &Branch, at: &Revision) -> Result<Snapshot, CommitError> {
    let entries = branch.caches().limits.entry_capacity();
    let caches = Caches {
        causality: CausalityCache::deferred(entries),
        contexts: ContextCache::deferred(entries),
        records: Cache::deferred(entries),
        ..branch.caches()
    };
    Ok(Snapshot::staged(
        branch.subject(),
        at.clone(),
        caches,
        line()?,
    ))
}

/// Weigh `met` in `merged`, which this device's head `ours`, that has `seen`
/// what it says, was merged into: write again on top of it what is the later by
/// what each claim stands for and is not read. `None` where that is nothing.
pub(in crate::repository::branch) async fn weigh<Env: RegistryEnv>(
    branch: &Branch,
    met: &Met,
    (ours, seen): (&Revision, &Context),
    merged: &Revision,
    env: &Env,
) -> Result<Option<Revision>, CommitError> {
    let came = carried_in(&met.came, &Names::default(), &met.lines).dated;
    if came.is_empty() {
        return Ok(None);
    }
    let (view, before) = (staged(branch, merged)?, staged(branch, ours)?);
    let mut ages = Ages::default();
    for came in &came {
        ages.stands(came);
    }

    // Of the cells either changed, what they hold and what they held here.
    let changed = met.unsent.iter().map(|(_, the, of)| (the, of));
    let changed: BTreeSet<_> = changed.collect();
    let brought = came.iter().map(|came| (&came.fact.the, &came.fact.of));
    let brought: BTreeSet<_> = brought.collect();
    let cells = changed.union(&brought).map(|(the, of)| {
        let cell = ((*the).clone(), (*of).clone());
        (
            cell,
            changed.contains(&(*the, *of)),
            brought.contains(&(*the, *of)),
        )
    });
    let cells = cells.map(async |(cell, ours, theirs)| {
        if !met.reads.conclude(&cell.0) && !(ours && theirs) {
            return Ok(None);
        }
        let was = async {
            match ours {
                true => held(&before, &cell, env).await,
                false => Ok(Default::default()),
            }
        };
        let read = try_join(held(&view, &cell, env), was);
        let ((now, was), many) = try_join(read, holds_many(&before, &cell.0, env)).await?;
        Ok::<_, CommitError>(Some((cell, ours, now, was, many)))
    });
    let mut writes = Changes::new();
    let mut done = BTreeSet::new();
    let mut again = Vec::new();
    let mut stored = Stored::new();
    for (cell, ours, now, was, many) in try_join_all(cells).await?.into_iter().flatten() {
        let mut stay = Vec::new();
        for (is, versions) in now {
            let fact = Fact {
                the: cell.0.clone(),
                of: cell.1.clone(),
                is,
            };
            let Some(at) = standing(&versions) else {
                continue;
            };
            let stands = came.iter().find(|came| came.at == at && came.fact == fact);
            // One that this device had taken back goes.
            if ours
                && let Some(came) = stands
                && came.from.iter().all(|version| seen.observes(version))
                && !was
                    .iter()
                    .any(|(_, held)| held.iter().any(|held| came.from.contains(held)))
            {
                done.insert(told(&fact));
                Said(fact).retract(&mut writes);
                continue;
            }
            let claims = ages_of(&versions);
            let since = ages.of(&fact, &claims).unwrap_or(at);
            stay.push((since, at, fact, claims));
        }
        if many {
            continue;
        }
        let read = stay.iter().max_by_key(|(_, at, ..)| *at);
        let latest = stay.iter().max_by_key(|(since, at, ..)| (*since, *at));
        if ours
            && let (Some(read), Some(latest)) = (read, latest)
            && latest.0 > read.0
        {
            ages.date(&latest.2, latest.0);
            again.push(latest.2.clone());
        }
        let facts = stay.into_iter().map(|(.., fact, claims)| (fact, claims));
        stored.entry(cell.0).or_default().extend(facts);
    }
    let moves = Moves {
        came: &came,
        unsent: Some(&met.unsent),
    };
    let beside = Beside::among(moves, met.reads.clone(), stored);
    let again = overrule(&view, &writes, again, ages, beside, done, env);
    for fact in Box::pin(again).await? {
        write_again(fact, &mut writes);
    }
    if writes.is_empty() {
        return Ok(None);
    }
    let of = "dialog:migration".parse()?;
    writes.record(
        WRITTEN_AGAIN.parse()?,
        of,
        Value::Boolean(true),
        Cardinality::Many,
    );
    let writes = writes.into_instructions().into_iter();
    let commit = Commit::new(&view, stream::iter(writes)).machinery();
    Ok(Some(Box::pin(commit.perform(env)).await?))
}
