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

use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;
use std::slice::from_ref;

use dialog_corpus::history::{
    CausalityCache, Claim, Context, ContextCache, History, Origin, TreeHistory, Version,
};
use dialog_corpus::tree::{WRITTEN_AGAIN, is_reserved};
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Statement as _, Update as _, Value};
use dialog_search_tree::Cache;
use futures_util::future::{try_join, try_join_all};
use futures_util::stream;
use tokio::sync::oneshot;

use super::carried::{
    Came, Cell, Dated, Names, Unsent, came_since, carried_in, held, written_beyond,
};
use super::overruled::{Ages, Beside, Moves, Reads, Stored, ages_of, overrule, told};
use super::{Said, holds_many, write_again};
use crate::repository::archive::erased;
use crate::repository::branch::commit::Commit;
use crate::repository::branch::registry::RegistryEnv;
use crate::repository::snapshot::Snapshot;
use crate::repository::source::Caches;
use crate::stack::durable::{standing, unreadable_content};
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

/// The `claims` that migrations made, each with what it stands for: the claims
/// it was written over, and where one of these is a migration's as well, those
/// that one was. `came` says it of some.
async fn stood<H: History>(
    claims: Vec<(Fact, Version)>,
    came: &[Dated],
    history: &H,
) -> Result<Vec<Dated>, CommitError> {
    let came: BTreeMap<_, _> = came
        .iter()
        .map(|came| ((told(&came.fact), came.at), &came.from))
        .collect();
    let mut moved: BTreeMap<Version, bool> = BTreeMap::new();
    // Of each claim, what it is known to stand for, and what is to be asked.
    let mut open: Vec<_> = claims
        .into_iter()
        .map(|(fact, version)| (fact, version, BTreeSet::new(), BTreeSet::from([version])))
        .collect();
    loop {
        let asked = open.iter().flat_map(|(.., next)| next);
        let asked: BTreeSet<Version> = asked
            .filter(|version| !moved.contains_key(version))
            .copied()
            .collect();
        let records = asked.into_iter().map(async |version| {
            let record = match history.revision_record(&version).await {
                // One of a peer's that does not read is no migration's.
                Err(error) if unreadable_content(&error) => None,
                read => read?,
            };
            let moves = record.is_some_and(|record| migrates_on(&record.branch));
            Ok::<_, CommitError>((version, moves))
        });
        moved.extend(try_join_all(records).await?);

        let steps = open.iter_mut().map(|(fact, _, ends, next)| {
            let (moves, stays): (BTreeSet<Version>, BTreeSet<Version>) =
                take(next).into_iter().partition(|version| moved[version]);
            ends.extend(stays);
            let fact = &*fact;
            let over = moves.into_iter().map(async |version| {
                let at = standing(from_ref(&version));
                let known = at.and_then(|at| came.get(&(told(fact), at)));
                let over = match known {
                    Some(from) => from.to_vec(),
                    None => written_over(history, fact, &version).await?,
                };
                Ok::<_, CommitError>((version, over))
            });
            try_join_all(over)
        });
        let steps = try_join_all(steps).await?;
        for ((_, _, ends, next), steps) in open.iter_mut().zip(steps) {
            for (version, over) in steps {
                // A claim is older than what it was written over by. One of a
                // peer's that says otherwise is not followed.
                let over = over.into_iter();
                let over: Vec<_> = over.filter(|was| was.edition < version.edition).collect();
                match over.is_empty() {
                    true => drop(ends.insert(version)),
                    false => next.extend(over),
                }
            }
        }
        if open.iter().all(|(.., next)| next.is_empty()) {
            break;
        }
    }
    let stood = open.into_iter().filter_map(|(fact, version, ends, _)| {
        let from: Vec<Version> = ends.into_iter().collect();
        let (at, since) = (standing(from_ref(&version))?, standing(&from)?);
        (at != since).then_some(Dated {
            fact,
            at,
            since,
            from,
        })
    });
    Ok(stood.collect())
}

/// The claims that the migration which made `version` wrote `fact` over: those
/// of the same value, or of the reference it was carried from. None where it is
/// a value the application chose in that commit.
async fn written_over<H: History>(
    history: &H,
    fact: &Fact,
    version: &Version,
) -> Result<Vec<Version>, CommitError> {
    let claims =
        async |version: &Version| match history.claims_at(version, &fact.of, &fact.the).await {
            Err(error) if unreadable_content(&error) => Ok(Vec::new()),
            read => Ok::<_, CommitError>(read?),
        };
    let stands = |claim: &Claim| {
        let refers = matches!((&claim.is, &fact.is), (Value::Entity(_), Value::Entity(_)));
        claim.is == fact.is || refers
    };
    let written = claims(version).await?;
    let over = written.iter().filter(|claim| stands(claim));
    let over: BTreeSet<Version> = over
        .flat_map(|claim| claim.cause.versions())
        .copied()
        .collect();
    let over = over.into_iter().map(async |version| {
        let was = claims(&version).await?;
        Ok::<_, CommitError>(was.iter().any(&stands).then_some(version))
    });
    Ok(try_join_all(over).await?.into_iter().flatten().collect())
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
    let carried = carried_in(&met.came, &Names::default(), &met.lines);
    let (came, mixed) = (carried.dated, carried.mixed);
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
                false => Ok(Vec::new()),
            }
        };
        let read = try_join(held(&view, &cell, env), was);
        let ((now, was), many) = try_join(read, holds_many(&before, &cell.0, env)).await?;
        Ok::<_, CommitError>(Some((cell, ours, now, was, many)))
    });
    let cells: Vec<_> = try_join_all(cells).await?.into_iter().flatten().collect();
    // What stands there may be of an earlier migration, of this device's own as
    // well, and is then not as new as it says.
    let claims = cells.iter().flat_map(|((the, of), _, now, ..)| {
        now.iter().flat_map(move |(is, versions)| {
            let (the, of, is) = (the.clone(), of.clone(), is.clone());
            let fact = Fact { the, of, is };
            versions.iter().map(move |version| (fact.clone(), *version))
        })
    });
    for stood in stood(claims.chain(mixed).collect(), &came, &view.history(env)).await? {
        ages.stands(&stood);
    }
    let mut writes = Changes::new();
    let mut done = BTreeSet::new();
    let mut again = Vec::new();
    let mut stored = Stored::new();
    for (cell, ours, now, was, many) in cells {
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
            // One that this device had taken back goes, and not one that it had
            // taken back and stored again.
            if ours
                && !was.iter().any(|(held, _)| *held == fact.is)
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
        records: &met.came,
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
