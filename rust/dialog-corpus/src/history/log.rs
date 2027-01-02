use std::collections::{BTreeMap, BinaryHeap, HashSet};

use crate::DialogCorpusError;

use super::{History, RevisionRecord, Version, Walked};

/// The revisions reachable from `head`, newest first.
///
/// Walks the revision DAG through each record's parents, yielding at
/// most `limit` `(version, record)` pairs in reverse topological order:
/// every revision appears before any of its ancestors. The order is
/// total and deterministic — versions sort by causal depth (edition,
/// ties broken by origin), and a parent's edition is always strictly
/// below its child's, so a max-heap on the frontier suffices, with no
/// bookkeeping beyond the visited set.
///
/// Replication holes truncate rather than fail: a parent whose record
/// has not been replicated is skipped, along with everything reachable
/// only through it — the log lists what this replica can vouch for.
/// And "vouch" is literal: [`History`] implementations over
/// peer-supplied storage verify each record's signature and slot
/// binding on read (see [`TreeHistory`](super::TreeHistory)), so a
/// forged record errors rather than lies.
pub async fn log<H: History>(
    head: &Version,
    history: &H,
    limit: usize,
) -> Result<Vec<(Version, RevisionRecord)>, DialogCorpusError> {
    let mut frontier = BinaryHeap::new();
    let mut seen = HashSet::new();
    let mut entries = Vec::new();

    seen.insert(*head);
    frontier.push(*head);

    while let Some(version) = frontier.pop() {
        if entries.len() >= limit {
            break;
        }
        let Some(record) = history.revision_record(&version).await? else {
            continue;
        };
        for parent in &record.parents {
            if seen.insert(*parent) {
                frontier.push(*parent);
            }
        }
        entries.push((version, record));
    }

    Ok(entries)
}

/// The revisions reachable from `head` that `known` does not hold, ancestors
/// first: what adopting `head` would bring into a replica whose history is
/// `known`.
///
/// Walks the revision DAG of `upstream` from `head` through each record's
/// parents, and stops at each revision that `known` records — the replica
/// holds it, and everything it leads to, already. The result is in causal
/// order: every revision after each of its ancestors that it lists.
///
/// A revision that neither `upstream` nor `known` records is a hole in the
/// history. [`log`] skips it; a puller deciding whether to adopt `head` must
/// not overlook it, so the answer names it beside the rest, as [`Walked`]
/// says. [`recovered`] asks for it again, of a later history.
pub async fn novelty<U: History, K: History>(
    head: &Version,
    upstream: &U,
    known: &K,
) -> Result<Walked<Vec<(Version, RevisionRecord)>>, DialogCorpusError> {
    let mut walk = Novelty::default();
    if known.revision_record(head).await?.is_none() {
        let record = upstream.revision_record(head).await?;
        walk.take(*head, record);
    }
    walk.run(upstream, known).await
}

/// The revisions `asked`, and those of their ancestors that `known` does
/// not hold, ancestors first: what a replica that went on without them
/// (see [`Walked::missing`]) asks of a later history, `upstream`.
///
/// [`novelty`] does not list them then: `known` holds the revisions that
/// name them, and the walk stops there. A revision asked for is listed even
/// where `known` has come to hold its record. One that neither holds is
/// missing still.
pub async fn recovered<U: History, K: History>(
    asked: &[Version],
    upstream: &U,
    known: &K,
) -> Result<Walked<Vec<(Version, RevisionRecord)>>, DialogCorpusError> {
    let mut walk = Novelty::default();
    for version in asked {
        if walk.seen.contains(version) {
            continue;
        }
        let record = match upstream.revision_record(version).await? {
            Some(record) => Some(record),
            None => known.revision_record(version).await?,
        };
        walk.take(*version, record);
    }
    walk.run(upstream, known).await
}

/// The walk behind [`novelty`] and [`recovered`].
#[derive(Default)]
struct Novelty {
    frontier: BinaryHeap<Version>,
    seen: HashSet<Version>,
    entries: BTreeMap<Version, RevisionRecord>,
    missing: Vec<Version>,
}

impl Novelty {
    /// List `version` by its `record` and go on to its parents, or take it
    /// as missing.
    fn take(&mut self, version: Version, record: Option<RevisionRecord>) {
        self.seen.insert(version);
        let Some(record) = record else {
            self.missing.push(version);
            return;
        };
        for parent in &record.parents {
            if self.seen.insert(*parent) {
                self.frontier.push(*parent);
            }
        }
        self.entries.insert(version, record);
    }

    async fn run<U: History, K: History>(
        mut self,
        upstream: &U,
        known: &K,
    ) -> Result<Walked<Vec<(Version, RevisionRecord)>>, DialogCorpusError> {
        while let Some(version) = self.frontier.pop() {
            if known.revision_record(&version).await?.is_some() {
                continue;
            }
            let record = upstream.revision_record(&version).await?;
            self.take(version, record);
        }
        // A version sorts after each of its ancestors.
        Ok(Walked::new(
            self.entries.into_iter().collect(),
            self.missing,
        ))
    }
}
