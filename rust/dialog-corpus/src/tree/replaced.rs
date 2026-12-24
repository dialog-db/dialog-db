//! What a commit says of a claim it took out by a replacement that did not
//! last (#1419).
//!
//! A replacement names the claim it succeeds by version, in the record of
//! the value it puts there. When the same commit takes that value out again,
//! the record becomes a retraction of that value, and a retraction takes out
//! the value it names alone. So the commit then records a retraction of the
//! claim that was replaced as well, as if it had been told to retract it.

use std::collections::BTreeMap;

use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use dialog_search_tree::nodes;
use futures_util::StreamExt as _;

use super::{CorpusNode, CorpusWriter, Stamp};
use crate::history::Version;
use crate::key::{claim_of_record, coverage_key_of, history_claim_range, history_key_of};
use crate::{Datum, DialogCorpusError, Fact, Key, State};

/// The claims the replacements of a batch took out, each by its
/// entity-ordered key with the versions it stood at.
#[derive(Default)]
pub(super) struct Replaced {
    /// By the claim that was put in their place, while that stands.
    by: BTreeMap<Key, Vec<(Key, Vec<Version>)>>,
    /// Those whose replacement was taken out in turn.
    withdrawn: BTreeMap<Key, Vec<Version>>,
}

impl Replaced {
    /// The claim at `key`, which stood at `versions`, gave way to `by`.
    pub(super) fn replace(&mut self, by: &Key, key: Key, versions: Vec<Version>) {
        self.by.entry(by.clone()).or_default().push((key, versions));
    }

    /// The batch takes out the claim at `key`, which holds a write of its
    /// own: what that write replaced is to be retracted.
    pub(super) fn withdraw(&mut self, key: &Key) {
        for (key, versions) in self.by.remove(key).unwrap_or_default() {
            self.withdrawn.entry(key).or_default().extend(versions);
        }
    }

    /// [`withdraw`](Self::withdraw), for the claim of `fact`'s cell at `key`
    /// that a pass before this one put there, as `version`, which is being
    /// amended. Its record is in the tree, and names versions alone, so what
    /// they wrote is read from the history.
    pub(super) async fn withdraw_amended<W, S>(
        &mut self,
        fact: &Fact,
        key: &Key,
        version: Version,
        tree: &W,
        storage: &S,
    ) -> Result<(), DialogCorpusError>
    where
        W: CorpusWriter,
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Clone,
    {
        let record = tree.read(&history_key_of(key, &version), storage).await?;
        let Some(State::Added(record)) = record else {
            return Ok(());
        };
        if record.retraction {
            return Ok(());
        }
        for replaced in record.supersedes {
            let (start, end) = history_claim_range(&replaced, &fact.of, &fact.the);
            let mut written = Vec::new();
            {
                let records = tree.scan(start..=end, storage);
                tokio::pin!(records);
                while let Some(entry) = records.next().await {
                    let entry = entry?;
                    if matches!(&entry.value, State::Added(record) if !record.retraction)
                        && let Some(claim) = claim_of_record(&entry.key)
                        && claim != *key
                    {
                        written.push(claim);
                    }
                }
            }
            for claim in written {
                // A claim that stands was not replaced.
                let stands = matches!(
                    tree.read(&claim, storage).await?,
                    Some(State::Added(held)) if held.versions().any(|held| *held == replaced)
                );
                if !stands {
                    self.withdrawn.entry(claim).or_default().push(replaced);
                }
            }
        }
        Ok(())
    }

    /// The versions to name in the batch's own record at `key`, a history
    /// key, when it has one of a claim that is to be retracted.
    pub(super) fn take(&mut self, key: &Key) -> Vec<Version> {
        if self.withdrawn.is_empty() {
            return Vec::new();
        }
        claim_of_record(key)
            .and_then(|claim| self.withdrawn.remove(&claim))
            .unwrap_or_default()
    }

    /// Whether there is nothing to retract.
    pub(super) fn is_settled(&self) -> bool {
        self.withdrawn.is_empty()
    }

    /// The entries that retract the rest at `stamp`: a history record and
    /// its coverage record each.
    pub(super) async fn into_entries<W, S>(
        self,
        stamp: Stamp,
        tree: &W,
        storage: &S,
    ) -> Result<Vec<(Key, State<Datum>)>, DialogCorpusError>
    where
        W: CorpusWriter,
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        let mut entries = Vec::with_capacity(self.withdrawn.len() * 2);
        let Some(version) = stamp.version() else {
            return Ok(entries);
        };
        for (claim, mut versions) in self.withdrawn {
            let key = history_key_of(&claim, &version);
            let mut retraction = true;
            // What an earlier pass recorded of the claim is folded into, as
            // any record of an amended commit is.
            if matches!(stamp, Stamp::Amend(_))
                && let Some(State::Added(stored)) = tree.read(&key, storage).await?
            {
                retraction = stored.retraction;
                versions.splice(0..0, stored.supersedes);
            }
            let mut supersedes = Vec::new();
            for named in versions {
                if named != version && !supersedes.contains(&named) {
                    supersedes.push(named);
                }
            }
            let datum = Datum {
                cause: None,
                blob: None,
                version: Some(version),
                collapsed: Vec::new(),
                supersedes,
                retraction,
            };
            if datum.supersedes.is_empty() {
                continue;
            }
            if let Some(coverage) = coverage_key_of(&claim, &version) {
                entries.push((coverage, State::Added(datum.clone())));
            }
            entries.push((key, State::Added(datum)));
        }
        Ok(entries)
    }
}
