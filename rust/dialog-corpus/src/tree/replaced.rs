//! What a commit says of a claim it took out by a replacement that did not
//! last (#1419).
//!
//! A replacement names the claim it succeeds by version, in the record of
//! the value it puts there. When the same commit takes that value out again,
//! the record becomes a retraction of that value, and a retraction takes out
//! the value it names alone. So the commit then records a retraction of the
//! claim that was replaced as well, as if it had been told to retract it.

use std::collections::BTreeMap;
use std::mem::take;

use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use dialog_search_tree::nodes;
use futures_util::StreamExt as _;
use futures_util::future::try_join_all;

use super::{CorpusNode, CorpusWriter, Stamp};
use crate::history::Version;
use crate::key::{claim_of_record, coverage_key_of, history_claim_range, history_key_of};
use crate::{Datum, DialogCorpusError, Entity, Fact, Key, Relation, State};

/// A claim that a replacement took out.
struct Taken {
    /// Its entity-ordered key.
    key: Key,
    /// The versions it stood at: the first, and the rest, of which there are
    /// rarely any.
    first: Version,
    rest: Vec<Version>,
}

/// The claims the replacements of a batch took out.
///
/// Most replacements last, and then nothing asks for this. So a replacement
/// hands over what it holds and allocates nothing, and the claims are put in
/// order only once one of them is asked for.
///
/// It goes from one pass of a commit to the next with the live spine, so
/// that a pass which amends the commit knows what the ones before replaced.
#[derive(Default)]
pub(crate) struct Replaced {
    /// The version whose every replacement is here.
    known: Option<Version>,
    /// The latest, each after the claim that was put in its place, in lists
    /// that double in size and are filled in turn: growing one list instead
    /// would copy it each time.
    latest: Vec<Vec<(Key, Taken)>>,
    /// The others, by the claim that was put in their place, while that
    /// stands.
    by: BTreeMap<Key, Vec<Taken>>,
    /// Those whose replacement was taken out in turn, with the versions to
    /// name in their retraction.
    withdrawn: BTreeMap<Key, Vec<Version>>,
    /// The claims taken out that a pass before this one put there, whose
    /// replacements are to be read from the history.
    unread: Vec<(Entity, Relation, Key)>,
}

/// How many replacements the first list of [`Replaced::latest`] has room for,
/// which is kept from one commit to the next.
const FIRST: usize = 4;

/// The most replacements one list has room for.
const MOST: usize = 1024;

impl Replaced {
    /// Starts a pass that writes at `stamp`, over what the one before left.
    pub(super) fn start(&mut self, stamp: Stamp) {
        if let Stamp::Amend(version) = stamp
            && self.known == Some(version)
        {
            return;
        }
        let mut latest = take(&mut self.latest);
        latest.truncate(1);
        latest.iter_mut().for_each(Vec::clear);
        *self = Self {
            known: match stamp {
                Stamp::Fresh(version) => Some(version),
                Stamp::Amend(_) | Stamp::Unversioned => None,
            },
            latest,
            ..Self::default()
        };
    }

    /// Whether the replacements of `version` are known here, or have to be
    /// read from the history.
    pub(super) fn knows(&self, version: Version) -> bool {
        self.known == Some(version)
    }

    /// The claim at `key`, which stood at `versions`, gave way to `by`.
    pub(super) fn replace(&mut self, by: Key, key: Key, versions: &[Version]) {
        if let [first, rest @ ..] = versions {
            let (first, rest) = (*first, rest.to_vec());
            let room = self.latest.last().map_or(0, Vec::capacity);
            if self.latest.last().is_none_or(|list| list.len() == room) {
                self.latest
                    .push(Vec::with_capacity((room * 2).clamp(FIRST, MOST)));
            }
            if let Some(list) = self.latest.last_mut() {
                list.push((by, Taken { key, first, rest }));
            }
        }
    }

    /// The batch takes out the claim at `key`, which holds a write of its
    /// own: what that write replaced is to be retracted.
    pub(super) fn withdraw(&mut self, key: &Key) {
        for (by, taken) in self.latest.drain(..).flatten() {
            self.by.entry(by).or_default().push(taken);
        }
        for Taken { key, first, rest } in self.by.remove(key).unwrap_or_default() {
            let versions = self.withdrawn.entry(key).or_default();
            versions.push(first);
            versions.extend(rest);
        }
    }

    /// [`withdraw`](Self::withdraw), for the claim of `fact`'s cell at `key`
    /// that a pass before this one put there, when what that replaced is not
    /// [known](Self::knows) here, as when the pass was canonicalized.
    /// [`read`](Self::read) finds it.
    pub(super) fn withdraw_unread(&mut self, fact: &Fact, key: &Key) {
        self.unread
            .push((fact.of.clone(), fact.the.clone(), key.clone()));
    }

    /// Whether there is anything to [`read`](Self::read).
    pub(super) fn has_unread(&self) -> bool {
        !self.unread.is_empty()
    }

    /// Finds what the claims left [unread](Self::withdraw_unread) replaced,
    /// before the batch writes any record of its own. The record of each is
    /// in the tree, as `version`, and names versions alone, so what they
    /// wrote is read from the history too. All are asked for together, as
    /// none depends on another.
    pub(super) async fn read<W, S>(
        &mut self,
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
        let unread = take(&mut self.unread);
        let records = unread.iter().map(|(_, _, key)| async move {
            tree.read(&history_key_of(key, &version), storage).await
        });
        let records = try_join_all(records).await?;
        let mut written = Vec::new();
        for ((of, the, key), record) in unread.iter().zip(records) {
            let Some(State::Added(record)) = record else {
                continue;
            };
            if record.retraction {
                continue;
            }
            written.extend(record.supersedes.into_iter().map(|replaced| async move {
                let (start, end) = history_claim_range(&replaced, of, the);
                let records = tree.scan(start..=end, storage);
                tokio::pin!(records);
                let mut written = Vec::new();
                while let Some(entry) = records.next().await {
                    let entry = entry?;
                    if matches!(&entry.value, State::Added(record) if !record.retraction)
                        && let Some(claim) = claim_of_record(&entry.key)
                        && claim != *key
                    {
                        written.push((claim, replaced));
                    }
                }
                Ok::<_, DialogCorpusError>(written)
            }));
        }
        // One after another: the batch has read their cells already.
        for (claim, replaced) in try_join_all(written).await?.into_iter().flatten() {
            // A claim that stands was not replaced.
            let stands = matches!(
                tree.read(&claim, storage).await?,
                Some(State::Added(held)) if held.versions().any(|held| *held == replaced)
            );
            if !stands {
                self.withdrawn.entry(claim).or_default().push(replaced);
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
    pub(super) async fn retractions<W, S>(
        &mut self,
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
        for (claim, mut versions) in take(&mut self.withdrawn) {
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
