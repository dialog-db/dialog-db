//! What a commit says of a claim it took out by a replacement that did not
//! last (#1419).
//!
//! A replacement names the claim it succeeds by version, in the record of
//! the value it puts there. When the same commit takes that value out again,
//! the record becomes a retraction of that value, and a retraction takes out
//! the value it names alone. So the commit then records a retraction of the
//! claim that was replaced as well, as if it had been told to retract it.

use std::collections::BTreeMap;
use std::mem::{replace, take};

use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use dialog_search_tree::nodes;

use super::{CorpusNode, CorpusWriter, Stamp};
use crate::history::Version;
use crate::history::named::Naming;
use crate::key::{CoverageNames, claim_of_record, coverage_key_of, history_key_of};
use crate::{Datum, DialogCorpusError, Key, State};

/// A claim that a replacement took out.
#[derive(Clone, Debug)]
struct Taken {
    /// Its entity-ordered key.
    key: Key,
    /// The versions it stood at: the first, and the rest, of which there are
    /// rarely any.
    first: Version,
    rest: Vec<Version>,
}

/// The claims that the replacements of a commit took out.
///
/// The tree does not say it: the record of a replacement names the versions
/// it took the claim from, and a version can have written several values of
/// one cell. So whoever may amend a commit keeps this from the batch that
/// wrote it ([`BufferedBatch::take_replaced`](crate::BufferedBatch::take_replaced))
/// and gives it to the one that amends it.
///
/// Most replacements last, and then nothing asks for this. So a replacement
/// hands over what it holds, and the claims are put in order only once one of
/// them is asked for. One pointer, as every future of a commit holds it.
#[derive(Clone, Debug, Default)]
pub struct Replaced(Option<Box<Claims>>);

#[derive(Clone, Debug, Default)]
struct Claims {
    /// The latest, each after the claim that was put in its place.
    latest: Vec<(Key, Taken)>,
    /// Those before, in lists that were full: growing one list instead would
    /// copy it each time.
    full: Vec<Vec<(Key, Taken)>>,
    /// The claims taken out, by the claim that was put in their place, while
    /// that stands.
    by: BTreeMap<Key, Vec<Taken>>,
    /// Those whose replacement was taken out in turn, with the versions to
    /// name in their retraction.
    withdrawn: BTreeMap<Key, Vec<Version>>,
}

/// The most replacements one list has room for.
const MOST: usize = 1024;

impl Replaced {
    /// The claim at `key`, which stood at `versions`, gave way to `by`.
    pub(super) fn replace(&mut self, by: Key, key: Key, versions: &[Version]) {
        if let [first, rest @ ..] = versions {
            let (first, rest) = (*first, rest.to_vec());
            let claims = self.0.get_or_insert_default();
            if claims.latest.len() == claims.latest.capacity() {
                let room = (claims.latest.len() * 2).clamp(1, MOST);
                let full = replace(&mut claims.latest, Vec::with_capacity(room));
                if !full.is_empty() {
                    claims.full.push(full);
                }
            }
            claims.latest.push((by, Taken { key, first, rest }));
        }
    }

    /// The batch takes out the claim at `key`, which holds a write of its
    /// own: what that write replaced is to be retracted.
    pub(super) fn withdraw(&mut self, key: &Key) {
        let Some(claims) = &mut self.0 else {
            return;
        };
        let latest = take(&mut claims.latest);
        for (by, taken) in claims.full.drain(..).flatten().chain(latest) {
            claims.by.entry(by).or_default().push(taken);
        }
        for Taken { key, first, rest } in claims.by.remove(key).unwrap_or_default() {
            let versions = claims.withdrawn.entry(key).or_default();
            versions.push(first);
            versions.extend(rest);
        }
    }

    /// The versions to name in the batch's own record at `key`, a history
    /// key, when it has one of a claim that is to be retracted.
    pub(super) fn take(&mut self, key: &Key) -> Vec<Version> {
        self.0
            .as_mut()
            .filter(|claims| !claims.withdrawn.is_empty())
            .and_then(|claims| claims.withdrawn.remove(&claim_of_record(key)?))
            .unwrap_or_default()
    }

    /// The claim at `by` stands, and the batch replaced several to put it
    /// there: more than its record can name, so each is to be retracted.
    pub(super) fn retract_each(&mut self, by: &Key) {
        self.withdraw(by);
    }

    /// Whether there is nothing to retract.
    pub(super) fn is_settled(&self) -> bool {
        self.0
            .as_ref()
            .is_none_or(|claims| claims.withdrawn.is_empty())
    }

    /// The entries that retract the rest at `stamp`: a history record and
    /// its coverage record each, whose key names the claim by `names`.
    pub(super) async fn retractions<W, S>(
        &mut self,
        stamp: Stamp,
        names: CoverageNames,
        tree: &W,
        storage: &S,
    ) -> Result<Vec<(Key, State<Datum>)>, DialogCorpusError>
    where
        W: CorpusWriter,
        S: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync,
    {
        let mut entries = Vec::new();
        let (Some(version), Some(claims)) = (stamp.version(), &mut self.0) else {
            return Ok(entries);
        };
        for (claim, mut versions) in take(&mut claims.withdrawn) {
            let key = history_key_of(&claim, &version);
            let mut retraction = true;
            let mut naming = Naming::withdrawing(true);
            // What an earlier pass recorded of the claim is folded into, as
            // any record of an amended commit is.
            if matches!(stamp, Stamp::Amend(_))
                && let Some(State::Added(stored)) = tree.read(&key, storage).await?
            {
                retraction = stored.retraction;
                let covers = !stored.supersedes.is_empty();
                (naming, _) = naming.then(Naming::stored(retraction, covers, stored.named()));
                versions.splice(0..0, stored.supersedes);
            }
            let mut datum = Datum::default();
            datum.version = Some(version);
            datum.supersedes = Vec::new();
            for named in versions {
                if named != version && !datum.supersedes.contains(&named) {
                    datum.supersedes.push(named);
                }
            }
            datum.retraction = retraction;
            datum.set_named(naming.settle(retraction));
            if datum.supersedes.is_empty() {
                continue;
            }
            if let Some(coverage) = coverage_key_of(&claim, &version, names) {
                entries.push((coverage, State::Added(datum.clone())));
            }
            entries.push((key, State::Added(datum)));
        }
        Ok(entries)
    }
}
