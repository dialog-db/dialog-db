//! Settling what was written without a look.
//!
//! A fact written without a look ([`Told::unlooked`](super::Told::unlooked))
//! stands alone at its key, and the versions of the same fact that stood there
//! are hidden: neither live nor covered by a record. [`settled`] reads them in
//! the tree the write stood on and says what makes them one or the other.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use dialog_common::ConditionalSync;
use futures_util::future::{try_join_all, try_join3};

use super::Corpus;
use crate::history::Version;
use crate::key::varkey::unparsed;
use crate::key::{CoverageNames, coverage_key_of, history_key_of};
use crate::merge::covered_keys;
use crate::reads::*;
use crate::{Datum, DialogCorpusError, Key, State};

/// A write that did not look at what stood where it landed.
pub struct Unseen {
    /// The tree it stood on.
    pub before: Corpus,
    /// The key of the fact, in the entity order.
    pub key: Key,
    /// The version it was made under.
    pub version: Version,
    /// Whether the head may have taken in other lines since, as where the tree
    /// did not read when the write was first to be settled.
    pub late: bool,
}

/// What became of a write made without a look.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The head has no record of it: its commit never landed there.
    Absent,
    /// Nothing stood where it landed, so it hid nothing.
    Bare,
    /// Something stood there, which is settled with the entries returned.
    Hid,
    /// What stood there does not read, and asking again would not help: no
    /// store holds that part of a tree, or what it holds is something else.
    /// Nothing is returned for it.
    Lost(String),
}

/// What a tree holds of one such write.
struct Look<'a> {
    write: &'a Unseen,
    /// The versions that stood where it landed.
    hidden: Vec<Version>,
    outcome: Outcome,
    /// What stands there now.
    stands: Option<Datum>,
}

/// Whether `head` holds the record of the write of `key` made under `version`.
pub async fn records<S>(
    head: &Corpus,
    key: &Key,
    version: &Version,
    store: &S,
) -> Result<bool, DialogCorpusError>
where
    S: Provider<nodes::Read<CorpusNode>> + Provider<nodes::Preload<CorpusNode>> + ConditionalSync,
{
    let record = head.get(&history_key_of(key, version), store).await?;
    Ok(added(record).is_some())
}

fn added(entry: Option<State<Datum>>) -> Option<Datum> {
    match entry {
        Some(State::Added(datum)) => Some(datum),
        _ => None,
    }
}

/// The entries that settle `writes` in `head`, for a revision `version` that
/// stands on it, none where they hid nothing, with what became of each write.
///
/// Where the write itself stands, the versions it hid are put back beside it.
/// Where it was taken out since, a record of `version` covers them with it, as
/// whoever took it out would have, had they been seen.
///
/// Settled late, the versions it hid are covered in both cases, and the write
/// stands alone where it stands. They are not put back, as a line merged since
/// may have taken them out. Where a line that still held them was merged since,
/// they stand again though the write that saw them past is taken out: they go.
///
/// A write whose trees do not read is [`Outcome::Lost`] and costs itself alone.
/// A store that does not answer fails the whole, which can be asked again. For a
/// late write it does not.
///
/// `head` says nothing of a write that its history has no record of. That is
/// asked of the record and not of the version alone: a commit that stopped
/// before its head moved leaves its version to the next one, which may have
/// written something else.
pub async fn settled<S>(
    head: &Corpus,
    writes: &[Unseen],
    version: &Version,
    store: &S,
) -> Result<(Vec<(Key, State<Datum>)>, Vec<Outcome>), DialogCorpusError>
where
    S: Provider<nodes::Read<CorpusNode>> + Provider<nodes::Preload<CorpusNode>> + ConditionalSync,
{
    // All at once: a write reads two trees, whose paths share nothing.
    let looks = try_join_all(writes.iter().map(|write| async move {
        let record = history_key_of(&write.key, &write.version);
        let read = try_join3(
            write.before.get(&write.key, store),
            head.get(&write.key, store),
            head.get(&record, store),
        );
        let (before, stands, record) = match read.await.map_err(DialogCorpusError::from) {
            Ok(read) => read,
            Err(error) => {
                let why = match error {
                    DialogCorpusError::Tree(why) | DialogCorpusError::CorruptEntry(why) => why,
                    // It was lost before, and nothing waits for it.
                    error if write.late => error.to_string(),
                    error => return Err(error),
                };
                return Ok(Look {
                    write,
                    hidden: Vec::new(),
                    outcome: Outcome::Lost(why),
                    stands: None,
                });
            }
        };
        let hidden = added(before);
        let outcome = match (added(record), &hidden) {
            (None, _) => Outcome::Absent,
            (Some(_), None) => Outcome::Bare,
            (Some(_), Some(_)) => Outcome::Hid,
        };
        let hidden = hidden.filter(|_| outcome == Outcome::Hid);
        Ok::<_, DialogCorpusError>(Look {
            write,
            hidden: hidden.map_or_else(Vec::new, |datum| datum.versions().copied().collect()),
            outcome,
            stands: added(stands),
        })
    }))
    .await?;

    let outcomes = looks.iter().map(|look| look.outcome.clone()).collect();
    let mut standing: BTreeMap<&Key, Option<Datum>> = BTreeMap::new();
    let mut changed: BTreeSet<&Key> = BTreeSet::new();
    let mut gone: BTreeMap<&Key, BTreeSet<Version>> = BTreeMap::new();
    for look in &looks {
        // A write that is lost read nothing of what stands.
        if !matches!(look.outcome, Outcome::Lost(_)) {
            standing.insert(&look.write.key, look.stands.clone());
        }
    }
    // The newest first: one such write may have hidden another.
    let mut looks: Vec<&Look> = looks.iter().collect();
    looks.sort_by_key(|look| Reverse(look.write.version));
    for look in looks {
        let key = &look.write.key;
        if look.hidden.is_empty() {
            continue;
        }
        let stands = standing.entry(key).or_default();
        let is_live = |version: &Version| {
            let live = stands.as_ref();
            live.is_some_and(|live| live.versions().any(|live| live == version))
        };
        let written = is_live(&look.write.version);
        let returned = look.write.late && !written;
        if returned && look.hidden.iter().any(is_live) {
            let left = stands.as_ref();
            *stands = left.and_then(|live| live.retire_covered(&look.hidden));
            changed.insert(key);
            gone.entry(key).or_default().extend(&look.hidden);
            continue;
        }
        let hidden = look.hidden.iter().filter(|version| !is_live(version));
        let hidden: Vec<Version> = hidden.copied().collect();
        if hidden.is_empty() {
            continue;
        }
        if written && !look.write.late {
            if let Some(stands) = stands {
                stands.absorb_versions(&hidden);
                changed.insert(key);
            }
        } else {
            gone.entry(key).or_default().extend(hidden);
        }
    }

    let mut entries = Vec::new();
    for key in changed {
        let state = match &standing[key] {
            Some(datum) => State::Added(datum.clone()),
            None => State::Removed,
        };
        let keys = covered_keys(key).into_iter().flatten();
        entries.extend(keys.map(|key| (key, state.clone())));
    }
    for (key, versions) in gone {
        let mut record = Datum::default();
        record.version = Some(*version);
        record.supersedes = versions.into_iter().collect();
        record.retraction = true;
        // A tree that a release of level 0 goes on reading has no such write:
        // whoever commits to one looks (`Mint::unlooked`).
        let covers = coverage_key_of(key, version, CoverageNames::Typed)
            .ok_or_else(|| DialogCorpusError::CorruptEntry(unparsed(key.as_ref())))?;
        entries.push((covers, State::Added(record.clone())));
        entries.push((history_key_of(key, version), State::Added(record)));
    }
    Ok((entries, outcomes))
}
