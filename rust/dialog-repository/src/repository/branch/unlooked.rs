//! What this device wrote without having looked at what stood there.
//!
//! With the remote away a commit lands on the part of the tree the device
//! holds ([`Told::unlooked`]). Where the leaf it did not see held the very
//! value it wrote, the versions that stood there are missing from the tree
//! the commit makes, and no record covers them. A merge rests on that never
//! being so: every write seen is live or covered. So each such key is noted
//! here with the tree the commit stood on, in which what stood there can be
//! read once the remote answers, and is settled before anything leaves the
//! device.
//!
//! The notes are in cells of the space, which no sync sends, and not of one
//! branch: a branch started from an older revision finds those of the writes
//! that revision holds. A note is written before the head moves, so there is no
//! head that lacks one. It names the commits that settled it, and is open for a
//! head that has seen the write and none of them.
//!
//! The open notes are kept apart from the settled ones, so that a sync reads no
//! more than what is open. The settled ones are looked through by a branch only
//! when some were settled, or a head was replaced, since it last did.
//!
//! Nothing is merged into a head with a note open, and no such head is merged
//! into another: what was taken out in the line that comes in would look as if
//! this device had taken it out. Another branch of the device may step forward
//! to such a head, and finds the note open in its turn.
//!
//! [`Told::unlooked`]: dialog_corpus::tree::Told::unlooked

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dialog_capability::Provider;
use dialog_common::{Blake3Hash as NodeHash, ConditionalSend, ConditionalSync};
use dialog_corpus::Key;
use dialog_corpus::history::Version;
use dialog_corpus::tree::hidden::Unseen;
use dialog_corpus::{Datum, Fact};
use dialog_effects::memory::prelude::SpaceScope;
use dialog_effects::memory::{Publish, Resolve};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::reference::BranchReference;
use crate::{Cell, CommitError, Index, PublishError, PullError, ResolveError, TreeReference};

pub(crate) mod settling;

/// One key written without a look.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Unlooked {
    /// The root of the tree the write stood on: what stood at the key is
    /// what this tree holds there.
    #[serde(with = "serde_bytes")]
    tree: Vec<u8>,
    /// The key of the claim, in the entity order.
    #[serde(with = "serde_bytes")]
    key: Vec<u8>,
    /// The version the write was made under. A head without it in its
    /// context, as after a reset, does not hold the write: the note says
    /// nothing of such a head.
    version: Version,
}

impl Unlooked {
    /// The note of a write at `key` on `tree`, made under `version`.
    pub(crate) fn new(tree: &TreeReference, key: &Key, version: Version) -> Self {
        Self {
            tree: tree.hash().to_vec(),
            key: key.as_ref().to_vec(),
            version,
        }
    }

    /// The key written.
    #[cfg(test)]
    pub(crate) fn key(&self) -> &[u8] {
        &self.key
    }

    /// The version the write was made under.
    pub(crate) fn version(&self) -> Version {
        self.version
    }

    /// The entity and the relation written.
    fn said(&self) -> String {
        let key = Key::from(self.key.clone());
        match Fact::from_key_datum_placeholder(&key, &Datum::default()) {
            Ok(fact) => format!("({} {})", fact.of, fact.the),
            Err(_) => "a fact this release does not read".into(),
        }
    }

    /// The write, to look for: `None` where the note is no key or root this
    /// release reads.
    fn unseen(&self, branch: &BranchReference) -> Option<Unseen> {
        let root: [u8; 32] = self.tree.as_slice().try_into().ok()?;
        Some(Unseen {
            before: Index::at(branch.subject(), NodeHash::from(root)),
            key: Key::from(self.key.clone()),
            version: self.version,
        })
    }
}

/// The notes that no branch has settled yet, and a number that grows whenever a
/// handle that looked through the settled ones has to look again.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Open {
    notes: BTreeSet<Unlooked>,
    settled: u64,
}

/// A settled note, and the commits that settled it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SettledNote {
    note: Unlooked,
    by: BTreeSet<Version>,
}

/// The notes of a space, as one handle of a branch reads and writes them.
/// Clones share it.
#[derive(Debug, Clone)]
pub(crate) struct UnlookedCell(Arc<Cells>);

#[derive(Debug)]
struct Cells {
    open: Cell<Open>,
    settled: Cell<Vec<SettledNote>>,
    /// What [`Open::settled`] was when this handle last looked through the
    /// settled notes and had none left open.
    seen: AtomicU64,
}

/// A note that may be open for a head, with the commits that settled it.
#[derive(Debug, Clone)]
pub(crate) struct Noted {
    pub(crate) note: Unlooked,
    pub(crate) by: BTreeSet<Version>,
}

/// What a handle read of the notes.
pub(crate) struct Standing {
    pub(crate) notes: Vec<Noted>,
    settled: u64,
}

/// Publish into `cell` what `change` makes of what it holds, as often as
/// another writer comes between. `change` says whether there is anything to
/// write.
async fn rewrite<T, Env, E>(
    cell: &Cell<T>,
    env: &Env,
    mut change: impl FnMut(&mut T) -> bool,
) -> Result<(), E>
where
    E: From<PublishError> + From<ResolveError>,
    T: Default
        + Clone
        + Debug
        + Serialize
        + DeserializeOwned
        + ConditionalSend
        + ConditionalSync
        + 'static,
    Env: Provider<Publish> + Provider<Resolve>,
{
    loop {
        cell.resolve().perform(env).await?;
        let mut held = cell.content().unwrap_or_default();
        if !change(&mut held) {
            return Ok(());
        }
        match cell.publish(held).perform(env).await {
            Err(PublishError::VersionMismatch { .. }) => {}
            written => return Ok(written?),
        }
    }
}

impl UnlookedCell {
    pub(crate) fn of(branch: &BranchReference) -> Self {
        let space = || SpaceScope::new(branch.subject(), "unlooked");
        Self(Arc::new(Cells {
            open: space().cell("open").into(),
            settled: space().cell("settled").into(),
            seen: AtomicU64::new(0),
        }))
    }

    /// Adds `notes` to those that stand. A commit that looked everywhere has
    /// none, and reads and writes nothing here.
    ///
    /// Another writer's notes are kept: one that wrote in between is read
    /// again and added to. A cell this release cannot read fails the commit,
    /// before its head moves, as what it says would be lost with it.
    pub(crate) async fn add<Env>(
        &self,
        notes: BTreeSet<Unlooked>,
        env: &Env,
    ) -> Result<(), CommitError>
    where
        Env: Provider<Publish> + Provider<Resolve>,
    {
        if notes.is_empty() {
            return Ok(());
        }
        let add = |open: &mut Open| {
            let before = open.notes.len();
            open.notes.extend(notes.iter().cloned());
            open.notes.len() != before
        };
        rewrite(&self.0.open, env, add).await
    }

    /// The notes that may be open for the head of this handle's branch: those
    /// nobody settled, and the settled ones where some were settled since the
    /// handle last [`passed`](Self::passed) them.
    pub(crate) async fn standing<Env>(&self, env: &Env) -> Result<Standing, ResolveError>
    where
        Env: Provider<Resolve>,
    {
        self.0.open.resolve().perform(env).await?;
        let open = self.0.open.content().unwrap_or_default();
        let mut notes = Vec::new();
        if open.settled != self.0.seen.load(Ordering::Acquire) || !open.notes.is_empty() {
            self.0.settled.resolve().perform(env).await?;
            let settled = self.0.settled.content().unwrap_or_default();
            notes.extend(
                settled
                    .into_iter()
                    .map(|SettledNote { note, by }| Noted { note, by }),
            );
        }
        for note in open.notes {
            if notes.iter().all(|noted| noted.note != note) {
                let by = BTreeSet::new();
                notes.push(Noted { note, by });
            }
        }
        Ok(Standing {
            notes,
            settled: open.settled,
        })
    }

    /// Whether nothing was ever written without a look in this space.
    pub(crate) async fn none<Env>(&self, env: &Env) -> Result<bool, ResolveError>
    where
        Env: Provider<Resolve>,
    {
        self.0.open.resolve().perform(env).await?;
        Ok(self.0.open.content().is_none())
    }

    /// None of what `standing` read is open for the branch any more.
    pub(crate) fn passed(&self, standing: &Standing) {
        self.0.seen.store(standing.settled, Ordering::Release);
    }

    /// The branch's head is replaced by one that may lack what settled a note
    /// its handles looked at: each looks through the settled notes again. Where
    /// none is settled this writes nothing.
    pub(crate) async fn head_replaced<Env>(&self, env: &Env) -> Result<(), PublishError>
    where
        Env: Provider<Publish> + Provider<Resolve>,
    {
        rewrite::<_, _, PullError>(&self.0.open, env, |open| {
            let settled = open.settled > 0;
            open.settled += u64::from(settled);
            settled
        })
        .await
        .map_err(|error| match error {
            PullError::Publish(error) => error,
            error => PublishError::Storage(error.to_string()),
        })
    }

    /// `notes` were settled by the commit `by`, which a head holds already: a
    /// commit that never lands leaves its version to another. `void` never hid
    /// anything, and is forgotten.
    ///
    /// They are written down as settled before they leave the open ones: one
    /// that stops in between leaves notes that are in both, and settled.
    pub(crate) async fn settle<Env>(
        &self,
        notes: &[Unlooked],
        void: &[Unlooked],
        by: Version,
        env: &Env,
    ) -> Result<(), PullError>
    where
        Env: Provider<Publish> + Provider<Resolve>,
    {
        if !notes.is_empty() {
            let settle = |settled: &mut Vec<SettledNote>| {
                let mut changed = false;
                for note in notes {
                    changed |= match settled.iter_mut().find(|settled| settled.note == *note) {
                        Some(settled) => settled.by.insert(by),
                        None => {
                            settled.push(SettledNote {
                                note: note.clone(),
                                by: BTreeSet::from([by]),
                            });
                            true
                        }
                    };
                }
                changed
            };
            rewrite::<_, _, PullError>(&self.0.settled, env, settle).await?;
        }
        if notes.is_empty() && void.is_empty() {
            return Ok(());
        }
        let close = |open: &mut Open| {
            let before = open.notes.len();
            let done = |note: &Unlooked| notes.contains(note) || void.contains(note);
            open.notes.retain(|note| !done(note));
            open.settled += u64::from(!notes.is_empty());
            !notes.is_empty() || before != open.notes.len()
        };
        rewrite(&self.0.open, env, close).await
    }

    /// The notes nobody settled, read from the store.
    #[cfg(test)]
    pub(crate) async fn noted<Env>(&self, env: &Env) -> Result<BTreeSet<Unlooked>, ResolveError>
    where
        Env: Provider<Resolve>,
    {
        self.0.open.resolve().perform(env).await?;
        Ok(self.0.open.content().unwrap_or_default().notes)
    }
}
