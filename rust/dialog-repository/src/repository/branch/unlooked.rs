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
//! more than what is open. A handle looks through the settled ones once for a
//! head. That none is open for it stays true of that head, and of what this
//! device commits on it or merges into it. Any other head is looked at anew: one
//! that a branch steps back or over to can hold a write without what settled it.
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

use parking_lot::Mutex;

use dialog_capability::Provider;
use dialog_common::{Blake3Hash as NodeHash, ConditionalSend, ConditionalSync};
use dialog_corpus::Key;
use dialog_corpus::history::Version;
use dialog_corpus::tree::hidden::{Unseen, records};
use dialog_corpus::{Datum, Fact, Relation};
use dialog_effects::memory::prelude::SpaceScope;
use dialog_effects::memory::{Publish, Resolve};
use dialog_query::the;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::reference::BranchReference;
use crate::repository::archive::TreeEnv;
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

    /// The fact written, without its value where that is too large for the key.
    fn fact(&self) -> Option<Fact> {
        let key = Key::from(self.key.clone());
        Fact::from_key_datum_placeholder(&key, &Datum::default()).ok()
    }

    /// The entity and the relation written.
    fn said(&self) -> String {
        match self.fact() {
            Some(fact) => format!("({} {})", fact.of, fact.the),
            None => "a fact this release does not read".into(),
        }
    }

    /// The write, to look for: `None` where the note is no key or root this
    /// release reads.
    fn unseen(&self, branch: &BranchReference, late: bool) -> Option<Unseen> {
        let root: [u8; 32] = self.tree.as_slice().try_into().ok()?;
        Some(Unseen {
            before: Index::at(branch.subject(), NodeHash::from(root)),
            key: Key::from(self.key.clone()),
            version: self.version,
            late,
        })
    }
}

/// The notes that no branch has settled yet.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Open {
    notes: BTreeSet<Unlooked>,
    /// The notes that could not be settled when they were to be.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    lost: Vec<Lost>,
}

/// A note that is set aside: what stood where the write landed is held nowhere,
/// or is not what it should be.
///
/// No sync waits for it. A pull asks for it again, as a remote that has no block
/// today can have it later: one a space is still being copied to, or that has to
/// be restored. Other lines may be merged by then, so it is settled late
/// ([`Unseen::late`]).
///
/// What it costs until then: the earlier writes of that very fact are neither live nor
/// taken out in the heads of this device. The fact itself stands as this device
/// wrote it. If it was taken out again, a replica that still holds an earlier
/// write may keep it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Lost {
    pub(crate) note: Unlooked,
    /// Why it does not read.
    pub(crate) reason: String,
}

/// The `dialog.fact/unsettled` attribute: what this device wrote with the
/// remote away, where what stood before cannot be read any more, said in words.
/// Never stored: a branch answers it from the notes of the space, as it answers
/// `dialog.fact/held-nowhere` from its list.
pub(crate) fn unsettled_attr() -> Relation {
    the!("dialog.fact/unsettled").into()
}

/// A settled note, and the commits that settled it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SettledNote {
    note: Unlooked,
    by: BTreeSet<Version>,
    /// Whether it was set aside before it was settled.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    late: bool,
}

/// The notes of a space, as one handle of a branch reads and writes them.
/// Clones share it.
#[derive(Debug, Clone)]
pub(crate) struct UnlookedCell(Arc<Cells>);

#[derive(Debug)]
struct Cells {
    open: Cell<Open>,
    settled: Cell<Vec<SettledNote>>,
    /// The trees of heads that no note is open for, the latest last.
    passed: Mutex<Vec<TreeReference>>,
}

/// A note that may be open for a head, with the commits that settled it.
#[derive(Debug, Clone)]
pub(crate) struct Noted {
    pub(crate) note: Unlooked,
    pub(crate) by: BTreeSet<Version>,
    /// Whether it was set aside, and other lines may be merged since.
    pub(crate) late: bool,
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
            passed: Mutex::new(Vec::new()),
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

    /// The notes that may be open for the head at `head`: those nobody settled,
    /// and the settled ones where the head is not known to have
    /// [`passed`](Self::passed) them.
    pub(crate) async fn standing<Env>(
        &self,
        head: &TreeReference,
        env: &Env,
    ) -> Result<Vec<Noted>, ResolveError>
    where
        Env: Provider<Resolve>,
    {
        self.0.open.resolve().perform(env).await?;
        // Nothing was ever written without a look.
        let Some(open) = self.0.open.content() else {
            return Ok(Vec::new());
        };
        let mut notes = Vec::new();
        if !open.notes.is_empty() || !self.0.passed.lock().contains(head) {
            self.0.settled.resolve().perform(env).await?;
            let settled = self.0.settled.content().unwrap_or_default();
            notes.extend(
                settled
                    .into_iter()
                    .map(|SettledNote { note, by, late }| Noted { note, by, late }),
            );
        }
        for note in open.notes {
            if notes.iter().all(|noted| noted.note != note) {
                let by = BTreeSet::new();
                let late = false;
                notes.push(Noted { note, by, late });
            }
        }
        Ok(notes)
    }

    /// The notes set aside, as [`standing`](Self::standing) last read them.
    pub(crate) fn aside(&self) -> Vec<Noted> {
        let lost = self.0.open.inspect(|open| open.lost.clone());
        let noted = lost.unwrap_or_default().into_iter().map(|lost| Noted {
            note: lost.note,
            by: BTreeSet::new(),
            late: true,
        });
        noted.collect()
    }

    /// Sets the notes of `lost` aside, which no sync waits for again.
    pub(crate) async fn set_aside<Env>(&self, lost: Vec<Lost>, env: &Env) -> Result<(), PullError>
    where
        Env: Provider<Publish> + Provider<Resolve>,
    {
        if lost.is_empty() {
            return Ok(());
        }
        let set_aside = |open: &mut Open| {
            let mut changed = false;
            for lost in &lost {
                changed |= open.notes.remove(&lost.note);
                if open.lost.iter().all(|known| known.note != lost.note) {
                    open.lost.push(lost.clone());
                    changed = true;
                }
            }
            changed
        };
        rewrite(&self.0.open, env, set_aside).await
    }

    /// Reads the open notes, for [`unsettled`](Self::unsettled) to answer from.
    /// A cell that does not read keeps nobody from opening a branch: a save or a
    /// sync that needs it says so.
    pub(crate) async fn load<Env>(&self, env: &Env)
    where
        Env: Provider<Resolve>,
    {
        let _ = self.0.open.resolve().perform(env).await;
    }

    /// What was set aside of the writes that `head` holds, as this handle last
    /// read the notes: each fact, and why.
    pub(crate) async fn unsettled(&self, head: &Index, store: &dyn TreeEnv) -> Vec<(Fact, String)> {
        let mut unsettled = Vec::new();
        let lost = self.0.open.inspect(|open| open.lost.clone());
        for Lost { note, reason } in lost.unwrap_or_default() {
            let Some(fact) = note.fact() else {
                continue;
            };
            // A history that does not read says nothing, and it is reported.
            let key = Key::from(note.key);
            if records(head, &key, &note.version, &store)
                .await
                .unwrap_or(true)
            {
                unsettled.push((fact, reason));
            }
        }
        unsettled
    }

    /// Whether nothing was ever written without a look in this space.
    pub(crate) async fn none<Env>(&self, env: &Env) -> Result<bool, ResolveError>
    where
        Env: Provider<Resolve>,
    {
        self.0.open.resolve().perform(env).await?;
        Ok(self.0.open.content().is_none())
    }

    /// No note is open for the head at `head`. While one is set aside this is not
    /// remembered: it may be settled on another branch, and then be open here.
    pub(crate) fn passed(&self, head: &TreeReference) {
        let aside = self.0.open.inspect(|open| !open.lost.is_empty());
        if aside.unwrap_or_default() {
            self.0.passed.lock().clear();
            return;
        }
        /// The head, and what pulls that run beside each other make of it.
        const KEPT: usize = 8;
        let mut passed = self.0.passed.lock();
        passed.retain(|known| known != head);
        passed.push(head.clone());
        let over = passed.len().saturating_sub(KEPT);
        passed.drain(..over);
    }

    /// A commit that looked everywhere made `head` of the one at `base`.
    pub(crate) fn followed(&self, base: &TreeReference, head: &TreeReference) {
        let passed = self.0.passed.lock().contains(base);
        if passed {
            self.passed(head);
        }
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
        let aside = self.0.open.inspect(|open| open.lost.clone());
        let late: Vec<Unlooked> = aside
            .unwrap_or_default()
            .into_iter()
            .map(|lost| lost.note)
            .collect();
        if !notes.is_empty() {
            let settle = |settled: &mut Vec<SettledNote>| {
                let mut changed = false;
                for note in notes {
                    let late = late.contains(note);
                    changed |= match settled.iter_mut().find(|settled| settled.note == *note) {
                        Some(settled) => settled.by.insert(by),
                        None => {
                            settled.push(SettledNote {
                                note: note.clone(),
                                by: BTreeSet::from([by]),
                                late,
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
            let before = open.notes.len() + open.lost.len();
            let done = |note: &Unlooked| notes.contains(note) || void.contains(note);
            open.notes.retain(|note| !done(note));
            open.lost.retain(|lost| !done(&lost.note));
            before != open.notes.len() + open.lost.len()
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
