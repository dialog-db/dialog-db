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
//! The note is in a cell of the branch's own, which no sync sends. It is
//! written before the head moves, so there is no head that lacks one: a note
//! of a write that never landed names a key where nothing is missing, and
//! does no harm. It stays until its key has been read, wherever the head is
//! by then.

use std::collections::BTreeSet;
use std::sync::Arc;

use dialog_capability::Provider;
use dialog_corpus::Key;
use dialog_corpus::history::Version;
use dialog_effects::memory::{Publish, Resolve};
use serde::{Deserialize, Serialize};

use super::reference::BranchReference;
use crate::{Cell, CommitError, PublishError, ResolveError, TreeReference};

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
}

/// The notes of a branch, as one handle of it reads and writes them. Clones
/// share it.
#[derive(Debug, Clone)]
pub(crate) struct UnlookedCell(Arc<Cell<BTreeSet<Unlooked>>>);

impl UnlookedCell {
    pub(crate) fn of(branch: &BranchReference) -> Self {
        Self(Arc::new(branch.cell("unlooked")))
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
        loop {
            self.0.resolve().perform(env).await?;
            let mut standing = self.0.content().unwrap_or_default();
            let before = standing.len();
            standing.extend(notes.iter().cloned());
            if standing.len() == before {
                return Ok(());
            }
            match self.0.publish(standing).perform(env).await {
                Err(PublishError::VersionMismatch { .. }) => {}
                written => return Ok(written?),
            }
        }
    }

    /// The notes that stand, read from the store.
    pub(crate) async fn noted<Env>(&self, env: &Env) -> Result<BTreeSet<Unlooked>, ResolveError>
    where
        Env: Provider<Resolve>,
    {
        self.0.resolve().perform(env).await?;
        Ok(self.0.content().unwrap_or_default())
    }
}
