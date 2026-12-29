//! The tree a live query walked whole.

use std::sync::Arc;

use parking_lot::RwLock;

use crate::{Revision, TreeReference};

/// The tree a live query of a branch walked whole, from nothing: the first one
/// polled after the first pull, to its end. It read each block of the tree, and
/// so this replica holds them. A query polled after it need not
/// walk them again, and the next save finds its blocks here though the network
/// is gone.
///
/// Shared by the clones of a branch.
#[derive(Clone, Debug, Default)]
pub(crate) struct Walked(Arc<RwLock<Option<TreeReference>>>);

impl Walked {
    /// Whether it is the tree of `head`.
    pub(super) fn is(&self, head: Option<&Revision>) -> bool {
        let walked = self.0.read();
        head.is_some_and(|head| walked.as_ref() == Some(&head.tree))
    }

    pub(super) fn set(&self, head: Option<&Revision>) {
        *self.0.write() = head.map(|head| head.tree.clone());
    }
}
