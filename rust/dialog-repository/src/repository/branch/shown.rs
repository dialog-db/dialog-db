//! What a write shows of a branch and the memory layers over it, shown at
//! once.

use std::sync::Arc;

use parking_lot::RwLock;

/// Held while a write that has been published is shown in memory: the
/// branch's head moves, and the session overlay and the memory layers of a
/// stack take their shares. A reader that takes the head and the layers
/// under it finds a write in all of them or in none, on whatever thread the
/// write lands (dialog-db/dialog-db#1910).
///
/// Neither side awaits or reads a store under it: the write is published
/// before, and a reader evaluates after. It is taken before any lock of a
/// cell, a layer or a stack, and never while one is held.
///
/// Shared by the clones of a branch, as its head and its overlay are.
#[derive(Debug, Clone, Default)]
pub(crate) struct Shown(Arc<RwLock<()>>);

impl Shown {
    /// Show what `show` does, as one.
    pub(crate) fn change<R>(&self, show: impl FnOnce() -> R) -> R {
        let _shown = self.0.write();
        show()
    }

    /// Take what `take` does, with no change half shown.
    pub(crate) fn take<R>(&self, take: impl FnOnce() -> R) -> R {
        let _shown = self.0.read();
        take()
    }
}
