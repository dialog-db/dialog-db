//! What a write shows of a branch and the memory layers over it, shown at
//! once.

use std::sync::Arc;

use parking_lot::{RwLock, RwLockReadGuard};

/// Held while a write that has been published is shown in memory: the
/// branch's head moves, and the session overlay and the memory layers of a
/// stack take their shares. A reader that takes the head and the layers
/// under it finds a write in all of them or in none, also where it lands on
/// another thread (dialog-db/dialog-db#1910).
///
/// It is held for the writer that shows its own write. Where the head is read
/// again from the store before that writer is answered, by a second one that
/// lost to it, the head moves without the write's shares; and the second's
/// may land before the first's do, which then replace them
/// (dialog-db/dialog-db#1971).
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

    /// Hold every change back while the guard lives, so that what is taken
    /// meanwhile has none half shown.
    pub(crate) fn whole(&self) -> RwLockReadGuard<'_, ()> {
        self.0.read()
    }
}
