//! What a write shows of a branch and the memory layers over it, shown at
//! once.

use std::fmt;
use std::mem::replace;
use std::sync::Arc;

use parking_lot::{Mutex, RwLock, RwLockReadGuard};

use crate::{CommitError, Revision};

/// Held while a write that has been published is shown in memory: the
/// branch's head moves, and the session overlay and the memory layers of a
/// stack take their shares. A reader that takes the head and the layers
/// under it finds a write in all of them or in none, also where it lands on
/// another thread (dialog-db/dialog-db#1910).
///
/// The head can move to a write before its writer is answered: a second
/// writer that lost to it reads the head again, or anyone else does. So a
/// write [waits](Self::wait) here before it is published, and whoever finds
/// its revision at the head lands it there and then. Two writes land in the
/// order of their heads, whichever writer is answered first
/// (dialog-db/dialog-db#1971), and a write whose writer is gone lands too
/// (dialog-db/dialog-db#1972).
///
/// A write whose writer is gone, or was told of an error, may be one the
/// store never took. The same facts written again on the same head make the
/// same revision, so the revision does not tell the two apart. It is let go
/// of as [the head is moved here](Self::moved) as far as it: the store takes
/// a write over the head its writer read, and one read at a write left behind
/// has landed that write.
///
/// The head has to be found at the write's own revision. Where another
/// process built on it before this one read the head again, or another handle
/// of the branch in this process, opened by itself, the write lands as its
/// writer is answered. It then lands over what a later write through this
/// handle put in a memory layer, and so out of order. It does not land at all
/// where the writer is gone.
///
/// Neither side awaits or reads a store under the lock: the write is
/// published before, and a reader evaluates after. It is taken before any
/// lock of a cell, a layer or a stack, and never while one is held.
///
/// Shared by the clones of a branch, as its head and its overlay are.
#[derive(Clone, Default)]
pub(crate) struct Shown(Arc<Inner>);

#[derive(Default)]
struct Inner {
    lock: RwLock<()>,
    /// The writes on their way to the store, or taken by it and not answered.
    waiting: Mutex<Vec<Arc<Waiting>>>,
}

/// Lands what a write puts beside the head.
#[cfg(not(target_arch = "wasm32"))]
type Landing = Box<dyn FnOnce() -> Result<(), CommitError> + Send>;
/// Lands what a write puts beside the head.
#[cfg(target_arch = "wasm32")]
type Landing = Box<dyn FnOnce() -> Result<(), CommitError>>;

/// A write that waits to land.
struct Waiting {
    /// The revision it publishes.
    tip: Revision,
    state: Mutex<State>,
}

/// How far a [`Waiting`] write is.
enum State {
    /// Its writer waits for the store.
    Waits(Landing),
    /// The same, and the writer is gone without an answer: the store may have
    /// taken the write.
    Left(Landing),
    /// It landed, with what its writer is to be told.
    Landed(Result<(), CommitError>),
    /// There is nothing to land or to tell.
    Done,
}

impl Waiting {
    /// Land it, where it has not landed. Called under the lock.
    fn land(&self) {
        let mut state = self.state.lock();
        *state = match replace(&mut *state, State::Done) {
            State::Waits(land) | State::Left(land) => State::Landed(land()),
            landed => landed,
        };
    }

    /// Whether its writer is gone and `head` is as far as it, or further.
    fn is_left_behind(&self, head: &Revision) -> bool {
        self.tip.edition <= head.edition && matches!(*self.state.lock(), State::Left(_))
    }
}

impl fmt::Debug for Shown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shown").finish_non_exhaustive()
    }
}

impl Shown {
    /// Show what `show` does, as one.
    pub(crate) fn change<R>(&self, show: impl FnOnce() -> R) -> R {
        let _shown = self.0.lock.write();
        show()
    }

    /// Hold every change back while the guard lives, so that what is taken
    /// meanwhile has none half shown.
    pub(crate) fn whole(&self) -> RwLockReadGuard<'_, ()> {
        self.0.lock.read()
    }

    /// Have `land` wait for the head to move to `tip`, which is about to be
    /// published. It lands once: as the writer is answered
    /// ([`Write::show`]), or as the head is found at `tip` before that.
    pub(crate) fn wait(&self, tip: Revision, land: Landing) -> Write {
        let waiting = Arc::new(Waiting {
            tip,
            state: Mutex::new(State::Waits(land)),
        });
        self.0.waiting.lock().push(Arc::clone(&waiting));
        Write {
            shown: self.clone(),
            waiting,
        }
    }

    /// The head is read again: `read` takes the answer in and says where the
    /// head stands then. A write that waits for that revision lands with it.
    pub(crate) fn found(&self, read: impl FnOnce() -> Option<Revision>) {
        self.change(|| {
            let head = read();
            self.reached(head.as_ref());
        });
    }

    /// The store has put `head` where this process read the head before:
    /// `landed` takes that in. The writes left behind that it passes are let
    /// go of, since the store took none of them.
    pub(crate) fn moved(&self, head: &Revision, landed: &mut dyn FnMut()) {
        self.change(|| self.pass(head, landed));
    }

    /// [`moved`](Self::moved), under the lock.
    fn pass(&self, head: &Revision, landed: &mut dyn FnMut()) {
        landed();
        let mut waiting = self.0.waiting.lock();
        waiting.retain(|write| !write.is_left_behind(head));
    }

    /// How many writes wait, those left behind among them.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        self.0.waiting.lock().len()
    }

    /// The head stands at `head`: land the write that waits for it, and let
    /// go of those whose writer is gone and that it has passed. Called under
    /// the lock.
    fn reached(&self, head: Option<&Revision>) {
        let Some(head) = head else { return };
        let mut waiting = self.0.waiting.lock();
        if waiting.is_empty() {
            return;
        }
        let reached = waiting.iter().find(|write| write.tip == *head).cloned();
        waiting.retain(|write| !write.is_left_behind(head));
        drop(waiting);
        if let Some(write) = reached {
            write.land();
        }
    }
}

/// A write on its way to the store, held by its writer.
///
/// Dropped before the store answered, it stays behind in [`Shown`]: the store
/// may have taken it. One the store [refused](Self::refused) does not.
pub(crate) struct Write {
    shown: Shown,
    waiting: Arc<Waiting>,
}

impl Write {
    /// The store has taken the write: move the head as `landed` does, and
    /// land what goes beside it, unless that landed as the head was read
    /// again. The writes left behind before it are let go of
    /// ([`Shown::moved`]). Answers how it landed.
    pub(crate) fn show(self, landed: &mut dyn FnMut()) -> Result<(), CommitError> {
        let shown = self.shown.clone();
        shown.change(|| {
            shown.pass(&self.waiting.tip, landed);
            self.waiting.land();
        });
        match replace(&mut *self.waiting.state.lock(), State::Done) {
            State::Landed(outcome) => outcome,
            _ => Ok(()),
        }
    }

    /// The store refused the write: nothing of it lands.
    pub(crate) fn refused(self) {
        *self.waiting.state.lock() = State::Done;
    }
}

impl Drop for Write {
    fn drop(&mut self) {
        let mut state = self.waiting.state.lock();
        *state = match replace(&mut *state, State::Done) {
            State::Waits(land) => {
                *state = State::Left(land);
                return;
            }
            _ => State::Done,
        };
        drop(state);
        let mut waiting = self.shown.0.waiting.lock();
        waiting.retain(|write| !Arc::ptr_eq(write, &self.waiting));
    }
}
