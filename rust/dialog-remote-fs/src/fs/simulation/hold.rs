//! Parking a GET after its read, for tests that need a GET caught in flight.
//!
//! A test that abandons a GET while it is in flight cannot catch one there by
//! polling: a local read can finish before the next poll, on a fast machine
//! every time. [`hold_get`] arms a hold on one digest instead: the next GET of
//! that digest reads the vault, reports what it found to the hold, and parks
//! until the hold is released or dropped. The test then knows the GET has read
//! (and what it read) and is still in flight, with no timing involved.
//!
//! Holds are keyed by digest, like the get ledger, so a test holding its own
//! unique content cannot catch another test's GETs. Unarmed, a GET pays one
//! relaxed atomic load for the check. Compiled only with the `helpers`
//! feature, so a normal build's GET carries none of it.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use dialog_common::Blake3Hash;
use tokio::sync::oneshot;

/// How many holds are armed and not yet taken by a GET: the fast path that
/// lets an unarmed GET skip the registry lock.
static ARMED: AtomicUsize = AtomicUsize::new(0);

/// Identifies a hold, so dropping one never disarms a later hold on the same
/// digest.
static NEXT: AtomicU64 = AtomicU64::new(0);

/// The armed holds, by digest (hex).
static HOLDS: Mutex<Option<HashMap<String, Armed>>> = Mutex::new(None);

/// The GET's half of an armed hold, waiting in the registry for the GET.
struct Armed {
    id: u64,
    park: Park,
}

/// What a held GET uses to report its read and wait for its release.
pub(crate) struct Park {
    read: oneshot::Sender<Option<usize>>,
    release: oneshot::Receiver<()>,
}

impl Park {
    /// Report the read (`Some(len)` when the vault held the block, `None`
    /// when it did not or the read failed), then wait until the hold is
    /// released or dropped.
    pub(crate) async fn park(self, found: Option<usize>) {
        // The test may have dropped the hold already; the GET goes on.
        let _ = self.read.send(found);
        let _ = self.release.await;
    }
}

/// Take the hold armed on `digest`, if there is one. Called by a GET after
/// its read; a hold is taken by one GET only.
pub(crate) fn take(digest: &Blake3Hash) -> Option<Park> {
    if ARMED.load(Ordering::Relaxed) == 0 {
        return None;
    }
    let mut holds = HOLDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let armed = holds.as_mut()?.remove(&digest.to_string())?;
    ARMED.fetch_sub(1, Ordering::Relaxed);
    Some(armed.park)
}

/// Arm a hold on the next GET of `digest` through any [`Fs`](crate::Fs) site
/// in this process.
///
/// That GET reads the vault as usual, then reports what it found to the
/// returned [`GetHold`] and parks, still in flight, until the hold is
/// released or dropped. Only the next GET is held: the ones after it run
/// through. Arming a second hold on the same digest replaces the first.
///
/// A hold that is armed and never released (forgotten in a `mem::forget`,
/// or kept alive past the test) parks the GET that takes it forever, and
/// with it every GET of the digest that joins that one while it is in
/// flight on the same site. Release or drop every hold.
///
/// A test facility: it changes nothing for a GET of a digest no hold names.
pub fn hold_get(digest: &Blake3Hash) -> GetHold {
    let (read_tx, read_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let key = digest.to_string();
    let armed = Armed {
        id,
        park: Park {
            read: read_tx,
            release: release_rx,
        },
    };
    let mut holds = HOLDS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if holds
        .get_or_insert_default()
        .insert(key.clone(), armed)
        .is_none()
    {
        ARMED.fetch_add(1, Ordering::Relaxed);
    }
    GetHold {
        id,
        key,
        read: read_rx,
        release: Some(release_tx),
    }
}

/// The test's half of a hold armed by [`hold_get`].
///
/// Dropping it disarms the hold if no GET has taken it yet, and releases the
/// GET if one has.
#[derive(Debug)]
pub struct GetHold {
    id: u64,
    key: String,
    read: oneshot::Receiver<Option<usize>>,
    release: Option<oneshot::Sender<()>>,
}

impl GetHold {
    /// Wait until the held GET has read the vault, and answer what it found:
    /// `Some(len)` when the vault held the block, `None` when it did not.
    /// The GET is parked, still in flight, when this returns.
    ///
    /// # Panics
    ///
    /// If the held GET was dropped before its read finished, or if a second
    /// [`hold_get`] on the same digest replaced this hold before a GET took
    /// it: the replaced hold's GET never comes, so its `read` panics.
    pub async fn read(&mut self) -> Option<usize> {
        (&mut self.read)
            .await
            .expect("the held GET reads the vault before it is dropped")
    }

    /// Let the held GET (if any still holds this) answer what it read.
    pub fn release(mut self) {
        self.release_now();
    }

    fn release_now(&mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
    }
}

impl Drop for GetHold {
    fn drop(&mut self) {
        self.release_now();
        let mut holds = HOLDS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(holds) = holds.as_mut()
            && holds
                .get(&self.key)
                .is_some_and(|armed| armed.id == self.id)
        {
            holds.remove(&self.key);
            ARMED.fetch_sub(1, Ordering::Relaxed);
        }
    }
}
