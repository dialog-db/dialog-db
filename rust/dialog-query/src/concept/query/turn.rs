//! A long evaluation lets others run.

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
use dialog_common::time::sleep;
use dialog_common::time::{Duration, Instant};
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::{future::poll_fn, task::Poll};

/// How long a recursion works before it lets others run: half of what a
/// screen shows a frame for, so that a read beside it has the other half.
const TURN: Duration = Duration::from_millis(8);

/// How many matches it works out, or rows it walks, before it looks at the
/// clock.
const LOOK: usize = 256;

/// How long a recursion worked since it last let others run.
///
/// The rows of a recursion are held in memory, so working out more of them
/// may wait on nothing for seconds. One that worked for a [`TURN`] pauses, so
/// what runs beside it on the same thread answers meanwhile, and whoever no
/// longer wants the answer can drop it.
pub(super) struct Turn {
    done: usize,
    begun: Instant,
}

impl Default for Turn {
    fn default() -> Self {
        Turn {
            done: 0,
            begun: Instant::now(),
        }
    }
}

impl Turn {
    /// Counts `done` matches worked out or rows walked, and pauses once that
    /// took long enough.
    pub(super) async fn took(&mut self, done: usize) {
        self.done += done;
        if self.done >= LOOK {
            self.done = 0;
            if self.begun.elapsed() >= TURN {
                pause().await;
                self.begun = Instant::now();
            }
        }
    }
}

/// Lets the other tasks of the thread run once.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
async fn pause() {
    let mut paused = false;
    poll_fn(|context| {
        if paused {
            return Poll::Ready(());
        }
        paused = true;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

/// Lets the event loop go round: a task woken at once runs before any
/// message or answer of the store is taken in.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
async fn pause() {
    sleep(Duration::ZERO).await
}
