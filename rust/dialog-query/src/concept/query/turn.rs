//! A long evaluation lets others run.

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
use dialog_common::time::{Duration, sleep};
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::{future::poll_fn, task::Poll};

/// How many matches a recursion works out before it lets others run: some
/// 40 milliseconds in a browser.
const TURN: usize = 8_192;

/// The matches a recursion worked out since it last let others run.
///
/// The rows of a recursion are held in memory, so working out more of them
/// may wait on nothing for seconds. One that worked out [`TURN`] pauses, so
/// what runs beside it on the same thread answers meanwhile, and whoever no
/// longer wants the answer can drop it.
#[derive(Default)]
pub(super) struct Turn {
    matches: usize,
}

impl Turn {
    /// Counts `matches` worked out, and pauses once there are enough.
    pub(super) async fn took(&mut self, matches: usize) {
        self.matches += matches;
        if self.matches >= TURN {
            self.matches = 0;
            pause().await;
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
