//! Turns, for tests that count what crosses the simulated wire.
//!
//! The tally, the chain, lockstep, the shape and the failures are states of
//! the process, and `cargo test` runs the tests of a program at once. A test
//! that reads or sets any of them holds [`counting`]. One that only sends
//! requests through the transport, in a program where others count, holds
//! [`uncounted`]: its requests would be counted as theirs, and served in
//! lockstep or failed as theirs. Every file of a program takes its turn here,
//! as a lock of its own holds back none of the others. Compiled only with the
//! `helpers` feature.

use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

static TURN: RwLock<()> = RwLock::const_new(());

/// The turn of a test that counts: while it is held, no other test counts or
/// sends requests uncounted. Ending it, a panic too, ends the lockstep and
/// the failures the test left on.
#[must_use = "the turn ends when this is dropped"]
#[derive(Debug)]
pub struct Counting(#[allow(dead_code)] RwLockWriteGuard<'static, ()>);

impl Drop for Counting {
    fn drop(&mut self) {
        super::fail_gets(0..0);
        #[cfg(not(target_arch = "wasm32"))]
        super::lockstep(false);
    }
}

/// The turn of a test that sends requests and counts none. Any number are
/// held at once.
#[must_use = "the turn ends when this is dropped"]
#[derive(Debug)]
pub struct Uncounted(#[allow(dead_code)] RwLockReadGuard<'static, ()>);

/// Waits until no other test counts or sends requests, and holds them back.
pub async fn counting() -> Counting {
    Counting(TURN.write().await)
}

/// Waits until no test counts, and holds back those that would. A test takes
/// one and shares it: a second would wait for a test that waits to count, and
/// that one for the first.
pub async fn uncounted() -> Uncounted {
    Uncounted(TURN.read().await)
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use futures_util::FutureExt as _;

    use super::{counting, uncounted};

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A test that counts waits for each one that sends requests uncounted,
    /// and for another that counts, whichever file they are of.
    #[dialog_common::test]
    async fn it_counts_one_test_at_a_time() -> anyhow::Result<()> {
        let one = uncounted().await;
        let other = uncounted().await;
        let mut waits = pin!(counting());
        assert!(waits.as_mut().now_or_never().is_none());
        drop(one);
        assert!(waits.as_mut().now_or_never().is_none());
        drop(other);
        let counts = waits.await;
        assert!(pin!(counting()).now_or_never().is_none());
        assert!(pin!(uncounted()).now_or_never().is_none());
        drop(counts);
        drop(uncounted().await);
        Ok(())
    }
}
