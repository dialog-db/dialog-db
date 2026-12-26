//! Failing chosen GETs, for tests of what a dropped request leaves behind.
//!
//! [`fail_gets`] arms a run of the GETs still to come, counted from 1 as they
//! are served: each reads nothing and answers a storage error, as a link that
//! drops a request does. It is one state of the process, so a test that arms
//! it runs apart from any other that fetches. Unarmed, a GET pays one relaxed
//! atomic load. Compiled only with the `helpers` feature.

use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

static ARMED: AtomicBool = AtomicBool::new(false);

/// The GETs served since the run was armed, and the run.
static RUN: Mutex<(u64, Range<u64>)> = Mutex::new((0, 0..0));

/// Fail the GETs from now on whose number, counted from 1, is in `run`, and
/// serve the others. An empty run serves them all.
pub fn fail_gets(run: Range<u64>) {
    ARMED.store(!run.is_empty(), Ordering::Relaxed);
    *RUN.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = (0, run);
}

/// Whether the GET being served now is one to fail.
pub(crate) fn fails() -> bool {
    if !ARMED.load(Ordering::Relaxed) {
        return false;
    }
    let mut run = RUN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    run.0 += 1;
    run.1.contains(&run.0)
}
