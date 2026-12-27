//! Failing chosen GETs, for tests of what a dropped request leaves behind.
//!
//! [`fail_gets`] arms a run of the GETs still to come, counted from 1 as they
//! are served: each reads nothing and answers a storage error, as a link that
//! drops a request does. It is one state of the process, so a test that arms
//! it runs apart from any other that fetches. Unarmed, a GET pays one relaxed
//! atomic load. Compiled only with the `helpers` feature.

use dialog_effects::archive::ArchiveError;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

static ARMED: AtomicBool = AtomicBool::new(false);

/// The GETs served since the run was armed, the run, and what its GETs
/// answer where it is not a storage error.
static RUN: Mutex<(u64, Range<u64>, Option<ArchiveError>)> = Mutex::new((0, 0..0, None));

/// Fail the GETs from now on whose number, counted from 1, is in `run`, and
/// serve the others. An empty run serves them all.
pub fn fail_gets(run: Range<u64>) {
    arm(run, None);
}

/// Answer every GET from now on with `error`, until [`fail_gets`] is given an
/// empty run.
pub fn answer_gets_with(error: ArchiveError) {
    arm(1..u64::MAX, Some(error));
}

fn arm(run: Range<u64>, error: Option<ArchiveError>) {
    ARMED.store(!run.is_empty(), Ordering::Relaxed);
    *RUN.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = (0, run, error);
}

/// What the GET being served now fails with, where it is one to fail.
pub(crate) fn fails() -> Option<ArchiveError> {
    if !ARMED.load(Ordering::Relaxed) {
        return None;
    }
    let mut run = RUN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    run.0 += 1;
    let error = || ArchiveError::Storage("a test fails this GET".into());
    run.1
        .contains(&run.0)
        .then(|| run.2.clone().unwrap_or_else(error))
}
