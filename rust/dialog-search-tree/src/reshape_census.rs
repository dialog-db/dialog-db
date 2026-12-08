//! Which path each edit a batch replays takes through
//! [`TransientTree`](crate::TransientTree)'s `apply`, by the first byte of
//! its key, for a harness that asks why a commit re-shapes (the
//! `trace-reshape` feature; `research/split-value-index`). Off, nothing
//! here is compiled and `apply` records nothing.

use std::collections::BTreeMap;
use std::sync::Mutex;

static PATHS: Mutex<BTreeMap<(&'static str, u8), u64>> = Mutex::new(BTreeMap::new());

/// Count one edit of `key` taking `path`.
pub(crate) fn record(path: &'static str, key: &[u8]) {
    let tag = key.first().copied().unwrap_or(u8::MAX);
    if let Ok(mut paths) = PATHS.lock() {
        *paths.entry((path, tag)).or_default() += 1;
    }
}

/// The counts since the last call, by path and key tag, and reset them.
pub fn take() -> Vec<((&'static str, u8), u64)> {
    PATHS
        .lock()
        .map(|mut paths| std::mem::take(&mut *paths).into_iter().collect())
        .unwrap_or_default()
}
