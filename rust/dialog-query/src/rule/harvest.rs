//! A measuring spike's hook (`design/macros/core-form-spike.md`): every
//! rule that is built, or whose identity or body is asked for, is
//! written, once per process, to the file `DIALOG_CORE_FORM_CORPUS`
//! names, as a line `<kind>@<site>@<spelled> <entity> <hex of the body>`.
//! `site` is `from_analysis`, `this` or `encode`; `spelled` is `compiled`
//! for a rule that holds its canonical spelling from its compiling and
//! `deferred` for one the engine wrote for itself, which is spelled
//! only when asked. The entity and body of a rule recorded at
//! `from_analysis` alone are the hook's asking, not the engine's.
//! Nothing is written when the variable is unset, and the module exists
//! only under the `spike-corpus` feature, which nothing enables.

use std::cell::Cell;
use std::collections::HashSet;
use std::env;
use std::fs::OpenOptions;
use std::io::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Mutex, OnceLock};

thread_local! {
    static BUSY: Cell<bool> = const { Cell::new(false) };
}

fn target() -> Option<&'static str> {
    static TARGET: OnceLock<Option<String>> = OnceLock::new();
    TARGET
        .get_or_init(|| env::var("DIALOG_CORE_FORM_CORPUS").ok())
        .as_deref()
}

/// Record the rule `named` gives: its entity and its body. `named` runs
/// with the hook off, so asking a rule for its identity from inside it
/// does not come back here, and a rule that cannot be named is passed
/// over.
pub(crate) fn record(kind: &str, named: impl FnOnce() -> (String, Vec<u8>)) {
    let Some(path) = target() else {
        return;
    };
    if BUSY.with(|busy| busy.replace(true)) {
        return;
    }
    let taken = catch_unwind(AssertUnwindSafe(named));
    BUSY.with(|busy| busy.set(false));
    let Ok((entity, body)) = taken else {
        return;
    };
    static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let Ok(mut seen) = SEEN.get_or_init(Default::default).lock() else {
        return;
    };
    let hex: String = body.iter().map(|byte| format!("{byte:02x}")).collect();
    let line = format!("{kind} {entity} {hex}\n");
    if !seen.insert(line.clone()) {
        return;
    }
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = file.write_all(line.as_bytes());
    }
}
