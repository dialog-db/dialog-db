//! What the driver was given, written down for `tests/syntax_differential.rs`.
//!
//! With `SYNTAX_RECORD` naming a file, each text of rules read and each
//! list of forms expanded by them is appended to it as one line of
//! JSON, with the name of the thread that asked, which under `cargo
//! test` is the name of the test. `tests/fixtures/syntax-differential.json`
//! is made of such a file, so that the differential test evaluates
//! every rule set and every form the other tests of the driver do. With
//! the variable unset nothing is written and nothing is kept.
//!
//! Only a debug build has this. An optimized build reads no variable and
//! opens no file, and nor does WebAssembly: a component that could open one
//! would import `wasi:filesystem`, which a host need not offer.

use crate::Syntax;

#[cfg(all(debug_assertions, not(target_family = "wasm")))]
pub(in crate::syntax_rules) use written::{note, on};

/// Nothing is written down by this build.
#[cfg(not(all(debug_assertions, not(target_family = "wasm"))))]
pub(in crate::syntax_rules) fn note(_rules: &str, _forms: &[Syntax]) {}

/// Whether anything is written down: never, in this build.
#[cfg(not(all(debug_assertions, not(target_family = "wasm"))))]
pub(in crate::syntax_rules) fn on() -> bool {
    false
}

#[cfg(all(debug_assertions, not(target_family = "wasm")))]
mod written {
    use std::io::Write as _;
    use std::path::PathBuf;
    use std::sync::OnceLock;

    use serde_json::json;

    use super::Syntax;

    /// The file the environment names, read once.
    fn file() -> Option<&'static PathBuf> {
        static FILE: OnceLock<Option<PathBuf>> = OnceLock::new();
        FILE.get_or_init(|| std::env::var_os("SYNTAX_RECORD").map(PathBuf::from))
            .as_ref()
    }

    /// Whether anything is written down.
    pub(in crate::syntax_rules) fn on() -> bool {
        file().is_some()
    }

    /// Write down that `forms` were expanded by the rules `rules` writes;
    /// no forms where the rules were only read.
    pub(in crate::syntax_rules) fn note(rules: &str, forms: &[Syntax]) {
        let Some(path) = file() else {
            return;
        };
        let line = json!({
            "test": std::thread::current().name().unwrap_or_default(),
            "rules": rules,
            "forms": forms.iter().map(ToString::to_string).collect::<Vec<_>>(),
        });
        // One line at a time, whichever thread writes it.
        static WRITING: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _writing = WRITING.lock();
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            let _ = writeln!(file, "{line}");
        }
    }
}
