//! A measuring spike's hook (`design/macros/core-form-spike.md`): every
//! primitive form the notation compiles to rules is written, once per
//! process, to the file `DIALOG_PRIMITIVE_CORPUS` names, as a line
//! `<hex of the form's text> <kind>:<entity> …`, a `kind` and entity for
//! each rule it compiled to. Nothing is written when the variable is
//! unset, and the module exists only under the `spike-corpus` feature,
//! which nothing enables.

use std::collections::HashSet;
use std::env;
use std::fs::OpenOptions;
use std::io::Write as _;
use std::sync::{Mutex, OnceLock};

use crate::Step;

use super::primitive::Definition;

fn target() -> Option<&'static str> {
    static TARGET: OnceLock<Option<String>> = OnceLock::new();
    TARGET
        .get_or_init(|| env::var("DIALOG_PRIMITIVE_CORPUS").ok())
        .as_deref()
}

/// Record `definition`, as written with its keys, and the rules among
/// `steps`.
pub(crate) fn record(definition: &Definition, steps: &[Step]) {
    let Some(path) = target() else {
        return;
    };
    let text = definition.form().to_string();
    let mut line: String = text.bytes().map(|byte| format!("{byte:02x}")).collect();
    for step in steps {
        match step {
            Step::Deduce(rule) => line.push_str(&format!(" deduce:{}", rule.this())),
            Step::Induce(rule) => line.push_str(&format!(" induce:{}", rule.this())),
            _ => line.push_str(" other:-"),
        }
    }
    line.push('\n');
    static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let Ok(mut seen) = SEEN.get_or_init(Default::default).lock() else {
        return;
    };
    if !seen.insert(line.clone()) {
        return;
    }
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = file.write_all(line.as_bytes());
    }
}
