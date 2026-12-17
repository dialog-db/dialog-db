//! The notation names its own relations, under `dialog.n`, through the
//! constants of `dialog_query::notation` alone, where the repository
//! reads which of them a stored rule may conclude: there is one
//! definition of each family, and a family the notation names that the
//! list does not hold cannot be written here. This test reads the
//! notation's sources and asserts no string in them spells a name under
//! the namespace, outside its test modules, which name such names to
//! test them.
//!
//! Native only: it reads the crate's sources from the file system, which
//! a test in the browser has none of. The list itself is checked on every
//! target by `dialog_query::notation`'s own test, and the repository's
//! refusal by `laid_conclusion_tests` and the F2 probes in
//! `review_port_a_2.rs`, which run on the web as well.

#![cfg(not(target_arch = "wasm32"))]

use std::path::{Path, PathBuf};

use anyhow::Result;
use dialog_query::notation::{LAID, NAMESPACE, STORED, is_laid_only};

/// `text`, a source file, without its test module: what follows a
/// `#[cfg(test)]` beside an inline `mod`, which a file holds last.
fn without_tests(text: &str) -> &str {
    let mut at = 0;
    while let Some(found) = text[at..].find("#[cfg(test)]") {
        let start = at + found;
        let after = text[start + "#[cfg(test)]".len()..].trim_start();
        if after.starts_with("mod ")
            && after
                .lines()
                .next()
                .is_some_and(|line| line.trim_end().ends_with('{'))
        {
            return &text[..start];
        }
        at = start + 1;
    }
    text
}

/// Whether `literal` names something under `namespace`: the namespace
/// itself, or a name under it by whole segment, `dialog.n.c`,
/// `dialog.n/x`; never `dialog.name`, which shares the letters and no
/// segment.
fn under(literal: &str, namespace: &str) -> bool {
    literal.match_indices(namespace).any(|(at, _)| {
        let before = literal[..at].chars().next_back();
        let after = literal[at + namespace.len()..].chars().next();
        !before.is_some_and(|c| c.is_alphanumeric() || c == '.' || c == '-' || c == '_')
            && after.is_none_or(|c| {
                c == '.' || c == '/' || !(c.is_alphanumeric() || c == '-' || c == '_')
            })
    })
}

/// Every string in `text` holding `needle`, outside comments, with its
/// line.
fn strings_holding(text: &str, needle: &str) -> Vec<(usize, String)> {
    let mut found = Vec::new();
    for (number, line) in text.lines().enumerate() {
        let code = match line.find("//") {
            Some(at) if !line[..at].contains('"') => &line[..at],
            _ => line,
        };
        let mut rest = code;
        while let Some(open) = rest.find('"') {
            let after = &rest[open + 1..];
            let Some(close) = after.find('"') else {
                break;
            };
            let literal = &after[..close];
            if under(literal, needle) {
                found.push((number + 1, literal.to_string()));
            }
            rest = &after[close + 1..];
        }
    }
    found
}

/// The notation's source files, but those that are a test module of
/// their own.
fn sources(directory: &Path, found: &mut Vec<std::path::PathBuf>) -> Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if path.is_dir() {
            sources(&path, found)?;
            continue;
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        if !name.ends_with(".rs") || name == "tests.rs" || name.ends_with("_tests.rs") {
            continue;
        }
        found.push(path);
    }
    Ok(())
}

/// The dialog-notation crate's directory, resolved at run time: at
/// compile time `CARGO_MANIFEST_DIR` names the build sandbox, which no
/// longer exists when an archived test runs (CI runs nextest archives
/// with `--workspace-remap`). The runner sets a test's working
/// directory to the (remapped) crate root, so look up from there for
/// the crate's manifest; fall back to the compile-time path for a plain
/// `cargo test` run from an unusual directory. As
/// `dialog-common/tests/conventions.rs` finds the workspace.
fn crate_dir() -> PathBuf {
    let marker = Path::new("tests").join("laid_families.rs");
    if let Ok(mut dir) = std::env::current_dir() {
        loop {
            if dir.join(&marker).is_file() {
                return dir;
            }
            let nested = dir.join("dialog-notation");
            if nested.join(&marker).is_file() {
                return nested;
            }
            if !dir.pop() {
                break;
            }
        }
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

#[test]
fn the_notation_names_its_relations_through_the_shared_constants_alone() -> Result<()> {
    let mut files = Vec::new();
    sources(&crate_dir().join("src"), &mut files)?;
    assert!(files.len() > 10, "the scan finds the sources: {files:?}");
    let mut spelled = Vec::new();
    for file in &files {
        let text = std::fs::read_to_string(file)?;
        for (line, literal) in strings_holding(without_tests(&text), NAMESPACE) {
            spelled.push(format!("{}:{line}: \"{literal}\"", file.display()));
        }
    }
    assert!(
        spelled.is_empty(),
        "names under {NAMESPACE} spelled outside dialog_query::notation:\n{}",
        spelled.join("\n")
    );
    Ok(())
}

/// The shared list classifies each family: a stored one's relations
/// carry a hash after it and may be concluded by a stored rule; every
/// other is laid only.
#[test]
fn every_listed_family_is_stored_or_laid() {
    for family in STORED {
        assert!(!is_laid_only(&format!("{family}.abc/x")), "{family}");
    }
    for family in LAID {
        assert!(is_laid_only(&format!("{family}/x")), "{family}");
    }
}
