//! Every family of relations the notation names for itself, under
//! `dialog.n`, is one `dialog_query::notation` lists: a family a stored
//! rule concludes (`STORED`: a concept's derived fields and a fold's
//! count), or one no stored rule may conclude (`LAID`), which the
//! repository refuses at a commit and sets aside when a peer stored it.
//! The list lives in `dialog-query`, where the repository reads it; this
//! test reads the notation's sources, so a family added to the notation
//! and not to the list fails here.
//!
//! Native only: it reads the crate's sources from the file system, which
//! a test in the browser has none of. The list itself is checked on every
//! target by `dialog_query::notation`'s own test, and the repository's
//! refusal by `review_port_a_2_tests` and the F2 probes in
//! `review_port_a_2.rs`, which run on the web as well.

#![cfg(not(target_arch = "wasm32"))]

use std::path::Path;

use anyhow::Result;
use dialog_query::notation::{LAID, NAMESPACE, STORED, is_laid_only};

/// Every `namespaced!("…")` the sources under `directory` write.
fn namespaced(directory: &Path, found: &mut Vec<(String, String)>) -> Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if path.is_dir() {
            namespaced(&path, found)?;
            continue;
        }
        if path.extension().is_none_or(|extension| extension != "rs") {
            continue;
        }
        let text = std::fs::read_to_string(&path)?;
        let mut rest = text.as_str();
        while let Some(at) = rest.find("namespaced!(\"") {
            rest = &rest[at + "namespaced!(\"".len()..];
            let Some(end) = rest.find('"') else {
                break;
            };
            found.push((path.display().to_string(), rest[..end].to_string()));
            rest = &rest[end..];
        }
    }
    Ok(())
}

/// The family a name under the namespace is of: what precedes the first
/// `/`, and for a name holding no `/`, the whole of it; `report.q`,
/// `live`, `c`.
fn family(name: &str) -> &str {
    name.split('/').next().unwrap_or(name)
}

#[test]
fn every_family_the_notation_names_is_listed_as_stored_or_laid() -> Result<()> {
    let mut found = Vec::new();
    namespaced(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut found,
    )?;
    assert!(
        found.iter().any(|(_, name)| name == "report.q"),
        "the scan finds the report's family: {found:?}"
    );
    for (file, name) in &found {
        let family = family(name);
        let relation = format!("{NAMESPACE}.{name}/x");
        if STORED.contains(&family) {
            // A stored family's relations carry a hash after it.
            assert!(
                !is_laid_only(&format!("{NAMESPACE}.{family}.abc/x")),
                "{file}: {name} is stored"
            );
            continue;
        }
        assert!(
            LAID.iter().any(|laid| *laid == family),
            "{file}: the family of {name}, {family}, is in neither list"
        );
        assert!(is_laid_only(&relation), "{file}: {relation} is laid only");
    }
    // Each listed family is one the notation names.
    for listed in LAID.iter().chain(STORED) {
        assert!(
            found.iter().any(|(_, name)| family(name) == *listed),
            "{listed} is listed and the notation names none of it"
        );
    }
    Ok(())
}
