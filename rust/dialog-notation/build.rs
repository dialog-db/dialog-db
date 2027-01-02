//! Lists the notation fixtures under `tests/fixtures/` for the tests
//! that read every one of them (`tests/permutation.rs`): a fixture added
//! there is read without editing a test. The list is embedded at build
//! time, as a browser has no files to read when the tests run there.

use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

fn main() -> io::Result<()> {
    let manifest = PathBuf::from(env::var("CARGO_MANIFEST_DIR").map_err(io::Error::other)?);
    let fixtures = manifest.join("tests").join("fixtures");
    println!("cargo:rerun-if-changed={}", fixtures.display());
    let mut found: Vec<PathBuf> = match fs::read_dir(&fixtures) {
        Ok(entries) => entries
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().is_some_and(|extension| extension == "clj"))
            .collect(),
        Err(_) => Vec::new(),
    };
    found.sort();
    let mut listed = String::from("/// Every notation fixture, by file name, with its text.\n");
    listed.push_str("pub const FIXTURES: &[(&str, &str)] = &[\n");
    for path in &found {
        listed.push_str(&format!(
            "    ({:?}, include_str!({:?})),\n",
            name(path),
            path.display().to_string()
        ));
    }
    listed.push_str("];\n");
    let out = PathBuf::from(env::var("OUT_DIR").map_err(io::Error::other)?);
    fs::write(out.join("fixtures.rs"), listed)
}

/// The file name of `path`, as the list shows it.
fn name(path: &Path) -> String {
    path.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}
