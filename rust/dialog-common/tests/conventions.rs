//! Workspace source conventions, enforced as a test.
//!
//! Async code in this workspace targets both native and
//! `wasm32-unknown-unknown`, so hand-written bounds must use
//! [`dialog_common::ConditionalSend`] / [`ConditionalSync`] (which
//! are `Send` / `Sync` on native and nothing on wasm) instead of the
//! bare marker traits. Bare `Send` / `Sync` remain correct in
//! exactly two places:
//!
//! - `dyn` bounds (`Box<dyn Future + Send>`): auto traits cannot be
//!   substituted there, so the type gets a cfg'd pair of aliases —
//!   one per target — like `FactStream`.
//! - Native-only code (a `#[cfg(not(target_arch = "wasm32"))]` fn
//!   feeding `tokio::spawn`, a deliberately `Send` variant of a
//!   local/sendable pair).
//!
//! Lines using `dyn` are exempt automatically. Anything else must
//! carry a `bare-send-ok: <reason>` comment, which exempts lines
//! from the marker to the next blank line.
//!
//! This is a source-level scan rather than a clippy
//! `disallowed-types` rule because clippy attributes the `Send`
//! tokens that `async_trait` and the provider macros *expand to*
//! back to the local attribute line, flagging every macro use in the
//! workspace; the convention is about what humans write.

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use std::fs;
    use std::path::{Path, PathBuf};

    /// The single file allowed to name the bare traits freely: the
    /// definition site of the conditional ones.
    const DEFINITION_SITE: &str = "dialog-common/src/sync.rs";

    /// Marker comment that exempts lines up to the next blank line.
    const EXEMPT_MARKER: &str = "bare-send-ok";

    fn rust_sources(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == "target") {
                    continue;
                }
                rust_sources(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                out.push(path);
            }
        }
    }

    /// Whether `line` (comments stripped) uses bare `Send` or `Sync`
    /// in bound position (preceded by `:` or `+`).
    fn uses_bare_marker(line: &str) -> bool {
        for word in ["Send", "Sync"] {
            let mut from = 0;
            while let Some(at) = line[from..].find(word) {
                let start = from + at;
                let end = start + word.len();
                from = end;
                let word_char = |c: char| c.is_ascii_alphanumeric() || c == '_';
                if line[..start].chars().next_back().is_some_and(word_char)
                    || line[end..].chars().next().is_some_and(word_char)
                {
                    continue;
                }
                let before = line[..start].trim_end();
                if before.ends_with(':') || before.ends_with('+') {
                    return true;
                }
            }
        }
        false
    }

    /// The rust/ workspace directory, resolved at *runtime*: at
    /// compile time `CARGO_MANIFEST_DIR` names the build sandbox,
    /// which no longer exists when an archived test runs (the nix
    /// gate re-runs nextest archives with `--workspace-remap`). The
    /// runner sets each test's working directory to the (remapped)
    /// crate root, so ascend from there to the directory holding the
    /// workspace crates; fall back to the compile-time path for
    /// plain `cargo` invocations with an unusual working directory.
    fn workspace_dir() -> PathBuf {
        if let Ok(mut dir) = std::env::current_dir() {
            loop {
                if dir.join("dialog-common").is_dir() && dir.join("dialog-query").is_dir() {
                    return dir;
                }
                if !dir.pop() {
                    break;
                }
            }
        }
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("dialog-common lives under the rust/ workspace dir")
            .to_path_buf()
    }

    /// Hand-written `Send` / `Sync` bounds must be `ConditionalSend`
    /// / `ConditionalSync`; see the module doc for the rationale and
    /// the exemptions.
    // dialog_macros directly (a dev-dependency): the dialog_common::test
    // re-export lives behind the `helpers` feature, which the crate's own
    // integration tests build without.
    #[dialog_macros::test]
    async fn it_bounds_on_conditional_send_and_sync() {
        let workspace = workspace_dir();
        let mut sources = Vec::new();
        rust_sources(&workspace, &mut sources);
        assert!(
            sources.len() > 100,
            "the scan should see the whole workspace, found {} files",
            sources.len()
        );

        let mut violations = Vec::new();
        for path in sources {
            if path.ends_with(DEFINITION_SITE) {
                continue;
            }
            let Ok(source) = fs::read_to_string(&path) else {
                continue;
            };
            let mut exempt = false;
            for (index, line) in source.lines().enumerate() {
                if line.trim().is_empty() {
                    exempt = false;
                    continue;
                }
                if line.contains(EXEMPT_MARKER) {
                    exempt = true;
                    continue;
                }
                if exempt || line.contains("dyn ") {
                    continue;
                }
                let code = line.split("//").next().unwrap_or(line);
                if uses_bare_marker(code) {
                    violations.push(format!("{}:{}: {}", path.display(), index + 1, line.trim()));
                }
            }
        }

        assert!(
            violations.is_empty(),
            "bare Send/Sync bounds found; use ConditionalSend/ConditionalSync \
             (or mark deliberate native-only/dyn uses with `{EXEMPT_MARKER}: <reason>`):\n{}",
            violations.join("\n")
        );
    }

    /// The files that can declare `file` as a module of theirs: the root of
    /// the directory it stands in.
    fn declaring(file: &Path) -> Vec<PathBuf> {
        let Some(dir) = file.parent() else {
            return Vec::new();
        };
        let roots = ["lib.rs", "main.rs", "mod.rs"];
        let mut found: Vec<_> = roots.iter().map(|root| dir.join(root)).collect();
        found.push(dir.with_extension("rs"));
        found
    }

    /// Whether a line of `source` declares the module `name`.
    fn declares(source: &str, name: &str) -> bool {
        source.lines().any(|line| {
            let code = line.split("//").next().unwrap_or(line);
            let mut words = code.split_whitespace().skip_while(|word| *word != "mod");
            let declared = words.nth(1).unwrap_or_default();
            let declared = declared.trim_end_matches([';', '{']);
            declared.strip_prefix("r#").unwrap_or(declared) == name
        })
    }

    /// A file no `mod` names is never compiled: tests in it do not run, and
    /// nothing says so. The integration tests of a crate need no check here:
    /// cargo finds each, or, in `dialog-notation`, `it_names_every_file` does.
    #[dialog_macros::test]
    async fn it_declares_every_source_file() {
        let mut sources = Vec::new();
        rust_sources(&workspace_dir(), &mut sources);
        let undeclared: Vec<_> = sources
            .iter()
            .filter(|path| {
                let within = |name: &str| path.iter().any(|part| part == name);
                let root = path.ends_with("src/lib.rs") || path.ends_with("src/main.rs");
                within("src") && !within("bin") && !root
            })
            .filter(|path| {
                let name = path.file_stem().and_then(|name| name.to_str());
                let name = name.unwrap_or_default();
                !declaring(path).iter().any(|root| {
                    let source = fs::read_to_string(root).unwrap_or_default();
                    root != *path && declares(&source, name)
                })
            })
            .map(|path| path.display().to_string())
            .collect();
        assert!(
            undeclared.is_empty(),
            "no `mod` names these files, so nothing in them is compiled or run:\n{}",
            undeclared.join("\n")
        );
    }
}
