//! The integration tests of this crate, one program: each file of `tests`
//! is a module of it.
//!
//! A program of its own for each file compiled its own copy of the engine:
//! twelve of them, of one test each, took two minutes each to build.
//!
//! - **To add a file**, name it below. One that is not named would never
//!   run, so [`it_names_every_file`] fails.
//! - **To run one file**, `cargo test -p dialog-soak --test suite effect_commit::`.
//! - Each test holds [`ALONE`] while it runs. What these tests count (round
//!   trips, requests, the shape of the network) is of the process, and
//!   `cargo test` runs the tests of a program at once. `cargo nextest run`,
//!   which CI uses, gives each test a process of its own.
//!
//! Native only, as the harness is: on wasm the crate is empty.
#![cfg(not(target_arch = "wasm32"))]

/// Held by each test of this program while it runs.
static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[path = "catchup_rederivation.rs"]
mod catchup_rederivation;
#[path = "cold_commit.rs"]
mod cold_commit;
#[path = "cold_layers.rs"]
mod cold_layers;
#[path = "derived_trigger.rs"]
mod derived_trigger;
#[path = "effect_commit.rs"]
mod effect_commit;
#[path = "layer_sync.rs"]
mod layer_sync;
#[path = "layered_reads.rs"]
mod layered_reads;
#[path = "limited_connections.rs"]
mod limited_connections;
#[path = "regressions.rs"]
mod regressions;
#[path = "retraction_merge.rs"]
mod retraction_merge;
#[path = "value_pinned_join.rs"]
mod value_pinned_join;
#[path = "waiting_effect.rs"]
mod waiting_effect;

/// Each file of `tests` is a module above.
#[test]
fn it_names_every_file() -> anyhow::Result<()> {
    // Read when the test runs: an archived test runs outside the
    // directory it was built in, and its runner says where.
    let tests = std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("tests");
    let named: Vec<&str> = include_str!("suite.rs")
        .lines()
        .filter_map(|line| line.strip_prefix("mod ")?.strip_suffix(';'))
        .collect();
    let mut missing = Vec::new();
    for entry in std::fs::read_dir(tests)? {
        let path = entry?.path();
        let Some(name) = path.file_stem().and_then(|name| name.to_str()) else {
            continue;
        };
        if path.extension().is_some_and(|kind| kind == "rs")
            && name != "suite"
            && !named.contains(&name)
        {
            missing.push(name.to_string());
        }
    }
    assert!(
        missing.is_empty(),
        "name each in tests/suite.rs, or its tests never run: {missing:?}"
    );
    Ok(())
}
