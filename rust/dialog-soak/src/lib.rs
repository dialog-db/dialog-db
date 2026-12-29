#![cfg(not(target_arch = "wasm32"))]
#![warn(missing_docs)]

//! # Dialog Soak
//!
//! A sync/join soak harness: measures what replication actually costs a
//! client over a *simulated* network — in round trips, transferred bytes,
//! and modeled wall-clock time — so regressions in join/sync performance
//! are visible as numbers instead of anecdotes.
//!
//! ## How it works
//!
//! A "server" replica seeds a space of configurable shape and pushes it to
//! a local-directory remote (the [`Fs`](dialog_remote_fs::Fs) transport).
//! A fresh "client" replica then joins that space through the same remote,
//! phase by phase, mirroring the shape of a real application join (tonk's
//! space join): adopt the head, probe the content the join validates, read
//! the membership roster, commit and push a claim, render a first page of
//! content, re-run that query warm, and finally materialize everything
//! (`download`).
//!
//! The [`Fs`] transport meters every remote effect (count + payload bytes)
//! and, when a [`NetworkShape`](dialog_remote_fs::simulation::NetworkShape)
//! is configured, delays each one by its modeled cost: per-request
//! authorization (the access-service redeem a UCAN remote pays per
//! object), round-trip latency, and serialization on a shared
//! bandwidth-limited link. The harness runs under tokio's paused test
//! clock, so the modeled time is measured deterministically and the run
//! completes in real seconds regardless of the simulated latencies.
//!
//! ## Running
//!
//! ```text
//! cargo run -p dialog-soak --release -- run --network mobile
//! cargo run -p dialog-soak --release -- run --scenario catchup --network none
//! DIALOG_TREE_FANOUT_N=5 cargo run -p dialog-soak --release -- run --network mobile
//! cargo run -p dialog-soak --release -- sweep --out-dir target/soak-current
//! cargo run -p dialog-soak --release -- compare soak/baseline target/soak-current
//! ```
//!
//! ## Testing
//!
//! The requests and the round trips are counted for the whole process, so
//! tests that count them spoil each other's numbers when they run beside one
//! another. `cargo nextest run`, as CI does, gives each test a process of its
//! own; under `cargo test`, pass `-- --test-threads 1`.
//!
//! [`Fs`]: dialog_remote_fs::Fs

pub mod catchup;
pub mod commit;
pub mod compare;
pub mod documents;
#[cfg(test)]
mod first_load_tests;
pub mod join;
pub mod layers;
pub mod merge;
#[cfg(test)]
mod negated_tests;
pub mod numbers;
#[cfg(test)]
mod optional_layer_tests;
pub mod react;
#[cfg(test)]
mod recursion_layer_tests;
pub mod report;
pub mod scenario;
#[cfg(test)]
mod stored_pick_tests;
pub mod sweep;
pub mod syncs;
pub mod writer;

pub use compare::{Against, Comparison, Row, Verdict, compare_dirs};
pub use report::{PhaseReport, Report, TallyRows};
pub use scenario::{DEFAULT_SEED, Kind, SEED_VARIABLE, Scenario, Seeding, run};
pub use sweep::{SweepConfig, sweep};

#[cfg(test)]
mod rule_lookup_tests;

#[cfg(test)]
mod derived_reads_tests;
#[cfg(test)]
mod joined_reads_tests;
#[cfg(test)]
mod updated_layers_tests;

/// Held by each test that counts requests while it counts: the counters are
/// the whole process's, and `cargo test` runs the tests of a crate at once.
#[cfg(test)]
static COUNTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
mod everyday_shim;
#[cfg(test)]
mod everyday_tests;
