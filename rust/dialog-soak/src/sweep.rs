//! The sweep: run each scenario across network profiles (and optionally
//! tree branching factors), one process per configuration, keeping the
//! median run per configuration as its report.
//!
//! Each configuration runs in its own child process because the tree
//! manifest override is read once per process (`DIALOG_TREE_FANOUT_N`).
//! Every configuration runs `repeats` times and keeps the run with the
//! median lazy-join modeled time: the report the regression gate compares.
//!
//! What the repeats measure depends on the [`Seeding`]. Under a fixed seed
//! (the per-PR gate) every run mints the same identities and writes the
//! same tree, so the sweep requires its repeats to agree: the same seeded
//! root everywhere, and on the unshaped profile the same requests, bytes,
//! duplicates, blob opens and round trips in every phase (see
//! `reproduced`). A
//! disagreement means something the seed does not reach moved the tree,
//! and fails the sweep. Under random seeding (the nightly) each
//! run draws its own identities, which move leaf seams and with them a
//! block or two between phases: the spread the median absorbs.

use std::fs;
use std::path::PathBuf;
use std::process::Command;

use anyhow::{Context as _, Result};

use crate::report::Report;
use crate::scenario::{Kind, SEED_VARIABLE, Seeding, chain_is_exact};

/// Configuration for one sweep.
#[derive(Debug, Clone)]
pub struct SweepConfig {
    /// Directory the per-configuration reports are written into.
    pub out_dir: PathBuf,
    /// Entities to seed per run.
    pub entities: usize,
    /// Commits to split the seed into.
    pub commits: usize,
    /// Runs per configuration; the median by lazy-join time is kept.
    pub repeats: usize,
    /// Scenarios to sweep.
    pub scenarios: Vec<Kind>,
    /// Network profile names (`none`, `localhost`, `broadband`, ...).
    pub networks: Vec<String>,
    /// Tree branching factors to sweep (`DIALOG_TREE_FANOUT_N`); empty
    /// sweeps only the default.
    pub fanouts: Vec<u8>,
    /// The seed each run takes.
    pub seeding: Seeding,
}

/// Modeled lazy-join time: the sum of every phase but `download`.
fn lazy_ms(report: &Report) -> u64 {
    report
        .phases
        .iter()
        .filter(|phase| phase.name != "download")
        .map(|phase| phase.virtual_ms)
        .sum()
}

/// Check that runs of one seed repeated each other: the same seeded root,
/// and on the unshaped profile the same requests, duplicates, blob opens
/// and bytes in every phase.
///
/// The chain is held to it too in every phase whose chain is exact, which
/// is all but the join's `filtered` (see [`chain_is_exact`]): the compare
/// allows such a phase no round trip more, so one that moves between runs
/// of one seed has to fail here, as the harness's fault, and not there, as
/// the change's.
fn reproduced(runs: &[Report], seed: u64) -> Result<()> {
    let Some((first, rest)) = runs.split_first() else {
        return Ok(());
    };
    for run in rest {
        anyhow::ensure!(
            run.seeded_root == first.seeded_root,
            "seed {seed} seeded two different trees ({:?} and {:?}): \
             something the seed does not reach moved the tree",
            first.seeded_root,
            run.seeded_root
        );
        if run.network != "none" {
            continue;
        }
        for (expected, phase) in first.phases.iter().zip(&run.phases) {
            let counts = |phase: &crate::report::PhaseReport| {
                (
                    phase.traffic.requests,
                    phase.duplicate_requests,
                    phase.blob_requests,
                    phase.traffic.bytes,
                    phase
                        .round_trips
                        .filter(|_| chain_is_exact(&run.scenario, &phase.name)),
                )
            };
            anyhow::ensure!(
                counts(expected) == counts(phase),
                "seed {seed} ran phase {} two ways (requests, duplicates, blobs, \
                 bytes, round trips): {:?} and {:?}",
                phase.name,
                counts(expected),
                counts(phase)
            );
        }
    }
    Ok(())
}

/// Run one configuration `repeats` times in child processes and return
/// the median run's report.
fn run_config(
    config: &SweepConfig,
    scenario: Kind,
    network: &str,
    fanout: Option<u8>,
) -> Result<Report> {
    let exe = std::env::current_exe().context("resolving the soak binary")?;
    let mut runs = Vec::with_capacity(config.repeats);
    for _ in 0..config.repeats {
        let seed = config.seeding.draw()?;
        let mut command = Command::new(&exe);
        command.env(SEED_VARIABLE, seed.to_string());
        command
            .arg("run")
            .arg("--scenario")
            .arg(scenario.label())
            .arg("--network")
            .arg(network)
            .arg("--entities")
            .arg(config.entities.to_string())
            .arg("--commits")
            .arg(config.commits.to_string())
            .arg("--json-only");
        if let Some(fanout) = fanout {
            command.env("DIALOG_TREE_FANOUT_N", fanout.to_string());
        }
        let output = command.output().context("spawning a soak run")?;
        anyhow::ensure!(
            output.status.success(),
            "soak run failed for scenario {scenario} on network {network}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: Report =
            serde_json::from_slice(&output.stdout).context("parsing a soak run's report")?;
        runs.push(report);
    }
    if let Seeding::Fixed(seed) = config.seeding {
        reproduced(&runs, seed)
            .with_context(|| format!("scenario {scenario} on network {network}"))?;
    }
    runs.sort_by_key(lazy_ms);
    Ok(runs.swap_remove(runs.len() / 2))
}

/// Run the whole sweep, writing one report per configuration into
/// `config.out_dir` and returning the combined summary table.
pub fn sweep(config: &SweepConfig) -> Result<String> {
    fs::create_dir_all(&config.out_dir)
        .with_context(|| format!("creating {}", config.out_dir.display()))?;

    let fanouts: Vec<Option<u8>> = if config.fanouts.is_empty() {
        vec![None]
    } else {
        config.fanouts.iter().copied().map(Some).collect()
    };

    let mut written = Vec::new();
    for scenario in &config.scenarios {
        for network in &config.networks {
            if network != "none" && !scenario.shaped() {
                eprintln!("== {scenario}-{network}: counted on `none` alone, skipped");
                continue;
            }
            for fanout in &fanouts {
                let name = match fanout {
                    Some(fanout) => format!("{scenario}-{network}-fanout{fanout}"),
                    None => format!("{scenario}-{network}"),
                };
                eprintln!(
                    "== {name} (entities={} commits={}, {} repeats)",
                    config.entities, config.commits, config.repeats
                );
                let report = run_config(config, *scenario, network, *fanout)?;
                let path = config.out_dir.join(format!("{name}.json"));
                fs::write(&path, serde_json::to_string_pretty(&report)?)
                    .with_context(|| format!("writing {}", path.display()))?;
                written.push((name, report));
            }
        }
    }

    let mut table = String::new();
    use std::fmt::Write as _;
    let _ = writeln!(
        table,
        "| {:<34} | {:<12} | {:>8} | {:>5} | {:>6} | {:>5} | {:>8} | {:>8} |",
        "config", "phase", "virt ms", "chain", "reqs", "dup", "given up", "KiB"
    );
    let _ = writeln!(
        table,
        "|{:-<36}|{:-<14}|{:-<10}|{:-<7}|{:-<8}|{:-<7}|{:-<10}|{:-<10}|",
        "", "", "", "", "", "", "", ""
    );
    for (name, report) in &written {
        for phase in &report.phases {
            let _ = writeln!(
                table,
                "| {:<34} | {:<12} | {:>8} | {:>5} | {:>6} | {:>5} | {:>8} | {:>8} |",
                name,
                phase.name,
                phase.virtual_ms,
                phase.round_trips.unwrap_or(0),
                phase.traffic.requests,
                phase.duplicate_requests,
                phase.given_up,
                phase.traffic.bytes / 1024
            );
        }
    }
    Ok(table)
}
