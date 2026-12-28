// The CLI is native-only. On wasm the crate below is empty, so it has no
// `main` to require.
#![cfg_attr(target_arch = "wasm32", no_main)]
#![cfg(not(target_arch = "wasm32"))]

//! # dialog-soak
//!
//! The sync/join soak CLI.
//!
//! ```text
//! soak run --network mobile          # one join run (JSON to stdout)
//! soak run --scenario writer         # another scenario
//! soak sweep --out-dir target/soak   # scenarios x profiles x repeats, median reports
//! soak compare soak/baseline target/soak   # regression gate
//! soak compare --base target/soak-base target/soak \
//!     --markdown target/soak-delta.md      # against the commit landed on
//! ```
//!
//! Every identity a run mints derives from one seed, `DIALOG_SOAK_SEED`
//! (a number; unset is a fixed default), so a run with the same seed
//! writes the same tree and repeats its counts exactly. `sweep` passes it
//! to each run, or with `DIALOG_SOAK_SEED=random` draws a fresh one per
//! run (the nightly); every report records its `seed`, and
//! `DIALOG_SOAK_SEED=<seed> soak run ...` replays that run.
//!
//! `run` executes under tokio's paused test clock by default: simulated
//! delays complete instantly while virtual time advances by exactly the
//! modeled amount, so a run over a 300 ms link finishes in real seconds
//! and reports deterministic modeled times. `--real-time` opts into real
//! sleeps for validation.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use dialog_remote_fs::simulation::NetworkShape;
use dialog_soak::{Against, Kind, Scenario, Seeding, SweepConfig, compare_dirs, run, sweep};

/// Sync/join soak harness over a simulated network.
#[derive(Debug, Parser)]
#[command(name = "soak", version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run one scenario once and print its JSON report to stdout.
    Run(RunArgs),
    /// Run the scenarios across network profiles, keeping each
    /// configuration's median run as its report.
    Sweep(SweepArgs),
    /// Compare two sweep directories and fail on regressions.
    Compare(CompareArgs),
}

#[derive(Debug, Args)]
struct RunArgs {
    /// Scenario: join, catchup, writer, merge, layers, commit, documents, numbers, syncs or react.
    #[arg(long, default_value = "join")]
    scenario: Kind,

    /// Network preset: none, localhost, broadband, mobile, browser,
    /// intercontinental, or custom (with --latency-ms/--auth-ms/
    /// --bandwidth-mbps/--connections).
    #[arg(long, default_value = "broadband")]
    network: String,

    /// Round-trip latency in milliseconds (custom network).
    #[arg(long, default_value_t = 30.0)]
    latency_ms: f64,

    /// Per-request authorization latency in milliseconds (custom network).
    /// Models the per-object access-service redeem a UCAN remote pays.
    #[arg(long, default_value_t = 50.0)]
    auth_ms: f64,

    /// Shared link bandwidth in megabits per second, 0 = unlimited
    /// (custom network).
    #[arg(long, default_value_t = 100.0)]
    bandwidth_mbps: f64,

    /// Connections the client may hold open at once; unlimited when
    /// absent (custom network). A browser allows six per host.
    #[arg(long)]
    connections: Option<usize>,

    /// Entities to seed (6 facts each).
    #[arg(long, default_value_t = 4000)]
    entities: usize,

    /// Commits to split the seed into (history depth).
    #[arg(long, default_value_t = 32)]
    commits: usize,

    /// Members on the seeded roster.
    #[arg(long, default_value_t = 5)]
    members: usize,

    /// Directory for the run's remote vault (a unique subdirectory is
    /// created per run). Defaults to the system temp directory.
    #[arg(long)]
    vault_dir: Option<PathBuf>,

    /// Sleep in real time instead of the paused virtual clock.
    #[arg(long, default_value_t = false)]
    real_time: bool,

    /// Print only the JSON report (suppress the table).
    #[arg(long, default_value_t = false)]
    json_only: bool,
}

#[derive(Debug, Args)]
struct SweepArgs {
    /// Directory the per-configuration reports are written into.
    #[arg(long, default_value = "target/soak")]
    out_dir: PathBuf,

    /// Entities to seed per run.
    #[arg(long, default_value_t = 4000)]
    entities: usize,

    /// Commits to split the seed into.
    #[arg(long, default_value_t = 32)]
    commits: usize,

    /// Runs per configuration; the median by lazy-join time is kept.
    #[arg(long, default_value_t = 3)]
    repeats: usize,

    /// Scenarios to sweep: join, catchup, writer, merge, layers, commit, documents, numbers, syncs, react.
    #[arg(long, value_delimiter = ',', default_values_t = Kind::ALL)]
    scenarios: Vec<Kind>,

    /// Network profiles to sweep. `none` runs unshaped: its request
    /// counts are deterministic and the regression gate holds them tight.
    #[arg(long, value_delimiter = ',', default_values_t = [
        "none".to_string(),
        "localhost".to_string(),
        "broadband".to_string(),
        "mobile".to_string(),
        "browser".to_string(),
        "intercontinental".to_string(),
    ])]
    networks: Vec<String>,

    /// Tree branching factors to sweep (`DIALOG_TREE_FANOUT_N` per child
    /// process); empty sweeps only the default.
    #[arg(long, value_delimiter = ',')]
    fanouts: Vec<u8>,
}

#[derive(Debug, Args)]
struct CompareArgs {
    /// The baseline sweep directory.
    baseline: PathBuf,

    /// The new sweep directory to gate.
    new: PathBuf,

    /// Percent growth in a total that counts as a regression.
    #[arg(long, default_value_t = 10.0)]
    threshold: f64,

    /// The first directory is another commit's sweep, not the baseline
    /// files: reports on one side only, or seeded differently, are
    /// reported rather than failed.
    #[arg(long)]
    base: bool,

    /// With `--base`, reports (file stems, `join-none`) whose baseline
    /// file the change re-records (comma-separated): their growth is
    /// reported as accepted.
    #[arg(long, value_delimiter = ',', requires = "base")]
    rebaselined: Vec<String>,

    /// Also write every row as a Markdown table to this file.
    #[arg(long)]
    markdown: Option<PathBuf>,

    /// Report regressions without failing. The base comparison runs with
    /// this until the harness's identities are deterministic (#652): one
    /// run against one run with random identities moves the join's
    /// request counts past the threshold about one time in ten.
    #[arg(long)]
    report_only: bool,
}

/// A named preset link model.
fn preset(name: &str, run: &RunArgs) -> Result<(Option<NetworkShape>, String)> {
    let shape = |latency_ms: f64, auth_ms: f64, bandwidth_mbps: f64, connections: Option<usize>| {
        Some(NetworkShape {
            latency: Duration::from_secs_f64(latency_ms / 1000.0),
            auth_latency: Duration::from_secs_f64(auth_ms / 1000.0),
            bandwidth: (bandwidth_mbps > 0.0).then(|| (bandwidth_mbps * 1_000_000.0 / 8.0) as u64),
            connections,
        })
    };
    let network = match name {
        // Counts only: no delays, so virtual times read as pure compute.
        "none" => None,
        // A same-host or LAN service: sub-millisecond everything.
        "localhost" => shape(0.4, 0.4, 1000.0, None),
        // Home broadband to a nearby region, warm HTTPS connections.
        "broadband" => shape(30.0, 50.0, 100.0, None),
        // A phone on 4G: the latency budget tonk's field reports describe.
        "mobile" => shape(80.0, 120.0, 20.0, None),
        // The same phone, in a browser: six connections per host over
        // HTTP/1.1, which is what tonk's replicas get. The gap between this
        // and `mobile` is what the fetch scheduler's window cannot buy.
        "browser" => shape(80.0, 120.0, 20.0, Some(6)),
        // Cross-ocean or degraded link.
        "intercontinental" => shape(250.0, 250.0, 50.0, None),
        "custom" => shape(
            run.latency_ms,
            run.auth_ms,
            run.bandwidth_mbps,
            run.connections,
        ),
        other => anyhow::bail!(
            "unknown network {other:?} (use none, localhost, broadband, mobile, browser, \
             intercontinental, or custom)"
        ),
    };
    Ok((network, name.to_string()))
}

fn run_once(args: RunArgs) -> Result<()> {
    let (network, network_label) = preset(&args.network, &args)?;
    let scenario = Scenario {
        kind: args.scenario,
        entities: args.entities,
        commits: args.commits,
        members: args.members,
        network,
        network_label,
        vault_dir: args.vault_dir.clone().unwrap_or_else(std::env::temp_dir),
        seed: Seeding::from_env()?.draw()?,
    };

    // Paused from the start, so the paused clock and the timer it drives
    // share their origin: paused later, the clock sits a real-time
    // fraction of a millisecond off the timer's ticks, and a tick's
    // deadline rounds differently from one run to the next.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(!args.real_time)
        .build()?;
    let report = runtime.block_on(run(scenario))?;

    if !args.json_only {
        eprintln!("{}", report.table());
    }
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn main() -> Result<ExitCode> {
    match Cli::parse().command {
        Command::Run(args) => {
            run_once(args)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Sweep(args) => {
            let table = sweep(&SweepConfig {
                out_dir: args.out_dir.clone(),
                entities: args.entities,
                commits: args.commits,
                repeats: args.repeats,
                scenarios: args.scenarios,
                networks: args.networks,
                fanouts: args.fanouts,
                seeding: Seeding::from_env()?,
            })?;
            eprintln!("reports written to {}", args.out_dir.display());
            eprintln!("{table}");
            Ok(ExitCode::SUCCESS)
        }
        Command::Compare(args) => {
            let against = if args.base {
                Against::Sweep {
                    rebaselined: args.rebaselined.into_iter().collect(),
                }
            } else {
                Against::Baseline
            };
            let comparison = compare_dirs(&args.baseline, &args.new, args.threshold, &against)?;
            if let Some(path) = &args.markdown {
                let mut markdown = comparison.markdown();
                if args.report_only {
                    markdown.insert_str(
                        0,
                        "Report only: rows past tolerance here do not fail the gate until the \
                         soak harness's identities are deterministic (#652), since one run \
                         against one run with random identities crosses the threshold about \
                         one time in ten.\n\n",
                    );
                }
                std::fs::write(path, markdown)?;
            }
            for line in &comparison.summary {
                println!("{line}");
            }
            for line in &comparison.notes {
                println!("{line}");
            }
            if !comparison.accepted.is_empty() {
                println!(
                    "\n{} growth(s) past the threshold in re-baselined reports, accepted:",
                    comparison.accepted.len()
                );
                for line in &comparison.accepted {
                    println!("  {line}");
                }
            }
            if comparison.passed() {
                println!("\nno regressions");
                return Ok(ExitCode::SUCCESS);
            }
            if !comparison.missing.is_empty() {
                println!("\n{} on one side only:", comparison.missing.len());
                for line in &comparison.missing {
                    println!("  {line}");
                }
            }
            println!(
                "\n{} regression(s) over {:.0}% threshold{}:",
                comparison.regressions.len(),
                args.threshold,
                if args.report_only {
                    " (report only, not failing)"
                } else {
                    ""
                }
            );
            for line in &comparison.regressions {
                println!("  {line}");
            }
            Ok(if args.report_only {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
    }
}
