//! Run one scenario in this process: setup, then the measured phase
//! between two snapshots of the counters.

use std::time::Instant;

use anyhow::{Context as _, Result, anyhow};

use crate::counters::{Counters, since};
use crate::report::Report;
use crate::scenario::spec;

/// Run `scenario` at `size` (the catalog's when `None`) and report what
/// its measured phase did. Installs the counting subscriber, so one
/// process runs one scenario.
pub fn run(scenario: &str, size: Option<usize>) -> Result<Report> {
    let spec = spec(scenario).ok_or_else(|| anyhow!("no scenario named {scenario}"))?;
    let size = size.unwrap_or(spec.size);
    let counters = Counters::install();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building the runtime")?;

    let mut prepared = runtime
        .block_on(spec.prepare(size))
        .with_context(|| format!("preparing {scenario}"))?;
    let before = counters.snapshot(prepared.env());
    prepared.env().mark("measure");

    let started = Instant::now();
    let mut outcome = Err(anyhow!("the measured phase did not run"));
    #[cfg(feature = "trace-hydration")]
    let _ = dialog_query::hydration::take();
    #[cfg(feature = "trace-reshape")]
    let _ = dialog_search_tree::reshape_census::take();
    // Retired instructions, where the system counts them, for a sitting
    // without valgrind (see `crate::retired`): only when asked, so a gated
    // report carries exactly the counters its baseline does.
    let retired = std::env::var_os("DIALOG_PERF_RETIRED").is_some();
    let started_retired = crate::retired::instructions().filter(|_| retired);
    crate::start_instrumentation();
    crate::allocator::start();
    crate::measured(|| outcome = runtime.block_on(prepared.measure()));
    let allocations = crate::allocator::stop();
    if let (Some(before), Some(after)) = (started_retired, crate::retired::instructions()) {
        prepared.env().count("retired.instructions", after - before);
    }
    // What the measured phase hydrated, by the line that asked, to stderr.
    #[cfg(feature = "trace-hydration")]
    for ((site, what), count) in dialog_query::hydration::take() {
        let site = site.rsplit("rust/").next().unwrap_or(&site).to_string();
        eprintln!("hydrated {count:>8}  {what} @ {site}");
    }
    // Which path the measured phase's replayed edits took, by key tag.
    #[cfg(feature = "trace-reshape")]
    for ((path, tag), count) in dialog_search_tree::reshape_census::take() {
        eprintln!("reshape {path} t{tag} {count}");
    }
    let elapsed = started.elapsed();
    let outcome = outcome.with_context(|| format!("measuring {scenario}"))?;

    let after = counters.snapshot(prepared.env());
    eprintln!("{scenario} (size {size}): measured phase {elapsed:?}");
    // The shape of the tree the measured phase left, to stderr, for a
    // sitting that asks why a count moved (see `crate::scenario::shape`). After
    // the last snapshot, so the report is the same with or without it.
    if std::env::var_os("DIALOG_PERF_SHAPE").is_some() {
        runtime.block_on(crate::scenario::shape::census(prepared.env()))?;
        for (name, count) in since(&after, &counters.snapshot(prepared.env())) {
            eprintln!("shape {name} {count}");
        }
    }
    Ok(Report {
        scenario: scenario.to_string(),
        size,
        profile: Report::profile().to_string(),
        outcome,
        counters: since(&before, &after),
        instructions: None,
        instructions_outside_allocator: None,
        allocations,
    })
}
