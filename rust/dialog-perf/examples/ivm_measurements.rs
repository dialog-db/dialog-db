//! The three measurements `research/ivm-audit/dbsp-reassessment.md` named,
//! for `research/ivm-audit/measurements.md`: fan-out, many open
//! subscriptions, and a window move and an outline edit against the frame.
//!
//! Every case runs on the volatile provider and on the filesystem provider
//! (`NativeSpace` in a temporary directory). The harness is one body,
//! `ivm_measurements/harness.rs`, compiled once per provider with the
//! provider's storage type in scope, so both run the same code.
//!
//! ```text
//! cargo run --release -p dialog-perf --example ivm_measurements -- <measurement> [runs] [warmup]
//! ```
//!
//! `<measurement>` is `fanout`, `subscriptions`, `window`, `outline` or
//! `all`. Each case prints one tab-separated line per kind of change it
//! makes; the header names the columns.
#![allow(deprecated)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};

use anyhow::{Result, bail};

/// The columns of every line a case prints.
pub const HEADER: &str = "measurement\tshape\tprovider\tplace\tparam\tchange\truns\twrite_p50_us\twrite_p99_us\tpoll_p50_us\tpoll_p99_us\ttotal_p50_us\ttotal_p99_us\tunaffected_p50_us\tunaffected_p99_us\trows_p50\trows_max\tunaffected_rows_max\tunaffected_evaluated_p50\tallocs_p50\tmoved_p50\trecomputes\tmaintenances\trefolds\tretained_bytes\tfirst_poll_us\tfirst_rows";

/// A global allocator that counts calls and the bytes live, so a poll's
/// allocations and a subscription's retained bytes can be read.
struct Counting;

static CALLS: AtomicU64 = AtomicU64::new(0);
static LIVE: AtomicI64 = AtomicI64::new(0);

// SAFETY: every call is passed to `System` unchanged; the counting
// touches nothing but atomics.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        LIVE.fetch_add(layout.size() as i64, Relaxed);
        // SAFETY: the caller's contract, passed on.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        LIVE.fetch_add(layout.size() as i64, Relaxed);
        // SAFETY: the caller's contract, passed on.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as i64, Relaxed);
        // SAFETY: the caller's contract, passed on.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        LIVE.fetch_add(new_size as i64 - layout.size() as i64, Relaxed);
        // SAFETY: the caller's contract, passed on.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Allocator calls so far.
fn calls() -> u64 {
    CALLS.load(Relaxed)
}

/// Heap bytes live now.
fn live() -> i64 {
    LIVE.load(Relaxed)
}

/// The volatile provider.
mod volatile {
    use anyhow::Result;
    use dialog_effects::storage::Location;
    use dialog_storage::provider::storage::{Storage, VolatileSpace};

    /// The storage of this provider.
    pub type Space = VolatileSpace;

    pub const PROVIDER: &str = "volatile";

    /// A fresh store and where its profile lives; nothing on disk.
    async fn storage() -> Result<(Storage<Space>, Location, Option<super::Scratch>)> {
        Ok((
            dialog_peer::helpers::test_storage().await,
            Location::profile("perf"),
            None,
        ))
    }

    include!("ivm_measurements/harness.rs");
}

/// The filesystem provider.
mod filesystem {
    use anyhow::Result;
    use dialog_effects::storage::{Directory, Location};
    use dialog_storage::provider::storage::{NativeSpace, Storage};

    /// The storage of this provider.
    pub type Space = NativeSpace;

    pub const PROVIDER: &str = "filesystem";

    /// A fresh store in a directory of its own, removed with the
    /// [`Scratch`](super::Scratch).
    async fn storage() -> Result<(Storage<Space>, Location, Option<super::Scratch>)> {
        let scratch = super::Scratch::new()?;
        let storage = dialog_peer::helpers::test_owned(Storage::<NativeSpace>::new()).await;
        let location = Location::new(
            Directory::At(scratch.0.to_string_lossy().into_owned()),
            "perf",
        );
        Ok((storage, location, Some(scratch)))
    }

    include!("ivm_measurements/harness.rs");
}

/// A temporary directory, removed on drop.
pub struct Scratch(std::path::PathBuf);

impl Scratch {
    fn new() -> Result<Self> {
        use std::sync::atomic::AtomicUsize;
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "ivm-measurements-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Relaxed)
        ));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn main() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let which = arguments.first().map(String::as_str).unwrap_or("all");
    let runs: usize = arguments
        .get(1)
        .map(|runs| runs.parse())
        .transpose()?
        .unwrap_or(200);
    let warmup: usize = arguments
        .get(2)
        .map(|warmup| warmup.parse())
        .transpose()?
        .unwrap_or(20);
    let providers: Vec<String> = match arguments.get(3) {
        Some(only) => vec![only.clone()],
        None => vec!["volatile".into(), "filesystem".into()],
    };
    println!("{HEADER}");
    for provider in providers {
        let run = |which: &str| -> Result<()> {
            match provider.as_str() {
                "volatile" => runtime.block_on(volatile::measure(which, runs, warmup)),
                "filesystem" => runtime.block_on(filesystem::measure(which, runs, warmup)),
                other => bail!("no provider {other}"),
            }
        };
        match which {
            "all" => {
                for which in ["fanout", "subscriptions", "window", "outline"] {
                    run(which)?;
                }
            }
            which => run(which)?,
        }
    }
    Ok(())
}
