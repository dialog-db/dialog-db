#![cfg(not(target_arch = "wasm32"))]
#![warn(missing_docs)]

//! # dialog-perf
//!
//! The engine's cost matrix: one scenario per path an application drives
//! through dialog (a bulk commit, a write that succeeds a standing claim,
//! a transaction read between its writes, a point read, a join, a rule of
//! each shape, a subscription's re-poll), each measured two ways that do
//! not drift between machines or runs:
//!
//! - **counters**: the archive blocks a scenario reads and writes, and
//!   the engine's own steps (rule resolutions, rule hydrations, cell
//!   settlements), counted from the tracing spans the engine emits. These
//!   are exact: a change that moves one is a change in what the engine
//!   does, not in how fast the machine ran.
//! - **instructions**: the instructions the measured phase retires under
//!   callgrind, which is what the wall clock measures without the noise.
//!   Collection toggles on the symbol [`measured`] exports, so a
//!   scenario's setup (seeding, rule installation, cache warm-up) is not
//!   in the number.
//!
//! Every scenario reports its outcome (rows returned, facts committed) so
//! a baseline documents the workload and a regression in what a query
//! answers is as visible as one in what it costs.
//!
//! ## Running
//!
//! ```text
//! cargo run -p dialog-perf --release -- list
//! cargo run -p dialog-perf --release -- run rule-ranked
//! cargo run -p dialog-perf --release -- sweep --out-dir target/perf-current
//! cargo run -p dialog-perf --release -- compare perf/baseline target/perf-current
//! ```
//!
//! `sweep` runs each scenario in a child process under valgrind and
//! writes one report per scenario; `compare` fails on growth past the
//! baseline. `perf:gate` in the nix dev shell runs both, and CI runs it
//! on every pull request. Re-baseline by sweeping into `perf/baseline`
//! and committing the reports with the numbers in the pull request.

pub mod allocator;
pub mod compare;
pub mod counters;
pub mod env;
pub mod report;
pub mod retired;
pub mod run;
pub mod runner;
pub mod scenario;
pub mod sweep;

pub use compare::{Against, Comparison, Row, Tolerance, Verdict, compare_dirs};
pub use report::Report;
pub use run::run;
pub use runner::Runner;
pub use scenario::{Outcome, Prepared, Spec, catalog, spec};
pub use sweep::{SweepConfig, callgrind_counts, sweep};

use std::ffi::c_void;

/// Run `phase` as the measured part of a scenario.
///
/// The call goes through [`dialog_perf_measured`], an exported symbol
/// callgrind toggles collection on (`--toggle-collect=dialog_perf_measured`
/// with `--collect-atstart=no`), so only the instructions retired inside
/// `phase` are counted. Outside valgrind this is a plain call.
pub fn measured<F: FnOnce()>(phase: F) {
    let mut phase = Some(phase);
    let mut call = move || {
        if let Some(phase) = phase.take() {
            phase();
        }
    };
    let mut dynamic: &mut dyn FnMut() = &mut call;
    let context: *mut &mut dyn FnMut() = &mut dynamic;
    dialog_perf_measured(context.cast::<c_void>());
}

/// Ask callgrind to start instrumenting, if it runs under callgrind with
/// `--instr-atstart=no`: a sitting whose setup is long (seeding 100,000
/// rows) then runs it at valgrind's uninstrumented speed and has the
/// measured phase counted as a sweep counts it. Called just before the
/// measured phase, outside the symbol collection toggles on. A no-op
/// outside valgrind, when instrumentation is already on, and on targets
/// other than x86_64 Linux (`research/split-value-index`).
pub fn start_instrumentation() {
    // `VG_USERREQ_TOOL_BASE('C', 'T') + 4` in `valgrind/callgrind.h`.
    #[cfg(all(target_arch = "x86_64", target_os = "linux"))]
    client_request((u64::from(b'C') << 24 | u64::from(b'T') << 16) + 4);
}

/// Valgrind's client request on amd64 (`valgrind.h`'s
/// `VALGRIND_DO_CLIENT_REQUEST_EXPR`): the four rotations of `rdi` add up
/// to 128 bits and the exchange of `rbx` with itself does nothing, so on
/// real hardware it is a no-op; valgrind recognises the sequence and
/// reads the request from the array `rax` points at.
#[cfg(all(target_arch = "x86_64", target_os = "linux"))]
fn client_request(request: u64) {
    let args: [u64; 6] = [request, 0, 0, 0, 0, 0];
    // SAFETY: the sequence leaves every register it names as it found it
    // (`rdi` is rotated by a multiple of 64, `rdx` holds the default the
    // request may overwrite) and only reads `args`, which lives on this
    // frame for the call.
    unsafe {
        std::arch::asm!(
            "rol rdi, 3",
            "rol rdi, 13",
            "rol rdi, 61",
            "rol rdi, 51",
            "xchg rbx, rbx",
            in("rax") args.as_ptr(),
            inout("rdx") 0u64 => _,
            inout("rdi") 0u64 => _,
        );
    }
}

/// Close one labelled interval of the measured phase, for a sitting that
/// wants a scenario's instructions part by part under callgrind
/// (`research/split-value-index`).
///
/// The call goes through [`dialog_perf_segment`], an exported symbol a
/// run names in `--dump-before=dialog_perf_segment`: callgrind then
/// writes what it collected since the last dump to a numbered file of its
/// own and starts counting again, so the n-th file holds the interval the
/// n-th `segment` closes. The label goes to stderr as `segment <label>`,
/// after the dump, so its cost falls in the next interval. Outside
/// valgrind, or without the option, this is a plain call and a line on
/// stderr.
pub fn segment(label: &str) {
    dialog_perf_segment();
    eprintln!("segment {label}");
}

/// The symbol a callgrind run dumps before; see [`segment`].
#[doc(hidden)]
#[unsafe(no_mangle)]
#[inline(never)]
pub extern "C" fn dialog_perf_segment() {
    std::hint::black_box(());
}

/// The symbol callgrind toggles collection on; see [`measured`].
///
/// `phase` is a pointer to a `&mut dyn FnMut()` that [`measured`] keeps
/// alive for the duration of this call. Not part of the crate's API:
/// it is exported unmangled so a profiler can name it.
#[doc(hidden)]
#[unsafe(no_mangle)]
#[inline(never)]
pub extern "C" fn dialog_perf_measured(phase: *mut c_void) {
    // SAFETY: `measured` is the only caller and passes a pointer to a
    // `&mut dyn FnMut()` that lives on its stack frame for this call.
    let phase = unsafe { &mut *phase.cast::<&mut dyn FnMut()>() };
    phase();
}
