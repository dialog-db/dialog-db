//! Where the measured phase's allocations come from: with
//! `DIALOG_PERF_ALLOC_STACKS` naming a file, every `alloc` and `realloc`
//! between [`start`](super::start) and [`stop`](super::stop) records the
//! return addresses of the calls it is nested in, and `stop` writes them
//! to that file for symbolizing (`atos -o <binary> -l <base>`).
//!
//! The record is taken inside the allocator, so it must not allocate: the
//! addresses are read by walking the frame-pointer chain, which the
//! aarch64 Apple ABI keeps in every frame, into a buffer sized up front.
//! Elsewhere nothing is recorded. A call past the buffer's capacity is
//! counted and dropped. Meant for a sitting that asks where a count
//! moved, not for a gated sweep: the walk costs instructions.

use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicUsize, Ordering::Relaxed};

/// Return addresses kept per call.
const DEPTH: usize = 48;

/// Words per record: kind, the size asked for, the size grown from, the
/// depth walked, then the addresses.
const WIDTH: usize = 4 + DEPTH;

/// Calls the buffer holds.
const CAPACITY: usize = 400_000;

static ON: AtomicBool = AtomicBool::new(false);
static BUFFER: AtomicPtr<usize> = AtomicPtr::new(std::ptr::null_mut());
static NEXT: AtomicUsize = AtomicUsize::new(0);
static DROPPED: AtomicUsize = AtomicUsize::new(0);

/// A call to `alloc` or `alloc_zeroed`.
pub const ALLOC: usize = 0;
/// A call to `realloc`.
pub const REALLOC: usize = 1;

/// Size the buffer and turn recording on, when the setting names a file.
pub fn start() {
    if std::env::var_os("DIALOG_PERF_ALLOC_STACKS").is_none() || !cfg!(target_arch = "aarch64") {
        return;
    }
    if BUFFER.load(Relaxed).is_null() {
        let buffer = vec![0usize; CAPACITY * WIDTH].leak();
        BUFFER.store(buffer.as_mut_ptr(), Relaxed);
    }
    NEXT.store(0, Relaxed);
    DROPPED.store(0, Relaxed);
    ON.store(true, Relaxed);
}

/// Record one call of `kind`, asking for `size` bytes, grown from `from`.
#[inline(always)]
pub fn record(kind: usize, size: usize, from: usize) {
    if !ON.load(Relaxed) {
        return;
    }
    let at = NEXT.fetch_add(1, Relaxed);
    let buffer = BUFFER.load(Relaxed);
    if at >= CAPACITY || buffer.is_null() {
        DROPPED.fetch_add(1, Relaxed);
        return;
    }
    // SAFETY: `at` is below the capacity the buffer was sized for, and
    // each call writes only its own record.
    let slot = unsafe { std::slice::from_raw_parts_mut(buffer.add(at * WIDTH), WIDTH) };
    slot[0] = kind;
    slot[1] = size;
    slot[2] = from;
    slot[3] = walk(&mut slot[4..]);
}

/// The return addresses of the frames above this one, into `out`; how
/// many were found.
#[cfg(target_arch = "aarch64")]
#[inline(always)]
fn walk(out: &mut [usize]) -> usize {
    let mut frame: usize;
    // SAFETY: reads the frame-pointer register, nothing else.
    unsafe { std::arch::asm!("mov {}, x29", out(reg) frame) };
    let mut depth = 0;
    while depth < out.len() && frame != 0 && frame.is_multiple_of(16) {
        // SAFETY: on aarch64 Apple targets every frame keeps the caller's
        // frame pointer at `frame` and the return address beside it; the
        // chain only moves up the stack, which the checks below hold it to.
        let (next, returned) =
            unsafe { (*(frame as *const usize), *((frame + 8) as *const usize)) };
        if returned == 0 {
            break;
        }
        out[depth] = returned;
        depth += 1;
        if next <= frame || next - frame > 1 << 20 {
            break;
        }
        frame = next;
    }
    depth
}

#[cfg(not(target_arch = "aarch64"))]
fn walk(_: &mut [usize]) -> usize {
    0
}

/// Turn recording off and write what was recorded to the file the
/// setting names: a `base` line (where this binary is loaded), a
/// `dropped` line, then one line per call, `a <size>` or `r <size>
/// <from>`, followed by its return addresses in hex, innermost first.
pub fn stop() {
    if !ON.swap(false, Relaxed) {
        return;
    }
    let Some(path) = std::env::var_os("DIALOG_PERF_ALLOC_STACKS") else {
        return;
    };
    let count = NEXT.load(Relaxed).min(CAPACITY);
    let buffer = BUFFER.load(Relaxed);
    let Ok(file) = std::fs::File::create(path) else {
        return;
    };
    let mut out = std::io::BufWriter::new(file);
    let _ = writeln!(out, "base {:x}", base());
    let _ = writeln!(out, "dropped {}", DROPPED.load(Relaxed));
    for at in 0..count {
        // SAFETY: the first `count` records were written by `record`.
        let slot = unsafe { std::slice::from_raw_parts(buffer.add(at * WIDTH), WIDTH) };
        let _ = match slot[0] {
            ALLOC => write!(out, "a {}", slot[1]),
            _ => write!(out, "r {} {}", slot[1], slot[2]),
        };
        for address in &slot[4..4 + slot[3]] {
            let _ = write!(out, " {address:x}");
        }
        let _ = writeln!(out);
    }
}

/// The address this binary's image is loaded at, for `atos -l`.
fn base() -> usize {
    // SAFETY: `dladdr` fills `info` for an address in a loaded image;
    // this function's own address is one.
    unsafe {
        let mut info: libc::Dl_info = std::mem::zeroed();
        if libc::dladdr(base as *const libc::c_void, &mut info) == 0 {
            return 0;
        }
        info.dli_fbase as usize
    }
}
