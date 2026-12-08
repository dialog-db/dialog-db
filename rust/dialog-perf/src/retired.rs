//! Instructions this process has retired, as the operating system counts
//! them, for runs without callgrind (`research/split-value-index`).
//!
//! On macOS the kernel keeps a per-process count of retired instructions
//! (`proc_pid_rusage`, `RUSAGE_INFO_V4`). It counts every thread of the
//! process and the kernel work done on its behalf, so it is noisier than
//! callgrind's count and is reported with its spread, never gated. On
//! other systems it is `None`: callgrind is the count there.

/// The instructions this process has retired so far, where the system
/// counts them.
#[cfg(target_os = "macos")]
pub fn instructions() -> Option<u64> {
    let mut info = std::mem::MaybeUninit::<libc::rusage_info_v4>::zeroed();
    // SAFETY: `info` is a `rusage_info_v4`, the struct the
    // `RUSAGE_INFO_V4` flavor writes, and lives for the call.
    let status = unsafe {
        libc::proc_pid_rusage(
            std::process::id() as libc::c_int,
            libc::RUSAGE_INFO_V4,
            info.as_mut_ptr().cast(),
        )
    };
    // SAFETY: a zero status means the kernel filled the struct.
    (status == 0).then(|| unsafe { info.assume_init() }.ri_instructions)
}

/// The instructions this process has retired so far, where the system
/// counts them.
#[cfg(not(target_os = "macos"))]
pub fn instructions() -> Option<u64> {
    None
}
