//! Per-binary `wasm-bindgen` code generation, done once per test binary and
//! cached for the daemon's lifetime. This is the work `wasm-bindgen-test-runner`
//! repeats on every invocation.
//!
//! It takes about fifty times the memory that the binary has bytes, 2 to 5 GB
//! for a large one, and a process that has used that much keeps it. So each
//! runs in a process of its own, and only as many at once as the machine has
//! room for.

use crate::suite::{self, Suite};
use anyhow::{bail, Context, Result};
use std::collections::hash_map::DefaultHasher;
use std::ffi::OsString;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::io::AsyncReadExt as _;
use tokio::sync::{watch, Semaphore, SemaphorePermit};

/// Stable module name for generated assets, so every binary serves
/// `wbg-test.js` + `wbg-test_bg.wasm` under its own `/a/<id>/` prefix.
pub const MODULE_NAME: &str = "wbg-test";

pub struct Binary {
    /// Cache key derived from path + mtime + size; also the asset URL prefix
    /// under which this binary's generated files are served.
    pub id: String,
    pub suite: Suite,
}

/// Fingerprints a binary so a recompiled test binary at the same path gets
/// fresh codegen.
pub fn fingerprint(path: &Path) -> Result<String> {
    let metadata =
        std::fs::metadata(path).with_context(|| format!("failed to stat {}", path.display()))?;
    let mut hasher = DefaultHasher::new();
    path.hash(&mut hasher);
    metadata.len().hash(&mut hasher);
    if let Ok(modified) = metadata.modified() {
        modified.hash(&mut hasher);
    }
    Ok(format!("{:016x}", hasher.finish()))
}

/// The memory that code generation may use, in megabytes: half of what the
/// machine has. The rest is for the browser and for what else runs.
pub struct Room {
    free: Semaphore,
    size: u32,
    closed: watch::Sender<bool>,
}

impl Room {
    /// Where the size of the memory is not known, one runs at a time.
    pub fn of_this_machine() -> Room {
        let megabytes = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|text| memory_megabytes(&text))
            .unwrap_or(0);
        Room::new(megabytes / 2)
    }

    fn new(megabytes: u32) -> Room {
        let size = megabytes.max(1);
        Room {
            free: Semaphore::new(size as usize),
            size,
            closed: watch::Sender::new(false),
        }
    }

    /// Ends what runs and what waits, and returns once all have ended. They
    /// would outlive the daemon, with their memory.
    pub async fn close(&self) {
        self.closed.send_replace(true);
        // Each holds its part of the room until its process is gone.
        let _ = self.free.acquire_many(self.size).await;
    }

    /// Returns once the room is closed.
    async fn closed(&self) {
        let mut closed = self.closed.subscribe();
        // An error means that the room is gone, and with it who waits here.
        let _ = closed.wait_for(|closed| *closed).await;
    }

    /// Waits until there is room for a binary of so many bytes. One that
    /// needs more than there is at all runs alone.
    async fn take(&self, bytes: u64) -> Result<SemaphorePermit<'_>> {
        let needed = u32::try_from(bytes / 1_000_000 * 50).unwrap_or(u32::MAX);
        Ok(self.free.acquire_many(needed.clamp(1, self.size)).await?)
    }
}

/// The memory a machine has, from its `/proc/meminfo`.
fn memory_megabytes(meminfo: &str) -> Option<u32> {
    let total = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?;
    let kilobytes: u64 = total.trim().strip_suffix("kB")?.trim().parse().ok()?;
    u32::try_from(kilobytes / 1000).ok()
}

/// Generates the code of a test binary in a process of its own, once there
/// is room for it. The process ends when the future is dropped.
pub async fn generate(wasm_path: &Path, out_dir: &Path, room: &Room) -> Result<Binary> {
    let bytes = tokio::fs::read(wasm_path)
        .await
        .with_context(|| format!("failed to read wasm file {}", wasm_path.display()))?;
    let size = bytes.len() as u64;
    let suite = suite::inspect(&bytes)?;
    drop(bytes);

    let id = fingerprint(wasm_path)?;
    let dir = out_dir.join(&id);
    tokio::fs::create_dir_all(&dir).await?;

    let _taken = room.take(size).await?;
    if *room.closed.borrow() {
        bail!("the daemon is shutting down");
    }
    let mut child = tokio::process::Command::new(this_program()?)
        .arg("codegen")
        .args([wasm_path, &dir])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("failed to start code generation")?;
    let mut said = Vec::new();
    let mut stderr = child.stderr.take().context("stderr is piped")?;
    let ended = tokio::select! {
        ended = async {
            stderr.read_to_end(&mut said).await?;
            child.wait().await
        } => Some(ended?),
        () = room.closed() => None,
    };
    let Some(status) = ended else {
        child.kill().await?;
        bail!("the daemon is shutting down");
    };
    if !status.success() {
        bail!(
            "code generation for {} failed ({status}): {}",
            wasm_path.display(),
            String::from_utf8_lossy(&said).trim()
        );
    }
    Ok(Binary { id, suite })
}

/// The program that is running. On Linux by a name that stays good when a
/// rebuild has replaced its file.
fn this_program() -> Result<PathBuf> {
    if cfg!(target_os = "linux") {
        return Ok("/proc/self/exe".into());
    }
    std::env::current_exe().context("failed to find this program")
}

/// `wbg-pool codegen <wasm> <dir>`: runs wasm-bindgen over the test binary,
/// mirroring the Bindgen configuration of `wasm-bindgen-test-runner` 0.2.126
/// (browser mode).
pub fn main(args: &[OsString]) -> Result<()> {
    let [wasm_path, dir] = args else {
        bail!("usage: wbg-pool codegen <wasm> <dir>");
    };
    let wasm_path = Path::new(wasm_path);

    // The debug flag adds assertions and error messages to the generated JS
    // glue; it has nothing to do with the Rust profile.
    let debug = std::env::var("WASM_BINDGEN_NO_DEBUG").is_err();

    let mut bindgen = wasm_bindgen_cli_support::Bindgen::new();
    bindgen
        .web(true)
        .map_err(|error| anyhow::anyhow!(error))?
        .debug(debug)
        .input_path(wasm_path)
        .out_name(MODULE_NAME)
        .emit_start(false);
    if std::env::var("WASM_BINDGEN_SPLIT_LINKED_MODULES").is_ok() {
        bindgen.split_linked_modules(true);
    }
    if std::env::var("WASM_BINDGEN_KEEP_LLD_EXPORTS").is_ok() {
        bindgen.keep_lld_exports(true);
    }
    bindgen
        .generate(dir)
        .with_context(|| format!("wasm-bindgen failed over {}", wasm_path.display()))
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn it_reads_how_much_memory_there_is() {
        let meminfo = "MemTotal:       16384000 kB\nMemFree:         1000 kB\n";
        assert_eq!(memory_megabytes(meminfo), Some(16384));
        assert_eq!(memory_megabytes("MemFree: 1000 kB\n"), None);
    }

    #[tokio::test]
    async fn it_runs_no_more_at_once_than_there_is_room_for() {
        let room = Room::new(8_000);
        let megabytes = |count: u64| count * 1_000_000;
        // 2 GB, 2 GB and 4 GB fill it.
        let first = room.take(megabytes(40)).await.unwrap();
        let _second = room.take(megabytes(40)).await.unwrap();
        let _third = room.take(megabytes(80)).await.unwrap();
        assert_eq!(room.free.available_permits(), 0);
        drop(first);
        assert_eq!(room.free.available_permits(), 2_000);
    }

    #[tokio::test]
    async fn it_runs_one_alone_that_needs_more_than_there_is() {
        for room in [Room::new(1_000), Room::new(0)] {
            let taken = room.take(500_000_000).await.unwrap();
            assert_eq!(room.free.available_permits(), 0);
            drop(taken);
        }
    }

    #[tokio::test]
    async fn it_closes_once_all_that_ran_has_ended() {
        let room = Room::new(1_000);
        let running = room.take(1_000_000).await.unwrap();
        let mut closing = std::pin::pin!(room.close());
        let waits = std::time::Duration::from_millis(50);
        assert!(tokio::time::timeout(waits, &mut closing).await.is_err());
        room.closed().await;
        drop(running);
        closing.await;
    }
}
