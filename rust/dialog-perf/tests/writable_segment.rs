//! The `perf` binary loads its writable data as one segment, so callgrind
//! reads its symbols on every build.
//!
//! Valgrind 3.22 reads an executable's symbols once it has seen each of
//! its writable `PT_LOAD` segments mapped. With RELRO the linker writes
//! two, and when the first ends on the page where the second starts, at
//! the adjacent file offset, valgrind sees one mapping and never reads
//! the symbols: `--toggle-collect=dialog_perf_measured` names nothing and
//! the sweep collects 0 instructions. Whether the two line up depends on
//! the sizes of everything linked in, so an unrelated change flips it.
//! The build script links the binary with `-z norelro`, which leaves one
//! writable segment; this test reads the binary's program headers.
//!
//! Linux only: valgrind, and so the sweep under callgrind, runs there,
//! and the build script passes the flag there alone. Elsewhere the sweep
//! runs with `--no-callgrind` and no layout matters.

#![cfg(all(target_os = "linux", target_pointer_width = "64"))]

use std::fs;

/// `PT_LOAD`: a segment the loader maps.
const LOAD: u32 = 1;
/// `PF_W`: the segment is mapped writable.
const WRITABLE: u32 = 2;

/// How many `PT_LOAD` segments of the ELF64 file `bytes` are writable,
/// or `None` when `bytes` is not a little-endian ELF64 file.
fn writable_loads(bytes: &[u8]) -> Option<usize> {
    if bytes.get(..4)? != b"\x7fELF" || *bytes.get(4)? != 2 || *bytes.get(5)? != 1 {
        return None;
    }
    let u16_at = |at: usize| Some(u16::from_le_bytes(bytes.get(at..at + 2)?.try_into().ok()?));
    let u32_at = |at: usize| Some(u32::from_le_bytes(bytes.get(at..at + 4)?.try_into().ok()?));
    let u64_at = |at: usize| Some(u64::from_le_bytes(bytes.get(at..at + 8)?.try_into().ok()?));
    let table = usize::try_from(u64_at(0x20)?).ok()?;
    let entry = usize::from(u16_at(0x36)?);
    let count = usize::from(u16_at(0x38)?);
    let mut writable = 0;
    for index in 0..count {
        let header = table + index * entry;
        if u32_at(header)? == LOAD && u32_at(header + 4)? & WRITABLE != 0 {
            writable += 1;
        }
    }
    Some(writable)
}

#[test]
fn the_perf_binary_has_one_writable_segment() {
    // A nextest archive runs the test away from where it was built, and
    // gives the binary's path at run time; cargo gives it at compile time.
    let path = std::env::var("NEXTEST_BIN_EXE_perf")
        .unwrap_or_else(|_| env!("CARGO_BIN_EXE_perf").to_string());
    let bytes = fs::read(&path).unwrap_or_else(|error| panic!("reading {path}: {error}"));
    let writable = writable_loads(&bytes).unwrap_or_else(|| panic!("{path} is not an ELF64 file"));
    assert_eq!(
        writable, 1,
        "{path} has {writable} writable PT_LOAD segments; callgrind can miss its symbols"
    );
}
