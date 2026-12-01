//! Links the `perf` binary with one writable segment on Linux, so
//! callgrind reads its symbols on every build.
//!
//! Valgrind 3.22 reads an executable's symbols once it has seen each of
//! its writable `PT_LOAD` segments mapped. With RELRO the linker writes
//! two; when the first ends on the page where the second starts, at the
//! adjacent file offset, valgrind sees one mapping and never reads the
//! symbols, so `--toggle-collect=dialog_perf_measured` names nothing and
//! the sweep collects 0 instructions. Whether they line up depends on the
//! size of everything linked in, so an unrelated change flips it.
//! `-z norelro` leaves one writable segment. It changes only how the
//! loader protects the relocated data before `main`, which callgrind does
//! not count (`--collect-atstart=no`). `tests/writable_segment.rs` checks
//! the binary.

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        println!("cargo:rustc-link-arg-bins=-Wl,-z,norelro");
    }
}
