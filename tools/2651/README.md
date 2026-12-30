# Programs for the review of #2651

Copy `review.rs` to `rust/dialog-repository/src/repository/branch/import_tests/review.rs`,
add to the end of `import_tests.rs`

    #[cfg(not(target_arch = "wasm32"))]
    mod review;

and run, from the workspace:

    RUST_MIN_STACK=134217728 cargo test -p dialog-repository --features helpers --lib import_tests::review -- --nocapture

- `i1` every branch of seven stores of 0.5: a file of it imported beside the migration of it.
- `i2` what the next saves after an import write.
- `i3` random rules and what is said of them. `REVIEW_SEEDS=0..300`; `REVIEW_REAL=1` for what
  a release writes only; `REVIEW_MIXED=1` for rules of 0.6 among them.
- `i4` a file cut at 150 places. `i5` the time of a large file.
- `i6` a branch that is not migrated, the file twice, and a sync with a device that migrated.
- `i7` files a hand has been at.
