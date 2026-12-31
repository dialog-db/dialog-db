# Programs for the review of #2681 (cef0293b7) joined with #2707 (82b425f28)

`joined-on-2681.patch` goes on cef0293b7: it is #2707, the join, and the hooks (`REVIEW_OFF=1` leaves out what #2681
settles, but not its read of the history). `carried-review.rs` goes to
`rust/dialog-repository/src/repository/branch/migrate_once_tests/carried/review.rs`, and `../2707/over-a-remote.rs` to
`.../migrate_once_tests/joined/review.rs`. `../2707/review_2707.rs` goes to `rust/dialog-repository/tests/`. Run with

    RUST_MIN_STACK=134217728 cargo test -p dialog-repository --features helpers --lib review::c1 -- --nocapture

- `c1`: random schedules. `REVIEW_SEEDS=from..to`, `REVIEW_DEVICES=2|3`, `REVIEW_CALL=2` for `migrate().sync()`
  itself (without it each device moves by itself), `REVIEW_Y=1`, `REVIEW_RULE=1`, `REVIEW_TRACE=1`.
- `c2`, `c3`, `c4`: edits by the names 0.5.0 gave.

The scripts beside it name the paths of the reviewer's container.
