# Programs for the review of #2731 (d4ecd3842)

`hooks.patch` goes on d4ecd3842: `REVIEW_OFF=1` leaves out what #2731 asks and writes again. `overruled-review.rs`
goes to `rust/dialog-repository/src/repository/branch/migrate_once_tests/overruled/review.rs` and `joined-review.rs` to
`.../migrate_once_tests/joined/review.rs`. Run with

    TMPDIR=<a folder to delete after> RUST_MIN_STACK=134217728 \
      cargo test -p dialog-repository --features helpers --lib overruled::review::o1 -- --nocapture

- `o1`: random schedules, on a thing whose view is renamed and a twin whose view isn't. `REVIEW_SEEDS=from..to`,
  `REVIEW_DEVICES=2|3|4`, `REVIEW_CALL=1` for `migrate().sync()`, `REVIEW_TRACE=1`. The review ran seeds 100 to 599.
  Seed 132 with three devices and the call is the small case where a value written again covers a later change.
- `o2`: the same value saved again, by a commit that takes it back and writes it.
- `joined::review::w1`: what a device waits for that held the space on 0.5 and pulls what another one moved.

`compare.py` sorts the outputs of `o1` and names a folder of the reviewer's container.
