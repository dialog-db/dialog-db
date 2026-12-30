# Programs of a review of #2681 (for #2657)

At `25ea2c1c5` (or `1084e402b`, the same code):

1. `git apply on-2681.patch`: declares `mod review;`, and adds `REVIEW_OFF=1`, which switches the cure off.
2. Copy `review.rs` to `rust/dialog-repository/src/repository/branch/migrate_once_tests/carried/review.rs`.
3. `RUST_MIN_STACK=134217728 cargo test -p dialog-repository --features helpers --lib carried::review -- --nocapture`

- `c1_random`: random edits, syncs and migrations; each cell beside a twin whose value has no new name.
  `REVIEW_SEEDS=0..300 REVIEW_DEVICES=2`; `REVIEW_Y=1` points the view at a rule's entity as well.
- `c2`, `c3`: edits that name what the migration renames, by its 0.5 name. `c3` shows the fault.
