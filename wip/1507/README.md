# Programs for #1507

Measuring only, not a proposal to merge. On integration 6a95f2628.

- `carry.patch`: `git apply` it. `ZZ_MODE` picks: 0 as it is today; 1 the writer that drops a merge puts that merge's record into its next revisions; 2 a pull that replays our side onto theirs also brings the record of the sync base. It keeps the dropped records in a static of the process, so it says nothing about restarts.
- `carry_test.rs`: append to `rust/dialog-repository/src/repository/branch/transaction/induce/subject_tests.rs`, then `cargo test --lib -- --nocapture --test-threads 1 zz_watermark zz_same_data` in `rust/dialog-repository`.
  - `zz_same_data`: 200 random programs in each mode; counts those that end with a history that names a revision it holds no record of.
  - `zz_watermark`: what the context of a replica that dropped its merge says of that merge, before and after its next commit.
