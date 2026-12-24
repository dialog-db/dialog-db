# Programs behind #1439

They print what happens and assert nothing. Run each with `-- --nocapture --test-threads 1`.

- `twice.rs`, `turns.rs`, `cross.rs`: append to `rust/dialog-notation/tests/effect_trigger.rs` as it is on `fix/effects-after-a-pull`, and run `cargo test --test effect_trigger zz_` in `rust/dialog-notation`. `twice.rs`: does a fact written by two replicas fire again. `turns.rs`: ten rounds of syncing in turn. `cross.rs`: twelve rounds, two and three replicas, in turn and crossing.
- `v050.rs`, `v050s.rs`: the same for the tag `v0.5.0`. Append to `rust/dialog-repository/src/repository/branch/transaction/induce/subject_tests.rs` and run `cargo test --lib zz_` in `rust/dialog-repository`. `v050s.rs` syncs whole stacks.
