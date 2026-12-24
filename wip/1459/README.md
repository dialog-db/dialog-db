# Programs behind #1459

They print and assert nothing. Append a `.rs` file to `rust/dialog-repository/src/repository/branch/transaction/induce/subject_tests.rs`, on integration or on the tag `v0.5.0`, and run `cargo test --lib zz_ -- --nocapture` in `rust/dialog-repository` (`zs_` for `stack_turns.rs`; on integration, first replace `Pick::Last` in it with `dialog_corpus::Cardinality::One`).

- `ring.rs`: 2, 3 and 4 replicas that all wrote, pulling one at a time, at random, all at once, and in a ring.
- `ring1.rs`: the same where one replica wrote.
- `stack_turns.rs`: whole stacks syncing, with and without an effect.
- `rival.patch`: a prototype for measuring, not a proposal to merge. A pull settles two heads that differ by merges alone, however many.
- `same_data.patch`: the prototype with a test that asks whether two such heads hold the same facts. Apply it alone.
