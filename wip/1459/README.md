# Programs behind #1459

They print and assert nothing. Append a `.rs` file to `rust/dialog-repository/src/repository/branch/transaction/induce/subject_tests.rs`, on integration or on the tag `v0.5.0`, and run `cargo test --lib zz_ -- --nocapture` in `rust/dialog-repository` (`zs_` for `stack_turns.rs`; on integration, first replace `Pick::Last` in it with `dialog_corpus::Cardinality::One`).

- `ring.rs`: 2, 3 and 4 replicas that all wrote, pulling one at a time, at random, all at once, and in a ring.
- `ring1.rs`: the same where one replica wrote.
- `stack_turns.rs`: whole stacks syncing, with and without an effect.
- `rival.patch`: a prototype for measuring, not a proposal to merge. A pull settles two heads that differ by merges alone, however many. As it stands a pull fails where a history has a hole (below); the numbers for `holes.rs` were taken with that error read as "not rivals".
- `holes_plain.rs` (integration), `holes_v050.rs` (the tag `v0.5.0`): 200 random programs of writes, retractions and pulls; counts those that end with a history that names a revision it holds no record of.
- `holes.rs` with `proto_count.patch`: the same on the prototype, and whether two heads it settles hold the same facts.
- `shrink.rs`: finds such programs and makes them as short as it can. Run it alone, `cargo test --lib zz_shrink -- --nocapture`.
