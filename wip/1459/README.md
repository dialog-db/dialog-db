# Programs behind #1459

They print and assert nothing. Append a `.rs` file to `rust/dialog-repository/src/repository/branch/transaction/induce/subject_tests.rs`, on integration or on the tag `v0.5.0`, and run `cargo test --lib zz_ -- --nocapture` in `rust/dialog-repository` (`zs_` for `stack_turns.rs`; on integration, first replace `Pick::Last` in it with `dialog_corpus::Cardinality::One`).

- `ring.rs`: 2, 3 and 4 replicas that all wrote, pulling one at a time, at random, all at once, and in a ring.
- `ring1.rs`: the same where one replica wrote.
- `stack_turns.rs`: whole stacks syncing, with and without an effect.
- `rival.patch`: a prototype for measuring, not a proposal to merge. A pull settles two heads that differ by merges alone, however many. As it stands a pull fails where a history has a hole (below); the numbers for `holes.rs` were taken with that error read as "not rivals".
- `holes_plain.rs` (integration), `holes_v050.rs` (the tag `v0.5.0`): 200 random programs of writes, retractions and pulls; counts those that end with a history that names a revision it holds no record of.
- `holes.rs` with `proto_count.patch`: the same on the prototype, and whether two heads it settles hold the same facts.
- `shrink.rs`: finds such programs and makes them as short as it can. Run it alone, `cargo test --lib zz_shrink -- --nocapture`.
- `two_rules.patch` (on `wip/tools-unsettled-and-spilled` at 1a63da0bc): two prototypes of the wider rule, for measuring. `ZM=2` settles heads that differ by merges alone, `ZM=3` does so only where they hold the same facts and coverage, `ZM=0` is today's rule. `ZM=3 MANY=300 cargo test -p dialog-repository --lib zz_settle -- --nocapture` runs the programs through remotes. `ZR=1 ZM=3 ZF=1 ZT=41 cargo test -p dialog-repository --lib zz_same_volatile -- --nocapture` runs programs 1 to 40 of the 1,000 in memory, and `zz_same_files` the 300 on the filesystem. Take the 1,000 forty at a time: they use much memory.
- `zz_pairs` in the same patch: a pull's round trips and bytes with today's code, today's again, and the forms `ZA` and `ZB2` (6: the facts compared at once, 10: once the merges stand alone, 8: today's rule comparing too). `ZBURST=40` for commits at a time, `ZLAYER=1` for two layers, `ZT=4` seeds.
