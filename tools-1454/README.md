# Programs for #1454

- `PROGRAMS=20000 cargo test -p dialog-search-tree --lib it_edits_a_tree_in_any_order`:
  random buffered and direct edits, compared with a model and with the tree
  built from empty. Seed 7340 loses key 15.
- `SEED=7340 cargo test -p dialog-search-tree --lib lifted_index_tests::shrink -- --nocapture`:
  shrinks one seed's program.
- `cargo test -p dialog-search-tree --lib lifted_index_tests::seven -- --nocapture`:
  that program shrunk, with a dump of the tree after each round.
- `hidden_on_0_5.rs`: the same on `release/0.5`. Copy it to
  `rust/dialog-search-tree/src/tree/transient/hidden_tests.rs`, add
  `#[cfg(test)] mod hidden_tests;` to `transient.rs`, run
  `cargo test -p dialog-search-tree --lib hidden_tests -- --nocapture`.
