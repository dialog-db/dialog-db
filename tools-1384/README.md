# Programs for #1384, #1419, #1426 and #1431

Replicas that write, retract and pull at random, against a model of what
each has seen. Copy one to `rust/dialog-repository/tests/converge.rs` (or
`cell.rs`) and run
`cargo test -p dialog-repository --features helpers --test converge -- --nocapture`.
On 0.5 `Cardinality::Many` and `One` are `Pick::All` and `Pick::Last`.

- `converge-mixed.rs`, `converge-ver.rs`, `converge-cell.rs`: facts lost or back after pulls.
- `converge-v050.rs`: the same for 0.5.
- `cell.rs`: two values of one cell.
- `gap.rs`: facts lost by a delete that empties an index (#1431); run `wide`.
- `told_tests.rs`: which revisions have a record, by both names (#1443). It is
  a test module of `dialog-repository`.
