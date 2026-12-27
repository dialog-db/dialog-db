# Probes for what is said of rows left out (#1746, #1994)

They stand on c1159994b, the head they were written against, as the module
`zz` at the end of
`rust/dialog-repository/src/repository/branch/outgrown_value_tests.rs`. They
print what they find and assert nothing, and are for no pull request.

```
export RUST_MIN_STACK=33554432
ZE=150 cargo test -p dialog-repository --lib zz_random -- --nocapture
cargo test -p dialog-repository --lib zz_final -- --nocapture
```

- `zz_random`: random rules and writes, seven queries polled after each write
  and asked anew. `ZS` and `ZE` are the first seed and the one after the last.
  - `STALE`: the live query says what one asked anew does not.
  - `MISSING`: the other way round. Read each: the one asked anew also says it
    of rows that no fact could give, as in 13/0. In 31/7 a row is missing.
  - `ORDER`: the same rules installed in the other order say something else.
  - `ROWS`: the rows differ.
  - `PATHS`: how many polls maintained and how many evaluated everything. A
    query maintains only where it names its thing, `.this("t")`: without that
    the run finds nothing, since every poll evaluates everything.
  - On c1159994b, seeds 0 to 149: 14,700 polls, 4,627 maintained, 2,281 stale,
    87 missing, none by the order, no row that differs.
- `zz_final`: the smallest programs. A row left out by a change through a join
  (live says nothing), and a commit whose rule loses no row and is set aside
  where `s/next` holds many and not where it holds one.
- `zz_cost`: what a change costs a live query with a row left out and without.
  Its last line for each depth is a value that is small again.
- `zz_plan`, `zz_compares`: a comparison with a stored value, by the
  cardinality of what it reads and by the order of the premises.
- `zz_commit`: what a commit reports beside other rules and rounds.
