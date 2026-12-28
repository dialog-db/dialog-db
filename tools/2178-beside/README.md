# Random rules that read and compute (review of #2178)

`zz_beside.rs` goes to `rust/dialog-repository/src/repository/branch/`, with
`#[cfg(test)] mod zz_beside;` in `branch.rs`. Not for the integration branch.
It builds at c6665e11d, and with the base's `rust/dialog-query/src` and
`branch/session.rs` (e70907d39) in their place.

    ZZ_OUT=head.jsonl ZZ_FROM=0 ZZ_TO=24 ZZ_RULES=24 cargo test \
      -p dialog-repository --features integration-tests --lib zz_beside
    python3 compare.py <folder of head*.jsonl and base*.jsonl>

A case is database / rule / rows asked for / fetched ahead. Databases go 20,
300, 2,000 things by `database % 3`, and are of three layers where
`database / 3` is odd. Each read is by a fresh replica that holds the head
alone. `rounds` is the blocks of each round trip.

`ZZ_LIVE=1` compares live queries with fresh reads instead. `ZZ_ONLY` runs one
case. `ZZ_PLAIN=1` takes what is computed out of each rule.

`longer.jsonl` has the reads that wait longer at c6665e11d than at the base.
