# The tree generator that found #1454

`dz.rs` edits one tree in every way there is (buffered, deferred and settled,
direct, an integrated difference, a stitch of three pieces), over small nodes
and clustered keys. It holds each result to a map: the scan, some gets, and that
the tree flushed whole is the tree of its entries alone.

Copy it to `rust/dialog-search-tree/tests/dz.rs`, then

    SEED=0 N=20000 cargo test -p dialog-search-tree --features helpers --test dz dz -- --nocapture

`N` is the number of programs, `ROUNDS` the edits in each, `SECS` a time limit.
`small` draws programs of the smallest sizes for `SECS` seconds and shrinks each
that fails; `one` runs the two shrunk cases of #1454. The author's own programs
for it are on `wip/tools-1454`.
