# Measuring recursions near their limits

Times a first read, or a live one, of generated recursions on a volatile
branch. Used for the numbers of #1375. Not a gate, and not part of the
workspace.

    cd tools/recursion-limits
    cargo run --profile quick -- days 1000 101

The first argument is the shape, the second the number of things (of rows or
links for `path` and `pairs`):

- `count 0`: one endless rule about one thing
- `wide N RULES`: endless rules, each its own, over N things
- `self N [BOUND]`: a rule that joins its own relation, endless without a bound
- `days N TO`: N things each counted to TO
- `path N`, `tree N CHILDREN`, `size N 2`, `layers N NEXT`, `pairs N`: sound
  recursions over a chain, trees and graphs
- `live N [self]`: a subscription beside an endless rule as facts are added
- `bound N`: a subscription as a bound is moved around N

The limits themselves are constants in
`rust/dialog-query/src/concept/query/growth.rs`.

`python3 sweeps.py BEFORE AFTER` compares the instruction counts of two
directories that `cargo run -p dialog-perf --release -- sweep --out-dir DIR`
wrote.
