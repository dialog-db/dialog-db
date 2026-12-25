# Random cold reads, printed

A probe for `dialog-soak`: `SEED` gives the facts, the layers, the rules and three queries; each is read on a fresh clone that reads on demand (`cold demand`), then again warm.

1. Copy `zz.rs` to `rust/dialog-soak/src/zz.rs` and add `pub mod zz;` to `src/lib.rs`.
2. Copy `main.rs` to `rust/dialog-soak/src/bin/zz.rs`.
3. `cargo build --release -p dialog-soak --bin zz`, then `ONLY=QUERY zz SEED 1 3`.

A line ends in `| TRIPS REQUESTS`. `ONLY` runs one of the three queries alone, counted from 0.

| program | integration 09f75e648 | #1650 at a52ab078b |
|---|---|---|
| `ONLY=2 zz 41005 1 3` | `11 43` | `12 47` |
| `ONLY=1 zz 40031 1 3` | `9 38` | `10 38` |

`HOLE=1` leaves blocks out of the store. `cmp.py` compares the output of two builds.
