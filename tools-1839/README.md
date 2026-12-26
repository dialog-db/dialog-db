Probe of #1839 at 8036a84c0: `owed/probe.rs`, and `zz_alone` at the end of `owed/saved.rs`. Run with

    cargo test -p dialog-repository --lib -- tests::owed::probe zz_ --nocapture --test-threads 1

`ZZ_CURE=1` turns on the two changes the review suggests, in `induce.rs` and `induction.rs`.

- `STOP`, `TWICE`: a commit that wakes an effect ends before a write, then one that wakes nothing ends before the mark. What fires, taken away each time.
- `STALE`: a handle opened between a head and its mark goes on once two more commits landed.
- `ALONE`: an effect saved on the branch alone, by a writer that ends before a write or loses the head there.
- `COST`: the cells a commit reads and writes on a handle opened afresh, `behind` being whether the mark is.
- `GARBLED`: the cell `owed` holds what this release does not read.

`head.txt` and `with-cures.txt` are of this head, `base.txt` of integration at 2eef63175, without `ALONE` and with an earlier `STALE` that ends one commit sooner.
