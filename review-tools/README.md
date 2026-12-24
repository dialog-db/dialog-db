# Programs from the review of #1400 and #1455 (#1384, #1419, #1447)

Nothing here is part of a build. Copy a `.rs` file to
`rust/dialog-repository/src/repository/branch/`, add `#[cfg(test)] mod <name>;`
to `branch.rs`, and build with `cargo test -p dialog-repository --lib --no-run`.
Run a test binary from `rust/dialog-repository`, with `<name>::<test> --nocapture`.
Written against integration's API at 7638f3dca. On 0.5, `Cardinality::{Many,One}`
is `Pick::{All,Last}` and a `Fact` also has `cause: None`.

**One release**

- `tk.rs`: what a commit took out is what every merge takes out.
  `PART=0 OF=2 tk::every` and `PART=1 OF=2 tk::every` run all 3,537 cases;
  `SEED=0 PROGRAMS=4000 REPS=3 tk::random` draws programs. Printed as `lost` or
  `back`; `lost` with a replacement is the open half of #1419.
- `pk.rs`: the stored versions of every fact against a model, after commits,
  pulls and resets: `SEED=1 PROGRAMS=100 pk::random`.
- `ca.rs`: the passes of one commit against one pass. This one goes to
  `rust/dialog-corpus/src/buffered/ca.rs`, with `#[cfg(test)] mod ca;` in
  `buffered.rs`: `PROGRAMS=20000 ca::carried`.
- `am.rs`: round trips of an amended pass on a cold replica: `am::am`. It needs
  `Counting` from 5e4a3882f's `rust/dialog-repository/src/helpers.rs`.

**Releases against each other**, a process for each replica. `W` is a directory
that holds a checkout for each letter and the test binary built in it:

| Letter | Checkout | Binary for `mat.py` | Binary for `flcell.py` |
|---|---|---|---|
| `n`, the branch | `$W/k1` | `$W/mxnew` | `$W/fln` |
| `o`, v0.5.0 | `$W/old` | `$W/mxold` | `$W/flo` |
| `p`, 0.5.1 | `$W/p1` | `$W/mxp` | `$W/flp` |

- `mx.rs` (`mx-v050.rs`, as `mx.rs`, on 0.5) and `run.py`, `mat.py`:
  `W=<dir> TWINS=1 KEEP=1 python3 mat.py 60 1000 nn,no,on` runs 60 programs from
  seed 1000 for each group of releases.
- `fl.rs` (on 0.5 with the names above) and `flcell.py`:
  `W=<dir> python3 flcell.py nn,on,no` runs 180 cases a pair of a value replaced
  and then taken out in one commit. Make `$W/fld` first.
- A test build of a release with a format level reads one level more than the
  release does: set `READS_UP_TO` in `dialog-capability/src/identity/format.rs`
  one lower to see what the release refuses.
