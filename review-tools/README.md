# Programs from the review of #1545 (#1446)

Four releases on one space on disk, a process for each replica. Nothing here is
part of a build.

`fl.rs` goes to `rust/dialog-repository/src/repository/branch/fl.rs`, with
`#[cfg(test)] mod fl;` in `branch.rs`, in a checkout of each release. Build with
`cargo test -p dialog-repository --lib --no-run` and copy the test binary. It is
written for #1545 at ce7e58cf6; on 0.5, `Cardinality` is `Pick`, a `Fact` also
has `cause: None`, and v0.5.0 has no format level to print.

`W` is a directory that holds, for the letters used below:

| Letter | Checkout | Binary | `READS_UP_TO` in `dialog-capability/src/identity/format.rs` |
|---|---|---|---|
| `f`, #1545 | `$W/f2` | `$W/flf` | 1, as the release has it (a test build has one more) |
| `g`, one level later | `$W/f2` | `$W/flg` | 2, and it mints level 2 |
| `p`, 0.5.1 | `$W/p1` | `$W/flp` | 0 |
| `o`, v0.5.0 | `$W/old` | `$W/flo` | it has none |

Make `$W/fld` first.

- `W=<dir> python3 flrun.py off 0 100`: 100 programs from seed 0 with one v0.5.0
  replica and two of #1545. It checks that a refusal moves no head and writes
  nothing to the remote, that the level never falls, and that all replicas agree
  once upgraded.
- `W=<dir> python3 flcase.py op`, `flcase2.py`, `flcase3.py`: an upgrade over a
  stale cache, a newer head met in every way, a replica that only pulls.
