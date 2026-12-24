# Tools for #1305, #1332 and #1333

Measurements, not for merging. This branch is `wip/1332-reads-and-commits-look-rules-up`
with the probes compiled in; `wip/tools-1305-integration` is integration at
616148a16 with the same probes, to compare with.

Run a probe on both branches, and compare the two logs:

    RUST_MIN_STACK=67108864 cargo test -p dialog-repository --lib --features integration-tests <probe> -- --nocapture --test-threads=1

| probe | what it runs | compare with |
|---|---|---|
| `zz_review` | 280 single cold reads: rings, chains, wide concepts | `c40.py` |
| `zz_sweep` | about 3,000 reads and commits, over 0, 1 and 3 layers | `swcmp.py` |
| `zz_steps` | 2,880 sessions of three operations on one replica | `stcmp.py` |
| `zz_merge` | what a merge prepares and fetches, 160 replicas | the text |
| `zz_warm` (see `warm.sh`) | warm commits with a remote set, on disk or IndexedDB | the text |

`ZZF=1` leaves out the larger relations of `zz_review`, `ZZH=1` gives its
relations names scattered over the index, and `ZZG=<n>` sets how many blocks
of rule bodies are guessed at (this branch only).

Trips are counted by the time they take: the clock is paused, every fetch
takes one second, the local store none (`zzp.rs`). The number is how many
seconds passed, so it counts the longest chain of fetches that wait for each
other. The answers of both sides are compared too.

`merge_many.rs`, `merge_kinds.rs`, `programs.rs` and `sessions.rs` are the
random merges and programs for #1333, as test files beside `branch.rs`. The
scripts name the directories of the container they were written in: read them
as notes.
