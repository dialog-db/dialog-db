Throwaway measuring programs and generators. Not to be merged.

Two paths stand for yours, replace them before running anything:
`/SCRATCH` is a folder that holds these files and the worktrees,
`/CHECKOUT` a checkout of the repository. A `zz_*.rs` file is a test: copy it
to `rust/dialog-notation/tests/` and run
`cargo test -p dialog-notation --test <name> -- --nocapture`.
Give each worktree a build folder of its own: with one shared folder cargo
hands one worktree what it built for another.

## 1317 (#1422): what a poll of a live recursion costs

- `ben1422.sh` builds `zz_bench1422.rs` in release in two worktrees (`basewt`,
  `soakwt`) and runs the two in turn, six times. `ben1422.txt` is the run in
  the pull request: integration d23ef79a4 against the branch.

- `zz_walk_rec.rs`: `live_in_layers.rs` with the walk of `wip/tools-1395` and a
  second one, `zz_walk_rec`, over recursions that read derived relations in
  layers: `FROM=0 TO=400`, one case a seed. It declares the recursive relation
  `integer` over `natural` ones, which shows the lost rows of #1299, also with
  `SIMPLE=1` and no derived member; with `natural` in its claim it finds none.

## 1423: reads that share a free layer

- `sp1423.py <worktree>` adds phases to `dialog-soak` that open such reads on
  a cold replica; `soak1423.sh` builds both sides and prints the round trips.
  `l-<network>-<side>.json` are the reports: the same in every phase.
- `one1423.sh` runs the one row of the Perf gate that is near its limit
  (`subscribe-recursive`). `pf1423.sh` profiles that row on both sides and
  `pdiff.py` lists the functions that differ.
- The 56 wrong answers of the issue are tests on the branch.

## 1243, 1299, 1314: generated programs, live against fresh

The scripts look for these files in `/SCRATCH/gen`.

- `zz_gen.rs` (`zz_gen2.rs` also compares what is reported) reads programs
  from the file `ZZ_IN` and writes what each read answers to `ZZ_OUT`. A line
  `STANDING` is a live read that differs from a fresh one. Programs are parted
  by `----`; `# ` is a title, `? ` a read, `!` a write that follows.
- `gen.py`, `prop.py`, `prop1.py`, `multi.py`, `same.py` make programs; the
  others read the output (`model.py`, `mx.py`, `propck.py` and `cyck.py` check
  the answers, `kinds.py` and `vals.py` sort the differences, `shrink.py` makes
  a failing program small). `par.sh` and `gens.sh` run them in parts.
- `zz_rand.rs` makes its own programs, by seed: `ZZ_FROM=1 ZZ_TO=300`.
- `bench.py` writes a test that times a recursion over two layers.

## 1292: a concept that recurs through itself

- `zz_1292.rs` and `zz_1292_star.rs` print what a one-valued and a
  many-valued member answer when a value is stored, derived, or both.

## 1390: blank members

- `zz_fold_1390.rs` prints counts, sums and rows over bodies with blank
  members. The first attempt at the fix is on `wip/1390-merge-equal-rows`,
  replaced by #1414.

## 1397: the browser that waits for ever

- `browser-hang-server.py` is a slow HTTP/1.1 server; `browser-hang.patch` the
  first test against it. The tests that stayed are in
  `rust/dialog-remote-s3/src/fetch/tests.rs`; `hangh.sh
  web-integration-tests` runs them in Chromium.
