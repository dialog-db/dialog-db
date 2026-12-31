# The first compile of stored views (#2695)

Programs of the review of #2695, each run on 54529e146 and on the change, and
compared by comparing what they write. None is to be merged. Each needs
`RUST_MIN_STACK=67108864` when it runs. The paths in them are of the machine
they were written on: change them first.

- `place.sh W` puts the first two in the worktree `W`. On the change it also
  makes a pattern written for a debugger as it was before, so that the texts
  of both compare.
- `zz_heads.rs` (dialog-query, `--lib`): random rules, most of one write,
  folds, keys and optional values among them. Each that compiles is asked for
  its heads, and is written out and read back. `SEED`, `COUNT`, `OUT`;
  `cmp.py OLD NEW` compares two runs.
- `zz_same.rs` (dialog-notation, `--lib`): what every view of the documents in
  `DOCS`, parted by a line `====`, compiles to: as its author compiles it, and
  as a program that starts reads it. `OUT`, and `FULL=1` for the whole text. A
  few texts differ between two runs of one build, in the order of a map: set
  `FULL` and compare those without their order.
- `views.py N SEED` writes N such documents of random views. The claims it
  begins with are the first part of `tools/kept-views/views.txt` on
  `wip/tools-2595`.
- `trips.py W` adds `zz_views` to `tests/select_trips.rs`: the round trips of a
  replica that holds nothing, opening 1 to 12 stored views. Make its attribute
  `#[tokio::test(start_paused = true)]`, as the others there have, or the time
  it computes is counted too.
- `pages.patch` is `tools/kept-views/second.patch` of `wip/tools-2595`, brought
  to #2695. Close its module with one more `}`, and begin `was_read` with
  `!off() &&`, so that a page asked anew reads each rule back.
