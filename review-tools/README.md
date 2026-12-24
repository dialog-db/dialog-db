# Programs from the review of #1594 (#1437)

They ask one `unless` twice in one build: by the one read for many rows, and row
by row. Written against a23639004. Nothing here is part of a build.

First `git apply review-tools/switch.patch`: it adds the switch to `dialog-query`
(`NO_BULK`), counts how often the one read decided or gave up, and with `OLD=1`
in the environment asks the one read in no layer, as before #1594.

- `nb.rs` goes to `rust/dialog-notation/tests/`, named in `suite.rs`.
  `SEED=0 PROGRAMS=60 LIVE=1 nb::random` draws types, rules, layers and absent
  values, fresh and live; `PLAIN=1` leaves float32 and fractions out.
  `ONLY=<seed> ASKED='<select>' nb::reduce` makes a difference smaller;
  `DOC=<file> nb::say` asks each `(select ...)` line of a file both ways.
- `nl.rs` and `lt.rs` go to `rust/dialog-repository/src/repository/branch/`, with
  `#[cfg(test)] mod <name>;` in `branch.rs`. `SEED=0 PROGRAMS=300 nl::random`
  draws layers in the engine's own form; `lt::trips` counts the round trips of a
  cold replica over three layers.
- What `nb.rs` finds at a23639004: seed 1051, a float `0.3` beside a float32 `0.3`.
