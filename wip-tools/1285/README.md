# Measurements and generators for #1283, #1285, #1357 and #1391

Set `S` to a directory that holds these files and a worktree of the tree to measure.

- `S=... bash rw.sh <worktree>`: time and round trips of a commit that writes the newest value again (`rewrite_probe.rs`), and round trips of one that writes another value (`trips_probe.rs`). Copies the counting helpers from a worktree named `wb`, which has to be on `fix/derived-entry-writes`.
- `S=... bash maint.sh <worktree> [test filter]`: time of a commit beside rules that never settle, and the values left stored beneath a write (`maint_probe.rs`, added to `stack/derived_entry_tests.rs` while it runs).
- `S=... bash rounds2.sh <worktree>`: round trips alone. Needs the counting helpers saved as `$S/h.rounds`.
- `python3 1357/gen.py`: programs whose staged reads and landed answers are compared (#1357).
- `oracle/`: placement of a fixpoint's rows against a full evaluation (#1337, #1338). Not run yet.
- `frame.rs`, run by `frames.sh`: what one changed fact costs a live query, in milliseconds, by shape and size (#1335's first table). An example of `dialog-perf`: copy it to `rust/dialog-perf/examples/`, build it in release on each tree and name the binaries `$S/frame-<tree>`; make `$S/fr` first. `frames.sh` names its two trees, `int` and `1243`.
