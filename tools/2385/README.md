# Programs of the review of #2385

They ran at `wip/batch-12` 1c8fb4927 with the change of #2385
(`git diff e269e27da 8d3ccdeac | git apply --3way`), and at the same commit
without it.

- `device.rs` goes to `rust/dialog-remote-fs/tests/`, with `tempfile` and
  `dialog-query` among the crate's dev-dependencies. Build it with
  `cargo test -p dialog-remote-fs --test device --no-run` and copy it to
  `$TOOLS/bin/dev-2385`, or `dev-12c` without the change.
- `player.rs` is the same for v0.5.1: `git apply ../2572/player.patch`, then
  build `--test player` and copy it to `$TOOLS/bin/player51c`.
- `TOOLS=<dir> python3 spelled.py new|old|mixed <binary> <programs> [first]`
- `TOOLS=<dir> python3 in_turn.py <binary>`
