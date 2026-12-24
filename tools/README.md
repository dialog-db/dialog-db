Throwaway measuring programs. Not to be merged.

The scripts keep their paths in a variable `S` (a scratch folder holding these
files and the worktrees); set it, in the scripts too, before running them.

## 1318: what a cold replica pays to learn whether a rule derives a relation

- `count.sh <worktree> <target dir> <name>`: rounds of a cold commit by
  dependence. It applies `putgate.py` (which puts `gate.rs` at the end of
  `dialog-repository/src/helpers.rs` and `probe_rules.rs` beside `branch.rs`),
  runs the test `rules_cost`, then runs it with `TRACE=1 KIND=many THE=x/n RULES=1000`
  and lets `who.py` name who asked for each block. It undoes its edits. The
  gate and the driver are by the reviewer of #1318; the rows `plain=` (as many
  plain facts, no unrelated rule) and the trace are added.
- `zz_keys.rs`: 360 cold reads over a simulated link, on demand and ahead.
  Copy it to `rust/dialog-soak/src/`, add `#[cfg(test)] mod zz_keys;` to its
  `lib.rs`, run `cargo test -p dialog-soak --lib zz_keys -- --nocapture`, keep
  the output as `ks-<name>.log`, compare with `cmp.py`.
- `results/`: `ks-k-base` is integration 28446c62; `ks-k-seq` #1318 with the
  keys asked one after the other; `ks-both` both at once; `ks-keys` with the
  shared route read first (69422af02 over 5d6a10178); `rc-base` the commits
  on 5d6a10178; `commits-*` 28 kinds of commit on the revision named (`KIND=many`, `one-new`, `one-held`, `rule`), first and next.

## 1448: a value taken from a parent by recursion

- `inh.sh` runs `zz_inherit.rs`, a test for `rust/dialog-notation/tests/`, on
  several revisions. The results are in a comment on #1448.
