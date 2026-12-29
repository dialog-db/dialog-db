# One build directory for one checkout

Never point two checkouts (worktrees, clones, a "before" and an "after")
at the same `CARGO_TARGET_DIR`. Cargo names a workspace crate by its path
inside the workspace, not by where the workspace is, so both checkouts
write the same files, and a crate counts as fresh when its sources are
older than the last build. The second checkout then silently runs the
first one's code.

The result is not an error. A comparison of before and after says "no
difference", and a test passes on code that is not there.

- Give each checkout its own directory, or leave `CARGO_TARGET_DIR` unset.
- Where the disk holds one only, touch every tracked file when you change
  to another checkout (`git ls-files -z | xargs -0 touch -c`), so that all
  of it is built again.
- Before you trust a comparison, see that the two builds differ: the log
  says `Compiling dialog-query v… (<path of this checkout>)` for each crate
  the change touches.
