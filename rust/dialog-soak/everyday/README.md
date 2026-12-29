# Round trips, 0.5.1 against 0.6

`everyday_tests.rs` goes into `rust/dialog-soak/src/` of a worktree of either release (`put.sh WORKTREE 05|06` puts it there with the shim it needs). Both must use the same meter: copy `rust/dialog-remote-fs/src/fs/simulation*` of 0.6 into the 0.5 worktree.

- `build.sh WORKTREE 05|06 TARGET_DIR NAME` builds `/tmp/ev/binNAME`.
- Run: `APP=plain|rules|effect|layer1|layer3 TREES=4 ./binNAME everyday_tests --nocapture`. `DL=min|everything|operational` is what a pull downloads, `RULES=200` how many unused rules, `DOCS=2000`, `DAY=1` adds twenty saves and twenty syncs in a row.
- A line is: kind of space, on demand or fetching ahead, step, trips on each tree, requests, KB.
- `trace.py` puts the reader's name beside each request (`EV_TRACE=1 DIALOG_SOAK_DUMP_GETS=1 TREES=1`), `show.py` prints one step of it.

Two traps met: over layers the space has to be sent up with a sync of the stack, a push of the branch leaves the layers out in 0.5.1; and a single save or sync can fall on an unlucky tree, so compare rows of them and several numbers of rules before calling a trip more a step back.

On this branch the program is already in place for 0.6, on integration 29a0d361d. To count another commit, make a worktree of it and run `sh build.sh WORKTREE 06 TARGET_DIR NAME` with a full path to this directory. `EV_TRACE` needs this branch's change in `rust/dialog-remote-fs/src/fs/simulation.rs`; the counts don't.
