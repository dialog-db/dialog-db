# Review checks behind #1450, #1453, #1458, #1360 and #1315

Probes of a reviewer, not product code. Nothing builds them here, and they are not tidied.

Copy this directory out of the repository and call it `S`. Worktrees go in it, and their target directories beside them:

    cp -r tools-1362 /some/dir && export S=/some/dir
    git worktree add --detach $S/vb <commit>
    bash $S/keep-1453/b.sh vb && bash $S/keep-1453/run.sh vb 1 12

- `keep-1453`: random views of lists beside each other, items moved between them in one commit; the page rebuilt from its wire ops against a fresh one, events included (#1453, #1458). `run.sh <worktree> FROM COUNT [STEPS]`. `g/` and `b/` hold cases by hand; `shr.py` shrinks a failing file.
- `keep-1362`: random views against rows worked out apart (#1450). `b.sh <worktree>`, then `run.sh <worktree> FROM TO [STEPS]`.
- `keep-1360`: a window that moves, asked live and afresh, and the round trips of a cold replica. `bmw.sh` and `bcold.sh`, over worktrees `wb` (base) and `wh` (head); then `cmpw.py` and `cmpc.py`. Cut for f2e778c82 and its base.
- `keep-1315b`: the round trips of sessions of a read, a poll and a commit. `build.sh`, over worktrees `rb` (integration) and `rh` (head); then `cmp.py` and `steps.py`. Cut for d73077d7d.

Only `keep-1453` was run again from this layout. The two that are cut for a commit patch its test helpers by text, so another commit may need them changed.
