Probes of #1808 at 99450516c, against its base f5decb577. `S` is the folder that holds the two checkouts, `f67` (the head) and `int` (the base). Put its path in place of `$S` in `patch.py`.

- `zz1808.rs`: a test module of dialog-repository (`mod zz1808;` in `repository/branch.rs`).
  - `zz_random`: a layer's blocks arrive one at a time in a random order, with a read, a poll and, in half the runs, commits between. `COMMITS` is how many commits the layer has after its first, `SEEDS` the runs, `ELSEWHERE=1` makes the last commit through another handle.
  - `zz_lost`: a layer whose blocks never come: the five reports, a retraction, a new rule, undeclaring the layer.
  - `zz_costs`: local reads of each operation with 1, 3 and 10 layers and some of them away (`costs-int`, `costs-f67`).
- `sep.rs`: goes at the end of `stack/separate_stores_tests.rs`: what is asked of whom while a layer does not read, offline and where the remote has no tree.
- `patch.py`: adds a cold read of two reports and a stack of ten layers to the `layers` scenario of dialog-soak.
- `b.sh`, `all.sh`: build them.

For the head 247ad4e84, where a report names the layer that does not read:

- `zz1808b.rs`: in place of `zz1808.rs`. `zz_random` takes `LAYERS` (1 or 2) and `WITH`, a list of `own` (commits of the stack), `else` (commits of another handle) and `join` (reads and a poll at once), or `none`. At the end it prints what the open stack, its subscription and a stack opened anew answer.
- `cure.diff`: the two changes with which all of them agree in every run.
