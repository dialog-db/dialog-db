# Saves and live queries of a cold replica

- `zz_writes_live_tests.rs` (random programs) and `zz_cold_stack_tests.rs`, which it uses; both go in `rust/dialog-soak/src/` with a `mod` line each. How to run them is at the top of the first.
- `save_beside_rules_tests.rs`: the smallest case, by itself.
- `wlcmp.py BEFORE AFTER [N]`: compares two outputs, phase by phase, and lists the N worst.
- One case: `ZZ_FIRST=44 ZZ_ONE=w2 ZZ_KEEP=d7,e2`, where `ZZ_KEEP` names the rules kept (`d` rules, `e` effects) and `ZZ_SHOW=1` prints them.
- `out/`: integration e269e27da (`int`) against batch-11 d906884cc (`b11`), seeds 0 to 119, some missing at the end.
- `out/b12-{asis,off}.txt.gz`: `wip/batch-12-pre` f37b3c3c8, as it is and with `plan.others` at `None`. `pairs.py BEFORE AFTER`: a save and the next, together.
- `out/batch12.txt.gz`, `out/int-0-199.txt.gz`: `wip/batch-12` 1c8fb4927 and integration e269e27da, seeds 0 to 199. `out/cold-batch12.txt.gz`: the cold reads there, seeds 200 to 319, both budgets.
- `zz_shapes_tests.rs`: the small case of #2439 in six variations (`zz_shapes`).
- `zz_seeded_tests.rs`: random effects that a save fires through a concept (`zz_seeded`). Seeds 1 to 400, one process each, 12 seconds at most. `seeded-switch.patch` adds `ZZ_SEEDPLAN=1`, which begins such a body as planned, and `ZZ_TELL=1`, which says whether it chooses. `sdcmp.py out/seeded-off.txt out/seeded-on.txt` compares.

## An effect that waited, and rules taken back meanwhile (#2370)

`withdrew_random.rs` is appended to
`rust/dialog-repository/src/repository/branch/transaction/induce/trigger/tests/owed/steps.rs`,
after `steps_random.rs`. Build the tests of `dialog-repository` with `repo.sh`, then, in
`rust/dialog-repository`:

    RUST_MIN_STACK=67108864 ./TESTS zz_withdrew_steps --nocapture > ONE.txt
    python3 zw.py ONE.txt OTHER.txt

It plays 150 random scripts twice, with the effect's layer reading and away. One of
its rules closes a circle, so to retract it makes a rule set aside derive: without
such a rule no script reaches the fault.

## Rules with a variable key, in circles and out (#2636, #2424)

`zz_circles` in `zz_writes_live_tests.rs`: random programs on two replicas, which
sync, and which value stands on each. Run it with
`--exact zz_writes_live_tests::zz_circles`.

## A rule over a list, evaluated once or once for each field (#2682)

Apply `lists-switch.patch` to the tree under review. It adds a switch that turns
the evaluation once off, a count of how often it is taken, and one that keeps
the wrong one of repeated rows, to see that the test notices. Place the programs as above, then
in `rust/dialog-soak` with `RUST_MIN_STACK=67108864`:

- `--exact zz_writes_live_tests::zz_lists`: random rules, both ways on the same
  data. `ZZ_FIRST`, `ZZ_COUNT`, `ZZ_ITEMS`, `ZZ_FACTS` say which and how much. `ZZ_COLD=1` counts trips on
  replicas that hold nothing, `ZZ_LIVE=1` keeps live queries, `ZZ_PLAIN=1`
  leaves layers out, `ZZ_WRONG=1` keeps the wrong row.
- `zz_lists_bodies`: ten small rules by size, 1 to 2,000 items. `LONG` marks a
  read that takes more trips evaluated once.
- `zz_lists_by_hand`: which key a later rule keeps, and the smallest lists.
