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
