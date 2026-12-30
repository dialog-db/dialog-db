# Saves and live queries of a cold replica

- `zz_writes_live_tests.rs` (random programs) and `zz_cold_stack_tests.rs`, which it uses; both go in `rust/dialog-soak/src/` with a `mod` line each. How to run them is at the top of the first.
- `save_beside_rules_tests.rs`: the smallest case, by itself.
- `wlcmp.py BEFORE AFTER [N]`: compares two outputs, phase by phase, and lists the N worst.
- One case: `ZZ_FIRST=44 ZZ_ONE=w2 ZZ_KEEP=d7,e2`, where `ZZ_KEEP` names the rules kept (`d` rules, `e` effects) and `ZZ_SHOW=1` prints them.
- `out/`: integration e269e27da (`int`) against batch-11 d906884cc (`b11`), seeds 0 to 119, some missing at the end.
- `out/b12-{asis,off}.txt.gz`: `wip/batch-12-pre` f37b3c3c8, as it is and with `plan.others` at `None`. `pairs.py BEFORE AFTER`: a save and the next, together.
