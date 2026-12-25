# Programs behind #1445

- `case4.rs`: the failing test. Append to `rust/dialog-notation/tests/effect_trigger.rs` as it is on `fix/effects-after-a-pull`, name it in `on_both_providers!`, and run `cargo test --test effect_trigger reads_both_sides` in `rust/dialog-notation`.
- `v050s.rs`: `zz_case_four` prints the same case on the tag `v0.5.0`. Append to `rust/dialog-repository/src/repository/branch/transaction/induce/subject_tests.rs` and run `cargo test --lib zz_case_four -- --nocapture` in `rust/dialog-repository`.
- `sides.rs`: `case4.rs` in the syntax of 25 December, with `zz_sides` and `zz_sides_sync`, which print what a select through the stack and the effect read after `Branch::pull` and after `Stack::sync`. Append to the same file on integration at d77287bcf, name all three in `on_both_providers!`, and run `cargo test --test suite -- sides --nocapture`.
