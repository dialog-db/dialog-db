Measuring only, on integration at f5f9748e7.

- `without_earlier_forms.patch`: the reading of earlier forms of rules at a commit (#1684), cut out. It also names `zz_trips.rs` in `branch.rs`.
- `zz_trips.rs` (into `rust/dialog-repository/src/repository/branch/`): the round trips of a pull that brings one rule into a space with 100 or 1,000, and of the first commit after it. Test `zz_rule_trips`, with `--nocapture`.
