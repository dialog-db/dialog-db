# Tools behind #1276 and #1089

Not for merging.

- `subscription_against_select.rs`: random rules and commits; after each commit
  a subscription must hold what a fresh select answers. It is the body of a
  test module: put it in `mod subscription_against_select { ... }` in
  `rust/dialog-repository/src/repository/branch/`, declare it in `branch.rs`,
  and run
  `P_FROM=1 P_N=300 cargo test -p dialog-repository --lib -- --nocapture subscription_against_select`.
- `callgrind_by_function.py A B`: self instructions of two callgrind profiles,
  largest differences first.
- `callgrind_by_caller.py A B PATTERN`: calls and cost of the functions that
  match PATTERN, by caller.
