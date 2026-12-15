# Review probes for milestone 1 (not for merging)

Probes, switches and logs the independent reviewers wrote while reviewing
the milestone 1 branches. They are not wired into any crate: a reviewer
copied one into a crate's `src/` or `tests/` and ran it. This branch exists
so the files survive a move between machines. Do not open a pull request
from it. A probe that pins a fixed defect belongs in the repository as a
test of the branch that fixed it.

- `rvE_*`, `rvH_*`: durable layers (`feat/layered-todo-m1`). `rvH_apart_probes*.rs`
  is the generator; `rvH_seed62079_diag.log` is the seed where a layer tree's
  interior block is on no remote.
- `rvF_*`, `rvI_*`: keyed reads and the nested-read scheduler (`feat/m1-keyed-read`).
- `rvG_*`, `rvD_*`: legacy-spelling removal (`feat/m1-legacy-removal`).
- `keyed-named-partial-uncompiled.patch`, `keyed_named_test3_probe.rs`,
  `keyed_named_acceptance.rs`: the named/keyed union, not built.
