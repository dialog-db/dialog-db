# Handoff: milestone 1, evening of 2026-12-18 (written 19:50Z)

For the agent taking over M1 supervision from the session that wrote
`takeover.md` (in this folder). Read this file first. `takeover.md` holds
the full timeline; `README.md` holds the earlier agent's handover and the
standing rules.

## Where milestone 1 stands

The integration branch is `feat/layered-todo-m1`, at **c2e7dc36**. It is the head of #1025, which targets `feat/notation-integration`.

| Step | State |
|---|---|
| #1073 (H2 join) into legacy | merged (f9acff09) |
| #1062 (legacy) into `feat/layered-todo-m1` | **merged**, squash a900bc01 |
| #1076 (the #1074 fix) | **merged**, squash c2e7dc36 |
| #1063 (keyed read) | **open**. Head b773b041 is pushed. One must-fix (M-A) is being fixed; see below |
| The close: criterion 16 review, green #1025, #1025 body, demo | not started |

Never merge to `main`. M1 is met only when the maintainer runs the demo.

## #1063 (keyed read): what is left

Branch `wip/m1-safe-nesting`. Worktree on the old container: /home/user/m1-keyed.

**History since the last full review:**
- 365dd78e merges legacy 950d9aea.
- 4fb47528 fixes CHANGELOG wording and the nesting `hold()`.
- 70dede86 re-records ten perf rows (approved; see Perf).
- **ff9c4cf8** fixes M1 and M2 (below).
- 8c4e7161 merges #1076's head 399035c0, and b773b041 then merges the c2e7dc36 squash with `-s ours` (trees checked equal).

**Review history:**
1. The bounded review of everything since 2441f0b3 came back READY.
2. The full review at 70dede86 came back NOT READY. PR comment 7847485895.
   - **M1:** rules on different text keys of one keyed collection were taken for a negation cycle.
   - **M2:** a collection sharing its domain with named relations: what was set aside depended on read order.
   - Both were regressions; legacy answers both programs.
   - Probes: `probes/keyed_review_m1_m2.rs`.
3. The fix, ff9c4cf8, does four things:
   - The analysis gets one node per entry: `Entries` in `rust/dialog-query/src/session/dependencies.rs`.
   - A head whose constant key differs from the key a read binds is pruned (concept/query.rs, recall.rs).
   - The runtime read identity includes the constant key (nesting.rs).
   - Cycles are named by relation.
   - Tests are in `rust/dialog-notation/tests/keyed_entries.rs`.
4. The re-review at b773b041 came back NOT READY, with one must-fix. PR comment 7850971544. Probe: `probes/keyed_rereview_ma.rs`, test `probe_fold_by_recursion_on_concluded_entry`.
   - **M-A:** an entry node is the same node as the plain relation `domain/key`. A recursion of that relation's own rules folds the whole collection (`entries.on(&recursive)`, dependencies.rs ~806 and ~865–1276), but only in reads whose walk reaches those rules.
   - So whether a rule is set aside depends on which read starts the analysis. A rule can be listed in `dialog.rule/quarantined` while another read still runs it.
   - Suggested fixes: fold only when the SCC holds a rule of the collection's own bundle (or the collection node or the any node); or make the walk resolve every concluded or read entry's relation bundle.
   - Also asked: a test for M-A from each end; S1, pin caveat (a) (below) with a test; S2, a unit test of variable-key edges (`wholes()`, `on()`, fold termination); nits on `Entries::any`'s silent fallback and on key comparison by `identity_key`.

**The worker's uncommitted state** (its M-A fix, in progress when this session ended) is saved on the remote branch **`wip/m1-safe-nesting-ma-snapshot`** (52d5a4fc). It is a `git stash create` snapshot whose parent is b773b041. Its diff over b773b041 touches CHANGELOG.md, keyed_entries.rs, concept/query.rs, recall.rs and dependencies.rs. It is unfinished and untested. Either continue from it (`git checkout -b … 52d5a4fc`; the snapshot's working tree is its tree) or start M-A over from b773b041.

**To land #1063:**
1. Finish M-A with the tests above.
2. Run `dialog-query --lib`, the full `dialog-notation` suite, and the `dialog-repository --features helpers,integration-tests --lib` subset (`missed_cycle rules induce succession keyed supplied quarantin`). Run `cargo fmt --all`, and clippy on the three crates with `-D warnings`.
3. Get an independent re-review of the M-A fix. It must read READY.
4. Push to `wip/m1-safe-nesting` and wait for CI.
5. Re-record perf rows from **CI's** `perf-current` artifact at the final head (see Perf).
6. Update the PR body's row table, mark the PR ready (`gh api -X POST repos/dialog-db/dialog-db/pulls/1063/ccr/ready_for_review`; it is still a draft), and wait for a fully green final head.
7. Squash into `feat/layered-todo-m1`. Short message, e.g. `feat(query)!: … (#1063)`, at most 3 body lines, `Refs #1025`.

**Limits to file as issues for milestone 1.1** (not filed yet):
- (a) A collection with a real entry-level cycle and the M1 pattern on other keys is analysed whole and still sets a rule aside. It is reported in `dialog.rule/quarantined`.
- (b) A variable-key read of a collection (`:todo/meta* {?k ?v}`) does not include entries a plain rule derives into a relation of its domain (`xyz.todo/done`). Legacy omits these too.

## Perf (approvals and the gate's base)

**Maintainer approvals given in conversation on 2026-12-18:**
- "Accept and re-record" for #1062's subscribe-recursive. Done in 950d9aea.
- "Accept keyed read cost" for #1063. Interpreted as: re-record the rows the gate fails for keyed read's cost, list each in the PR body, and keep the `gate-change-approved` label on #1063 (it is on).
  - Already re-recorded at 70dede86, from CI's sweep at 365dd78e: read-point, read-sibling, rule-point, rule-ranked, rule-recursive, rule-scan, rule-session, subscribe-premise, subscribe-recursive, subscribe-repoll.
  - **Also needed:** number-point (allocator.alloc.bytes: main 12,236,720, legacy 12,269,346, keyed 12,379,746). It is keyed read's cost.
  - The M1/M2/M-A fixes add a parameter lookup per concept read. If any row moves clearly beyond keyed read's cost as reported (+1.0% to +2.2%), ask the maintainer with the numbers rather than record.

**How to measure:**
- Local `perf sweep` differs from CI's by about 0.04%. Record from CI's artifact: `gh api repos/dialog-db/dialog-db/actions/runs/<run>/artifacts`, the one named `perf-current`, then its `/zip`.
- Check locally with `target/release/perf compare perf/baseline <dir>`, and `perf compare --base <base-sweep> <dir> --rebaselined <list>`.

**The stacked base has no sweep.** `scripts/ci/base-sweep.sh` takes only `push` runs, and `test.yml` runs on push only for `main` and `patches/*`. A PR into `feat/layered-todo-m1` therefore falls back to main's 9fc91f90 sweep, which predates legacy's accepted cost.
- The fix needs no baseline change: push the base commit to a `patches/*` branch, wait for that run's Perf gate, then re-run the PR's Perf gate job (`gh api -X POST repos/dialog-db/dialog-db/actions/jobs/<job>/rerun`).
- Already pushed: `patches/m1-base-c2e7dc36` for the current base (run 50365221178).
- Old: `patches/m1-base-a900bc01`. Deleting branches through the proxy is refused (403). The maintainer can delete both when M1 is done.
- #1025's own gate compares `feat/notation-integration`'s base the same way.

## The close (after #1063 lands)

- **Criterion 16** (`design/notation-requirements.md`, the M1 table): an independent review of the combined head against that file and NI. Every high or medium finding is fixed, or listed under "Awaiting the maintainer".
- **Criterion 2:** the ancestor check cannot pass for squash-merged branches (port A #1061, legacy #1062, #1076). Say in #1025's body that they are in as squashes.
- **Criterion 17:** baselines did change, with the maintainer's approval (#1062: 76 improved rows plus subscribe-recursive; #1063: the rows above). Say so in #1025's body.
- **#1025:** update its body with a short M1 status section at the top (criteria and their state, how to run the demo). Mark it ready only when every criterion in scope is met. Get every check green (its Perf gate may need the `patches/` trick for its base).
- **The demo:** `cargo run -p dialog-notation --example layered_todo`, then open http://127.0.0.1:8796/. The maintainer runs it.

## Standing rules (short)

- **Machine:** 4 cores, 15 GB RAM. Run one cargo build at a time; parallel builds were OOM-killed. Use `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0`, `-j2`/`-j3`.
- **Commits:** always `-c core.hooksPath=/etc/git-agent-hooks`, with the session's co-author trailers. Never rebase or force-push PR branches; merge.
- **Merging a squashed base into a branch that holds the pre-squash history:** merge the pre-squash head first, then the squash with `-s ours`. Check that `git diff <squash> HEAD` equals `git diff <pre-squash head> HEAD`.
- **GitHub:** REST via `gh api` only; GraphQL is blocked. Draft PRs merge only after the `ccr/ready_for_review` route. Squash with `-f sha=<head>` and a short `commit_title`/`commit_message`.
- **Merging:** never before the final head's full check suite is green and an independent review reads READY.
- **Repository rules** are in `.claude/rules/`: no `unsafe`; no mod.rs; no `// ===`; never "prolly tree"; `matches!` on error variants; CHANGELOG entries; short squash messages; perf baselines and the label only with the maintainer's explicit approval.

**20:05Z.** The worker was stopped at the maintainer's request; another agent finishes M-A. Its final state is on `wip/m1-safe-nesting-ma-snapshot` (3d5c204a, the same tree as 52d5a4fc). It is unreviewed and untested. When M-A is done, tell the maintainer, who will pass it back for the independent re-review and the landing of #1063.

**CI on b773b041 (20:10Z).** Every check that has finished passed, except the Perf gate, which failed against `perf/baseline`:
- number-point: instructions +1.0% (20,957,018 → 21,168,087). This is keyed read's cost, which the maintainer has already approved.
- read-keyed-range: instructions +1.2% (14,628,137 → 14,808,856), realloc calls +1.2% (2,483 → 2,513). This came with the entry-granular fix (ff9c4cf8), after the approval. Ask the maintainer before re-recording it.
The four native and web test jobs were still running. Re-record only from CI's `perf-current` at #1063's final head, once M-A is in.

**20:15Z. Approved by the maintainer:** read-keyed-range's cost (+1.2% instructions, +1.2% realloc calls at b773b041). Re-record it along with number-point from CI's `perf-current` at #1063's final head. If M-A pushes either row, or any other row, beyond what these numbers show, ask again before recording.

**CI on b773b041 finished (20:25Z): `Tests (test:web:debug)` failed.** Two tests in `missed_cycle_race_tests::volatile` time out on wasm at 180 s: `it_holds_a_commit_and_a_read_in_turn` (it already failed at 70dede86, unnoticed) and `it_holds_a_first_read_while_another_ends` (new). Fail-fast cancelled the native and web:release jobs, so no run of #1063 has completed them. This is now a required task in `prompt-ma.md` (Task 1b).

**Approved by the maintainer (2026-12-19):** window-joined (instructions +1.3% over the base sweep at d260e60b) and commit-derived (alloc bytes +1.0%), both as keyed read's cost. At d260e60b the rows to re-record from CI's `perf-current` at the final head are read-keyed-range, window-joined and commit-derived. number-point no longer fails, so it is not re-recorded.

**Re-review at d260e60b2 (2026-12-19 ~01:40Z): NOT READY.** The M-A fix holds, and all tests pass on CI. One regression blocks the merge: MF1, a negation cycle through a relation and its own entry (probe C) is no longer caught. Should-fix: SF1 (the race test's hold points cut on native), SF2, SF5 (CHANGELOG) and N2. SF3 and SF4 go to M1.1. The review is posted on #1063, the probes are `probes/keyed_review_d260_*.rs`, and the brief for the fixing agent is `prompt-mf1.md`.

## Faster process for the M1 integration branches (maintainer, 2026-12-19)

The maintainer approved this for pull requests into `feat/layered-todo-m1` and `feat/notation-integration` **only**. Nothing changes for `main`.

- **A. Merging.** Merge on a READY independent review plus the fast checks (Lint Rust, Lints, and the native debug tests). The full matrix and the Perf gate run on #1025 before it is marked ready.
- **B. Perf rows.** Record the rows the maintainer approved in the same push as the fix: from a local callgrind sweep, or from an already finished CI run. Do not add a CI round only to record.
- **C. CI.** `test.yml` also runs on pushes to the two integration branches, to the end like `main`, so the Perf gate finds the base's sweep. It lands with #1063. The `patches/m1-base-*` workaround is not needed after that.

**#1063 merged (2026-12-19 ~03:10Z)** into `feat/layered-todo-m1` as **d9745cad**, the squash of 153dd13a1. Every M1 pull request is now in: #1054, #1061, #1062, #1076 and #1063.
- **The merge:** the re-review read READY at 222e47143. Lint and the native and web debug tests were green there. 153dd13a1 adds no Rust behaviour.
- **Left for the close:** the Perf gate at 153dd13a1 failed only on read-keyed-range, +1.008% against `perf/baseline`, which the maintainer approved up to +1.2%. Re-record that row from CI's sweep, in the close, before #1025 is marked ready.
- **Next:**
  - the close (criterion 16's combined review, #1025's body and full green, the demo);
  - file the keyed-read limits as M1.1 issues (SF3, SF4, caveat (a), probe P7);
  - M1.5's criterion 6 measurement.
