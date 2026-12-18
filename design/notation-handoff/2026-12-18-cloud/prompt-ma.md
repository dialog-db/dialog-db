You are taking over one piece of milestone-1 work in `dialog-db/dialog-db`: finishing **#1063 (keyed read)** up to the point where it is ready for an independent review. The supervising agent will do that review and merge #1063 once you report back. Do not merge anything, do not mark the PR ready, and never touch `main`.

## Read first

On branch `docs/notation-requirements`, folder `design/notation-handoff/2026-12-18-cloud/`:
- `handoff-evening.md`: the full state. Read the "#1063 (keyed read): what is left" and "Perf" sections.
- `probes/keyed_rereview_ma.rs`: the reviewer's probe for the must-fix, test `probe_fold_by_recursion_on_concluded_entry`.
- `probes/keyed_review_m1_m2.rs`: the probes for the earlier M1/M2, which must keep passing.

Also read the review comments on https://github.com/dialog-db/dialog-db/pull/1063: 7847485895 (the full review) and 7850971544 (the re-review that asks for M-A). Follow every file in `.claude/rules/`.

## Where the code is

- PR branch: `wip/m1-safe-nesting`, head **b773b041**. Its base is `feat/layered-todo-m1` at c2e7dc36. Check that the head is still b773b041 before you start.
- A previous worker's unfinished, untested M-A attempt is on `wip/m1-safe-nesting-ma-snapshot` (3d5c204a). Its tree is b773b041 plus changes to five files: CHANGELOG.md, `rust/dialog-notation/tests/keyed_entries.rs`, `rust/dialog-query/src/concept/query.rs`, `rust/dialog-query/src/recall.rs` and `rust/dialog-query/src/session/dependencies.rs`. Look at it with `git diff b773b041 3d5c204a`.
  - To use it: on `wip/m1-safe-nesting`, run `git diff b773b041 3d5c204a | git apply`.
  - Or start over from b773b041 if it does not hold up. It has not been reviewed, so judge it as you would any unreviewed code.

## Task 1: fix M-A (required)

**The bug.** In `dependencies.rs`, an entry node of a keyed collection (the relation `domain/key`) is the same node as the plain relation `domain/key`. A recursion through that relation's own rules folds the whole collection (`entries.on(&recursive)`), but only in reads whose walk reaches those rules. So whether a rule is set aside depends on which read starts the analysis. One read lists a rule in `dialog.rule/quarantined` while another read still runs it. That breaks "what is accepted runs" (`.claude/rules/design-principles.md`).

**The reviewer's suggested fixes.** Use one of these, or something better that you can argue:
- Fold only when the SCC holds a rule of the collection's own bundle, or the collection node, or the "any" node.
- Make the walk resolve the relation bundle of every concluded or read entry, so every read sees the same graph.

**Required with it:**
- A test that shows M-A from each end. Start from the entry read, from the collection read and from the plain relation's read: all three agree on what is set aside, and what is set aside never runs.
- **S1:** pin caveat (a) with a test. A collection with a real entry-level cycle plus the M1 pattern on other keys is analysed whole and still sets a rule aside, reported in `dialog.rule/quarantined`. Pin the current behaviour, and say in the test's doc comment that it is a known limit for milestone 1.1.
- **S2:** a unit test of variable-key edges: `wholes()`, `on()`, and that the fold terminates.
- **Nits:**
  - `Entries::any` falls back silently. Make it explicit, or document why that is right.
  - Keys are compared by `identity_key`. Check that this is the right comparison, or fix it.
- All existing tests keep passing, including M1/M2 (`rust/dialog-notation/tests/keyed_entries.rs`) and every genuine cycle being caught, whichever end the read starts from.
- Update the `## Unreleased` entry for keyed read in CHANGELOG.md if what users see changes.

## Task 1b: the wasm test timeouts (required; #1063 cannot go green without it)

**What fails.** CI's `Tests (test:web:debug)` fails on #1063. Two tests time out at the 180 s wasm limit:
- `dialog-repository` `repository::branch::missed_cycle_race_tests::volatile::it_holds_a_commit_and_a_read_in_turn`. It already failed at 70dede86.
- `...::volatile::it_holds_a_first_read_while_another_ends`. This one is new at b773b041.

Fail-fast then cancels the other test jobs, so **no CI run of #1063 has completed its native or web:release tests**. Both tests come from #1063's own commit 042b7cb2b, in `rust/dialog-repository/src/repository/branch/missed_cycle_race_tests.rs`.

**What we do not know yet.**
- It may be slowness: each case rebuilds a branch and runs reads at up to 48 hold points, with up to 60 links, and every effect waits a poll. That is heavy in a wasm debug build, and the M1/M2 fix made reads slower.
- Or it may be a real hang: a held read or commit that never gets polled again on the single-threaded wasm executor.

**How to find out:**
- Time both tests natively (`cargo test -p dialog-repository --features helpers,integration-tests --lib -- missed_cycle_race_tests --nocapture`).
- Run them on wasm: `test:web:debug -E 'test(missed_cycle_race)'` in the dev shell. Set `WASM_BINDGEN_TEST_TIMEOUT` high to see whether they ever end.

**What to do:**
- **If it is a hang,** it is a bug in the code under test. Fix the code, not the test.
- **If it is only slowness,** first try to speed up the reads. If the cases still take too long, cut the work the cases do: fewer hold points, or fewer links, on every platform or on wasm alone. Either way, the cases must still hold the read or commit at the points that matter.
  - A wasm-only reduction needs a doc comment saying what wasm does instead, and naming the test that covers the rest (`.claude/rules/authority-tests.md`).
  - Do not raise the CI timeout, and do not drop the tests on wasm.

## Task 2: check whether the perf overhead is easy to win back (best effort)

The maintainer approved these costs, but would rather not pay them if they come back cheaply.

**The costs, against `perf/baseline` on CI:**
- Approved earlier at 70dede86, keyed read's cost of +1.0% to +2.2% on: read-point, read-sibling, rule-point, rule-ranked, rule-recursive, rule-scan, rule-session, subscribe-premise, subscribe-recursive, subscribe-repoll. These rows are already re-recorded in `perf/baseline`.
- Still failing at b773b041:
  - number-point: instructions +1.0% (20,957,018 → 21,168,087), and alloc bytes about +1.2% over legacy.
  - read-keyed-range: instructions +1.2% (14,628,137 → 14,808,856), realloc calls +1.2% (2,483 → 2,513). This one arrived with the entry-granular fix ff9c4cf8.

**What to do:**
- Profile where the extra work goes. Likely suspects:
  - a parameter lookup per concept read (M1/M2 fixes);
  - the constant key added to the nesting `Identity`;
  - building `Entries`;
  - `Arc`/`Vec` clones in `Reading`/`relation`;
  - the `exact: Option<Arc<ConceptNarrowing>>` threading in `concept/query.rs`.
- If a change wins a row back without changing behaviour, make it. Examples: skip the work when no keyed collection is involved, avoid an allocation, cache per analysis rather than per read.
- **Easy** means small, local and clearly correct. It must not weaken the M1/M2/M-A fixes, add `unsafe`, or need a design decision.
- Time-box it. If nothing easy shows up, stop, and report what the costs are made of.

**Measuring:**
- The engine cost matrix is `rust/dialog-perf`, run under callgrind: `perf:sweep` in the nix dev shell, or `target/release/perf sweep --out-dir <dir>` from a release build. See `--help` for running a single scenario.
- Compare with `perf compare perf/baseline <dir>`.
- For the base's numbers, download the `perf-current` artifact of run 50365221178 (branch `patches/m1-base-c2e7dc36`, the base c2e7dc36): `gh api repos/dialog-db/dialog-db/actions/runs/50365221178/artifacts`, then its `/zip`. Compare with `perf compare --base <that dir> <dir>`.
- A local sweep differs from CI's by about 0.04%. That is enough to judge a win, but the recording happens later, from CI's artifact.

**Never** edit, re-record or delete anything under `perf/baseline/` or `soak/baseline/`. Never touch the gate's tolerances, `test.yml`, or the PR's labels. Recording belongs to the supervising agent, with the maintainer's approval.

## Before you push

- `cargo fmt --all`.
- `cargo clippy -p dialog-query -p dialog-notation -p dialog-repository --all-targets --all-features -- -D warnings`.
- `cargo test -p dialog-query --lib`.
- `cargo test -p dialog-notation` (the full suite).
- `cargo test -p dialog-repository --features helpers,integration-tests --lib -- missed_cycle rules induce succession keyed supplied quarantin`.
- The two race tests on wasm: `test:web:debug -E 'test(missed_cycle_race)'`.
- Run both probe files against your head. Copy them into `rust/dialog-notation/tests/` temporarily, or fold them into real tests.

The build machine may be small. If builds are OOM-killed, run one cargo build at a time, with `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0` and `-j2`.

## Pushing

- Commit on `wip/m1-safe-nesting` (merge, never rebase or force-push) and push it, so CI runs on the new head.
- Use short conventional commit messages, separate commits for the M-A fix and any perf recovery, and the repository's commit trailers.
- Do not mark the PR ready, add labels or merge. You may leave one short comment on #1063 saying what changed.

## Report back

Give the maintainer:
- the new head SHA;
- how M-A was fixed and why it is sound, in a few sentences;
- the tests you added;
- the local test, fmt and clippy results, with counts;
- per perf row: before (b773b041) and after (your head), and what you recovered or why it is not easy;
- the CI state of your head, if it has finished;
- anything you found that you did not fix.
