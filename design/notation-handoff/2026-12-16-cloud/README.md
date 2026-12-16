# Milestone 1 handoff, 2026-12-16 (cloud supervisor)

This file is for whoever supervises milestone 1 next, starting with no memory of the work. It replaces the
"Next steps" and "Decisions" sections of `../2026-12-14-cloud/README.md`. Read that file for the job, for
how the maintainer wants the run done (it still applies word for word), for the branch history and for the
commands. Then read `design/notation-requirements.md` ("Milestone 1", 18 criteria) and `.claude/rules/`.

Every state below was true at 16:40 UTC on 2026-12-16. Fetch first:
`git fetch origin '+refs/heads/*:refs/remotes/origin/*'`.

## Heads

| branch | head | what |
|---|---|---|
| `feat/layered-todo-m1` | dc8cb1d96 | integration branch, PR #1025 into `feat/notation-integration` (#1022) |
| `wip/m1-layer-fixes-3` | 43eab980c | layers slice, PR #1054 into `feat/layered-todo-m1` |
| `wip/m1-legacy-fixes-3` | 7d32a1457 | legacy/numbers slice, fix round 5 in progress (uncommitted, see below) |
| `feat/m1-legacy-removal` | aee5b96bf | where the legacy slice lands before the integration branch |
| `wip/m1-safe-nesting` | 2441f0b33 | keyed read, review READY, waits for legacy |
| `wip/m1-port-a-cloud` | af484046f | port A, fix round 6 done, re-review 5 running |
| `feat/m1-port-b` | 699fdd038 | port B, not started since 2026-12-14 |
| `feat/source-maps` | 951be69cf | draft PR #1056, after milestone 1 (see "After milestone 1") |

## Slice by slice

1. **Layers, PR #1054.** Independent review READY (round 6). Round 7 (43eab980c) only fixes the Perf gate
   regression: `Source` had grown larger than `View`, so each read allocated a new buffer, and the trigger
   footprint cache compared whole revisions. The supervisor read the diff and found it changes no behaviour.
   At 16:40 every check was green except `test:native:release`, still running. Squash-merge when it is
   green, with the title `fix(repository)!: a pull follows its download, a layer stands at its newest claim,
   a push carries everything or nothing (#1054)` and a body of at most three lines. Then unsubscribe. Do not
   re-record baselines: the bot lists 68 scenarios that got faster, and re-recording them is the
   maintainer's call.
2. **Legacy/numbers, `wip/m1-legacy-fixes-3`.** Re-review 4 was NOT READY. Its probes are committed at
   7d32a1457 (`legacy4_review_probes.rs`, 5 of 11 failing). Round 5 runs as a local agent in
   `/home/user/wt-legacy` (build dir `/home/user/target-layers`). It is asked to decide a number's type in
   one place, used by a formula outside `unless`, the same formula under `unless`, infix arithmetic, concept
   fields and joins. Its gate is the reviewer's complement sweep: every formula, operand type and divisor,
   with `F` and `unless F` exact complements. If the local agent is gone when you start, its edits are
   uncommitted in `/home/user/wt-legacy`. They are unverified: read them, re-run the suites, or restart the
   round from 7d32a1457 in a fresh session. Then run a bounded cloud re-review. When it is clean,
   fast-forward `feat/m1-legacy-removal`. If round 5 shows the same pattern again (bugs reappearing on paths
   the round did not touch), the supervisor said it would raise narrowing what number typing milestone 1
   promises with the maintainer, not run a sixth round. Two rulings were also given to this round (see
   below): division under `unless` stays refused with a corrected message, and a natural into a float field
   stays refused.
3. **Port A, `wip/m1-port-a-cloud`.** Round 6 (cf66238eb, 1ff156b88, 379ca9ce0, af484046f) fixes re-review
   4's findings and applies F3 (b). Re-review 5 runs in cloud session `session_01QRSwC4C7VZGYfU4mLpUqmS`
   (probes to `review/port-a-probes-5`). The fixer's session is `session_01QRSwC48hrZQjc2s5TdCmbH`. One test
   fails on port A, `it_refuses_the_writes_into_dialog_that_dialog_db_refuses`
   (`rust/dialog-notation/tests/notation.rs`), and the reviewer was told to confirm it predates the round. It
   passes on #1054's head (`test:native:debug` green), so the failure comes from port A's own state, possibly
   because port A predates 4a7bb5bea (`is_reserved` no longer exempts `dialog.branch/*`). Find the cause and
   fix it before merging port A. Do not change the test. When READY and green, open a PR into
   `feat/layered-todo-m1` and merge it.
4. **Keyed read, `wip/m1-safe-nesting`.** Review READY at 2441f0b33. It conflicts with legacy in 7 files, so
   it lands after legacy: merge it into `feat/m1-legacy-removal`, then fix A-M1, A-M2, pa1, pa2 and pa7 there.
   The supervisor read the maintainer's "Accept and record" as allowing the Perf baseline of `rule-point` and
   `rule-recursive` to be re-recorded in that PR. Confirm with the maintainer before you do it.
5. **Port B** (`feat/m1-port-b`), then **remove the older pipeline** (criterion 4a), then **criterion 15 /
   R39**, then the **combined review** (criterion 16), a green final head, the PR body, and the demo the
   maintainer runs. These are as in the 2026-12-14 README.

## Rulings given on 2026-12-15 and 2026-12-16 (do not reopen)

Recorded in the maintainer's words in `../2026-12-14-cloud/legacy-number-ruling.md`,
`../2026-12-14-cloud/layer-fix-round-3.md` and `../2026-12-14-cloud/ports.md`:

- Layers: a pull follows its `Download`, and if it fails nothing moves. A push carries everything or
  nothing. A layer stands at its newest claim, with no fallback to an older one. Recovering an unreachable
  tree (revert and force) is a separate workstream.
- Port A, F3: a refusal of a stored or laid rule names a variable layer `?~1`. The written name comes back
  with source maps after milestone 1.
- Port A, the commands hosts serve: option A.
- Division under `unless` with a divisor a premise binds: refused at the check (`Unsupported`), with a
  message that suggests only an equivalent rewrite. Negating several premises together comes after
  milestone 1.
- A natural or integer value read from data into a float field: refused (`Mistyped`).
- A fold helper relation (`dialog.n.f.<h>`) that any stored rule can conclude: after milestone 1, #1055.
  "Lets defer folding after M1 or we never ship anything."
- On `main`, application writes to `dialog.branch/revision` and `dialog.branch/tree`: #1057, handled apart
  from milestone 1.

## Decisions waiting on the maintainer

None at 16:40. Two readings of the supervisor's own wait for confirmation, so raise them when they matter:
- the keyed-read baseline re-record (slice 4);
- the order after milestone 1, recorded in `design/updates/journal.md` (2026-12-16): realign the notation,
  then store definitions with source maps, then #1055, then macros as data.

## After milestone 1

In order (the maintainer, 2026-12-16: "We also should do source maps only after we realign with decisions
we make like ! instead of commands to avoid redo when we change notation stuff again"):
1. Realign the notation: `!` instead of `command`, claims with no `:in`. See `design/updates/journal.md`.
2. Definitions stored with source maps. Draft PR #1056 (`feat/source-maps`) holds the failing F3 tests and
   the target docs. It is based on `wip/m1-port-a-cloud` for now: retarget it when port A merges.
3. #1055, then macros as data.

## Issues filed in this run

#1044 to #1049, #1051 to #1053, #1055 and #1057. None of them is milestone 1 scope.

## Practicalities

- Disk is a fixed allowance (about 12G free at 16:40). Never clean a target directory a running worker
  builds into: `/home/user/target-layers` (legacy), `/home/user/target-review` (layers).
- Build with `CARGO_PROFILE_DEV_DEBUG=0` and `-j 2` or `-j 3`. Heavy reviews run better in cloud sessions
  (`create_session`, reporting back with `send_message` to `@parent`).
- The local agent ids (layers `a0375b12b983250f8`, legacy `af03b0b58fd03e37a`) only resume from the session
  that started them.
