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
| `feat/layered-todo-m1` | b52750a9a | integration branch, PR #1025 into `feat/notation-integration` (#1022); the layers slice merged here at 16:50 |
| `wip/m1-legacy-fixes-3` | 401a7f2e6 | legacy/numbers slice: re-review 5 NOT READY (5 MUST), its probes added; waits on the maintainer's choice of narrowing (see "Update, 19:30") |
| `feat/m1-legacy-removal` | aee5b96bf | where the legacy slice lands before the integration branch |
| `wip/m1-safe-nesting` | 2441f0b33 | keyed read, review READY, waits for legacy |
| `wip/m1-port-a-cloud` | 950d3b614 | port A: re-review 5 NOT READY (one MUST), its probes added; fix round 7 in cloud session `session_01QRSwC48hrZQjc2s5TdCmbH` |
| `feat/m1-port-b` | 699fdd038 | port B, fixtures in the agreed spelling; already merged into port A, lands with it |
| `feat/source-maps` | 951be69cf | draft PR #1056, after milestone 1 (see "After milestone 1") |

## Slice by slice

1. **Layers, PR #1054.** Merged into `feat/layered-todo-m1` at 16:50 as b52750a9a, every check green on its
   final head 43eab980c. The other slices merge the new integration head before their own PRs.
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
5. **The close:** the combined review (criterion 16), a green final head, the PR body, and the demo the
   maintainer runs. Removing the older pipeline (4a to 4c), criteria 8, 9 and most of 15, and number
   typing exact across types moved to **milestone 1.2** on 2026-12-16: see "Milestone 1.2" in
   `design/notation-requirements.md`. Milestone 1 is now legacy, keyed read and port A, then the close.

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

None at 17:20. The narrowed number typing for milestone 1 ("Milestone 1.2", item 1, in the requirements:
a combination the legacy slice does not make exact is refused at the check) was put to the maintainer, who
answered "keep going". Two readings of the supervisor's own still wait for confirmation:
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

## Recoverable from outside (the maintainer, 2026-12-16: "make sure that nothing lives somewhere that can't be recovered from outside")

- Legacy round 5's uncommitted edits: signed snapshot on `wip/m1-legacy-r5-checkpoint` (c025c1447, on
  7d32a1457, unverified). The worker was told to push further checkpoints there.
- Legacy round 5's brief: decide a number's type in one place, used by a formula outside `unless`, the same
  formula under `unless`, infix arithmetic, concept fields and joins. Pass the reviewer's complement sweep
  (`legacy4_review_probes.rs`), where each case is exact or refused at the check. For M2, first check whether
  the base select answers x:1, and report if the probe is wrong. Keep the rulings in `legacy-number-ruling.md`.
  Reword the refusal of division under `unless` so it suggests only an equivalent rewrite. Don't edit a
  reviewer probe: list any that expects rows for a combination now refused.
- Port A's fixer and reviewer run in cloud sessions, and their work is on `wip/m1-port-a-cloud` and
  `review/port-a-probes-5`. Keyed read is on `wip/m1-safe-nesting`. Source maps are on `feat/source-maps` (#1056).

## Practicalities

- Disk is a fixed allowance (about 12G free at 16:40). Never clean a target directory a running worker
  builds into: `/home/user/target-layers` (legacy), `/home/user/target-review` (layers).
- Build with `CARGO_PROFILE_DEV_DEBUG=0` and `-j 2` or `-j 3`. Heavy reviews run better in cloud sessions
  (`create_session`, reporting back with `send_message` to `@parent`).
- The local agent ids (layers `a0375b12b983250f8`, legacy `af03b0b58fd03e37a`) only resume from the session
  that started them.

## Update, 18:25

- Legacy round 5 (62ce3f3f6) puts number typing in one place and refuses at the check what it does not make
  exact. Three reviewer probes still fail, by the worker's account, two of them because of rulings: a
  quotient under `unless` with a variable result, and a constant tied to a variable read by two number
  types. Changing what those probes expect needs the maintainer's approval. The third is #1049 (an internal
  name in a `_` select), a pre-existing bug the slice should fix so its suite is green. Rule identities move
  for every rule with arithmetic or infix `!=`; re-review 5 checks what that costs a stored document and a
  peer on the older release.
- Port A round 7 also merges `feat/layered-todo-m1` (b52750a9a) and fixes the failing R8 test.
- Stable rustc 1.100.1's clippy fires `needless_bool` in `rust/dialog-credentials/src/credential/export.rs`
  (lines 123 and 142). CI's clippy will fail on any branch once CI uses that toolchain. Fix those lines with
  a plain expression, not an allow.

## Update, 19:30

Legacy re-review 5 (session `session_01QRSwC6D4qq3tFpPR9L22pq`) was NOT READY, with 5 MUST findings. Its probes
are on the slice at 401a7f2e6 (`legacy5_review_probes.rs`).
- Round 5 introduced two of them: an infix result joined across rows, and answers that depend on premise
  order.
- The other three are formulas with mixed number types answering wrong rows. Infix still types its result
  through the claim it is set equal to, and `any` operands go wrong even when every operand is `any`.
- The sweep found 1199 wrong cases of 3689.
- Perf is flat. Rule identity moves for arithmetic rules, and only builds that were never released are
  affected.
- The failing #1049 probe is that bug alone, about 10 lines to fix.

This is the pattern the supervisor said would end the per-path fix rounds. The proposal put to the
maintainer: in milestone 1, a formula, written by name or infix, is accepted only when every operand and its
result are read as one declared number type (natural, integer, float or float32), or are constants that fit
it. Every other mix, `any` included, is refused at the check. A sixth round would then be that check plus
#1049, with no engine work. Reviewer probes that expect rows for a mixed formula would change to expect the
refusal, which needs the maintainer's approval.

## Update, 2026-12-16 late

- Conversions: `<type>/round` and `<type>/truncate`, always answering, clamped into the type's range, infinity
  included (legacy-number-ruling.md, 27f5029b8). Sent to the legacy round 6 worker. Infinity from arithmetic: #1058.
- Port A's filter on reads that name no relation (+1.06% on an entity-wide read): accepted for milestone 1. The
  maintainer: "I accept your recommendation but please create an issue and write up clearly scenario". Filed as
  #1059, with the scenario. The "set aside on arrival" idea is withdrawn: with lazy replication there is no arrival.
- Port A still waits on the R8 conflict: (b) the check refuses any write of `dialog.rule/source` and the #903 test
  expects that refusal at the check, or (c) drop the `source` case from R8. Supervisor recommends (b).
- R8 decided: (b). The maintainer: "Refuse at check". A document's write of `dialog.rule/source` is refused at the
  check (`DialogOwned`), valid rule text included; the #903 test expects that refusal in its own approved commit.
  Sent to the port A worker as round 8. Conversions narrowed to `<type>/round` only; inferred types are #1060.
- Noted for after milestone 1, not a decision: the maintainer's idea that dialog's own data (rules, branch head,
  fold helpers) could live in its own index, replicated in full, with what is derived from it kept local:
  "perhaps all the db internal stuff should be in it's own index that gets replicated in full and details derived
  from it are derived locally instead of having it all inside a single db". It would remove the forgery class
  behind #1055, #1057 and #1059 structurally. Unchecked: the size of that index, atomic commits across two indexes,
  and the stored-format break. Note also that the notation's laid relations (`dialog.n.report`, `view.layer`,
  `live`, ...) are never stored: their rules live on the session overlay; only `dialog.n.c` and `dialog.n.f` rules
  are stored.

## Update, 2026-12-16 21:05: every slice is a draft PR into feat/layered-todo-m1

The maintainer: "We should not hold a PR on the process just create it as draft it becomes non draft when review
starts if accepted it merges if not PR feedback is captured and another round starts". Draft PRs:
#1061 port A (wip/m1-port-a-cloud), #1062 legacy (wip/m1-legacy-fixes-3; round 6 WIP on
wip/m1-legacy-r6-checkpoint), #1063 keyed read (wip/m1-safe-nesting, lands after legacy). `<type>/round` is out of
milestone 1 (issue filed). Workers push after every commit.

## Update, 2026-12-16 21:20: minimal changes to land

The maintainer: "lets do minimal changes we can to land understanding that spelling will change and therefor time
spend on making specific spelling work is wasted". Applied:
- Legacy: nested arithmetic `(?r = (+ (+ ?x : 0) : ?y))` under `unless`/`!=` stays refused (`Unsupported`), with a
  message naming the cause and the rewrite. The sweep accepts that refusal (approved expectation change). `(+ ?x : ?y)`
  is the L11 legacy spelling; its removal is milestone 1.2 (criteria 4a–4c).
- By-name vs infix: only differences in outcome are fixed; wording differences are left.
- Reviews of the remaining slices judge correctness (nothing accepted fails later, no wrong answers), not the polish
  of a spelling that will change.

Open for the realignment, not milestone 1: the record (R13; legacy track L11; design/updates) spells arithmetic
`({:of ?x :with ?y} math/sum ?z)`. The maintainer recalled `([?x ?y] + ?z)` and said "I don't know what the
spelling is". Settle it in the design thread before the realignment builds anything.

Also from the maintainer on lifting intermediates out of `unless`: "whenever pipelined expression are only captured
to pass those could be lifted into premises". Supervisor's note: that holds only for formulas that always give
exactly one result; lifting a formula that can give no result (division by a whole zero, a parse) or several results
changes answers. Not built.

## Update, 2026-12-16 21:45

- Port A: round 8 at 5e8136a1e (signed, no trailers, only the approved #903 test changed). #1061 is out of draft;
  bounded re-review 6 runs in session_01QRSwC5N6HkUkLPopLxxfvF, probes to review/port-a-probes-6; CI running.
  Filed #1065 (a peer's non-bytes rule body is skipped silently).
- Legacy: round 6 commit f62aaca56 on wip/m1-legacy-r6-checkpoint; the expectation commit and message work follow.
  Number typing is decided as R41 (Roc, with the lossy-conversion principle); `/` on natural/integer refused in 1.2.

## Update, 2026-12-16 23:05

- Port A #1061 Perf gate red: `subscribe-levels` checked a `distinct` as a list, but e3b6f5645 makes it a set (stored kind `SET = 3`; no release affected, since v0.5.0 has no composites; CHANGELOG:195 carries it, compat bullet corrected in c064a446c). The maintainer approved the scenario's expectation change: "Approve scenario fix". The port A worker makes it as one test-only commit at `rust/dialog-perf/src/scenario/fold.rs:157`. Port A re-review 6 (session_01QRSwC5N6HkUkLPopLxxfvF) still running.
- Legacy #1062: round 6 at d53bf8938, out of draft. Re-review 6 NOT READY: F1 float32 arithmetic on a wider stored operand answers nothing; F2/F4 a result concluded into another number type's head is unchecked (natural8 200+100 into natural answers 300) and a natural8 sum into natural8 is over-refused; F5 a peer's mixed-type rule runs and answers wrongly instead of being quarantined; F6 two dropped test rows to restore. F3 (concept field made by arithmetic reads as any) filed as #1067 for M1.2. Probes on `review/legacy-probes-6` (2729ca600). Base merge (conflicts CHANGELOG.md, syntax.rs), then probes merge, then round 7, all by the legacy worker (session_01QRSwC6in1oy4QyERsdcXWg).
- New risk noted to the maintainer: every rule with arithmetic compiles to a new stored identity after round 6; storing the document again adds the new rule beside the old. Unreleased builds only.

## Update, 2026-12-17 00:20

- Port A #1061: re-review 6 of rounds 7–8 (at 5e8136a1e) READY; probes `review/port-a-probes-6` 9c8c5fcc6; SHOULD items filed #1068. Open: Perf gate (`subscribe-pulled` alloc.bytes +2.3%, `commit-derived` +1.0% vs a main sweep 4 commits behind base), `laid_families` test reads `CARGO_MANIFEST_DIR` at compile time and fails in the CI archive (fix: runtime path as `dialog-common/tests/conventions.rs`), probes merge. Then a bounded review of the delta after 5e8136a1e, green CI, merge.
- Legacy #1062: base merge 1e76d0639 (reviewer confirmed the syntax.rs resolution keeps both sides; probes unchanged), probes merge 03ae2db74. Round 7: F1 and F2/F4 fixed on `wip/m1-legacy-r6-checkpoint` (f954fa30); two numbers.rs rows approved ("Approve both rows"); F5, F6 next.
