# Milestone 1 handoff, 2026-12-18 (cloud supervisor)

For whoever supervises milestone 1 next, starting with no memory. It replaces `../2026-12-17-cloud/README.md`.

Where everything else is:
- The job, and how the maintainer wants the run done (word for word): `../2026-12-14-cloud/README.md`.
- The criteria: `design/notation-requirements.md`, under "Milestone 1"; what moved out is under "Milestone 1.2".
- The rules: `.claude/rules/`.
- Every ruling the maintainer gave, in their words: `../2026-12-14-cloud/legacy-number-ruling.md` and `design/updates/journal.md` (branch `design/updates`). Do not reopen them.

True at 00:20 UTC on 2026-12-18. Fetch first: `git fetch origin '+refs/heads/*:refs/remotes/origin/*'`.

## The order to land things

1. #1073: fix its three findings.
2. Merge #1073 into legacy.
3. Merge #1062 (legacy) into the integration branch.
4. #1074.
5. #1063 (keyed read).
6. The close.

Each one needs an independent review that reads READY, and a fully green suite on its final head.

## Heads

| branch | head | PR | state |
|---|---|---|---|
| `feat/layered-todo-m1` | 6be6d9e65 | #1025 (draft) → `feat/notation-integration` | integration branch; layers (#1054) and port A (#1061) merged |
| `wip/m1-legacy-fixes-3` | 2377a0241 | #1062 → integration | legacy/numbers. Re-review 9 READY; CI all green (13 success, 1 skipped). Waits for #1073 |
| `wip/m1-h2-join` | 4da817273 | #1073 (draft) → `wip/m1-legacy-fixes-3` | H2 join fix, written by the maintainer's own agent (not one of ours). Review READY, 3 findings to fix; CI green |
| `review/h2-probes` | e2e1e1a6d | none | reviewer's probes `rust/dialog-notation/tests/h2_review.rs`; `it_answers_what_was_wrong_before_h2` is ignored |
| `wip/m1-h2-join-probe` | 5e94bdf40 | none | the legacy worker's partial H2 work, handed over to #1073; superseded |
| `wip/m1-1074` | not yet pushed | (draft PR to come) → `wip/m1-legacy-fixes-3` | #1074 fix, briefed 2026-12-18 00:10 |
| `wip/m1-safe-nesting` | 2441f0b33 | #1063 (draft) → integration | keyed read: review READY earlier; lands after legacy, conflicts with legacy in 7 files |
| `wip/m1-port-a-cloud` | 82119e0b8 | #1061 merged | done |

## Sessions

Send messages to a busy session with priority `next`. Check its events with `list_events` before asking again.

| session | role | state |
|---|---|---|
| `session_01QRSwC6in1oy4QyERsdcXWg` | legacy worker (#1062) | idle; about 417k tokens of context used. Nothing owed |
| `session_01QRSwC5mnZPNJJLK73CKVey` | independent reviewer (legacy, #1073) | idle; waits to write an addendum review once #1073 has its fixes |
| `session_01QRSwC48hrZQjc2s5TdCmbH` | port A worker, now **#1074 worker** | briefed 00:10 UTC; full brief in its events |
| the maintainer's agent (another harness) | #1073 author; will also do #1071 (M1.1) | addressing the #1073 findings |

There is also a scheduled check-in, `trig_01GN6j75Fs4gYL2Adtq22NAL`, at 2026-12-18T01:49Z, for #1073. The supervisor session is subscribed to #1073's PR activity.

## Next steps

### 1. #1073

The findings are in PR comment 7825294516; comment 7825306935 corrects where the cost comes from.

The three findings:
- **Compute `narrowed_fields` once per plan.**
  - Today it is about 36 instructions on every evaluation: subscribe-recursive +0.13–0.21%, read-point +0.19%.
  - Store it on the `ConceptQuery`, for example `Option<Arc<[(String, Kind)]>>`.
  - The +723k bytes are still unexplained. The number of allocation calls is unchanged, so an existing allocation grew.
- **Add a CHANGELOG entry.** What queries answer changes.
- **A declared natural read first loses its lens.** `(select (?p :a/n ?v) (?q :r/f32 ?v))` answers {n:1, n:2}, and should answer {n:1}. Un-ignore that case in the probe.

When they're pushed:
1. The reviewer writes a short addendum review.
2. CI is fully green.
3. Merge #1073 into `wip/m1-legacy-fixes-3`. It's not main, so a merge commit is fine.
4. CI is green on legacy's new head.
5. Squash-merge #1062 into `feat/layered-todo-m1`. Title: `fix(notation)!: remove the legacy forms and type each formula by one number type (M1 legacy) (#1062)`. Body: at most 3 lines, plus `Refs #1025`.

### 2. #1074 (maintainer: "Fix before M1")

Two rules pass the check and then fail at select. Both fail on integration 6be6d9e65 too, so they are not legacy regressions.
- **(a) Natural `=` integer.** Refuse it at the check, with G6's specific variant, asserted with `matches!`, and with nothing written.
- **(b) A concept-first join whose rule reads an undeclared relation.** The planner refuses it: "premises do not bind what its head concludes". Make it answer in both orders. Find the root cause before fixing, and fix the class.

The worker branches from `wip/m1-h2-join` and merges #1073's newer heads; it never rebases. The draft PR goes into `wip/m1-legacy-fixes-3`, or into integration if legacy has merged by then. After that: an independent review, then perf on four rows (rule-ranked, subscribe-recursive, subscribe-sequence, read-point).

### 3. #1063 (keyed read)

- Merge the new integration head into it.
- Run a bounded review. The fixes A-M1, A-M2, pa1, pa2 and pa7 are named in `../2026-12-16-cloud/README.md` item 4, but there is no detailed record of them anywhere; a review will rediscover them.
- Re-recording the `rule-point`/`rule-recursive` baseline needs the maintainer's explicit yes, with numbers.

### 4. The close

- The combined review of all criteria (criterion 16).
- A green final head.
- The body of #1025.
- The demo, which the maintainer runs themselves.

## Perf: watch the margin

- The gate fails at more than 1% instructions outside the allocator.
- rule-ranked against main: about +0.89% to +0.95% on legacy; the integration branch alone is +0.82%. CI noise is about 0.06–0.1%.
- Every later slice has to be flat on rule-ranked.
- If keyed read or #1074 would cross 1%, bring the maintainer the before and after numbers. Baselines and tolerances are theirs.
- A PR whose base isn't main (#1073, #1074) is compared only against the baseline files. Measure against main yourself, with callgrind.

## Decided since the 2026-12-17 handoff (all recorded in the ruling file and the journal)

- **Type hole.** An undeclared value type is a hole that usage fills. Each variable's type is the intersection of its uses, and a contradiction is a compile error. Premise order never matters.
  - The engine part is #1073, in M1.
  - The check part is #1071, M1.1, done by the maintainer's agent after M1.
  - The question of 2.5 meeting 2 (floor) is open for M1.2.
- **v0.5.0 break accepted.** A branch that holds a set must keep v0.5.0 replicas off it. The CHANGELOG says so. A v0.5.x that sets such facts aside is #1072, for later.
- **Compatibility is owed only to released data.** Nothing stored between 0.5 and the next release.
- **#1074 is fixed before M1** (2026-12-18).
- **Approvals.** Converting spelling in tests needs no approval: the new spelling is intended. Ask only when a test would check less, or check something different.

## Waiting on the maintainer

- 68 to 75 "stale baseline" rows (improvements): re-recording them is the maintainer's call.
- Re-recording keyed read's baselines (see step 3).

## Watch out for

- **Workers' reports.** They have been wrong: a void perf base, a bug blamed on wasm that also failed natively, a claimed cleanup that didn't happen. Before acting on a claim, check it against CI or the commit, and require full suites, not selected files.
- **A pass is not a fix.** A perf row passing by noise (+0.99% after +1.03% on the same code) proves nothing.
- **Delta report.** A failing "Delta report" on a superseded head is harmless.
- **Clippy.** `needless_bool` in dialog-credentials on local clippy 1.100 predates this work.
- **Issues filed recently:**
  - #1067: F3
  - #1068: port A SHOULDs
  - #1069: clipping and reports
  - #1071: type hole, M1.1
  - #1072: v0.5.x setting facts aside
  - #1074: before M1
