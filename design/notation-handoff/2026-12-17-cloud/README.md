# Milestone 1 handoff, 2026-12-17 (cloud supervisor)

**Superseded by `../2026-12-18-cloud/README.md`.**

For whoever supervises milestone 1 next, starting with no memory. It replaces the "Heads", "Slice by
slice" and "Next steps" of `../2026-12-16-cloud/README.md`. The job, how the maintainer wants the run done
(still word for word), and the commands are in `../2026-12-14-cloud/README.md`. The criteria are in
`design/notation-requirements.md` ("Milestone 1", and "Milestone 1.2" for what moved out). The rules are
in `.claude/rules/`. Every rule the maintainer gave is in `../2026-12-14-cloud/legacy-number-ruling.md` and
`design/updates/journal.md` (branch `design/updates`), in their words. Do not reopen them.

True at 06:30 UTC on 2026-12-17. Fetch first: `git fetch origin '+refs/heads/*:refs/remotes/origin/*'`.

## Heads

| branch | head | what |
|---|---|---|
| `feat/layered-todo-m1` | 6be6d9e65 | integration branch, PR #1025; layers (#1054) and port A (#1061) merged |
| `wip/m1-port-a-cloud` | 82119e0b8 | port A, PR #1061: **merged 06:40 as 6be6d9e65** |
| `wip/m1-legacy-fixes-3` | 38ca41017 | legacy/numbers, PR #1062: one perf row left, re-review 8 running |
| `wip/m1-legacy-r6-checkpoint` | 38ca41017 | recovery copy of the legacy branch |
| `wip/m1-safe-nesting` | 2441f0b33 | keyed read (PR #1063): review READY, lands after legacy |
| `review/port-a-probes-7` | 9460f60ac | merged into port A |
| `review/legacy-probes-7` | a8509a63c | merged into legacy |

## Next steps, in order

1. **Done: port A (#1061) merged at 06:40 as 6be6d9e65, every check green.** The legacy worker was asked to merge the new integration head after its perf fix. Old notes: Re-review 7 (bounded, f99e73351..68092ce60) was READY with no MUST or SHOULD.
   82119e0b8 only adds the reviewer's probe (2 files, test-only, signed; I checked it). At 06:30 every
   check was green except `test:native:debug` and `test:web:debug`, which were still running. When they
   are green, squash-merge into `feat/layered-todo-m1`. Use a short title with the PR number and a body of
   at most 3 lines (`.claude/rules/commit-messages.md`). Then the other branches merge the new integration
   head.
2. **Legacy (#1062): subscribe-sequence.** CI fails only this row: instructions +1.7%, alloc.calls +3.6%,
   free.calls +3.7% against the baseline file. Port A on the same base is flat (+0.0%), so the cost is in
   commits only legacy has. The worker's round 8 perf report is **void**: it measured "base" with a stale
   shared binary, and said so itself. It is re-measuring in a fresh worktree and bisecting the legacy-only
   commits. When it pushes a fix, have the fix's delta reviewed briefly.
   - The worker is cloud session `session_01QRSwC6in1oy4QyERsdcXWg`.
   - Touch no baseline or tolerance.
   - If the cost turns out to be worth paying, it is the maintainer's call, with before and after numbers.
3. **Legacy re-review 8** runs in `session_01QRSwC5mnZPNJJLK73CKVey`, bounded to 0052a5919^..38ca41017.
   - In scope: G1, G2, G3, G5 and G6 as classes; the guide paragraph and the CHANGELOG; regressions.
   - Not in scope: perf.
   - Probes go to `review/legacy-probes-8`.
   - If NOT READY: commit the probes into the branch first, then a fix round.
   - If READY and CI is fully green: merge #1062 the same way as port A.
4. **Keyed read (#1063)** after legacy. The 2026-12-16 handoff, item 4, has the A-M1, A-M2, pa1, pa2 and
   pa7 fixes. Re-recording the `rule-point`/`rule-recursive` baseline needs the maintainer's explicit yes,
   with numbers. My reading of "Accept and record" is not that yes.
5. **The close:** the combined review (criterion 16), a green final head, the PR body, and the demo the
   maintainer runs.

## Waiting on the maintainer

- Rules stored by unreleased builds: decided 2026-12-17, nothing to do ("I don't care about anything between 0.5 and next one we'll release"). Compatibility is owed only to released data. See the ruling file.
- 68 to 75 "stale baseline" rows (improvements) on both PRs: re-recording is the maintainer's.

## Decided on 2026-12-17 (recorded in the ruling file and the journal)

- **G5:** a result past its head's number type produces nothing, for every reader and every sized type.
  No wrap, no clip. Documented in `guide/src/facts.md` "### Numbers". A clipping formula and reporting of
  dropped results are for later: #1069. The maintainer's idea of a `:max` parameter is noted there, not
  decided.
- **F5:** reads follow the guide's lens (floor, nearest float, out of range is absent); not a defect.
- Scenario fix approved (fold.rs:157, list → set). Two `numbers.rs` rows approved (62e8e0892).
- G4 withdrawn: a probe artefact.
- G6: the check merges reads across `=` ties. That applies the existing narrowing; it is not a new rule.

## Watch out for

- Workers' reports have been wrong more than once: a void perf base, "blocked" while answers sat
  unread, a claimed cleanup that didn't happen. Check a claim against CI or the commit before acting on
  it.
- Messages to a busy worker arrive only after its turn ends. Send with priority `next`, and don't
  re-ask before checking its events (`list_events`).
- A failing "Delta report" on a superseded head is harmless: the perf artifact of the cancelled run is
  missing.
- Clippy on dialog-credentials (`needless_bool`) fires on local clippy 1.100 without `--all-features`.
  It predates this work and is outside the gate.
- Issues filed this period: #1067 (F3, a concept field made by arithmetic reads as `any`), #1068 (port A
  SHOULDs), #1069 (clipping and reports).

## Update, 06:55 UTC

- Legacy re-review 8 (session_01QRSwC5mnZPNJJLK73CKVey) at 38ca41017: **READY**, no MUST. Probes on
  `review/legacy-probes-8` (5f90c5d6, 7 tests, all pass).
  - Suites: notation 1192/0/6, repository lib 1799/0/9.
  - Not checked: float32 heads past their range, the 128-bit widths, view sends at run time, wasm/sync.
  - One SHOULD, on wording only: the compatibility test's doc comment and the CHANGELOG note claim more
    than the test pins.
- The legacy worker was asked to do these, in order:
  1. merge probes-8;
  2. trim that wording;
  3. fix subscribe-sequence;
  4. merge `feat/layered-todo-m1` (6be6d9e65). #1062 has a merge conflict with it since port A merged.
- Then a brief independent review of just those deltas: the perf fix and the conflict resolution. With
  fully green CI, merge #1062 with a short squash message, then keyed read (#1063).
