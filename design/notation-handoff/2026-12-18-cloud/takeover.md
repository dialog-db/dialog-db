# Takeover, 2026-12-18 (second cloud supervisor)

Read `README.md` in this folder first. Everything in it was still true at
the takeover (heads checked against the remote). This note records only what
changed.

## What changed

- The first supervisor hit its limit. Its sessions, and every session in the
  README's "Sessions" table, cannot be reached from the new supervisor
  session. Don't count on the legacy worker, the reviewer, or the #1074
  worker answering.
- `wip/m1-1074` was never pushed. Whatever the #1074 worker did is lost, and
  #1074 starts again from `origin/wip/m1-h2-join` (4da817273).
- The scheduled check-in `trig_01GN6j75Fs4gYL2Adtq22NAL` and the #1073 PR
  subscription belong to the old session; nobody acts on them now.
- #1073 (all three findings) is still with the maintainer's own agent.
- The new supervisor session had no GitHub write or API access at takeover:
  it could clone and fetch, but not push, and not read issues or PR comments.

## What the #1074 cases are

The issue body was not readable here. The cases are in the reviewer's ignored
probe `it_answers_what_was_wrong_before_h2`
(`rust/dialog-notation/tests/h2_review.rs` on `review/h2-probes`, e2e1e1a6d):

| read | owner |
|---|---|
| `(select (?p :a/n ?v) (?q :r/f32 ?v))` → {n:1} | #1073, third finding |
| `(select (?p :a/n ?x) (?q :a/i ?y) (?x = ?y))`, and the reverse order | #1074 (a): refuse at the check (G6's variant), nothing written |
| `(select (?p :c/u {:v ?v}) (?q :r/f32 ?v))` with `(concept (?p :c/u {:v ?r}) (?p :a/any ?r))` → {x:2, x:4} | #1074 (b): must answer in both orders; find the root cause, fix the class |

The probe expects {n:1} for (a), written before the maintainer's decision.
The README's step 2 (refuse at the check) governs.

## Where the new supervisor's work is

Branch `wip/m1-1074`, from `wip/m1-h2-join`, in this container until GitHub
access lets it push. Progress is recorded below as it lands.

## Progress

Both #1074 cases are fixed on the local `wip/m1-1074` (worktree
`/home/user/m1-1074`), with their root causes found and each fix made for
the whole class. Pushing is blocked until the session has GitHub write
access.

- (b), root cause: a select of two or more premises compiles to a rule
  deriving a report relation. When its first read holds a record pattern,
  `Scope::head` (`compile.rs`) built the report's column again from the
  pattern. A read's pattern is open (`... _`), and nothing binds the
  blank, so the planner refused every such select ("premises do not bind
  … c0:"). It wasn't about undeclared relations: a declared relation, an
  unrelated second premise and a constant pattern failed the same way.
  Fix: such a column is tied to the variable that holds the record the
  read took apart, as the single-read select path already did.
- (a), class: one value read through two claim types that share no value
  (natural/integer/float/text/boolean/entity/symbol/bytes, by one
  variable or by a `=` tie). The check already refused it, but only
  through the engine's inference, which named `c0` and type bits. Fix:
  `read_as_disjoint_types` in `phase/resolve.rs`, called from rules and
  selects. It gives `Error::Unsupported` (G6's variant) for two number
  types and `Error::Refused` otherwise, by a table checked pair by pair
  against the engine. `any` and optional reads take nothing away. A sized
  number or float32/64 reads every number, so it narrows nothing, but a
  natural and an integer read beside it are still refused.
- Tests: `rust/dialog-notation/tests/joined_reads.rs`, 5 tests. All 5 fail
  without the fix and pass with it. The pair test runs all 91 type pairs in
  both spellings against the engine.
- Perf: `dialog-perf` doesn't link `dialog-notation` (`cargo tree -i`), so
  the four rows can't move.
- Commits on `wip/m1-1074`: 8f29c6b5 (the fix), 2883befb (merges #1073's
  head e28a8a3d, never rebased), ba751752 (the review fixes).
- First independent review: NOT READY. ba751752 fixes each finding:
  - A fact of several relations, `(?p :a/n ?x :t/num ?y)`, and the
    prefix `(== ?x is: ?y)` skipped the check. Now each premise is
    split into its reads first, and ties come from either form of `=`.
  - With three reads, the refusal named the first read instead of the
    one the third contradicts (n8/n/i, f32/n/f). The check now keeps
    each variable's reads in a union-find over the `=` ties and names
    the earlier read the new one contradicts.
  - The (b) test now also checks two subjects whose records share the
    joined `:k` and differ in `:w`.
  - CHANGELOG: a named rest `{:v ?v ... ?r}` answered before, and a
    `keyword` read still gets the engine's refusal.
- The merge 2883befb had kept two copies of the tests in `h2_review.rs`
  (the build failed with E0428). ba751752 makes it #1073's file again,
  with only `it_answers_what_was_wrong_before_h2` rewritten and no longer
  ignored: its concept row answers {x:2,x:4}, and its two natural `=`
  integer rows expect the refusal at the check, as the maintainer ruled.
- Verified on ba751752: fmt, clippy (`--all --all-targets
  --all-features -D warnings`), `joined_reads` 6/6 and `h2_review` 4/4.
  The two new message tests fail with the old check.
- Addendum review of ba751752: NOT READY. c8703409 fixes it:
  - A record's member that may be missing counts as its type.
    The engine counts it, so it was refused only as `c0`/bits.
  - A typed wrapper `(natural ?x)`, a keyword or enum (as entity) and
    a fact's subject (entity, only when the relation is a label, since
    `(?x = ?y)` parses as a fact) are now reads.
  - A fact whose whole value may be missing, `(?p :a/i (option ?y))`, is
    still skipped: the engine doesn't type it, and it answers by value.
    It's open whether the ruling (no natural/integer comparison in M1)
    should refuse it too: the maintainer's call.
  - `legacy4_review_probes`, `(deduce (?p :dst/n ?x) (?p :a/any ?x)
    (?p :a/n ?x) (?p :a/i ?x))`: was `Mistyped` (bound integer), now
    refused first as `Unsupported` for its reads. The probe row and the
    CHANGELOG say so.
- Full workspace suite on the c8703409 sources: green apart from that probe
  row, since fixed (`CARGO_PROFILE_DEV_DEBUG=0`: with debuginfo the
  workspace's test build is over 60G and fills this machine's disk).
  Clippy and fmt are clean.
- Re-review of c8703409: READY. No must-fix or should-fix findings. It
  found no over-refusal from reading a subject as an entity: entity
  relations joined to subjects, keyword, enum and `any` subjects, `=`,
  `!=` and `unless` on subjects, formulas, concepts, deduce. It agrees
  with the legacy4 probe change. Two nits were left: a long doc line in
  `typed_reads`, and the "another premise" wording inside a rule.
- An older bug the reviewer found, not from #1074, worth its own issue:
  `(select (?p :a/n ?k) (?p :a/t (option ?t)))` passes the check, then
  fails at select with "the row of a/n says no value of it". It fails
  the same way with a struct first. The one-fact form
  `(?p :a/rec {:k ?k} :a/t (option ?t))` answers.
- GitHub access came back (add_repo with push). `wip/m1-1074` (c8703409)
  and this branch are pushed. #1074's draft PR is #1076, into
  `wip/m1-legacy-fixes-3`. Its CI was running when this was written.
- #1073's head e28a8a3d fails the Perf gate (job 154811912836):
  `window-constant` `allocator.alloc.calls` 855941 -> 1214512 (+41.9%),
  `free.calls` the same, and `instructions.outside_allocator` +8.6%. The
  base 2377a024 and #1073's earlier head 4da81727 pass, so it comes from
  e28a8a3d ("compute concept narrowing at plan time"). The fix belongs to
  #1073, not the baseline (`.claude/rules/perf-baselines.md`). #1076 sits
  on #1073, so it inherits the failure.
- Commit identity: from ba751752 on, the environment commits as
  R. Daneel Olivaw, OpenPGP-signed, and a `commit-msg` hook drops the
  Claude attribution lines. Its setup script had not run on this
  machine, which had restarted, not been replaced, so it was run by hand.
  The earlier commits are by "Claude", SSH-signed.
- Still to do: the push and the draft PR into `wip/m1-legacy-fixes-3`.
  The session still has no GitHub write access: the git proxy answers
  403 "not in this session's authorized repository set", and `GH_TOKEN`
  is invalid.

## The maintainer's number rule for milestone 1 (2026-12-18)

The maintainer was shown that a fact whose whole value may be missing,
`(?p :a/n ?x :a/i (option ?y)) (?x = ?y)`, compares a natural with an
integer by value, while the plain form is refused. He then adopted this
rule as the milestone-1 target:

> Numbers of different types are compared by their exact value only
> where that is always exact: a natural and an integer. A float is never
> compared with a natural or an integer implicitly; the author converts
> one side explicitly, which says how a fraction is rounded. The same
> holds for arithmetic: natural and integer mix, float does not.

- His view on `option` (paraphrased): the engine not typing a read through
  `(option …)` "sounds like something to fix". It should be typed "this
  type, or missing", as record members already are.
- #1076 keeps refusing natural against integer for now. Since 844e5882
  the refusal says that comparing them by exact value is planned for
  milestone 1, and says to read the value as one type until then. A
  float against a whole number says a float is converted explicitly
  (`math/floor`, `math/round`, `math/truncate`; #1064 for the other way).
- The engine change is separate: natural/integer comparison and
  arithmetic, plus the `option` typing fix. It is being scoped before
  anyone starts on it.

Later the same day the rule was refined: floats meet whole numbers too.
A number type is the set of numbers it holds, and reads match by exact
value. See `natural-integer-scope.md`, "Decided". The float32-refusal
branch `wip/m1-1074-float32` was dropped, and #1076's refusal now says
every number pair is to meet by exact value in milestone 1.1 (#1078, 5c44c75d).

## Night of 2026-12-18: landing milestone 1

The maintainer, going to sleep: "would be nice if M1 would be finally done
over night". Read as the go-ahead to land the order below into the
integration branches, each only on a head whose full check suite is green.
Nothing goes to `main`. Milestone 1 is met only when the maintainer has run
the demo (requirements, "A milestone is met"), so the night ends with the
demo ready, not with M1 declared met.

State at the start (08:50Z):
- #1062's 76 improved perf rows re-recorded with his approval (ca2cb1c3,
  label `gate-change-approved`); its Perf gate passes.
- #1073's `window-constant` regression diagnosed (comment 7834671695) and
  fixed by his agent in 7449d078 (exactness per field, none for
  whole-number pairs). Checked here: its test and a two-field window-shaped
  test both reach the check and answer the same. CI re-running.
- Milestone 1.1 recorded in `design/notation-requirements.md` (7c237ce8):
  #1071, #1077 (option typing), #1078 (number meets), #1079 (natural with
  integer arithmetic). #1076's refusal now names milestone 1.1 (5c44c75d).
- Found, not filed yet: `(concept (?p :c/w {:at ?a}) (?p :a/i ?a))` then
  `(select (?p :c/w {:at ?v}) (?v >= 0))` is refused at select, "premises do
  not bind what its head concludes under c0" (at #1073's head; check against
  #1076's).

Order: #1073 squash into `wip/m1-legacy-fixes-3`; #1062 squash into
`feat/layered-todo-m1`; #1076 retargeted, then squashed; #1063 (keyed read)
updated, re-measured, squashed; then the close (criterion 16 review by an
agent that wrote none of it, green final head, #1025 body, demo checked).


Progress (11:40Z):
- #1073 at 7449d078: full suite green. Waiting on the independent review
  (commits 4da81727..7449d078) before the squash.
- #1076 at 7141d328 (merged 7449d078 in): all green but the two release
  test jobs, still running.
- #1063 (`wip/m1-safe-nesting`) at cefd7f02: 17d0f946 merges legacy
  (ca2cb1c3) in; cefd7f02 converts 42 keyed-read tests to legacy's spelling
  (rows `(S :ns/name* V)`, views `(view/html ...)`; spelling only, one
  helper strips the row's leading paren). dialog-notation 1307 passed, 0
  failed; clippy clean. For the review: a commit-time cycle that cannot be
  set aside now sets the rule aside (legacy's rule) instead of failing the
  commit with `CommitError::Induction`.

12:00Z:
- #1073 review (4da81727..7449d078) read READY, with two findings to fix
  before the merge. Both are fixed in bc19b046, pushed to `wip/m1-h2-join`:
  a test pinning the float branch of `can_round_declared` (it fails when
  that branch is mutated away), my whole-number test, and the CHANGELOG
  narrowed and completed. Review summary: PR comment 7839207538. The squash
  waits for CI on bc19b046.
- Filed #1080: a whole-number field a `deduce` rule concludes, joined with
  `float32`, answers a value it doesn't hold. Pre-existing. Proposed for
  milestone 1.1; not added to the requirements, that's the maintainer's
  call.
- The option-first select the review found is noted on #1077.
- `/home/user/target-review` held a build of the reviewer's mutated
  `query.rs`. Touch `dialog-query` sources before trusting a build there.
- The select refusal noted at 08:50Z answers correctly on #1076's head
  (7141d328). Nothing to file.

13:45Z:
- #1073 MERGED into `wip/m1-legacy-fixes-3` as f9acff09, after a READY
  review and green CI at bc19b046. Draft PRs can't be merged through REST:
  `gh api -X POST repos/dialog-db/dialog-db/pulls/N/ccr/ready_for_review`
  marks one ready first. #1076 and #1063 are drafts too.
- #1062: head is now f9acff09; CI running. It squashes into
  `feat/layered-todo-m1` when green.
- #1076: 64173ed8 merges legacy f9acff09 in. Conflicts in h2_review.rs and
  number_tests.rs took legacy's files plus #1076's own change to
  `it_answers_what_was_wrong_before_h2`; CHANGELOG keeps both entries,
  with legacy's corrected #1073 text. h2_review 5, joined_reads 8 and
  legacy4_review_probes 11 pass. Independent review of c8703409..64173ed8
  running; CI running.
- #1063 (`wip/m1-safe-nesting`) at 4e5b2c6b: the nesting tests now build
  for wasm (LocalBoxStream there, thread-local held read; CI had failed
  test:web:debug at cefd7f02). Perf gate fails on cost: keyed read over
  legacy is +1.2 to +2.0% instructions on rule-point/ranked/recursive/
  scan/session and subscribe-recursive (table: PR comment 7840740636).
  This is the maintainer's decision; #1063 doesn't land tonight unless the
  cost is cut below 1%.

15:10Z:
- #1062 at f9acff09: Perf gate FAILED on one row against main's sweep
  (9fc91f90): subscribe-recursive 394.37M -> 399.48M (+1.3%). It passes
  against the baseline files (+0.8%). Legacy alone (ca2cb1c3) was 397.04M;
  #1073 adds about 0.6% (7449d078: 399.23M). Steady across four runs.
  #1073 and #1076 passed because their base compare found no main sweep.
  Profiling with callgrind: release perf builds in /home/user/m1-perfA
  (ca2cb1c3) and /home/user/m1-perfB (f9acff09), target dirs
  /home/user/target-perfA and B. Fix it if it's cheap; otherwise the
  numbers go to the maintainer.
- #1076 review of c8703409..64173ed8: READY. 958369d9 fixes its two
  findings: the refusal's advice now says to declare one claim as a sized
  type, float32 or any, and a stale doc comment. Filed #1081 (an `any`
  read narrowed to a number rounds into it; concept and direct reads
  differ). Pushed; CI running.
- Removed /home/user/target-review and /home/user/target-1076 (stale).

15:05Z: blocked on two maintainer decisions. Every remaining step waits on one.
1. #1062 (head f9acff09): all checks green except the Perf gate's base
   compare, subscribe-recursive +1.30% against main's sweep 9fc91f90.
   Legacy alone is +0.68%; #1073's `ConceptQuery::narrowing` (run per
   planning, 6,084 times in the scenario) adds the rest. The fast path on
   `wip/m1-narrowing-fastpath` (8a682929, on top of f9acff09) saves 0.65M,
   not enough. Numbers in PR comment 7844341581. Options: re-record
   subscribe-recursive in #1062 under its `gate-change-approved` label
   (maintainer's yes needed for this row; the label was approved for the
   76 improved rows only), or cache the narrowing per rule first.
   Measure with `perf sweep --only subscribe-recursive` (deterministic,
   matches CI); a plain `perf run` under valgrind is not (±2%).
2. #1063 (keyed read, head 4e5b2c6b): +1.2 to +2.0% on six rows over
   legacy (PR comment 7840740636).

Once #1062 lands: retarget #1076 to `feat/layered-todo-m1`, merge it in,
wait for green CI, squash. Its review read READY at 64173ed8, and
958369d9 fixed the two findings.
Worktrees /home/user/m1-perfA (ca2cb1c3) and m1-perfB (the fast-path
branch) hold release perf builds in /home/user/target-perfA and B.

15:30Z: the maintainer chose "Accept and re-record" for #1062's
subscribe-recursive. `wip/m1-legacy-fixes-3` is now 950d9aea:
8a682929 (narrowing fast path) plus the re-recorded row (399,067,488, the
highest of three local `perf sweep` runs; counters and allocations match
CI). #1062's body has the section; the label was already on. Next: green
CI on 950d9aea, then squash #1062 into `feat/layered-todo-m1`. Then
retarget #1076, merge the base in, wait for green CI, squash. #1063 still
waits on its own perf decision.

17:00Z: #1062 landed. #1076 and #1063 are on the new base.
- **#1062** squash-merged into `feat/layered-todo-m1` as a900bc01, with every check green on 950d9aea. The squash's tree equals 950d9aea's.
  - Merging the squash into a branch that holds legacy's history conflicts everywhere. Merge 950d9aea first, then the squash with `-s ours`. Check that `git diff <squash> HEAD` equals `git diff 950d9aea HEAD`.
- **#1076** (`wip/m1-1074`) is now 399035c0, merged that way. It is retargeted to `feat/layered-todo-m1` and marked ready. Next: green CI, then squash.
- **#1063** (`wip/m1-safe-nesting`) is now 70dede86.
  - 365dd78e merges 950d9aea. #1073's narrowing travels in `Reading` beside the descent.
  - 4fb47528 fixes the bounded review's findings (CHANGELOG, nesting `hold()`). That review covered everything since 2441f0b3 and read READY.
  - 70dede86 re-records ten rows from CI's sweep at 365dd78e. The maintainer chose "Accept keyed read cost". The rows are in the PR body, and the label is on.
  - Local and CI sweeps differ by about 0.04%, so record from CI's `perf-current` artifact.
  - A full review of #1063's own diff (950d9aea..70dede86) is running. The 12-16 fixes A-M1/A-M2/pa1/pa2/pa7 have no record, so this review is how they are rediscovered.
  - After #1076 lands: merge its squash in, get green CI, then squash.

17:35Z: #1063's full review at 70dede86 read NOT READY (PR comment 7847485895).
- Must-fix M1 and M2: the keyed-read cycle analysis treats a keyed collection as one node, the domain's half. Two rules on different text keys, or a collection sharing its domain with named relations, are then taken for a negation cycle. A rule is set aside, and in M2 which one depends on read order.
- Both are regressions: legacy answers both programs (checked on 399035c0).
- The reviewer's probes are in the session scratchpad as `review_probes.rs`.
- A worker is fixing it in /home/user/m1-keyed: entry-granular analysis, runtime cycle net and rule selection, a symmetric walk, and cycle naming. It commits locally and does not push.
- After it reports: an independent re-review, then push, CI, and re-recording only if the cost moves again (the maintainer approved keyed read's cost, not more).
- #1076 is waiting for CI at 399035c0, then it squashes.

(The 17:35Z entry above was written at about 17:05Z.)

17:30Z: #1076's Perf gate failed against base, and not for its own cost.
- The row: subscribe-recursive 394,367,460 → 399,163,979, against main's 9fc91f90. Legacy's CI was 399,236,938 at 950d9aea.
- Cause: `scripts/ci/base-sweep.sh` takes only push-event runs. A PR stacked on `feat/layered-todo-m1` finds no sweep on its base (#1025's runs there are pull_request runs), so it falls back to main's. The cost the maintainer accepted in #1062 then shows as #1076's.
- Fix without touching baselines: push the base commit to a `patches/*` branch. `test.yml` runs on push to `patches/*`, and the script finds runs by commit, so the base gets a push sweep. Then re-run the PR's Perf gate job.
- Done for a900bc01: branch `patches/m1-base-a900bc01`, run 50348708298. A background script re-runs #1076's Perf gate job (155296484256) once both runs finish.
- Delete the branch after. Repeat for each new base: after #1076 squashes, for #1063's gate.
- #1063's gate at 70dede86 failed against the same fallback on number-point alloc.bytes +1.2% (main 12,236,720, legacy 12,269,346, keyed 12,379,746). That is keyed read's cost, so it goes into #1063's re-record at its final head.

18:55Z: #1076 landed.
- It squash-merged into `feat/layered-todo-m1` as c2e7dc36, with all checks green at 399035c0.
- Its Perf gate passed once re-run against a900bc01's push sweep: that is the patches/ fix working.
- `patches/m1-base-c2e7dc36` now gives #1063's base a sweep (run 50365221178).
- Deleting `patches/m1-base-a900bc01` was refused (HTTP 403 through the proxy). The maintainer can delete both patches/m1-base-* branches when M1 is done.
- #1063: the worker on M1/M2 is still running.

19:10Z: the #1063 fix is in, merged and pushed. Head b773b041.
- ff9c4cf8 makes the analysis one node per entry of a keyed collection, prunes heads whose constant key differs from the read's, adds the key to the runtime read's identity, and names cycles by relation.
- Six tests are in `rust/dialog-notation/tests/keyed_entries.rs`.
- The worker reports: query lib 1378, notation 1319, repository subset 259, clippy clean.
- The worker's stated limits:
  - (a) A collection with a real entry-level cycle and the M1 pattern on other keys is analysed whole, and still sets a rule aside.
  - (b) A variable-key read of a collection does not include entries a plain rule derives into a relation of its domain. Legacy also omits these.
- Then: merged 399035c0 and then c2e7dc36 (`-s ours`; trees checked).
- An independent re-review of ff9c4cf8 is running. CI on b773b041 is running; its sweep is the source for re-recording.

19:55Z: session ending (usage limit). The handoff is `handoff-evening.md` in this folder; read it first.
- The worker's unfinished M-A fix is saved on `wip/m1-safe-nesting-ma-snapshot` (52d5a4fc, parent b773b041).
- The reviewers' probes are in `probes/`.
