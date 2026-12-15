# Notation: handoff

**Superseded for milestone 1 state by `design/notation-handoff/2026-12-14-cloud/README.md`
(2026-12-14). Read that first; this file is the state one day earlier.**

State on 2026-12-13, written so that someone with no memory of the work
can continue it. Read `design/notation-requirements.md` first (what is
required and what is decided), then this file (where each branch stands
and what remains), then the brief for the track you take.

Nothing here is a decision. A requirement changes only by the
maintainer's message; a coordinator's or worker's call is marked as one.

## Where things are

| What | Where |
|---|---|
| Requirements, rejected directions, open decisions, milestones | `design/notation-requirements.md` (this branch, `docs/notation-requirements`) |
| The spec | `design/notation-integration.md` (NI), on `feat/layered-todo-m1`; its calls table lists every call "to confirm" |
| Incremental views | `design/views/differential-subscriptions.md` |
| Effects (status Deciding, nothing built) | `design/updates.md` and `design/updates/` on branch `design/updates` |
| The job lists, item by item | `design/notation-handoff/` (copies of the briefs the workers read) |
| The integration pull request | #1022, branch `feat/notation-integration`, draft, merges to `main` once |
| Milestone 1's pull request | #1025, branch `feat/layered-todo-m1`, draft, base `feat/notation-integration` |

The briefs name paths under `/Users/gozala/.bb/thread-storage/thr_c4retia4dz/`
and worktrees under `.claude/worktrees/`. Those are one machine's
locations; the copies in `design/notation-handoff/` hold the same text,
and each branch below is pushed.

## Branches

Heads are what `origin` held when this was written. "Reviewed" means an
independent review of the diff, not the worker's report.

| Branch | Head | Holds | Reviewed | Remaining |
|---|---|---|---|---|
| `feat/layered-todo-m1` (#1025) | `56b78f962` (S-H1, the durable-layer merge data loss, fixed and pushed 2026-12-14; checks running when written; not reviewed) | layers (L0), convergence, the todo notebook as views, one rendering path, drag | two reviewers at `09ee32035`; findings below not yet pushed | `m1-brief.md` sections R, "R-H1 amended", S |
| `feat/m1-legacy-removal` | `8bf75dd29` | `query` removed, `concept` with aggregators, premise folds, a rule's `needs` stored, `distinct` answered as a set | folds reviewed at `831eceb43` (C31); the fixes since are not | `track-concept.md` C33 items 3 to 6 |
| `feat/m1-view` | `ef704fbc8` | `view/html` as a built-in macro over `concept`, markup directly in the head, inlining as a general substitution | twice (C28, C32); the second round's fixes are not | re-review; merge |
| `feat/m1-port-a` | `b0a300b58` (R1 to R7 done) | what the agreed pipeline lacked against the older one, tests ported | once at `da2f86300` (R1 to R14) | `track-legacy-spellings.md` R13, R12, then the rest of R8 to R14, then F10 (see its STATE 2026-12-14) |
| `feat/m1-port-b` | `699fdd038` | fixtures and remaining tests ported to the agreed spelling | no | review; merge after port-a |
| `feat/m1-keyed-read` | `8a6510b8e` | a stored rule reads what another stored rule concluded into a keyed collection | once at `d34cea71e` (V1 to V5); the V1 fix is not | W1 done (`8a6510b8e`, not reviewed); `track-keyed-read.md` W3 (in progress, uncommitted), then W2 |
| `feat/m1-spread` | `681df9e62` | the spread forms | merged into the layer branch | none |
| `design/updates` | `e13b8da3f` | effects design note | not applicable | the open questions below |
| `docs/notation-requirements` | this branch | requirements and this handoff | not applicable | keep current |

Each brief ends with a STATE section dated 2026-12-13 or 2026-12-14 saying, item by
item, what is pushed, half-done and not started; start there. Work the
workers had not committed when the session ended is saved as patches on
the coordinator's machine, `/Users/gozala/.bb/thread-storage/thr_c4retia4dz/wip/`
(one file a worktree, named with the commit it applies to, plus
`rh1-all.patch`, the layer worker's R-H1 change against `09ee32035`).
They are unreviewed and may not build.

No worker branch is merged into `feat/layered-todo-m1`. A worker was
running on the layer branch, port-a and keyed-read when this was
written, each told to push at its next green point and append a section
"STATE 2026-12-13" to its brief; look for that section and for commits
newer than the heads above before starting.

## Milestone 1: what stands between today and done

The criteria and their state are the table in the requirements file. In
order of work:

1. **Layer branch correctness** (`m1-brief.md` R and S). The pushed,
   green head contains a data loss: S-H1, a merge of durable layers
   among four replicas drops a write; the brief gives the schedule that
   reproduces it. Order: S-H1, R-H1 (as amended), S-M1, R-Ma, S-L2,
   R-Mb, R-Mc, R-Md, S-M2, S-M3, R-La to R-Ld, S-L1, S-L3, S-L4, then
   S-M4 as an investigation only.
   - R-H1 as amended by the maintainer: layer pointers live under a
     `dialog.` domain, and nothing an application or rule writes may
     name a `dialog.` relation (R39). Remove the pointer exemption and
     audit `is_reserved` in `rust/dialog-corpus/src/tree.rs`.
   - S-M4 (three or more primaries pulling at once never settle their
     heads) touches a gated path. Bring the numbers to the maintainer
     before changing it.
2. **Keyed read** (`track-keyed-read.md`). W1: remove the nesting limit
   of 48 the V1 fix added; a 200-deep acyclic chain must answer (R1,
   R21). W3: perf leftovers, with numbers. W2: the named or keyed union,
   tests first.
3. **Premise folds** (`track-concept.md` C33). Item 3: a fold inside
   `unless`; the map form `(deduce {:when #{…}})` refused as
   `Shape(Undetermined)` (lead: `phase/compile.rs::singular`); NI's
   wording on which subjects two folds with no other binder range over;
   claim typing `any`; whether an `induce` can read a fold. Item 4: C31
   items 7 to 10. Item 5: C30 items 1, 3, 4. Item 6: merge
   `origin/feat/m1-view`, then C34: `command` expands to a claim
   whose head ends `:in :channel`, cardinality one, and
   `Claim::marks_command` (a shape heuristic) goes; decided by the
   maintainer on 2026-12-13.
4. **Agreed pipeline** (`track-legacy-spellings.md`). R1 to R14 with R8
   as amended, then F10. R13: the worker changed a test's expectation
   (`layer` to `r`) instead of fixing the code; revert it and take the
   closure fix `240c1c231`.
5. **Remove the older pipeline** (`track-legacy-spellings.md`, "Order",
   steps 1 to 9; not started). Delete `src/prelude.clj` and the older
   walker; remove the `:fact` and `:rule` rules and `(all …)` from
   `src/phase/prelude.clj`. Before deleting a test that only the older
   pipeline passes, have someone other than the deleter classify it:
   ported, obsolete by a named decision, or a gap to fix.
6. **NI text.** Write the section "The notation, complete", saying
   nothing else is accepted (R6); correct NI line 5.
7. **Merge into `feat/layered-todo-m1`**, each after its review:
   `feat/m1-keyed-read`, `feat/m1-legacy-removal` (which by then holds
   `feat/m1-view`), `feat/m1-port-a`, `feat/m1-port-b`. Merge the layer
   branch into a worker branch first and run the suites there; never
   force-push.
8. **Review the combined head independently**, against the requirements
   file and NI, not against the workers' reports. Fix what it finds.
9. **Green on the final head**: every check of `gh pr checks 1025`.
   Update the pull request's body. Then the demo in the requirements
   file, steps 1 to 6.

Not reviewed in their present form, so owed before step 7:
`feat/m1-view` at `ef704fbc8`, `feat/m1-legacy-removal` since
`831eceb43`, `feat/m1-keyed-read` since `d34cea71e`, `feat/m1-port-b`,
and whatever the running workers push.

## After milestone 1

- **Milestone 1.5** (drag): specified in NI; several rows built on the
  layer branch. Its gap table in NI is the list.
- **Macros as data**: defined in the requirements file with criteria and
  a demo; nothing built, and by the maintainer's decision nothing of it
  starts before milestone 1 is done. Known facts for whoever starts: `dialog-html`
  refuses `svg` and `math` in a fixed table (`policy.rs`), and
  `applier.js` creates elements with no namespace, so `view/svg` needs
  the vocabulary moved into macro data (coordinator's proposal: the
  macro decides what is allowed, the driver keeps a safety floor) and
  namespaced element creation. The maintainer pointed at "Type Systems
  as Macros" (Turnstile) as prior art for resolution in macros; it has
  not been read.
- **Effects**: `design/updates.md`. Direction chosen, status Deciding:
  `effect` is a macro over `induce`, a named rule with one relation head
  as its trigger, writes spelled `(assert FACT)` and `(retract FACT)`;
  a claim's layer says whether it is retained; `command` goes as a form;
  `!` is a name character and not a language rule; an effect is found by
  head signature and narrowed by `:name` (R40). Open: Q26 (how the head
  is stored; `dialog.rule/on` does not single it out), Q27 (how a claim
  in the channel is spelled), Q9 (dormancy), and Q1, Q2, Q4, Q19, Q20.
  **Build nothing from it until the maintainer says so.**
- **Milestones 2 and 3**: named in NI, not defined further.

## Awaiting the maintainer

Decisions (the open list in the requirements file is the full one):

- Private documents under `scratch/` that reached a pushed branch:
  whether to rewrite history. No force-push without him.
- S-M4, above.
- Whether un-namespaced macro words are built-ins only (the second half
  of R40, which he called "a good idea", not a decision).

Calls made without him, each in NI's calls table as "to confirm":

- A deduction citing two unordered layers is set aside per read.
- A record definition with one unlike member is set aside whole.
- Of two definitions of one name that a merge leaves mistyped, the one
  kept is chosen by lower edition, then version hash, then rule id.
- A premise's `distinct` binds a set, `#{}` when empty. Limit: a replica
  whose analyzer never read the definition answers a list.
- A rule whose fold rule is missing is reported under
  `dialog.rule/error` and the left-out report, not under
  `dialog.rule/quarantined`.
- Two identical sends in one document are one send.
- A set-aside report is replaced per rule.
- Todo drag and a Remove button were added to the example.

## Rules of the work

The repository's `.claude/rules/` apply in full. The ones that have
been broken before:

- Commits are signed; never turn signing off. No AI attribution lines
  in commits (the commit hook refuses them).
- `perf/baseline/`, `soak/baseline/`, gate tolerances and the
  `gate-change-approved` label are the maintainer's. A gate that fails
  is fixed in the change or brought to him with numbers; it is not
  re-run until it passes.
- Never weaken, narrow, ignore or delete a test to get green. A changed
  expectation is listed in the report with the decision that changed it.
- What a check accepts must run (no limit that first shows at use), and
  a peer's data never breaks a replica (set aside and reported). Test
  the second as a peer, on the volatile and the filesystem provider.
- No legacy spelling is kept for compatibility: compatibility is owed
  only to what v0.5.0 stored, and v0.5.0 has no `dialog-notation`.
- A keyword on a form is a relation on that form's entity; only
  built-ins are un-namespaced (R40). Nothing an application writes
  names a `dialog.` relation (R39).
- Before reporting done: `cargo fmt --all`;
  `cargo clippy --all --all-targets --all-features -- -D warnings`;
  `CARGO_INCREMENTAL=0 cargo test -p dialog-notation -p dialog-query -p dialog-html --all-features --no-fail-fast`;
  `CARGO_INCREMENTAL=0 cargo test -p dialog-repository --features helpers,integration-tests --no-fail-fast`.
  A change to a gated path also needs the perf comparison before it is
  pushed.
- A worker's report is not a review. Each branch is reviewed by someone
  who did not write it before it is merged.

## Keeping this file

Update the branch table and the remaining lists when a branch moves.
When a brief gains a STATE section, copy the brief here again.
