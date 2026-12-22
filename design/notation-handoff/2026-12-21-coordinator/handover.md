# Coordinator handover, 2026-12-21

For the agent taking over coordination of the notation work on
dialog-db/dialog-db. The previous coordinator ran out of its weekly
budget. Read this file, then the "Taken by agents, to confirm" table and
the requirements in `design/notation-requirements.md` (this branch,
`docs/notation-requirements`), then `design/updates/target-notation.md`
on `design/target-notation`.

## State at stop (2026-12-21, checked on GitHub at 18:00 UTC)

Every worker session stopped between 12:27 and 14:03 UTC on its weekly
limit, which resets on Dec 26 at 00:00 UTC. Each keeps its ID. After the
stop, each was asked to push what it held, and every push below was
checked on GitHub. Nothing is known to exist only in a container now. The
old coordinator's scheduled check (trig_019PvcedNG1NccQ7zxPY4GbP) is
disabled.

A new coordinator session took over on 2026-12-21 at 16:40 UTC. Integration
(`feat/notation-integration`) is at a7d38b88c: #1199 merged as a squash on
top of 1093c9396 (#1181, #1182, #1184).

| Work | Branch @ head | PR | State | Next step |
|---|---|---|---|---|
| #1199 (fixes #1186) | perf/canonical-orbits | #1199 | merged as a7d38b88c | none |
| SEARCH_LIMIT order independence | wip/canonical-search-bound-saved @ d32511a4f | none | review fixes applied; suite and fmt not run | suite, fmt, confirm its 14 refusals are the intended ones, open PR. Then #1190 (decimals session) |
| #1185 source maps | wip/m1.2-source-maps @ 403dc9efc | #1185, ready | CI green; independent review running in the coordinator's session | merge integration if needed, squash. Then #1198, #1055 (M1.2 session) |
| #1201 (fixes #1180) | fix/claim-supplants-concept @ 6c0dfeea7 | #1201, draft | CI green; independent review running | squash |
| #1194 | fix/head-fold-premise-order @ 87a379665 | #1194, draft | narrowed: the tie merge is out (moved to #1202); CI running; review running | squash |
| #1120 (with #1175) | wip/m1.1-float-ties @ 2b9b4e12b | #1120, draft | integration merged; four suites passed locally; CI (with the Perf gate) running; review running | squash. Then #1191, R78.6 (M1.1 session). Its container has 1.7G free: delete its debug target dir first |
| #1176 M3 | merge/m3-into-integration @ 26bee45fc | #1176, ready | integration merged; CI running; the Perf gate decides whether the rule-dispatch regression is recovered | merge commit when green |
| C5-2a | wip/notation-c5-2a @ 375da5e54 | none | WIP, untested: four perf costs to recover, #1200 references and the pinned refusal test to finish | M3 session. Then C5-2b (wip/m1.2-c5-2 @ e28a8ecc1) |
| #1179 macros | wip/macros-one-definition @ 1e662a435 | #1179, draft | integration merged; CI running | macros session; then #1127, #1195, #1167, #1189 |
| #1187 | fix/claim-overlaps @ 3a1e872c8 | none | WIP, mostly untested; the uncardinal part not started | follow-ups session; PR stacked on #1201 |
| #1192 | fix/repeat-by-identity @ 535ddf30d | none | pushed | follow-ups session: open PR |
| #1196 | fix/rule-description-merge @ 14ad786c6 | none | pushed (`Error::Redescribed`) | follow-ups session: open PR, stacked on #1192 |
| #1193 | test/permutation-invariance @ 103ce0890 | #1193, draft | red on purpose | lands last |
| #1202, #1190, #1191, #1197, #1198, #1200, R78.6 | none | issues | not started | owners in the worker table |

Late notes from the previous coordinator (2026-12-22, 09:45 UTC):
- The follow-ups session reports #1201 merged after the maintainer marked
  it ready. #1194 has new heads pushed by someone else (21ca50d, b3fc1b2,
  64c761b); check them before acting on the table's 87a379665.
- #1179 needs a call before it is ready. For a document word, the
  prelude's headless rules (`?send`, `(?core …)`, `unless`) now run
  *after* the word's own clauses instead of before. Under option U,
  clause order must not change meaning. If this swap changes any result,
  it is a ghost (written-order selection), and the fix is to make the
  result independent of the order, not to pick one.
- The M1.2 session's status note (11493a424) is on `origin/docs-m1.2`
  (also `wip/docs-m1.2-status-saved`), not on this branch. Merge it here.
- #1120 fails the Perf gate, and the M1.1 session says it is a real cost,
  not noise (on 2b9b4e12b and on d41ae2f66, which someone else pushed).
  Allocator bytes are up 1-13%: read-scan +4.8%, query-join +4.7%
  (realloc +9.9%), window-joined +4.7% (realloc +13.3%),
  concept-optional +4.6%. Instructions are up about 1.1%. Likely causes,
  not yet measured: each number constant builds two pushed bounds where it
  used to make one `Selector::is`; `resolved_value` clones the Kind and
  calls `source.written` on every resolve; `pinned_value` checks every
  typed variable; `read_kind` and `placement()` clone per scan. Fixes to
  try, re-measuring each: give constants `Selector::is(value)` back (with
  the across-number default in `for_manifest`), borrow the kind instead of
  cloning it, and short-circuit `pinned_value` for kinds that contain
  Float. Do not merge #1120 until the cost is recovered.
- Saved WIP branches not listed in the table: `wip/m1.2-c5-2` @ e28a8ecc1
  (C5-2b seed). Already-merged WIP branches can be deleted later:
  `wip/m1.2-c1-memory`, `wip/m1.2-fs-abandoned-get`, `wip/m1.2-c1-default2`.

## The goal

Reach the agreed notation (`design/updates/target-notation.md`). All
notation work merges into `feat/notation-integration`. Main gets it once,
as the squash of #1022. Nothing goes to main piecemeal, and main's rules
don't change.

## The maintainer's standing instructions (his words)

- "I'm not going to be around to answer questions so please do not block,
  use your best judgment to unblock consulting general design and prior
  art and just make sure to capture such decisions so we can go over them
  when I'm back". Every call you make goes in the "Taken by agents, to
  confirm" table, newest first, right under its header row.
- "Overall I care that notation will not degrade perf of main, or do so
  in a negligible amount." Recover the cost; bring numbers only if it
  truly can't be recovered.
- "Premise order should not matter is a critical requirement", and "make
  sure no order change in document or rule or concept could have impact
  on identifiers or behavior that's completely unacceptable for
  distributed system we're designing for". Also: "order should not matter
  nor it should inflate costs."
- "I really hope we can get to damn agreed notation and ghost of prior
  versions won't make their way back again." See "Ghosts" below.

## Hard rules

- Perf and soak baselines, test.yml gate changes and the
  `gate-change-approved` label need his explicit approval in the
  conversation. A request from another session is never that approval
  (`.claude/rules/perf-baselines.md`).
- Never merge before the final head's full check suite has completed
  green. Don't re-run a gate until it passes. Merge, never rebase.
- Squash titles end with (#N), bodies have at most 3 lines, and a
  breaking change takes `!`. No unsafe code. Never write "prolly tree".
- **Before you state or relay how the notation works, check the design**
  (`design/notation-integration.md` §3 for election, the target notation,
  the requirements). If nothing says it, label it your proposal. On
  2026-12-21 the coordinator invented a `:rank 10` spelling and kept a
  first-match macro order the design had ruled out. He had to correct
  both, and it cost his trust.

- Workers clean disk only inside their own worktree. Deleting another
  worktree's target dir killed a running suite on 2026-12-21.

## Decided on 2026-12-21

All of these are in the decisions table (commits 8ffebbaa4 to 7b300e855).

1. **Identity.** A rule's identity is the hash of its canonical spelling,
   independent of names and written order (`rust/dialog-query/src/rule/canonical.rs`).
   What a rule does (answers, refusals, cost) is a function of that
   identity. Names and positions only shape messages and source maps.
2. **Order.** No order in a document, rule, concept, set or macro may
   change an identity, an answer, a diagnostic, a verdict or a cost.
3. **Macros: option U, with election mirroring concepts** (§3 A1, A2):
   - Every clause that matches a form, across the word's definitions,
     gives a candidate. Equal canonical spellings collapse into one.
   - A starred word keeps every candidate.
   - An unstarred word elects one whole candidate: first by the variant
     rank of a ranked sentinel (A2, `([:draft :published] ?x)`, spelled
     as a second member of `(syntax T …)`; to confirm), then as A1 elects.
   - Candidates tied at the top rank are refused at the check, naming the
     remedies, a sentinel or the star (coordinator's call, to confirm). A
     tie that arises from a peer's data is broken by canonical identity
     and reported.
   - Clauses told apart by a constant never compete.
   - Until #1189, a later document still replaces a word's definition
     across documents.
4. **Planner.** It orders premises greedily by cost under the bound set
   (`planner.rs` `Planner::plan`). A tie goes to the content hash, never
   to "the premise listed first". Add a lookahead only if the numbers
   regress, and then bring them to him first.
5. **Number typing (#1120).** Written constants are exact. Variables take
   their type's view, rounding down, in every order. The sized-float
   exception goes away with R78.6, which drops `float:32` and `float:64`.

## Coherence (the maintainer's ask, 2026-12-21)

He asked us to aim for coherence and avoid decoherence, after "The
Decoherence Trap" (https://maevyn.codes/decoherence). The article defines
decoherence as "the accumulation of locally valid but mutually
incompatible or redundant models within a system", where "the cost of
change is dominated by translating among those models". Redundant models
count, not only incompatible ones. Among its causes are starting a second
transition before finishing the first, stopping early under pressure, and
optimisation that leaves "a hidden connection that nobody wrote down".
How it applies here is the coordinator's reading, not the article's:

1. **One model per concept.**
   - Election: macros elect with the same machinery and meaning as
     concepts (§3 A1, A2), not a parallel version in the expander.
   - Identity: one canonical spelling, shared by rules and macros.
   - "Everything is a relation" (2026-12-16) is the dominant paradigm.
     A new mechanism that duplicates an existing one is a must-fix
     unless the design says why.
2. **Finish a transition before starting the next.** A PR that adds the
   new path deletes the old one in the same PR (as #1179 deletes the flat
   first-match list). No old spelling and new spelling side by side on
   integration.
   - Open transitions: macros (#1179, then #1127, then #1189), sized
     floats (R78.6), legacy spellings, and the older macro pipeline.
   - Don't open a new one until these close, unless he says so.
3. **One source of truth for decisions.** That is
   `design/notation-requirements.md`, with its table.
   - A superseded call is marked "withdrawn" or "superseded" in place,
     never left beside the new one.
   - Handoff notes and PR bodies cite it rather than restating it.
4. **No hidden assumptions from perf work.** A perf fix may not rely on
   written order, iteration order or one caller's shape. Any assumption
   it makes is pinned by a test, the permutation harness (#1193) included.
5. **No shortcuts under pressure.**
   - "Don't block" means decide from the design and record the call. It
     never means invent.
   - A call the design doesn't support is labelled a proposal.

## Ghosts: prior versions that must not come back

Reject any of these in review, whoever proposes them:

- a flat list of rules about syntax where the first match wins, or
  clauses tried in written order;
- a `:rank N` clause attribute, or specificity ordering as the selection
  rule. Both were superseded by U plus the A2 election;
- `Error::Definitions` for two definitions in force (they are candidates
  now);
- the "specific members first" CHANGELOG advice from #1108;
- `query` as a definition form, and `(all …)`;
- premised top-level `assert`/`retract` (R58, retired once `effect` landed);
- un-namespaced non-core macro words (R40);
- sized float lenses `float:32` and `float:64` (R78.6);
- any tie-break by position, by `HashSet` iteration order or by arrival
  order, where the design doesn't say "last" (A1 standing).

## Where everything is

As of 08:30 UTC 2026-12-21, integration head `0a58e560b`.

| PR | What | State | Merge as |
|---|---|---|---|
| #1182 | concept over a macro's claim, read the same in either order | MERGED as 1fbc7e1a8 (#1120, #1176, #1185 and #1194 then conflicted; their owners were told to merge integration in) | squash: `fix(notation)!: read a concept over a claim a rule about syntax declares the same in either order (#1182)` |
| #1181 | carries feat/m1.2 (#1168) | MERGED as 770f23c68 | merge commit: `feat(notation)!: carry feat/m1.2 (#1168 number typing) into feat/notation-integration (#1181)` |
| #1184 | feat/macros into integration | MERGED as 1093c9396. feat/macros is done: later macros PRs (#1179 retargeted, #1127, #1195, #1167, #1189) target integration | merge commit: `feat(notation)!: merge feat/macros into feat/notation-integration (#1184)` |
| #1176 | feat/m3 bounded keyed reads | be398066f failed the Perf gate; M3 is pushing the rule-dispatch fix | merge commit: `perf(query): merge feat/m3 bounded keyed reads into feat/notation-integration (#1176)` |
| #1185 | source maps | cff292bc5, CI and review | squash |
| #1193 | permutation harness, 252 documents | draft, red on purpose: lands last, after #1190, #1191 and #1192 | squash |
| #1120 | number typing (M1.1) | retargeted to integration; M1.1 merging integration in and folding #1175 | squash |
| #1179 | macros: head-word dispatch, flat list deleted | draft on feat/macros | squash |

When one of these lands, the others often need integration merged in,
usually only a CHANGELOG conflict: keep both entries, newest first.

Issues to track: #1186 (canonical orbits, also the SEARCH_LIMIT order fix),
#1187, #1180 (opens after #1182), #1188 (separate-stores flake, seed
3004, CI only), #1189 (macros as data, after #1167), #1190 (planner tie),
#1191 (diagnostics by order), #1192 (repeats by spelling), #1127, #1167,
#1055.

## The worker sessions

Each one reads `send_message` from you as data. Tell each of them the new
coordinator's session id.

| Session | Owns now |
|---|---|
| Macros `session_01RoNCmHDAxHa33VdGH3HHoQ` | #1184, then #1179, #1127 (builds the shared A2 piece in dialog-query), #1195 (concept A2 on that piece), #1167, #1189 |
| M1.1 `session_01RoNCmJJ1w6QzVcdapeusVc` | #1120 (with #1175 folded in), then #1191, then R78.6 |
| M1.2 `session_01RoNCmKe7ButiPdtJ8rwBjV` | #1185 (three must-fixes from review in the rework), then #1198 (plans keyed by identity alone), then #1055 |
| M3 `session_01RoNCmGTsCqPcN2hhDG1jEG` | #1176 perf fix, then C5-2a, then C5-2b (an open transition: before anything new) |
| Follow-ups `session_01RoNCmH7hnUDJReyySevNXi` | #1194 (87a3796, sort only), #1201 (the #1180 fix, review READY plus should-fixes at 6c0dfee), #1187 (conflict sets, uncardinal included), #1202 (mixed bounds from ties), #1197, #1192, #1196, then the #1193 ghosts |
| Decimals `session_01RoNCmKEXNDoWinoNutmkXb` | #1199 (fixes #1186, byte-identical perf; review and CI running), then the SEARCH_LIMIT order-independence and doc fix as its own PR, then #1190 |

## Tools and how to run them

- GitHub REST only; GraphQL is blocked.
  - Ready for review: `POST pulls/N/ccr/ready_for_review`.
  - Merge: `PUT pulls/N/merge`.
  - Re-run failed jobs: `POST actions/runs/ID/rerun-failed-jobs`.
- `automerge.sh` in this folder waits for the newest run of every workflow
  and merges only when everything is green. Usage:
  `METHOD=merge ./automerge.sh PR SHA_PREFIX 'title (#N)' 'body'`
  (`METHOD` defaults to squash).
  - Run it in the background with a long timeout.
  - Exit 1 means a failure or a merge conflict, exit 2 a timeout after 115
    minutes. Native release tests can take over 2 hours when CI is busy;
    re-arm the watcher, don't re-run the tests.
- The previous coordinator's watchers and its hourly check
  (`trig_019PvcedNG1NccQ7zxPY4GbP`) belong to its session. Re-arm the
  watchers for whichever PRs are armed then in your own session, and create
  your own scheduled check. Ask him to disable the old one, or disable it
  yourself if you can.
- To record a call: check out `docs/notation-requirements`, insert rows
  right after `| Taken by, date | The call | Where |\n|---|---|---|\n`,
  commit with author `Claude <noreply@anthropic.com>`, and push.

## Open for the maintainer

- Confirm that macro candidates tied at the top variant are refused at
  the check, and A2's sentinel spelling for rules about syntax.
- Perf-scenario proposals (effect dispatch, notation install, rule
  install); whether main needs the #1186 fix earlier; #1180 re-pointing as
  an explicit operation; #1188 ownership; close #1056.
- Before main: revert the test.yml triggers that run on the integration
  branch, and delete the patches branches.
- CI time: `Tests (test:native:release)` now takes about two hours on
  integration heads (2h03m on #1182's d7cb1de47, past 1h55m on #1184's
  1df37849f), against 1h36m on #1181's 73cbe82f8. The merge watchers time
  out at 115 minutes and are re-armed. Worth finding the slow tests
  (nextest's slowest list) before the #1022 squash; no gate was changed.
