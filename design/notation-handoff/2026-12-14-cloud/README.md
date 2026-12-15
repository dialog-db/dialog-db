# Milestone 1 handoff, 2026-12-14: moving the work to a cloud environment

Read this first, then `design/notation-requirements.md` ("Milestone 1", 18 criteria), then the three state
files beside this one. Everything named here is pushed to `origin`; nothing needed lives only on a laptop.

## The job

Ship the dialog notation and switch tonk to it. Right now: milestone 1 = pull request #1025
(`feat/layered-todo-m1`, draft, base `feat/notation-integration` = #1022). It is met when, on one commit,
every one of the 18 criteria passes a check run by someone who did not write the change, every pull request
check is green, the demo runs, and the maintainer has run the demo. The maintainer rejected scope cuts: all
18 stand.

## How the maintainer wants it run (decided 2026-12-14)

- **Land in slices.** Merge each branch into the milestone branch as soon as its own criteria pass an
  independent review and its checks are green. Do not hold everything for one final head. A combined review
  still happens before milestone 1 is called met.
- **Bound each review** to the slice's criteria and to regressions the slice introduced. Anything else it
  finds is filed and scheduled, not added to the round. Whether a pre-existing bug is fixed on `main` or on
  the integration branch is the supervisor's call: whatever gets there sooner.
- **Commit the reviewer's probes as tests before a fix round**, so the fixer runs them. Every first-round fix
  so far failed its review because the fixer patched the seed, not the class.
- **Do not accept defects to go faster.** Do not decide design rules yourself: bring the maintainer a
  concrete case, the trade-offs per option and a recommendation, as one list.
- **No `unsafe`.** New code is safe Rust (`.claude/rules/no-unsafe.md`, pull request #1031). A design that
  seems to need it goes to the maintainer. Reviewers treat any added `unsafe` as a must-fix. Raise any new
  kind of risk (unsafe, a new dependency, a stored-format change) the first time it appears.
- **Few workers at once**, serial per dependency chain. Model per job: the strongest model for concurrency,
  merge and final combined review; a mid model for ordinary builds and per-branch reviews; a small one for
  mechanical ports.
- **Merge authority.** The supervisor merges a pull request that has a clean independent review, a fully
  green check suite on its final head and is on the plan. Maintainer only: perf and soak baselines,
  tolerances, the gate workflow, the `gate-change-approved` label, releases and tags, and unanswered design
  questions. A worker's report is not a review. Never merge on green alone.
- Repository rules in `.claude/rules/` apply as written (commit signing never disabled; squash messages
  short; changelog under `## Unreleased`; breaking marked `!`; `cargo fmt --all` and clippy
  `--all --all-targets --all-features -D warnings` before done; no force-push; never weaken, narrow, ignore
  or delete a test to get green). Commit messages carry no AI attribution trailer (a hook rejects it); pull
  request bodies end with the Claude Code line. Dialog sources never say `tonk`. Do not use the word
  "kernel" for notation internals.

## Branches

| Branch | Head | State |
|---|---|---|
| `feat/notation-integration` (#1022) | 5d49c328c | integration base, `main` merged in (#1030) |
| `feat/layered-todo-m1` (#1025) | 8b4d2945c | checks 14/14 green; review NOT READY (layers) |
| `wip/m1-layer-fixes-3` | 7a3ec45a3 | layer fix round 3 on 8b4d2945c; unreviewed; see `layer-fix-round-3.md` |
| `feat/m1-keyed-read` | 042b7cb2b | review READY then WITHDRAWN: its scheduler uses `unsafe` |
| `wip/m1-safe-nesting` | 320a7cf4d | safe scheduler on 042b7cb2b; unfinished, unreviewed; see `safe-nesting.md` |
| `feat/m1-legacy-removal` | aee5b96bf | review NOT READY |
| `wip/m1-legacy-fixes-3` | 0524c4b83 | fixes plus the number ruling on aee5b96bf; unreviewed; see `legacy-number-ruling.md` |
| `wip/m1-port-a-cloud` | 7f05b0412 | ports (package A), unfinished transfer from the owning thread; see `ports.md`. Supersedes `feat/m1-port-a` b0a300b58; includes `feat/m1-port-b` 699fdd038 |
| `wip/m1-review-probes` | dc31dbbe1 | reviewers' probes and logs under `review-probes/`; never merge |
| `chore/no-unsafe-rule` (#1031) | 1dc776938 | the no-unsafe rule and `unsafe_code` lints for every crate; checks were running |
| `docs/notation-requirements` | this branch | requirements, briefs, this handoff |
| `design/updates` | 115e2bc82 | the design AFTER milestone 1; build none of it now |

## Next steps, in order

Each slice is: finish verification, independent review bounded as above, fix, merge into
`feat/layered-todo-m1`.

1. **#1031.** When its checks are green, squash-merge to `main`. Then add `unsafe_code = "forbid"` to
   `dialog-notation` and `dialog-html` on the integration branch (they are not on `main`).
2. **Layers** (`wip/m1-layer-fixes-3`). Run what the worker did not: the notation/query/html suite, the wasm
   check of `dialog-repository`, the generator ranges listed in its file, seed 30809. Then review. Scope of
   the review: MF1 (a layer tree whose interior block is on no remote must not fail sync or commits; push
   carries the trees it points at), MF2 (a peer's sole unreadable claim must not refuse the victim's writes),
   and the retraction behaviour the worker decided on its own. Two things need the maintainer, see below.
3. **Legacy removal** (`wip/m1-legacy-fixes-3`). Run both suites on 0524c4b83, review, fast-forward
   `feat/m1-legacy-removal`, tell the port thread its new head.
4. **Keyed read** (`wip/m1-safe-nesting`). Follow "Left to do" in its file. It claims zero `unsafe` and no
   public signature change; neither is verified. The Perf gate must see it (one `Arc` per rooted descent, two
   mutex lock pairs per nested poll). Then re-review the whole of keyed-read on the new head, merge
   keyed-read into legacy-removal, and fix A-M1/A-M2 and the pa1/pa2/pa7 tests there.
5. **Ports** (`wip/m1-port-a-cloud`; criterion 9 on `feat/m1-notation-complete`, not started). Nobody else
   is working on them now: finish A's stop 1 from `ports.md`, then start B from it. Review
   their heads independently: the old-to-new assertion table for `it_gives_what_a_document_declares_as_data`,
   the `:todo/fake2*` row now `Error::Uncardinal`, the runtime refusal of a stored deduction concluding into
   a channel (in `rules/error.rs::judge`, reported through `dialog.rule/invalid` and `dialog.rule/error`),
   and the declaration's index and optional span. Watch the merge conflict between aee5b96bf's feature gating
   and e9e26cf5f (keep `answer_folds` ungated, `Query::said` gated).
6. Remove the older notation pipeline (criterion 4a) once the ports have landed.
7. Criterion 15 / R39: `is_reserved` admits six `dialog.` prefixes.
8. Combined review of the merged head by the strongest model (criterion 16), green final head, pull request
   body with known gaps, demo, maintainer runs the demo.

## Decisions waiting on the maintainer

Bring these as one list with a recommendation each.

1. **Layers: recovering own notes after a cold open.** After a plain `Branch::pull` superseded the replica's
   own claim with one it cannot read, nothing records the last revision it read. Fix needs a local, unsynced,
   per-layer record: a stored-format addition. Recommend: build it, since without it R2 ("never stops it
   reading") has a hole.
2. **Layers: a retraction against a tree that cannot be read through** is refused once with
   `VersionMismatch` and becomes a no-op on rerun; a tombstone against unread content is not expressible.
   Decide whether that is acceptable for milestone 1.
3. **Numbers: three readings** in `legacy-number-ruling.md` ("disagree" = not contained; an inexact written
   number is a compile error; `math/sum` with a literal `1.0` is a float).
4. **Named/keyed union.** Not built: acceptance test 3 is refused by `ShapeError::Undetermined` (the
   maintainer's rule of 2026-12-13) and the design has gaps. Tests 1 and 2 are pre-existing wrong answers.
   Supervisor recommended deferring past milestone 1 as a recorded known gap; the maintainer does not want
   defects accepted, so this needs his explicit answer.
5. **Complete cycle analysis (c)** is already deferred and recorded as a known gap.
6. **Scan defect on `main`** (`rust/dialog-search-tree/src/tree/transient.rs:685`): fix as its own pull
   request to `main`. Supervisor's call now; just do it.
7. `learned` keeps four keys: with more than four live keys a read reruns up to 17 times, answers right.
8. Older: M3 set type, map gather, `_` as a retract head value, C30, #994 A/B, #1010 (not to be merged before
   the maintainer reviews Call 7), reserved `dialog.*` scope, a view root dropping optional-variable rows, a
   recursive list-building concept set aside wrongly.

## Rulings already given (do not reopen)

- **Command contract for milestone 1** (2026-12-14; the written forms are the contract, the expansion is
  provisional): declare `(command (:todo/create {:title text}) :app.todo/create)`, the `:in <layer>` variant
  stays; a handler sends `(:todo/create {:title ?t})` and never names a layer; a rule receives
  `(?invocation :todo/create {:title ?t})` or `(_ :todo/create {...})`; an inductive rule's assert may say
  `:in channel:outbox`. The handler check (`Claim::in_channel`) is unchanged. No named-channel declaration.
- **Numbers:** one band; two disagreeing annotations are a compile error.
- **`any`:** a variable read from an `any` relation and sent into a field of type T is narrowed to T.
- **Compatibility** only back to v0.5.0; no legacy form is kept.
- **After milestone 1:** see the next section. Build none of it now.

## Decided for AFTER milestone 1 (relayed by thread thr_c4retia4dz, 2026-12-14)

Source: `design/updates/journal.md` on `origin/design/updates` (head 115e2bc82), the entries dated 2026-12-13
and 2026-12-14, the last one above all. Read them in full before building any of this; the previous
supervisor had only the relay and the last entry. The supervisor owns this follow-up: thr_c4retia4dz is at
its usage limit. Milestone 1 is NOT ported to it unless the maintainer says so.

Settled by the maintainer:
- **Where a fact is read and written.** No mark reads and writes memory. `!` reads and writes `:channel`:
  `(:todo/toggle! {...})` is that fact asserted into, or read from, the channel, and a `!` fact takes no
  `:in`. Any other layer or channel is named with an explicit `:in`. Other channels are reached with
  `(assert (:mail/send {}) :in channel:outbox)`, and routing can be done by rules. The channel stays a thing.
- **This differs from milestone 1**, where a rule reads a command with no mark because the command's
  declaration carries the channel. Milestone 1 keeps its contract (see "Rulings already given").
- **No runtime errors for a layer/channel mix-up**: `:in ?layer` is bound from data, so no check can tell a
  layer from a channel, and he rejected refusing it at runtime as against the general policy.
- **Invocation entity, for now:** the attribute's identifier plus the payload. Adding the revision is a later
  question; a handler can carry it in the payload.
- **The star stays** as it is today (unstarred is one elected value, starred is many). The election is to be
  made visible in the docs and through a starred read of the candidates.
- **A concept need not have its own claim**; it may be inferred.
- **The type is part of the attribute.** Two types under one name are two attributes, not a conflict. Where a
  read is ambiguous the compiler rejects it and lists the options, and the compiled form inlines the choice
  so forms added later have no effect. A document may have no declaration of its own, so resolution comes
  from the database. Consequence: the set-aside `QuarantineReason::Unlike` (built this week) goes away after
  milestone 1, and resolution by fit (`Relations::fitting`) becomes resolution by declaration.
- **"Macros as data"** starts only after milestone 1 is met.

Proposed by the maintainer, NOT decided:
- Dropping `command` altogether in favour of claims plus `!`.
- Whether a claim should declare a layer at all; whether channel and session are still worth telling apart;
  whether layer types become lifecycles or modalities.
- Defaults: he thinks many is the right default for claims and one for concepts, and is uneasy that people
  will omit the star without realising an election happens. A star-less design was considered and set aside
  because it leaves the write ambiguous.

Not verified in the code by anyone: what an unmarked read covers today.

## Commands

- Suites: `cargo test -p dialog-notation -p dialog-query -p dialog-html --all-features --no-fail-fast` and
  `cargo test -p dialog-repository --features helpers,integration-tests --no-fail-fast`.
- CI also runs `cargo rustc --locked -p dialog-notation --lib --no-default-features --features markup -- -D warnings`.
- Fetch every branch: `git fetch origin '+refs/heads/*:refs/remotes/origin/*'`. Push explicit refspecs,
  fast-forward only.

## What did not move

The supervisor's decision log (Calls 1 to 46) and raw worker transcripts stay on the maintainer's machine in
the thread's storage. This file and the three state files carry what a successor needs from them.
