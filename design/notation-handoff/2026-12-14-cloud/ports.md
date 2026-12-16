# Ports (package A) and criterion 9 (package B): state from the owning thread (unreviewed)

Reported by thread thr_hku9z8bfy5 on 2026-12-14. Branch `wip/m1-port-a-cloud`, head 7f05b0412. A signed
work-in-progress transfer: NOT its stop 1 and NOT a merge candidate. No independent review, no full pre-push
gate. Package B (`feat/m1-notation-complete`) has no changes or commits: create it from the completed stop-1
head of A.

## What the branch holds

Every local edit of package A; the signed repository fix 198f2784d; merges of port-b 699fdd038,
legacy-removal 3117f8b2e and the milestone branch at a5676849b. Both of those merged heads are OLDER than
the current ones: legacy-removal is at aee5b96bf (fixes at `wip/m1-legacy-fixes-3` 0524c4b83) and the
milestone branch is at 8b4d2945c (fixes at `wip/m1-layer-fixes-3` 7a3ec45a3). Expect merge work, including
the known conflict between aee5b96bf's feature gating and e9e26cf5f (keep `answer_folds` ungated,
`Query::said` gated).

## What ran

- Passed: two peer-pull channel-conclusion tests on volatile and filesystem (default and named channels, both
  diagnostic surfaces, ordinary commit/read, empty arrivals); core-form 5/5; election 35/35; parse 17/17
  including fixture round trips; the multi-claim source-mapping test; formatting and `git diff --check`.
- Command filter 6/9. Failing: both alias tests stop on map print order (actual `:text` then `:list`,
  expected `:list` then `:text`) before their later assertions; the counter warning test expected one
  warning and got zero.
- An earlier full notation build hit an in-progress source/library mismatch and did not complete.

## Remaining for A's stop 1

- R9 validation and tests; R10 exact warning; R11 written diagnostics.
- Notebook cardinality and explicit-premise audit.
- Declaration whole-value assertions, the old-to-new table, and the inline optional / keyed / described
  concept cases. The declaration code is partial: check it does not refuse valid concepts while building
  metadata.
- A5 answer printing; review the changed refusal coverage; run all gates.
- R8 is on hold until the layer fixes land. The 4c ports, `not_accepted.rs` and package B remain.

## Rulings the supervisor gave this thread (check them in review)

- A stored deduction concluding into a channel is refused at runtime in `rules/error.rs::judge`, reported
  through `dialog.rule/invalid` and `dialog.rule/error`, keyed on the head fact's layer (default or named);
  stay out of `branch/session.rs`.
- A declaration always carries its original top-level index, plus an optional span (`None` for
  `check_trees`, `check.rs:191`).
- `it_gives_what_a_document_declares_as_data` is replaced by exact whole-value expectations plus an
  old-to-new assertion table; the fixture `todo.clj` is not edited.
- No named-channel declaration for milestone 1. The `:todo/fake2*` row is now `Error::Uncardinal`.

## Commands a host serves (answered 2026-12-16)

The question asked: the check warns "no rule reads this command" when a document sends a command no rule
reads. A host may serve the command itself, in Rust: for example `(assert (:mail/send! {:to "a@b.org" :body
"hi"}))` sent by email from the host, or tonk's commands with Rust handlers. The warning is already silent
for sends from view handlers, but a top-level send of a host-served command still warns. Options:
- (a) hosts declare the commands they serve to the analyzer;
- (b) drop the warning;
- (c) keep it as is.

The supervisor recommended (a).

The maintainer, verbatim: "A makes sense"

To build in port A's next round: a host declares the commands it serves to the `Analyzer`, and the warning
fires only for a command neither a rule nor the host reads. The same question returns after milestone 1,
when `command` gives way to claims asserted on a channel.

## Answered by the maintainer (2026-12-16)

- **F3, the name a refusal gives a variable layer:** option (b). A
  refusal of a stored or laid rule names the variable as the stored rule
  spells it (`?~1`). The four reviewer probes expect that name and keep
  every other check. Their words: "We can do sourcemap after". The
  written name comes back with the source map of a definition, designed
  2026-11-19 and built on `wip/engine-fold` but never merged. It lands
  after milestone 1.
- **Folds, a stored rule concluding a fold's helper relation
  `dialog.n.f.<h>`:** deferred to the definitions work after milestone 1
  and written up as dialog-db/dialog-db#1055. Their words: "Yes, but make
  sure we write it up."
- **Order of work after milestone 1, in their words:** "We also should do
  source maps only after we realign with decisions we make like ! instead
  of commands to avoid redo when we change notation stuff again."
