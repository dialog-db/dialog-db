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
