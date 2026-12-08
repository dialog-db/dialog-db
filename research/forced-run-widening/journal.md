# The cost of forced-run widening: journal

## Where things stand

**Exploring.** The bars are written ([topic](../forced-run-widening.md));
nothing is measured yet.

## Datasets

None yet.

## 2026-12-08 — the bars, and what main already does

**Question.** What is left of the finding on today's main?

**Method.** Read the code at `625cb31`. Nothing measured.

**Results.** Inferred from the code: main landed #986 between the
split-value-index measurement (on `db99309`) and this topic. A commit's
flush replays its ops through `TransientTree::replay`, which takes the
edits that land strictly inside one force-split run into a single merge
and re-cut. Not batched: `TransientTree::integrate` (branch merge) and
`dialog-corpus`'s `record`, which call `insert` per edit. The topic's
bars were written with this known and before any number.

**Decision.** Measure three paths, not one: an edit at a time, `replay`,
and a commit per edit.
