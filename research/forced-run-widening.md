# The cost of forced-run widening

**Status: Evaluating.** Two changes are built and measured against main
(branch merge written as one batch per window; a batch's edits landed
in one pass); not in a pull request. The record of the runs is the
[journal](forced-run-widening/journal.md).

Found as a side result of `research/split-value-index` (journal entry
"2026-12-08 — commit-succeed and main's replay in transaction-reads"), on
a main that predates
[dialog-db/dialog-db#986](https://github.com/dialog-db/dialog-db/pull/986).

## The mechanism

A leaf frame (the entries between two cuts the weight coin draws) heavier
than the frame ceiling, `frame_ceiling_factor × max_segment` (3 × 64 KiB
by default), is force-split at anchors elected over the whole frame
(`cap::frame_cut_positions`, `choose_cuts` in
`rust/dialog-search-tree/src/distribution.rs`). The same holds for a
vetoed stretch over `max_segment` (`cap::forced_cut_positions`). The
pieces of such a run are joined by forced separators, longer than
`max_separator`. Because the anchors are a function of the whole run, an
edit that changes the membership of any piece goes through
`merge_forced_run` and `reshape_path`
(`rust/dialog-search-tree/src/tree/transient.rs`): the run is merged
back into one segment and re-cut whole, unless `forced_run_quiet` proves
the plan unchanged, which also streams the whole run.

## What main is today, before measuring

This topic starts from main at `625cb31`, which landed
[#986](https://github.com/dialog-db/dialog-db/pull/986) the same day:
`TransientTree::replay` hands each edit the edits after it, and the edits
that land strictly inside one run are taken into it (`take_run_edits`)
so the run is merged and re-cut once per batch. #986 pins this with
merge and re-cut counts (`it_reshapes_a_run_once_for_a_batch_of_edits_on_it`)
and byte identity against one edit at a time
(`it_replays_a_batch_as_its_edits_one_at_a_time`). Read from the code,
not measured:

- A commit's flush goes through `hitchhiker::replay_ops` →
  `TransientTree::replay`, so it is batched.
- `TransientTree::integrate` (a branch merge, `branch/merge.rs`) and
  `dialog-corpus`'s `record` still call `insert`/`delete` once per edit,
  so they take the path the split-value-index measurement saw.
- Counts are not cost. A taken edit is landed with a `Vec` insert into
  the merged run, and each one checks the run's terminal cut; neither is
  constant in the run's length. Whether the batch is O(L + n) in
  instructions is not known.
- Across commits nothing can be batched: a commit of one edit into a run
  of length L pays O(L) by construction.

## The question

How does the cost of an edit into a force-split run scale with the run's
length L and the number of edits n, on each path main has (one commit,
one edit at a time, one commit per edit); how often do edits land in such
runs on realistic data; and is any of the remaining cost avoidable
without changing the tree's shape?

## The hypothesis

1. One edit at a time (`insert` in a loop, the `integrate` path) costs
   a + b·n·L: quadratic in edits per run, as the split-value-index
   finding inferred.
2. `replay` (the commit path since #986) costs a + b·L + c·n, with any
   n·L term (the `Vec` inserts) too small to matter at real sizes.
3. Frequency is not rare. Under independent coins a frame's weight is
   roughly exponential with mean `max_segment`, so a frame exceeds 3 ×
   `max_segment` with probability e⁻³ ≈ 5%, and such frames hold
   (1 + 3)·e⁻³ ≈ 20% of the entries. Small datasets (the catalog's) see
   a handful of frames per region, so whether they hit one is chance,
   which is what the salts showed. Dialog's key shapes (shared prefixes)
   could make it likelier through vetoed stretches, but only where keys
   agree on their first `max_separator` (512) bytes.
4. Re-deriving the run per commit is inherent to the anchor election
   (global hash minimum over the run, recursive bisection by weight), but
   re-deriving it per edit within one batch is not, and `integrate` can
   be batched the way #986 batched `replay`.

## What it is measured against

Main at `625cb31`, on one fixed synthetic dataset (a seeded key set with
one forced run of controlled length, described in the journal) and on
the `dialog-perf` catalog scenarios, unsalted and salted.

## Success and failure

Written before any measurement in this topic.

- **Scaling is established** when, for each path, instructions over a
  grid of at least four L and four n values fit a model of the form
  a + b·L + c·n + d·n·L with R² ≥ 0.98, and the report names which terms
  carry the cost. "Quadratic" means the d·n·L term carries more than half
  the instructions at the grid's largest point.
- **Success (worth a change):** either
  - a path main uses for real writes (`replay`, `integrate`, the corpus
    `record`) is quadratic by the definition above, and a change makes
    it O(L + n) with a tree byte-identical to main's under a property test
    over random edit batches; or
  - a single edit into a forced run costs at least 3× the same edit into
    an ordinary leaf of the same tree, and forced runs hold at least 5% of
    entries on realistic data (catalog datasets at their largest size, and
    at least three salts).
- **Failure (not worth pursuing):** `replay` is not quadratic (d·n·L under
  10% of instructions at the largest grid point), and either forced runs
  hold under 5% of entries on the catalog datasets and salts, or a single
  edit into one costs under 2× an ordinary leaf's.
- **The middle:** a single-edit ratio between 2× and 3× with forced runs
  common, or a quadratic path that only tooling uses. The maintainer
  weighs it on the numbers.

## Questions, in order

1. Is it real at the scale that matters: cost against L and n, per path.
2. How often: share of frames and of entries in forced runs, on the
   independent-coin model and measured on the catalog's datasets, salted
   and unsalted, and whether dialog's key shapes correlate the coins.
3. Is it inherent: what of the per-edit cost a batch can avoid with the
   same tree, and what of the per-commit cost it cannot.
