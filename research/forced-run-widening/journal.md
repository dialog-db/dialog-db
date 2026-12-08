# The cost of forced-run widening: journal

## Where things stand

**Evaluating.** The two changes are built on this branch and measured
against main; they are not in a pull request. Against the bars:

- Scaling: on main, branch merge (`integrate`) is quadratic (n·L term
  108% of the fitted cost at L 4,800, n 256, R² 0.997). The commit path
  (`replay`) is not quadratic since #986 (share 0.42, fit misses R²
  0.98). The branch makes `integrate` 8.8× cheaper at that point and
  drops its n·L coefficient 53×.
- Frequency: runs are not rare. About 5% of frames and 20% of entries,
  catalog and scale alike, matching the independent-coin model; no
  correlation from dialog's key shapes observed.
- A single edit into a typical run costs about 3× one into an ordinary
  leaf on main (2.97× at 1,200 entries, 3.62× at 2,400).
- Changes: `18f61ce` (a merge's window written as one batch) and
  `4279899` (a batch's edits landed in one pass); trees byte-identical,
  pinned by property tests. `commit-succeed` −28.8% unsalted; `pull-merge`
  +1.5%.
- Open: the +1.5% on `pull-merge` (the batched window widens where main
  took the quiet check); the merge path's remaining per-change read,
  about 470 K instructions, which loads and hashes a leaf on every
  `get`.

## How to reproduce

Each build is a checkout: main's numbers come from `89f6a50` (main plus
the instruments), the branch's from `4279899`.

- The harness binary: `cargo test -p dialog-search-tree --release --lib
  --no-run`, then copy the `dialog_search_tree-*` test executable it
  names. `scripts/grid.sh <binary> <out> 1200,2400,3600,4800
  1,4,16,64,256 integrate,replay run 1` (and `... 1 replay plain 1` for
  the single-edit ratio) needs valgrind; `scripts/fit.py
  <out>/points.tsv` fits it.
- The census: `cargo build --release -p dialog-perf`, then
  `scripts/census.sh target/release/perf <out> -,a,b,c` for the catalog
  and `scripts/census.sh target/release/perf <out> -,a,b,c,d
  commit-batch:5000 commit-batch:20000 commit-batch:50000` for scale;
  `scripts/census_table.py` tabulates it.
- `scripts/model.py` runs the independent-coin model.
- `scripts/charts.py results/2026-12-08 <census tsvs> main=<points>
  branch=<points>` draws the charts.

## Datasets

Nothing is exported or committed; every dataset is generated in process
from a seed, so a build and a seed name it.

- **The harness tree** (`forced_run_cost` in
  `rust/dialog-search-tree/src/tree/transient/forced_run_cost.rs`, seed 1):
  96-byte keys, 16-byte values, default manifest (`max_segment` 65,536,
  frame ceiling 3 ×, so 196,608). 4,000 natural keys in band `0x10`, one
  frame of exactly L keys in band `0x20` (every key drawn so the coin does
  not cut after it, the last drawn so it does, and the key before the band
  cuts too), 4,000 natural keys in band `0x30`. An entry weighs 176, so
  the ceiling is 1,117 entries and L = 1,200 is just over it. The edits
  are n new band-`0x20` keys (region `run`) or n new band-`0x30` keys
  (region `plain`), drawn from their own seeded stream, sorted.
- **The catalog**: every `dialog-perf` scenario at its catalog size, the
  tree its measured phase leaves; the stuff scenarios also under
  `DIALOG_PERF_SALT` a, b, c (the same layout with other text values).
- **Scale**: `commit-batch` at 5,000, 20,000 and 50,000 entities, salts
  none, a to d.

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

## 2026-12-08 — how often: the independent-coin model

**Question.** How often should a frame be force-split, if every cut coin
is independent?

**Method.** `scripts/model.py`: the weight coin cuts after an entry of
weight w with probability w / `max_segment`, so a frame's weight is close
to exponential with mean `max_segment` (S). Closed form, and a simulation
of 100,000 frames for four entry-weight mixes. Modeled, not measured on a
tree.

**Results.**

| mix | runs / frames | entries in runs | mean run (× S) | p99 run (× S) |
|---|---|---|---|---|
| closed form | e⁻³ = 0.0498 | 4e⁻³ = 0.1991 | 4.0 | |
| fixed 176 B | 0.0493 | 0.1970 | 4.00 | 7.58 |
| fixed 400 B | 0.0488 | 0.1945 | 3.99 | 7.67 |
| uniform 100–600 B | 0.0494 | 0.1982 | 4.02 | 7.74 |
| lognormal, median 200 B | 0.0483 | 0.1947 | 4.02 | 7.73 |

**Decision.** Forced runs are not rare by construction: one frame in
twenty, holding one entry in five, about 256 KiB on average and under
about 500 KiB at the 99th percentile. The mix does not matter. A small
tree (a catalog dataset of 10 to 40 frames) holds none or a few, so
whether one of its scenarios hits one is chance; that is the salt effect
split-value-index saw.

## 2026-12-08 — how often: measured on the catalog

**Question.** Do the catalog's trees hold forced runs at the model's rate,
or do dialog's key shapes make them likelier?

**Method.** `DIALOG_PERF_RUNS=1` on every catalog scenario at its catalog
size, and the stuff scenarios under salts a, b, c
(`scripts/census.sh`, build `89f6a50`). The census walks the tree the
measured phase leaves and finds runs by their over-bound separators.
Trees two scenarios share are pooled once (`scripts/census_table.py`).

**Results.** Measured. A selection (the full table is
[`results/2026-12-08/census.md`](results/2026-12-08/census.md)):

| scenario | size | salt | frames | runs | entries in runs |
|---|---|---|---|---|---|
| commit-succeed | 500 | none | 19 | 1 | 16.1% |
| commit-succeed | 500 | a | 18 | 0 | 0 |
| commit-succeed | 500 | b | 24 | 1 | 21.3% |
| commit-succeed | 500 | c | 24 | 0 | 0 |
| read-scan | 2,000 | none | 39 | 4 | 35.8% |
| read-scan | 2,000 | a | 51 | 2 | 11.8% |
| read-scan | 2,000 | b | 54 | 1 | 6.7% |
| read-scan | 2,000 | c | 51 | 2 | 12.8% |
| pull-merge | 20,000 | none | 461 | 28 | 24.4% |
| window-constant | 30,000 | none | 726 | 41 | 21.7% |

Pooled over 42 distinct trees: 116 runs in 2,198 frames, 5.28% (standard
error 0.48%) against the model's 4.98%; 22.2% of entries against 19.9%.

**Decision.** The catalog matches the independent-coin model within one
standard error. Nothing here shows dialog's key shapes correlating the
coins: the coin reads the blake3 of the whole key, so shared prefixes do
not correlate it. The one route to correlation is the veto, which needs
neighbours agreeing on 512 bytes; with `inline_n` 4,096 that is possible
for repeated long text values under a value-first order. Inferred, not
measured: no catalog dataset has such values. The census counts a run
split across two parents (by an index-level forced cut) as two frames;
whether that happens was not checked.

## 2026-12-08 — how often: measured at scale

**Question.** Does the share converge on the model as the tree grows, and
does the salt still move it?

**Method.** The census on `commit-batch` at 5,000, 20,000 and 50,000
entities, unsalted and salts a to d (build `89f6a50`).

**Results.** Measured (full table in
[`results/2026-12-08/census.md`](results/2026-12-08/census.md)):

| size | frames (range over salts) | runs / frames | entries in runs |
|---|---|---|---|
| 5,000 | 117–137 | 3.1%–6.8% | 11.9%–31.0% |
| 20,000 | 462–529 | 3.7%–6.1% | 16.6%–24.5% |
| 50,000 | 1,166–1,273 | 4.7%–5.4% | 19.2%–21.7% |

Pooled over the 15 trees: 445 runs in 9,233 frames, 4.82% (standard error
0.22%) against the model's 4.98%; 19.6% of entries against 19.9%.

**Decision.** At 50,000 entities (400,000 entries) every salt lands on the
model: a fifth of the entries sit in force-split runs. The bar's frequency
condition ("at least 5% of entries") holds with a wide margin. What
remains for the bar is what an edit into a run costs against an edit into
an ordinary leaf.

## 2026-12-08 — what a run costs a commit on main since #986

**Question.** The split-value-index finding (981.9 M against 245.2 M) was
on a main before #986. What does a run cost `commit-succeed` now?

**Method.** Callgrind on `commit-succeed` 500, unsalted and salts a, b, c,
build `89f6a50`, collection toggled on `dialog_perf_measured`, one run
each (instruction counts are deterministic for a build and input). The
census says the unsalted and salt b trees hold a run, a and c do not.
Inclusive costs from `callgrind_annotate --inclusive=yes --tree=calling`.

**Results.** Measured, allocator included:

| salt | run in tree | instructions | `replay_ops` | `take_run_edits` |
|---|---|---|---|---|
| none | yes (807 entries) | 327.5 M | 186.1 M | 99.8 M (30.5%) |
| a | no | 280.5 M | 141.9 M | |
| b | yes (1,080 entries) | 238.3 M | 97.1 M | not listed |
| c | no | 241.1 M | 100.5 M | |

In the unsalted run, `take_run_edits` is 99.8 M, of which `land` →
`apply_to_segment` is 97.7 M, almost all of it `memcpy` (157.6 M under
`apply_to_segment` in the whole commit): each edit taken into the merged
run is a `Vec` insert or remove that moves the entries after it. 1,621
landings at about 60 K instructions each.

**Decision.** #986 took the merge and the re-cut out of the per-edit cost
but not the landing: `replay` still costs O(L) per edit taken into a run,
as an entry move, and with fact-sized entries that is 30% of this commit.
Salt b's run costs it nothing visible because its commit's edits do not
land in it. Next: land a batch's taken edits in one pass.

## 2026-12-08 — the branch merge path (`integrate`) on `pull-merge`

**Question.** `TransientTree::integrate` (a branch merge) applies one
change at a time. Does batching it the way `replay` is batched pay off on
the catalog's merge scenario?

**Method.** The change (on the worktree branch, commit message below):
`integrate` decides each change of a window against the tree as the
window found it plus the window's own decided writes (a key map), then
applies the window's writes through `replay`. Property test
`it_integrates_a_window_as_its_changes_one_at_a_time`: random change
streams (contending adds, removes of held and of absent values, repeated
keys, key and arrival order) over trees full of force-split runs under
seven manifests; the root must equal deciding and writing one change at
a time (main's algorithm, kept in the test). It passes, and fails at seed
0 when the window forgets its own decided writes (mutation). Then
`pull-merge` (20,000) under callgrind, main and this build, one run each.

**Results.** Measured. Outcome and every counter equal. Instructions:
main 1,343.6 M, batched 1,363.6 M (+1.5%). On main `reshape_path` is
4.5 M of it; batched, 15.1 M, and the window's key map 1.5 M.

**Decision.** `pull-merge`'s merge hardly writes into runs, so batching
has nothing to save there and costs 1.5%. The extra re-shape is #986's
rule: an edit with followers on its run widens it at once, where a lone
edit may pass the cheaper quiet check. Whether `integrate`'s batching is
worth it depends on merges that write many changes into one run, which
the harness measures; `pull-merge` is not one.

## 2026-12-08 — a batch's taken edits landed in one pass

**Question.** Can the edits a merged run takes land in one pass, with the
same tree, and what does that save?

**Method.** `take_run_edits` keeps the taken edits in an ordered overlay
(last outcome per key) instead of landing each with a `Vec` insert or
remove. Its checks read the run through the overlay: the run's first and
last keys cannot move under edits strictly inside it, and the cut closing
the run (`terminal_cut`) walks the run's tail backwards through the
overlay and the candidate edit. When no more edits can be taken, one
ordered merge lands them, and the piece origins are updated in one pass by
the rules `land` applies one edit at a time, in the stored run's
positions; where the batch form cannot tell (an insert later deleted), it
drops at least the pieces one at a time drops, and a dropped piece is
re-encoded to the same bytes. Commit `4279899`; the `integrate` change is
`18f61ce`.

Checks: the replay property tests (`it_replays_a_batch_as_its_edits_one_at_a_time`,
the two refusal tests, `it_reshapes_a_run_once_for_a_batch_of_edits_on_it`,
and the `integrate` one) pass, and so does the crate's whole suite (427).
Two mutations, each run against the five replay tests: the cut check
ignoring the overlay fails three of them, and piece origins never dropped
fails three. Then `commit-succeed` 500 under callgrind, four salts, main
(`89f6a50`) against the branch (`4279899`), one run each.

**Results.** Measured, allocator included:

| salt | run where the edits land | main | branch | change |
|---|---|---|---|---|
| none | yes | 327.5 M | 233.2 M | −28.8% |
| a | no run | 280.5 M | 280.7 M | +0.1% |
| b | run, edits elsewhere | 238.3 M | 237.8 M | −0.2% |
| c | no run | 241.1 M | 240.5 M | −0.2% |

`pull-merge` on the branch: 1,363.9 M, the same +1.5% over main as the
`integrate` change alone.

**Decision.** The landing was the rest of the cost: with it in one pass,
a commit whose edits land on a run costs what one whose edits do not
costs, within the spread of the salts.

## 2026-12-08 — one edit into a run against one into an ordinary leaf

**Question.** What does a single edit cost when it lands in a run, against
the same edit into an ordinary leaf of the same tree (the bar's ratio)?

**Method.** The harness's n = 1 points on main (`89f6a50`), region `run`
against region `plain`, one seed, callgrind.

**Results.** Measured (`replay`, a commit flush of one op; `single` and
`commits` are the same at n = 1):

| L (entries) | into the run | into an ordinary leaf | ratio |
|---|---|---|---|
| 1,200 | 4.39 M | 1.48 M | 2.97 |
| 2,400 | 7.95 M | 2.20 M | 3.62 |
| 4,800 | 14.47 M | 1.89 M | 7.67 |

`integrate` (the merge path, which also reads each key first): 2.45,
2.68, 5.23.

**Decision.** About 3,000 instructions per entry of the run, so the ratio
grows with L. Inferred from the model, not measured: an edit lands in a
run with probability in proportion to its length, so the run it lands in
has a size-biased mean of 4.25 × `max_segment`, 1,580 entries at this
harness's entry weight, where the ratio interpolates to about 3.2. The
bar's 3× is met, narrowly, at the run an edit typically meets; the
shortest runs sit just under it.

## 2026-12-08 — is the cost inherent?

**Question.** Which of the cost is required for canonical shape, and which
is how the edit path is wired?

**Method.** Reading the election (`cap::choose_cuts`,
`election_matches_boundaries`) and the edit path against the
measurements above. Inferred unless a number is cited.

**Results.**

- **Within one batch: not inherent, and now removed.** The shape is a
  function of the run's entries, so any order of applying a batch that
  ends at the same entries gives the same tree; the property tests show
  it for `replay` (#986) and for `integrate` (`18f61ce`). Merging the run
  once (#986) and landing its edits once (`4279899`) leaves one O(L)
  re-cut per batch per run. Measured on `commit-succeed`: −28.8%.
- **Within one merge: not inherent.** `integrate` decided and wrote one
  change at a time; deciding a window first and writing it as a batch
  gives the same decisions and tree (`18f61ce`, property test).
- **Per flush of a single edit: partly.** The election is a recursive
  bisection by prefix weight with the hash-minimal candidate winning each
  range, so an insert anywhere can move the top-level anchor (by beating
  the run's minimum) or the weight split. Deciding whether the plan
  changed needs, per piece, its weight and its best interior candidate;
  `election_matches_boundaries` already decides from exactly those. What
  costs O(L) today is computing them (`piece_summaries` streams every
  piece's entries). Kept with each piece, the quiet case would cost
  O(pieces) plus the edited piece. When the plan does change, the moved
  pieces must be re-encoded, which is inherent. Not built: summaries kept
  across commits would live in memory or in the index links, which is a
  storage question for a design topic.
- **Across commits:** the buffered (hitchhiker) tree already defers a
  commit's ops in index buffers and flushes them to leaves in batches, so
  a run pays per flush that reaches it, not per commit.

## 2026-12-08 — how cost scales with run length and edits

**Question.** Fitted against L and n, is the cost of edits into one run
quadratic (the n·L term carries more than half the cost at the largest
point), on main and on the branch?

**Method.** The harness (`forced_run_cost`), seed 1, callgrind
instructions inside `forced_run_cost_measured`, L ∈ {1,200, 2,400, 3,600,
4,800} × n ∈ {1, 4, 16, 64, 256}, paths `replay` (one commit flush of n
ops) and `integrate` (one branch merge of n changes); main `89f6a50`
(`frc-main`), branch `4279899` (`frc-branch`). Fit a + b·L + c·n + d·n·L
by least squares (`scripts/fit.py`). Points in
`results/2026-12-08/points-{main,branch}.tsv`; charts `cost-L*.svg`.

Grid change, made before these points were measured and not a bar
change: the first grid had L = 9,600 as its fourth length, but each
`integrate` point there ran over 30 minutes under callgrind, so I
replaced it with 3,600. The bar asks for at least four L values; there
are four. The killed 9,600 runs left zero-instruction rows, which the fit
skips.

**Results.** Measured, millions of instructions, main / branch:

| `replay` | n=1 | 4 | 16 | 64 | 256 |
|---|---|---|---|---|---|
| L 1,200 | 4.4 / 4.5 | 5.2 / 5.4 | 5.3 / 5.5 | 6.1 / 5.8 | 9.2 / 7.2 |
| L 2,400 | 8.0 / 7.8 | 8.9 / 9.3 | 10.5 / 10.7 | 12.0 / 11.3 | 17.2 / 13.1 |
| L 3,600 | 10.9 / 10.9 | 13.4 / 13.9 | 15.4 / 15.8 | 17.2 / 16.2 | 24.1 / 17.9 |
| L 4,800 | 14.5 / 14.5 | 17.7 / 18.5 | 20.5 / 20.9 | 22.9 / 21.5 | 31.7 / 23.6 |

| `integrate` | n=1 | 4 | 16 | 64 | 256 |
|---|---|---|---|---|---|
| L 1,200 | 5.7 / 5.8 | 9.7 / 8.6 | 17.5 / 16.3 | 61.3 / 43.6 | 247.4 / 154.4 |
| L 2,400 | 9.1 / 9.0 | 25.1 / 11.9 | 55.0 / 19.4 | 206.5 / 39.6 | 844.3 / 119.8 |
| L 3,600 | 11.6 / 11.6 | 37.2 / 17.2 | 73.7 / 26.1 | 304.4 / 50.7 | 1,226.0 / 152.7 |
| L 4,800 | 15.3 / 15.3 | 49.8 / 22.4 | 103.6 / 33.5 | 435.2 / 63.9 | 1,637.8 / 185.9 |

Fits (d in instructions per edit per entry of L; share is d·n·L over
the fitted total at L 4,800, n 256):

| build | path | b per entry | c per edit | d | R² | n·L share |
|---|---|---|---|---|---|---|
| main | `integrate` | 3,070 | −589 K | 1,474 | 0.997 | 1.08 |
| main | `replay` | 3,505 | 4.7 K | 11.0 | 0.970 | 0.42 |
| branch | `integrate` | 3,699 | 467 K | 27.8 | 0.974 | 0.20 |
| branch | `replay` | 3,641 | 4.9 K | 3.8 | 0.935 | 0.20 |

All 44 points the two builds share have equal roots, and within each
build every path agrees on the root at every (L, n).

**Against the bars.**

- Main `integrate` is quadratic by the bar's definition: R² 0.997 ≥
  0.98, n·L share 1.08 > 0.5 (a negative c makes the share exceed one).
  About 1,470 instructions per entry of the run per change: each change
  re-shapes the whole run.
- Main `replay` is not quadratic, and its fit misses the R² bar (0.970).
  Its n·L share of 0.42 is above the failure bar's 10%, so it is not a
  failure either. Inferred: the model is mis-specified at n = 1, where
  the flush takes the quiet path (merges 0) and every n ≥ 4 merges once
  (merges 1), so the points mix two code paths. Post hoc, not a bar
  test: fitted over n ≥ 4 alone, main `replay` gives R² 0.993, d 9.5,
  share 0.37, and the branch R² 0.988, d 2.0, share 0.10. The d left on
  main is the per-edit `Vec` landing removed by `4279899`.
- The branch's `integrate` d drops 53× (1,474 to 27.8); at the largest
  point it costs 186 M against 1,638 M (8.8×). Its fit (R² 0.974) misses
  the bar too, so "O(L + n)" rests on that drop, not on a clean fit. What
  is left is linear in n with a large constant, about 470 K per change.
  Measured (callgrind on L 4,800, n 256): 85% of it is the read of each
  change's current value (`TransientTree::get` → `persistent_get`), which
  loads, copies and hashes a leaf of up to a frame ceiling of entries on
  every call with no cache. That is the read path's cost, not forced-run
  widening; it is also paid on ordinary leaves, which are a third the
  size.

**Decision.** The scaling question's answer: one real path, branch merge
(`integrate`), is quadratic on main, and the batched write makes its
re-shaping linear. The commit path (`replay`) was already made linear in
the number of merges by #986; what it kept per edit was the landing,
linear in L with a small constant (about 9.5 instructions per edit per
entry), and `4279899` removes that. Not measured: whether a node cache
on `get` would remove the remaining per-change constant of the merge
path; that is a separate question.
