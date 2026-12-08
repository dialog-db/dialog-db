# Split value index: evaluation

The axes the decision turns on, and where each stands. Results go in the
[journal](journal.md) as they come in, and the sittings' tables and
charts in [`results/`](results/).

## What is compared

| variant | what it is |
|---|---|
| `main` | dialog as `main` is: every claim's third order is VAE, tag 2 (type ‖ value ‖ attribute ‖ entity) |
| `split` | the same build with `DIALOG_TREE_VALUE_ORDER=1`: a fresh tree's manifest carries `value_order = 1`, and its scalar claims' third order is AVE, tag 7 (attribute ‖ type ‖ value ‖ entity); entity-valued claims stay VAE |

Both run from one binary. `main` is the build with the setting unset; the
journal compares its catalog counters with those of a build without the
variant's code at all. Both carry the fix to a value prefix's lower edge
(journal, "a prefix on a named attribute misses values on main"), without
which main answers the prefix axis wrongly.

## The workload and its parameter

**K** is the number of attributes that share the value type and whose
values overlap the queried range. The harness is `overlap-read` in
`rust/dialog-perf/src/scenario/overlap.rs`, run ad hoc with
`perf run overlap-read --size N` and `DIALOG_PERF_K=K` (it is not in the
gated catalog and has no baseline). It writes N rows; each row carries
K integer attributes (millisecond timestamps, the K of a row within a
second of each other), K float attributes (the K of row i in [i, i+1)),
K text attributes (`v<row>.<attribute>`, so a ten-row window shares a
prefix under every attribute) and four entity-valued attributes (each
target is pointed at by ten rows per attribute). Every query reads
attribute 0 and asks for the same rows at every K, so only K varies. The
harness records each kind's rows beside the rows it must return, and the
report marks a run where they differ (none did). N varies over 1,000, 10,000 and 100,000 so a result is not one
tree depth's.

Each query kind runs twice inside the measured phase: cold, after every
cache the peer holds is let go of (blocks and bytes read are what the
query faults in), then warm. Instructions were first the process's retired instructions
from `proc_pid_rusage` (macOS, 2026-12-07: noisy, reported over three
runs), then callgrind's instructions outside the allocator, the perf
gate's measure (Linux, 2026-12-08: within 0.11% over three runs), each
pass counted apart. Blocks and bytes read are exact, and the two
sittings' agree.

## Axes

### 1. Per-attribute value range, narrow

- **Workload:** 20 integer ranges of ten timestamps each, and the same
  for floats, on attribute 0 (`int-narrow`, `float-narrow`); an
  `AttributeQueryAll` with the bound pushed into the scan, as a
  comparison in a rule pushes it.
- **Reports:** blocks and bytes read cold; instructions cold and warm;
  per K and N.
- **Harness:** `overlap-read`.
- **Status:** measured on macOS (N = 1,000 and 10,000 at K = 1–32,
  N = 100,000 at K = 1 and 16) and under callgrind (N = 1,000 and 10,000
  at K = 1–32, N = 100,000 at K = 1–16; K = 32 there outgrew the
  machine under valgrind). Same standings on both. The split's K = 1
  cost is traced: the first warm pass is a leaf's second touch decoding
  the whole leaf into a memo, same cost per key in both layouts; at
  N = 100,000 the larger leaves are where the probes land.

### 2. Per-attribute value range, wide

- **Workload:** one range over the later half of attribute 0's
  timestamps (`int-wide`, N/2 rows).
- **Reports:** as 1.
- **Harness:** `overlap-read`.
- **Status:** measured, as 1.

### 3. String prefix

- **Workload:** 20 prefixes of attribute 0's text, ten rows each
  (`text-prefix`), the prefix pushed into the scan as `text/starts-with`
  pushes it.
- **Reports:** as 1.
- **Harness:** `overlap-read`.
- **Status:** measured, as 1, with the prefix fix in both variants.

### 4. Sorted, min and max read of one attribute

The engine has no read that pushes a min, a max or a first-n into a
scan: `min`/`max` are folds of a rule's `reduce` over the rows of the
attribute (`rust/dialog-query/src/reduce.rs`), which reads the
attribute whole (AEV, unaffected by the layout). What it does have is a
range that comes back in value order (`selects_value_range`,
`sort_order.rs`), which is the read a sorted window makes: the gated
`window-constant` and `window-joined` scenarios (a window of 50
positions over a sorted list) are this axis at K = 1.

- **Workload:** `window-constant`, `window-joined`, under both settings.
- **Reports:** their counters and instructions.
- **Harness:** the existing `dialog-perf` scenarios, run ad hoc.
- **Status:** measured with the catalog (axis 11): `window-constant`
  +1.2% and `window-joined` −0.5% retired instructions, both within the
  runs' spread; no counter moved.

### 5. Exact (attribute, value) lookup

- **Workload:** 20 exact timestamps and 20 exact texts of attribute 0
  (`int-exact`, `text-exact`).
- **Reports:** as 1. Both layouts read one contiguous run here, so this
  is a control: it should not move with K under either. It does move
  under main (the other attributes' entries sit between neighbouring
  values), which the journal reports.
- **Harness:** `overlap-read`.
- **Status:** measured, as 1.

### 6. Backlinks, attribute unbound and bound

- **Workload:** 20 targets, every claim pointing at each under any of the
  four reference attributes (`backlink-any`, a `Selector` with only the
  entity value), and the same with reference 0 named (`backlink-the`).
- **Reports:** as 1. Bar: within 1% of main on blocks read and
  instructions.
- **Harness:** `overlap-read`.
- **Status:** measured, as 1. On macOS instructions carried a spread
  of up to 2.7%, too wide for the 1% bar; under callgrind they resolve
  it: within 1% at N = 100,000 and at N = 10,000 for K ≤ 4, up to +4.7%
  cold at N = 10,000, K = 8 and 16, and at N = 1,000 up to 9.6% cheaper
  for K ≤ 8 and up to 5% dearer at K = 16 and 32. Traced: the one or
  two extra blocks at N = 10,000, K ≥ 8 are an index node (same
  leaves), where the smaller VAE region straddles an index boundary.

### 7. Value-only scalar lookup (what is given up)

- **Workload:** 20 exact texts with no attribute named
  (`text-value-only`).
- **Reports:** as 1.
- **Which code issues it.** No production call site builds such a
  selector: every hand-written `Selector` that carries a value also names
  the attribute (rule discovery's `dialog.rule/derives`, induction's
  `on`/`reads`, UCAN audiences, the novelty checks of a transaction). The
  notation has no syntax for an unnamed attribute. The one path is the
  general engine: an attribute premise whose `the` is an unrefined
  variable, which the Rust API (`Term::<Relation>::var(..)`) and a JSON
  rule body can express; `TryFrom<&AttributeQueryAll>` then builds
  `Selector::new().is(v)`. The planner prices `{is}` alone at
  `INDEX_SCAN_COST` (5,000, as `{the}` alone), so it already plans it as a
  scan of an index; a value range or prefix with `the` unbound is never
  feasible on its own (`ranged_cost` and `takes_proved_range` require the
  attribute). Under the split such a scan reads every scalar claim
  (the whole tag-7 region) and filters by value.
- **Harness:** `overlap-read`.
- **Status:** measured, as 1.

### 8. Commit and write cost

- **Workload:** `overlap-commit` (the seeding itself, measured, about
  20,000 claims per transaction), the same at N = 300 (one transaction),
  `overlap-append` (50 rows, one transaction each, onto N rows), and the
  gated `commit-*`, `number-commit` and `transaction-reads` scenarios.
- **Reports:** blocks written, bytes written, instructions. Bar: within
  2% of main (failure past 5% on blocks or bytes).
- **Status:** measured at N = 1,000 and 10,000, K = 1 and 16, on macOS
  and under callgrind (identical blocks and bytes). Traced: the per-row
  commits' extra blocks are the attribute-first region's leaves each
  commit rewrites, inherent to the layout for append-heavy attributes.
  Instructions outside the allocator are lower or equal under the split
  at every point; macOS's +13% on `overlap-append` at K = 16 was
  allocation.

### 9. Tree size

- **Workload:** the tree `overlap-commit` leaves.
- **Reports:** blocks and bytes written by the seeding (every node the
  final tree holds was written once, plus the nodes later commits
  replaced), measured as written; the node count of the final tree is not
  walked separately.
- **Status:** reported with axis 8. The seed written in one transaction
  (N = 300) is the closest measure of the tree's own size: within 0.4% of
  main's bytes at K = 1 and 16. The final tree of a many-commit seed was
  not walked. The catalog's `export-walk` tree, walked over 12 salted
  datasets: 52.8 nodes on main against 54.3 under the split on average,
  +1.5 ± 1.5, not distinguishable from none.

### 10. Cold remote reads (round trips)

`dialog-soak`'s phases sync whole trees and replay commit histories; none
of its gated phases issues a value range or a prefix, so the split moves
them only through the tree's shape (axis 9). Not run: a soak run is a
remote round-trip harness of its own, and the cold block counts of axes
1–7 are the round trips a cold replica pays for those reads (one fault
per block, the scan's preload aside).

- **Status:** not run; reasoned above.

### 11. Existing `dialog-perf` scenarios

- **Workload:** every scenario of the catalog, `perf sweep --no-callgrind`
  under both settings, interleaved.
- **Reports:** counters (exact), and retired instructions per run of the
  phase where they are taken.
- **Status:** measured, three rounds on macOS and three under callgrind
  with `perf compare` (the gate itself): `subscribe-fanout` and
  `subscribe-pulled` +4.5%, `number-scan` +1.5%, in every round.
  Traced: the `subscribe-*` regression is two more root children at the
  catalog's size (leaf boundaries; the split allocates less at 100, 150
  and 400 notes), `transaction-reads`' extra reallocated bytes are which
  leaves its writes land in (the sign flips with size), and
  `commit-succeed`'s −58% is main's forced-run widening, which other
  seed values move to the split. Over 12 salted datasets the split's
  tree is no larger than main's on average (`export-walk`).

### 12. What the estimate reports

`range_estimate` (`rust/dialog-search-tree/src/tree.rs`) counts what the
tree holds between two keys from the edge paths. A planner comparing
scans (`scans_balanced_for`, and the join-ordering topic) reads it
through `CorpusExt::estimate`, which builds the same `selector_range` the
scan does.

- **Workload:** the estimate of attribute 0 alone, of one narrow range,
  one exact value and one prefix of it, and of one backlink, recorded by
  `overlap-read` beside its reads (`estimate.*`).
- **Reports:** the estimate against the rows the range returns. On main a
  per-attribute range's estimate counts every attribute's entries in the
  value range (about K times the answer); under the split it counts that
  attribute's alone.
- **Status:** measured, as 1.
