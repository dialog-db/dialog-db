# Split value index: journal

## Where things stand

**Status: Exploring.** Measured on every axis but soak, on macOS
(retired instructions, 2026-12-07) and again under callgrind on Linux
(instructions outside the allocator, the perf gate's measure,
2026-12-08). The two sittings agree on every block and byte, and on
every bar's standing. By the bars as written, the split **fails**:

- **Commit:** past 5% on blocks and bytes at K = 16 whenever more than
  one transaction writes (+8% to +86% blocks); within the bar for a
  one-transaction seed and at K = 1. Its instructions outside the
  allocator are lower or equal everywhere.
- **Gated scenarios:** `subscribe-fanout` and `subscribe-pulled` +4.5%
  instructions and +9.5% allocation calls, `number-scan` +1.5%, the
  same in three rounds. The subscriptions' cause is two more root
  children where the leaf boundaries fall at the catalog's size; on
  salted data the split's tree is larger or smaller about as often
  (`export-walk`, 12 datasets), so this is one dataset's cuts, but the
  bar is stated against that dataset.
- **Reads:** under the split a per-attribute range, prefix or exact
  value costs the same at every K (its K = 16 within 1.25× of its K = 1
  everywhere). Main's K = 16 over its K = 1 clears the 3× success bar
  only at N = 1,000; at N = 10,000 it is 1.6–3.4× (middle, and failure
  on blocks for floats and prefixes); at N = 100,000, 1.45–2.2× (failure
  on blocks for all three, on instructions for two). A wide range
  keeps growing with K on main at every N.
- **Backlinks:** equal blocks except one or two at N = 10,000, K ≥ 8 (an
  index node); instructions within 1% at N = 100,000, up to +4.7% cold
  at N = 10,000.
- **What is given up:** a value-only scalar lookup becomes a scan of
  every scalar claim (50 to 60,000 times main's instructions, growing
  with N and K); no production call site issues one.

The five unknowns the macOS sitting left are traced
("the first warm pass at K = 1" through "commit-succeed and main's
replay"); none is a defect in the variant, and no bar's standing moved:

1. The first warm pass at K = 1 is a leaf's second touch decoding the
   whole leaf into a memo (`should_memoize_keys`); same cost per key in
   both layouts, the split's probes touch more keys there.
2. The larger leaves at N = 100,000, K = 1 are where the 20 probes
   happen to land; moved probes erase them. The split's level-1 index
   is one node more at every position.
3. The per-row commits' extra blocks are the attribute-first region's
   leaves each commit rewrites (about 54–58 per commit at K = 16 against
   main's 5–7): inherent to the layout for append-heavy attributes.
4. and 5. `commit-succeed`'s −58% and `transaction-reads`' replay are
   main's forced-run widening (`merge_forced_run`, a regroup of the
   whole run per edit), which main's value region hits in this dataset
   and the split's does not; other seed values reverse it. A cost of
   the search tree on main, worth its own topic.

Moving the status to Shelved, or asking for a variant that keeps the
read gain without the write cost, is the maintainer's call. What the
callgrind sitting adds to that call: the read gain at realistic N is
under 2× on blocks for narrow ranges, the write cost is structural, and
the catalog's differences in both directions are partly where one
dataset's cuts fall.

Built, on the branch `research/split-value-index` (ported onto main
`db993097`): the variant behind `DIALOG_TREE_VALUE_ORDER=1` (a fresh
tree's manifest gets `value_order = 1`); the `overlap-read`,
`overlap-commit` and `overlap-append` scenarios and the retired
instruction counter in `dialog-perf`; the tracing instruments
(`overlap-shape`, `DIALOG_PERF_SHAPE`, `DIALOG_PERF_ALLOC_STACKS`,
`DIALOG_PERF_TRACE`, `DIALOG_PERF_CANONICAL`, `DIALOG_PERF_ONLY`,
`DIALOG_PERF_REPEAT`; journal, "tracing: the instruments"); the
callgrind instruments (`dialog_perf_segment` dumps, the instrumentation
start request, `perf callgrind`, `DIALOG_PERF_SHIFT`, `DIALOG_PERF_SALT`,
the `trace-reshape` feature; "instruments for callgrind"); and a fix to
a bug on main that this found, a value prefix on a named attribute
missing values, now its own pull request (#995).

Tables and charts: [`results/2026-12-07.md`](results/2026-12-07.md)
(macOS) and [`results/2026-12-08.md`](results/2026-12-08.md)
(callgrind); the traces' tables are in the journal, from "tracing: the
instruments" on.

## Datasets

Synthetic, generated in process from the row index by the `overlap-read`
and `overlap-commit` scenarios (`rust/dialog-perf/src/scenario/overlap.rs`):
nothing on disk, nothing committed. A dataset is named by its two
parameters, N rows and K attributes per value type; every identity
derives from the row index and the harness's fixed signer, so every run
of one (N, K) writes the same blocks (checked: the counters repeat
exactly, below). The realism of K is measured from the attribute
declarations of `rust/dialog-baseline/fixtures/tonk-team-schema.jsonl`
and from the Stack Exchange statistics in `notes/benchmark-dataset.md`;
the Stack Exchange dump itself is not on this machine and was not
downloaded.

## 2026-12-07 — does a per-attribute range read the other attributes?

**Question.** Is the premise right: does a value range or prefix bound
to one attribute read every attribute of its value type in the range?

**Method.** Read the code path from the query to the scan.

**Results.** It does, by construction:

- `AttributeQueryAll`'s selector (`rust/dialog-query/src/attribute/query/all.rs`,
  `TryFrom`) pushes an interval refinement as `is_at_least`/`is_at_most`
  and a `text/starts-with` prefix as `is_starting_with`, beside
  `.the(attribute)`.
- `selector_range` (`rust/dialog-corpus/src/tree.rs`) sends any selector
  with a value constraint and no entity to the VAE order. The attribute is
  set on both bounds, but after the value slot: the range runs from
  `type ‖ lo ‖ attribute ‖ ""` to `type ‖ hi ‖ attribute ‖ max`, which
  holds every key of the band with a value in `[lo, hi]`, whatever its
  attribute.
- The scan (`CorpusExt::scan`) is `stream_range_handles` over that
  range, and drops other attributes' entries one at a time in
  `match_selector_and_key_ref`. There is no skip-scan.
- Under the default manifest (`value_encoding = 1`) every number is in
  one band, so integers, naturals and floats count toward the same K.
- An exact `(attribute, value)` is unaffected: `type ‖ value ‖ attribute`
  is a prefix, one contiguous run.

**Decision.** The premise holds as stated. The bars stand as written;
measure how large the effect is (journal entry below).

Commits: none (working tree).

## 2026-12-07 — a prefix on a named attribute misses values on main

**Question.** The first trial of the harness on main failed its own row
check: `text-prefix` (20 prefixes on one named text attribute, ten rows
each) returned 0 rows of 200. Is that the harness or main?

**Method.** Read `apply_prefix_bounds`, then a test,
`it_selects_by_value_prefix_on_a_named_attribute`
(`rust/dialog-repository/src/repository/branch/select/tests.rs`):
`person/name` holding `Al`, `Alice` and `Alzbeta`, and
`Selector::new().the(person/name).is_starting_with("Al")`.

**Results.** Main. The lower edge of a value-prefix range is the prefix's
raw bytes, an unterminated fragment of the value slot, and in the VAE key
the attribute comes after the slot: the edge is `Al ‖ person/name\0 ‖ …`.
A stored `Alice ‖ person/name …` compares `i` against `p` and sorts below
the edge, so the scan starts past it. Every value whose byte after the
prefix sorts below the attribute's first byte (or that equals the prefix)
is missed. Without the fix the test answers `["Alzbeta"]` (`z` > `p`); the
expected answer is `["Al", "Alice", "Alzbeta"]`. The harness's
`v0000120.00` under `overlap.text/a00` misses for the same reason (`0` <
`o`). A prefix with no attribute is unaffected (the edge's attribute is
empty), which is why `it_selects_by_value_prefix` passes.

The planner pushes a `text/starts-with` on a concept field into exactly
this selector (`AttributeQueryAll`, an exact attribute and
`is_starting_with`), so on main such a query can silently return fewer
rows than it should.

The fix (in this working tree, `rust/dialog-corpus/src/tree.rs`,
`apply_prefix_bounds`): before the fragment is set on the lower edge, the
fields after the value slot go to their minimum (the attribute and the
entity in VAE, the entity in the split's AVE). The range stays a
superset; the per-entry check keeps it exact. With the fix the test
passes; reverting the two lines makes it fail as above.

**Decision.** The fix is a correctness fix on its own, independent of the
split: it belongs in its own pull request with a changelog entry. Here it
means "main" on the prefix axis is main with this fix, since main as it
is answers wrongly and so cannot be compared on cost; every other axis is
unaffected by it (it touches only a value prefix's lower edge). Both
variants below are built with it.

## 2026-12-07 — how realistic is K?

**Question.** How many attributes in a real space share a value type and
overlap in range?

**Method.** Counted the attribute declarations of the one real space
schema in the repository, `rust/dialog-baseline/fixtures/tonk-team-schema.jsonl`
(tonk-team's concepts, `$TMPDIR/split/schema_k.py` and `schema_ns.py`:
distinct `the` per declared `as` kind; naturals, integers and floats
counted as one band, as the default manifest keys them). The Stack
Exchange figures are the ones `notes/benchmark-dataset.md` publishes; the
dump is not on this machine and was not downloaded.

**Results.** Measured, declarations only:

| tonk-team schema | attributes |
|---|---|
| distinct attributes | 644 |
| text | 338 |
| entity | 219 |
| number (natural 45, float 37, integer 1) | 83 |
| boolean | 4 |
| number attributes named as times or orders (`*-time`, `*-at`, `created`, `updated`, `order`) | 70 |
| text attributes named as times or orders (ISO timestamps, fractional positions) | 46 |
| number attributes in one namespace, `dom.event.detail` (all `*-time`) | 42 |

Stack Exchange (`notes/benchmark-dataset.md`): 4 text attributes (body,
kind, tag, title), 3 boolean, 1 entity (author).

Inferred, not measured: the 70 time-like numbers are millisecond
timestamps of one space's lifetime, so any range over one of them (a
week of `created`) overlaps every other populated one; a declared
attribute that holds no data adds nothing, and how many are populated
needs the space's data, which is private and was not read. A text prefix
of a few letters overlaps every short-text attribute holding words
(names, titles, labels, tags): tens of the 338. In Stack Exchange a prefix
overlaps at most the 4 text attributes, and timestamps are not
attributes there (`at` is the commit's).

**Decision.** K of 16 or more is realistic for timestamps in a schema
like tonk-team's, and K = 4 is the floor for text in a small one. The
sweep's K of 1 to 32 covers both.

## 2026-12-07 — the variant, behind a setting

**Question.** Can the split be built as a setting of one binary, so both
layouts run from the same code and an existing tree is never misread?

**Method.** Mirrored `value_encoding`: a manifest field `value_order`
(`rust/dialog-search-tree/src/manifest.rs`, critical code `0x07`, table
default 0, row added to `format/table.csv`), set for a fresh tree from
`DIALOG_TREE_VALUE_ORDER`. Under `value_order = 1` a scalar claim's third
key is tag 7, `ATTRIBUTE_VALUE_KEY_TAG` (attribute ‖ type ‖ value ‖
entity; `rust/dialog-corpus/src/key/value.rs`, `varkey.rs`, `key.rs`),
an entity claim's stays tag 2. Every place that derives the third key
from a fact or from another key takes the manifest (`fact_index_keys`,
`reproject_index_keys`, `ValueKey::project` for merge screening and
pull), `selector_range` routes a value-constrained selector to tag 7 when
its value type is scalar, the merge's data scope spans tag 7 too, and the
columnar node schema has an AVE layout. Tests in
`rust/dialog-corpus/src/tree/split_order_tests.rs`: every one of 14
selector shapes answers the same rows under both orders; a range and a
prefix of one attribute of K = 8 scan exactly their 10 rows under the
split and K × 10 = 80 under main (the test that fails without the
split); scalars key attribute-first and entities value-first; a replaced
`One` claim's tag-7 key is erased.

The whole suites of `dialog-search-tree`, `dialog-corpus`,
`dialog-query` and `dialog-repository` were then run with the setting
on, so every tree they make is split.

**Results.** One real bug, in the variant: the in-memory overlay
(`Facts::scan_within`, `rust/dialog-repository/src/repository/ephemeral.rs`)
takes the key range as the answer when `range_is_exact` says it is, and
it said so for a value alone, which is a prefix of the VAE key but not
of the AVE one. A query session's overlay answered every string of the
type for `Selector::new().is("Shared")` (8 rows for 2) and the test
`it_orders_an_overlay_consistently_with_branch_scans_in_every_mode`
caught it. Fixed: `range_is_exact` takes the manifest, and a scalar value
alone is exact only under `value_order = 0`; new test
`it_checks_a_value_alone_entry_by_entry_when_scalars_key_attribute_first`.

After the fix, 7 tests fail with the setting on, every one of them by
what it pins rather than by a wrong answer:

| test | why |
|---|---|
| `dialog-corpus` `key::tests::it_builds_fact_keys_as_the_chained_setters_do` | asserts the third key is the tag-2 layout |
| `dialog-corpus` `key::tests::it_bounds_every_value_from_above_when_the_value_is_unset` | asserts the third key sorts below the tag-2 maximum; tag 7 sorts above it |
| `dialog-corpus` `tree::selector_range_tests::it_builds_ranges_identical_to_the_view_chain` | compares `selector_range` with a hand-built tag-2 range |
| `dialog-search-tree` `node::archive::tests::it_writes_the_tagged_layout` | pins the columnar schema of tag 2 |
| `dialog-search-tree` `legacy_nodes` (2 tests) | compare a legacy tree's manifest with `Manifest::default()`, which the setting changes; the legacy tree reads back `value_order: 0`, as it should |
| `dialog-repository` `select::tests::it_uses_indexes_to_optimize_reads` | asserts a value-only string lookup reads fewer blocks than an attribute scan: under the split it reads 8 blocks against 3, the cost axis 7 measures |

With the setting off every suite passes (`dialog-search-tree`,
`dialog-corpus`, `dialog-query`, `dialog-repository`, and the smaller
ones). The layout tests were not made setting-aware: the variant is a
research build, and the table above is the list a pull request would
have to settle.

**Decision.** The variant is complete enough to measure: every selector
answers alike, and what differs is what a scan reads. Not covered, so not
measured: the single-file chronicle's archive keeps tag-7 keys in its
generic encoding, and `rekey.rs`, `read_amplification` and the diagnose
labels do not know tag 7.

## 2026-12-07 — the K sweep, main and split

**Question.** How does a per-attribute range's cost grow with K on main,
and under the split?

**Method.** `overlap-read` at N = 1,000 (K = 1, 2, 4, 8, 16, 32) and
N = 10,000 (K = 1, 4, 16 three times; K = 2, 8, 32 once), main and split
interleaved run by run (`sweep.py`), on this machine (macOS, no
valgrind), from one build. Each kind is 20 probes, cold then warm in one
process. Blocks and bytes read repeated exactly across all three runs of
every (N, K, variant): they are deterministic, and the 1-run points are
exact for them. Instructions are retired instructions of the process
(`rust/dialog-perf/src/retired.rs`), median of the runs, spread given in
the results. Every run returned the expected rows for every kind.

**Results.** Measured; the tables and charts are in
[`results/2026-12-07.md`](results/2026-12-07.md). Main at K = 16 over
its own K = 1, blocks read cold and instructions warm:

| kind | N = 1,000 blocks | instructions | N = 10,000 blocks | instructions |
|---|---|---|---|---|
| int-narrow | 6.6× | 4.0× | 2.2× | 2.9× |
| float-narrow | 4.0× | 3.7× | 1.65× | 2.5× |
| text-prefix | 7.8× | 4.3× | 1.6× | 2.4× |
| int-wide (N/2 rows) | 5.6× | 4.0× | 12.4× | 4.1× |

The split at K = 16 over its own K = 1: blocks 1.0× to 1.33× (`int-wide`
at N = 1,000, 3 → 4) and instructions 0.98× to 1.01×, on every one of
these, at both N.

Inferred, from the numbers rather than measured directly: a narrow
range's blocks grow with K only until the range's K × 10 entries fill a
leaf. At N = 1,000 one attribute's whole range sits in a few leaves, so
at K = 1 the 20 probes share 5 leaves and at K = 16 each probe has its
own; at N = 10,000 the probes already sit in different leaves at K = 1
(17 blocks for 20 probes) and K = 16 adds about one leaf per probe. The
instruction count keeps growing with K at both N (the per-entry filter
runs on K × 10 entries), and a wide range's blocks grow with K at both.

Control and costs:

- `int-exact` / `text-exact` (exact value of one attribute): flat under
  the split; under main they grow with K too (1.5 → 8.7 M instructions at
  N = 1,000), because the K other attributes' entries sit between
  neighbouring values and the 20 probes touch more leaves.
- Backlinks: blocks equal at N = 1,000 and at N = 10,000 for K ≤ 4; at
  N = 10,000, K ≥ 8 the split reads one or two blocks more than main
  (`backlink-any` 22 → 23 at K = 8 and 16, 22 → 24 at K = 32;
  `backlink-the` 21 → 22, 21 → 23), with bytes up to 7.5% more. Warm
  instructions at N = 10,000: −1.4% to +1.2%; cold: up to +5.5%
  (`backlink-the`, K = 16). At N = 1,000 the split's warm instructions
  are 2–9% lower for K ≤ 8 (its tag-2 region holds only entity claims)
  and about 2% higher at K = 16. The runs' own spread is up to 2.7%, so a
  1% difference in instructions is below what three runs resolve here.
- At N = 10,000, K = 1, the split costs more than main on some kinds:
  `int-narrow` 9.30 against 7.34 M warm instructions and 19 against 17
  blocks, `int-exact` 5.82 against 4.39 M. `float-narrow` goes the other
  way (8.10 against 8.83). Not explained; the trees differ in shape (the
  scalar region is one attribute-ordered run instead of value-ordered
  bands), and N = 10,000 at K = 1 is one tree.
- `text-value-only` (exact text, no attribute): the cost the split pays.
  At N = 10,000 and K = 1 it reads 96 blocks against 18 and runs 1,676 M
  warm instructions against 4.1 M (410×); at K = 16, 1,468 blocks against
  22 and 29,596 M against 7.5 M; at K = 32, 32,824 blocks (the region no
  longer fits the caches, so every probe faults it in again).
- The tree's estimate of a narrow range on main is 10 × K − (K − 1) for
  integers and 10 × K for prefixes (145 and 160 at K = 16 for a 10-row
  answer); under the split it is 10 at every K.

**Decision.** On blocks at N = 10,000, main at K = 16 is under 2× its
K = 1 for a narrow float range and a prefix: the failure condition's
words hold there. On instructions it is between 2× and 3× at that N
(the middle), and at N = 1,000 above 3× on both (success). The bars
stand; what the maintainer gets is that the size of the gain depends on
how wide the range is against a leaf. N = 100,000 is run next (below)
to see which way it goes as the tree grows.

## 2026-12-07 — N = 100,000

**Question.** Which way does the K effect go as the tree grows?

**Method.** `overlap-read` at N = 100,000, K = 1 and 16, one run per
variant (the K = 16 split run alone, after the others; the queue that
held it reached its time limit). Blocks are exact; instructions are one
run each, so read them against the 1–3% spread seen at smaller N.

**Results.** Measured, blocks read cold and warm instructions (M):

| kind | main K = 1 | main K = 16 | main ratio | split K = 1 | split K = 16 | split ratio |
|---|---|---|---|---|---|---|
| int-narrow | 23 / 11.6 | 42 / 22.9 | 1.83× / 1.97× | 28 / 15.2 | 28 / 14.9 | 1.00× / 0.98× |
| float-narrow | 22 / 11.8 | 32 / 19.4 | 1.45× / 1.64× | 24 / 12.1 | 24 / 12.0 | 1.00× / 0.99× |
| text-prefix | 22 / 12.3 | 37 / 21.7 | 1.68× / 1.77× | 23 / 14.1 | 23 / 14.0 | 1.00× / 1.00× |
| int-wide | 152 / 830 | 2,476 / 3,831 | 16.3× / 4.61× | 145 / 822 | 145 / 819 | 1.00× / 1.00× |
| backlink-any | 22 / 14.4 | 22 / 14.3 | | 22 / 14.6 | 22 / 14.3 | |
| text-value-only | 22 / 7.9 | 30 / 8.2 | | 934 / 17,843 | 303,758 / 503,601 | |

- Main's narrow range and prefix grow by under 2× from K = 1 to 16 at
  this N, on blocks and on instructions; the wide range still grows
  16× in blocks.
- At K = 1 the split costs more than main on the narrow kinds: 28
  against 23 blocks and 15.2 against 11.6 M instructions for `int-narrow`
  (+31%), 1.9 against 1.2 MB read; `int-exact` +38% instructions. At
  K = 16 it costs less (28 against 42 blocks, 14.9 against 22.9 M).
- Backlinks: blocks and bytes equal at K = 1 and 16; instructions within
  2% (one run).
- `text-value-only` under the split at K = 16 reads 303,758 blocks
  (13 GB) and runs 504 billion instructions for 20 lookups that main
  answers with 30 blocks and 8.2 M.

Inferred: the narrow ranges' K effect shrinks as N grows because their
cost is the path down to the range, about a dozen blocks a probe, and K
adds the leaves beside it; a range whose rows span many leaves (the wide
one) keeps the full effect. Why the split costs more at K = 1 was not
traced; it reads 50% more bytes there, so its nodes on the path are
larger.

**Decision.** For a narrow range or a prefix, the failure condition
("main at K = 16 costs under 2× its K = 1") holds at N = 100,000 on both
measures, and on blocks at N = 10,000; the success condition holds only
at N = 1,000. For a wide range main's cost grows with K at every N, but
the bars name narrow ranges and prefixes.

## 2026-12-07 — commit cost

**Question.** Does the split cost more to write?

**Method.** `overlap-commit` (the seeding of `overlap-read`, measured:
about 20,000 claims per transaction, whole rows) at N = 1,000 and 10,000,
K = 1 and 16, three interleaved runs each; then the same at N = 300, where
the whole seed is one transaction, to tell one commit's cost from what
later commits pay. Blocks and bytes written repeated exactly in every
run.

**Results.** Measured:

| N | K | commits | blocks written | bytes written | instructions |
|---|---|---|---|---|---|
| 300 | 1 | 1 | +2.8% (36 → 37) | +0.1% | +0.2% |
| 300 | 16 | 1 | −1.3% | +0.4% | −0.5% |
| 1,000 | 1 | 1 | −1.0% | +0.0% | −0.2% |
| 1,000 | 16 | 3 | **+8.2%** | **+13.5%** | −9.4% |
| 10,000 | 1 | 4 | −0.1% | −0.3% | −9.6% |
| 10,000 | 16 | 27 | **+13.2%** | **+19.3%** | −27.2% |

One commit writes the same tree under either layout. Every later commit
of rows with new, latest timestamps writes more under the split.
Inferred: on main the new rows' numbers all land at the one end of the
number band and their texts at the end of the string band, so a commit
rewrites about two edge paths of the value order; under the split each
of the 3 × K attributes has its own run, and the commit rewrites the end
of each, 48 paths at K = 16. The instructions go the other way, by up to
27%; not explained here.

**Decision.** By the bar's own words this is the failure condition: more
than 5% on commit blocks and bytes at K = 16, as soon as there is more
than one commit. `overlap-append` (one row per transaction, the way an
application writes) was added to see the effect at its worst; results
below.

## 2026-12-07 — one row per transaction

**Question.** What does the split cost an application that commits one
row at a time, each with the latest timestamps?

**Method.** New ad hoc scenario `overlap-append`: N rows seeded as
`overlap-commit` seeds them (not measured), then 50 more rows, one
transaction each (measured). N = 1,000 and 10,000, K = 1 and 16, three
interleaved runs. Counters repeated exactly.

**Results.** Measured, split against main:

| N | K | blocks written | bytes written | instructions |
|---|---|---|---|---|
| 1,000 | 1 | −1.8% (113 → 111) | +4.8% | −16.5% |
| 1,000 | 16 | **+86%** (596 → 1,111) | **+80%** (41.1 → 73.8 MB) | +13.0% |
| 10,000 | 1 | −19.6% (163 → 131) | −23.1% | −17.5% |
| 10,000 | 16 | **+12.2%** (713 → 800) | **+9.2%** | +3.0% |

At K = 16 a one-row commit writes 22 blocks under the split against 12
under main at N = 1,000, and 16 against 14 at N = 10,000. At K = 1 the
split writes less. Inferred, not traced: at K = 16 the commit rewrites the
end of 48 attribute runs instead of two value bands; at N = 10,000 both
layouts already rewrite most of a deeper path per commit, so the
difference is a smaller share of it; at K = 1 the split's scalar region
is three runs, and why it writes less there was not looked into.

**Decision.** The commit bar fails at K = 16 for every write pattern but
a single commit; this pattern is the realistic one for timestamps.

## 2026-12-07 — the existing scenarios

**Question.** Does the split regress a gated `dialog-perf` scenario?

**Method.** `perf sweep --no-callgrind` over the whole catalog, three
rounds alternating main and split (`DIALOG_PERF_RETIRED=1` adds the
measured phase's retired instructions as a counter), then one sweep of
the build without the variant's code (`perf-main`). The gate's own
comparator (`perf compare --base`) was run on each round's pair for the
counters; it cannot judge instructions here (the gate counts them under
callgrind, at 1%), so retired instructions are compared by median and
spread.

**Results.** Measured:

- With the setting unset, all 33 scenarios' counters equal those of the
  build without the variant: main is main.
- Every counter repeated exactly across the three rounds.
- Regressions the gate's comparator reports, identical in all three
  rounds: `subscribe-fanout` and `subscribe-pulled` allocate 9.5% more
  often (50,822 → 55,646 calls) and 3% more bytes; `transaction-reads`
  reallocates 28.6% more bytes. The gate allows 1%.
- Retired instructions past 1% and past both runs' spread:
  `subscribe-fanout` +5.2%, `subscribe-pulled` +5.8% (spread ≤ 1.3%),
  `number-scan` +2.0% (≤ 0.5%), `query-join` +1.3% (≤ 1.3%, so within
  noise), `window-constant` +1.2% (≤ 1.6%, within noise).
- Improvements: `number-range-mixed` −64%, `number-range-wide` −48%,
  `commit-succeed` −50%, `concept-optional` −18% (main's runs spread
  23%), `number-range-narrow` −7%, `commit-derived` −3% with 21% fewer
  bytes written, `first-query` and `query-member` 21% and 10% fewer
  bytes read.
- Blocks: `commit-succeed` writes 19 against 18, `number-commit` 51
  against 59, `commit-derived` 6 against 7; within the gate's two-block
  slack.

Not found: why the subscriptions allocate more. Their concept reads
name entities and attributes, not values; the one block they read is
144 bytes larger under the split (3,968 against 3,824), so the tree's
shape is the likely cause, but this was not traced.

**Decision.** By the bar, a gated scenario regresses: the failure
condition holds on this axis too, on the allocation counters the gate
checks exactly, and on the subscriptions' instructions.

## 2026-12-07 — tracing: the instruments

The maintainer asked for the unexplained results traced to causes. Added
to `dialog-perf` for this, none of them gated and none in a report
unless asked for:

- `DIALOG_PERF_ALLOC_STACKS=<file>`: every allocation and reallocation
  in the measured phase records its call stack (frame-pointer walk,
  aarch64 only; elsewhere it records no addresses), written at the end
  for `atos`. `results/2026-12-07/scripts/stacks.py` symbolizes two such
  files and diffs them by call site. The recorded counts equal the gated
  ones (50,822 and 55,648 for `subscribe-fanout`), so recording does not
  move them.
- `DIALOG_PERF_SHAPE=1` on any scenario: after the measured phase, a
  census of the tree to stderr (nodes and bytes per level, root
  children, leaves and entries and key bytes per key tag, buffered ops
  per tag). The report itself is unchanged.
- `overlap-shape`: seeds the `overlap-read` rows, takes the census, and
  runs each query kind cold recording which tree level each block read
  sits at (`path.<kind>.level<L>.blocks`, `.bytes`).
- `DIALOG_PERF_TRACE` and `DIALOG_PERF_CANONICAL` on `overlap-append`:
  sort the blocks each commit writes into leaves and index nodes by key
  region, and commit canonically (buffers flushed) instead of buffered.
  Built and compiled; not run (see "Open for the callgrind run").
- `DIALOG_PERF_ONLY=<kind>` and `DIALOG_PERF_REPEAT=<n>` on
  `overlap-read`: run one kind, and repeat its warm pass n times (the
  reported warm count is then per pass).

## 2026-12-07 — why the subscriptions allocate more under the split

**Tool:** `DIALOG_PERF_ALLOC_STACKS`, diffed with `stacks.py`.
`subscribe-fanout` at its catalog size (200): 50,822 against 55,648
allocation calls. All 4,826 extra calls are one function,
`ArchivedIndex::separator` (`rust/dialog-search-tree/src/node/archive.rs`),
which builds a `Vec` for every separator it returns, reached from the
differential a subscription's poll runs
(`rust/dialog-search-tree/src/differential.rs`): `expand_at` (+1,608 and
+804 through `links`), `settlement` (+1,608), `retain_scope` (+804).
804 is 4 × 201, the polls in the measured phase.

**Census** (`DIALOG_PERF_SHAPE`): the root has 10 children on main and
12 under the split. The value region's leaves differ: main's VAE
region is two leaves, the split's AVE region four. Every poll expands
the root on both sides of its diff, and each child costs a separator
allocation at each of those sites.

**Isolating measurement:** vary only the number of notes, both layouts,
one process each (`fanout.py`):

| notes | root children main / split | alloc calls main / split | instructions main / split (M) |
|---|---|---|---|
| 100 | 7 / 6 | 20,876 / 17,095 | 20.3 / 16.8 |
| 150 | 9 / 8 | 36,756 / 31,426 | 33.2 / 28.9 |
| 200 | 10 / 12 | 50,822 / 55,648 | 44.8 / 47.7 |
| 250 | 10 / 12 | 63,071 / 69,095 | 55.4 / 59.0 |
| 300 | 10 / 12 | 75,321 / 82,545 | 66.4 / 70.8 |
| 350 | 11 / 12 | 91,783 / 95,995 | 79.8 / 81.6 |
| 400 | 13 / 12 | 114,258 / 109,447 | 97.4 / 92.9 |

The sign of both differences follows the root's children in all seven,
and from 200 to 400 the allocation difference is exactly 12 calls per
extra root child per poll (4,826 = 2 × 201 × 12; 4,212 = 1 × 351 × 12;
−4,811 = −1 × 401 × 12). `subscribe-pulled` repeats it (200: 10 / 12
children, 50,812 / 55,636 calls; 400: 13 / 12, 114,247 / 109,435).

**Cause:** where the content-defined leaf boundaries fall. The split
writes other key bytes in the value region, so its boundaries land
elsewhere; at 200 notes they happen to give two more leaves. Neither
inherent to the layout (at 100, 150 and 400 the split allocates less)
nor a wiring defect. The cost per child is main's: a separator
comparison that does not allocate would remove most of it in both
layouts. Not tried: it is a change to the search tree, not to the
variant, and the gate would move for main too.

## 2026-12-07 — why `transaction-reads` reallocates more bytes

**Tool:** `DIALOG_PERF_ALLOC_STACKS`, reallocations weighted by the
size grown from. At the catalog size (300) the +1.30 MB (+28.6%) is
vectors the size of a leaf growing while the transaction replays its
writes into the transient tree: `fuse` (+441 KB), `seal` through
`into_` (+400 KB), `hitchhiker::collect_stored` (+377 KB),
`reshape`/`apply_to` (+263 KB, none on main), less −145 KB and −80 KB
elsewhere. Both write 12 blocks; the split writes 3.5 KB fewer and
allocates 1.5% fewer bytes. The census shows why the leaves differ:
the history region (tag 3) is 4 pure leaves on main and 3 under the
split, and the value region is one mixed leaf on main and a pure leaf
of 533 entries plus a mixed one under the split.

**Isolating measurement:** vary only the number of entities:

| entities | realloc bytes main / split | change | alloc bytes main / split (MB) | instructions main / split (M) |
|---|---|---|---|---|
| 200 | 3,131,682 / 2,956,488 | −5.6% | 42.8 / 43.3 | 119.9 / 122.3 |
| 250 | 3,242,239 / 3,947,539 | +21.8% | 52.6 / 54.5 | 150.8 / 159.8 |
| 300 | 4,551,015 / 5,850,398 | +28.6% | 75.4 / 74.3 | 247.2 / 244.5 |
| 350 | 17,398,859 / 6,677,285 | −61.6% | 204.7 / 91.8 | 369.8 / 333.4 |
| 400 | 25,287,664 / 7,501,267 | −70.3% | 305.0 / 106.2 | 490.7 / 382.3 |
| 450 | 39,824,568 / 9,106,281 | −77.1% | 506.8 / 133.1 | 704.1 / 511.4 |

**Cause** of the +28.6%: which leaves the transaction's value-index
writes land in, a boundary effect as above; the sign flips with size.
Not a defect.

**Found on the way, not traced:** from 350 entities main's replay
regroups a leaf over and over. At 400 the stack diff puts −75 MB in
`regroup_entries` ← `reshape` ← `hitchhiker::replay` and −71 MB in
`merge_forced`, both nearly absent under the split, and main's
instructions grow faster than the entity count (370 M → 491 M → 704 M
from 350 to 450). Why main's replay takes that path there and the
split's does not is open.

## 2026-12-07 — K = 1 reads: tree shape and the first warm pass

**Tree** (`overlap-shape`, N = 10,000, K = 1): the two trees are the
same shape. Depth 3; 914 against 913 leaves; 40.2 MB of leaves each.
Encoded key bytes per entry: main VAE 12.5; split AVE 12.95 and its
smaller VAE 12.15. Raw key bytes per entry 41.2 against 39.2. So key
length is not the cause.

**Path** (blocks read cold by level): `int-narrow` reads root + one
index node + 15 leaves on main (1.22 MB) and root + one index node +
17 leaves under the split (1.14 MB). The split's index node on the path
is 8 KB against 122 KB: the AVE region sits at the right edge of the
tree, under the small last index node.

**Instructions, tightened** (`DIALOG_PERF_ONLY=int-exact`, N = 10,000,
K = 1, each run its own process):

| | main | split |
|---|---|---|
| cold, 3 runs | 14.40–14.66 M | 12.55–12.75 M |
| first warm pass, 2 runs | 4.39–4.42 M | 5.85–5.89 M |
| warm pass, mean of 200, 3 runs | 1.617–1.619 M | 1.615–1.632 M |
| two warm passes, 2 runs | 5.99–6.02 M | 7.44–7.45 M |

Steady warm passes cost the same; the second pass adds 1.6 M in both.
The whole +33% "warm" difference of the 2026-12-07 table is in the
first warm pass after a cold one: a one-time cost of about 1.47 M,
outside the spread. Cold, the split is cheaper (−13%). So at
N = 10,000 the K = 1 cost is neither per-entry filtering (a steady pass
would show it) nor key length; what the first warm pass does once is
not traced (open).

**N = 100,000** (`int-exact`): main reads root + 1 index node + 21
leaves (1.11 MB of leaves), the split root + 2 index nodes + 24 leaves
(1.78 MB). The split's root has 20 children against 18. The leaves its
probes land in average 74 KB against main's 53 KB (both trees average
42.8 KB a leaf). Here the extra cost is tree shape at the probed
positions: more and larger leaves, and one more index node. Whether
the larger leaves are chance at these 20 probe positions or systematic
is open. Range edges were not checked separately; rows returned are
exact in both.

## 2026-12-07 — backlinks at N = 10,000, K ≥ 8

`overlap-shape`, K = 8 and 16: `backlink-any` and `backlink-the` read
the same leaves in both layouts (20 and 19, bytes equal to within
1 KB). The extra block is an index node: the split reads two level-1
nodes, main one, and a larger root (13.8 KB against 0.2 KB at K = 8,
13.5 against 5.1 KB at K = 16). Under the split the VAE region holds
only entity claims, so it is smaller and sits elsewhere relative to the
index boundaries; at these K it straddles two index nodes. So yes: a
boundary moving, at the index level, not more leaves.

## 2026-12-07 — per-row commits and cheap fixes: not reached

The per-commit write census (`DIALOG_PERF_TRACE`, buffered and
`DIALOG_PERF_CANONICAL`) is built but was not run before the tracing
moved to a Linux session with callgrind. No cause above is a defect in
the variant, so no fix was tried behind the setting and no bar was
re-run; the bars' standing is unchanged.

Which results need a Linux callgrind run to settle: the first-warm-pass
cost at K = 1 (retired counts say where it is, not what it is); the
instruction drop of `commit-succeed` under the split; and main's
superlinear replay in `transaction-reads` from 350 entities. Retired
counts (`DIALOG_PERF_RETIRED`) are macOS-only, and spreads in the
tables above are over separate processes on this machine.

## 2026-12-08 — ported onto main, for the callgrind run

**Question.** Can the work move to a Linux machine with callgrind?

**Method.** Every measurement above ran in a worktree whose base was the
`dialog-tui` branch head (`5a64e18c`), not main; "main" in the tables is
that base with the setting off. The uncommitted work was applied to main
(`db993097`) as the branch `research/split-value-index`. Four files
conflicted, because main had since made the covered-claim paths skip a
key that does not parse (`merge::covered_keys`): `covered_keys` now takes
the manifest and keys the third order by `value_index_tag`, and
`screen_history` and `prepare_upstream` pass it the tree's manifest.

**Results.** On the ported branch `cargo fmt --all -- --check` and
`cargo clippy --all --all-targets --all-features -- -D warnings` are
clean. The test suites were **not** run on it: the machine was saturated
by other builds and the run was stopped after an hour without a result.
No number has been re-measured on the port.

**Decision.** Not decided. The first thing the callgrind run does is run
the suites with the setting off and on, then re-measure main against the
split on this base, so the tables above are confirmed or replaced.

## 2026-12-08 — the Linux machine, for callgrind

**Question.** Where do the callgrind counts of this sitting come from, and
what are they comparable to?

**Method.** Recorded the machine before running anything.

**Results.** A cloud VM: Ubuntu 24.04.5, Linux 6.18 (KVM guest), x86_64,
Intel Xeon @ 2.10 GHz (family 6, model 207), 4 vCPUs, 15 GB RAM, glibc
2.39. Valgrind 3.22.0 from the system (`/usr/bin/valgrind`), not the nix
dev shell's; Rust 1.100.1 stable from `rustup`, not the nix-pinned
toolchain. The dialog-perf README measures the system `rustc` 2–6% off
the nix one on the same code, and an instruction count depends on the
CPU's feature flags.

**Decision.** Instruction counts from this sitting are comparable only to
each other, never to `perf/baseline` or to the macOS retired counts of the
earlier entries; ratios (split over main, K = 16 over K = 1) are what
carry over.

## 2026-12-08 — the port, verified

**Question.** Is the port onto main (`db993097`) sound: does every suite
pass with the setting off, and with it on, do the same layout tests fail
and no others?

**Method.** `cargo test -p dialog-search-tree -p dialog-corpus -p
dialog-query -p dialog-repository -p dialog-perf --no-fail-fast`, debug,
with `DIALOG_TREE_VALUE_ORDER` unset and then set to 1. The `dialog-perf`
build already carried this sitting's harness changes (the segment
marker, below).

**Results.** Measured:

| setting | test binaries | passed | failed | ignored |
|---|---|---|---|---|
| off | 22 | 3,287 | 0 | 6 |
| on | 22 | 3,278 | 9 | 6 |

With the setting on, the 7 tests of the earlier list fail, and two more:
`dialog-corpus` `merge::unparsed_record_tests::a_retraction_whose_entity_does_not_parse_is_screened`
and `a_covered_claim_whose_key_does_not_parse_is_left_in_place`. Both came
with main (the covered-claim paths that skip a key that does not parse),
so they did not exist on the earlier base. Their fixture,
`claim_entries`, hand-builds a text claim's third key with tag 2, which a
split tree never holds; `covered_keys`, given the tree's manifest, names
tag 7, so the screening retires a key the fixture did not write. That is
the fixture pinning the layout, the same kind as the 7.

To check the port's own change rather than reason about it, the fixture
now builds the third key with `value_index_tag(String,
&Manifest::default())`, as a fresh tree keys it. Both tests then pass
with the setting off and on. With `covered_keys` put back to tag 2
unconditionally (the code before the port's resolution), both fail with
the setting on: the tests now pin the manifest wiring the port added.

**Decision.** The port is sound: nothing failed with the setting off, and
with it on every failure is a test that pins the tag-2 layout. The list
of tests a pull request would have to settle is the 7, the two merge
fixtures having been made setting-aware here.

## 2026-12-08 — instruments for callgrind

The retired-instruction counter has no Linux counterpart, and a run under
full callgrind instrumentation seeds N = 100,000 rows at K = 32 for hours.
Added to `dialog-perf`, none of them gated and none changing a report
unless asked for:

- `segment(label)` and the exported symbol `dialog_perf_segment`
  (`rust/dialog-perf/src/lib.rs`): a run with
  `--dump-before=dialog_perf_segment` gets one callgrind file per interval
  the harness closes. `overlap-read` closes `<kind>.setup`, `<kind>.cold`
  and `<kind>.warm`, so each kind's cold and warm instructions are counted
  apart, as `instructions.cold` and `.warm` were on macOS.
- `start_instrumentation()` before the measured phase (`run.rs`): valgrind's
  client request for callgrind's `START_INSTRUMENTATION`, a no-op natively
  and when instrumentation is already on (a sweep). With
  `--instr-atstart=no` the seeding runs uninstrumented. Checked on
  `overlap-read` N = 1,000, K = 1: every segment's instructions outside the
  allocator equal those of a fully instrumented run to within 0.02%
  (4,414,324 against 4,414,271 for `int-narrow` cold), at a third of the
  time.
- `perf callgrind <files>`: the instructions a callgrind file collected and
  those in the allocator, read the way `sweep` reads them.
- `DIALOG_PERF_ONLY` takes a comma-separated list of kinds;
  `DIALOG_PERF_SHIFT=<w>` moves every probe of `overlap-read` and
  `overlap-shape` on by `w` windows; `DIALOG_PERF_SALT=<s>` puts `s` into
  the text values the `stuff` scenarios write (`name<s>-i`,
  `role<s>-i`, `renamed<s>-i`): the same layout under other key bytes.
- The `trace-reshape` feature (`dialog-search-tree` and `dialog-perf`):
  counts which path each edit a batch replays takes through the transient
  tree's `apply` (`rust/dialog-search-tree/src/reshape_census.rs`), by the
  edit key's tag, printed as `reshape <path> t<tag> <count>`. Off, nothing
  is compiled.

## 2026-12-08 — the first warm pass at K = 1

**Question.** What does the first warm pass after a cold one do once, that
costs the split 1.47 M more retired instructions at N = 10,000, K = 1?

**Method.** `overlap-read` N = 10,000, K = 1, `DIALOG_PERF_ONLY=int-exact`,
`DIALOG_PERF_REPEAT=1` and `2`, both layouts, under callgrind with the
segment dumps; per-function inclusive costs of the warm segment
(`callgrind_annotate --inclusive=yes`), the second pass taken as the
REPEAT=2 warm segment less the REPEAT=1 one; calls into
`StreamingLeaf::next_key` counted from the call records.

**Results.** Measured, instructions outside the allocator unless marked:

| | main | split |
|---|---|---|
| cold pass | 12.07 M | 10.46 M |
| first warm pass | 3.16 M | 4.32 M |
| second warm pass (total) | 1.22 M | 1.20 M |
| keys decoded (`next_key` calls), cold | 7,370 | 5,203 |
| keys decoded, first warm | 3,844 | 5,847 |
| keys decoded, second warm | 0 | 0 |
| `next_key` inclusive, first warm | 2.09 M | 3.18 M |

The macOS shape repeats: the split is cheaper cold, dearer in the first
warm pass, and equal from the second on. The whole first-warm difference
is key decoding, at the same 543 instructions a key in both layouts.

**Cause.** `PersistentNode::should_memoize_keys`
(`rust/dialog-search-tree/src/node/persistent.rs`, on `Buffer::should_memoize`
in `dialog-common`): a leaf's first touch streams its keys only as far as
the scan needs, and its second touch decodes the whole leaf into a memo
(`materialize_keys`) that later touches reuse. The cold pass is every
leaf's first touch, the first warm pass its second. The two passes
together decode 11,214 keys under main and 11,050 under the split: the
same work, divided differently. The split's probes stop earlier in their
leaves cold (so the cold pass is cheaper) and leave more of each leaf to
the memo decode. Which part of a leaf a probe lands in is where the leaf
boundaries fall, so this is neither inherent to the layout nor a defect in
the variant; it is a property of the memo policy, and a bar read from a
first warm pass alone would be reading it.

**Decision.** The K = 1 warm difference at N = 10,000 is explained. This
sitting reports the cold pass and the first warm pass as the macOS one
did, and the result says which pass a bar's number comes from.

## 2026-12-08 — larger leaves at N = 100,000, K = 1

**Question.** Are the larger and more numerous leaves the split's probes
land in at N = 100,000, K = 1 systematic, or chance at the 20 probe
positions?

**Method.** `overlap-shape` N = 100,000, K = 1, both layouts, at six probe
offsets: `DIALOG_PERF_SHIFT` = 0, 37, 125, 250, 333, 421 windows (the
probes are 500 windows apart, so these land in other leaves). Natively;
the counters repeat exactly.

**Results.** Measured, `int-exact`'s cold path (blocks by level; average
bytes of the leaves read):

| shift | main leaves | main KB a leaf | split leaves | split KB a leaf | main / split level-1 nodes | `int-narrow` blocks main / split |
|---|---|---|---|---|---|---|
| 0 | 21 | 52.9 | 24 | 74.3 | 1 / 2 | 23 / 28 |
| 37 | 20 | 88.4 | 20 | 69.8 | 1 / 2 | 22 / 23 |
| 125 | 20 | 67.4 | 20 | 56.0 | 1 / 2 | 24 / 23 |
| 250 | 20 | 86.4 | 20 | 83.1 | 1 / 2 | 23 / 24 |
| 333 | 20 | 61.7 | 20 | 63.6 | 1 / 2 | 29 / 25 |
| 421 | 20 | 82.3 | 20 | 93.4 | 1 / 2 | 22 / 23 |

Index bytes read: main 151.0 KB, split 100.5 KB at every shift. Both trees
have depth 3; main's root has 18 children, the split's 20.

**Cause.** The extra leaves and the larger leaves are the default probe
positions: at the five other offsets both read 20 leaves, and the leaf
sizes go either way. What holds at every offset is one more level-1 node
under the split. Inferred from the census, not traced node by node: the
tag-7 region is 929 leaves for three scalar attributes, so attribute 0's
integers are a run of about 310 leaves, and that run straddles two
level-1 nodes where main's integer band sits under one. It is the same kind of boundary as the
backlinks' extra index node, and costs fewer bytes (the split's index
nodes on the path are smaller). Not a defect.

**Decision.** At N = 100,000, K = 1 the split's narrow reads cost one
index node more and otherwise what the probes' leaves happen to hold;
the macOS K = 1 table (one shift) overstates the difference.

## 2026-12-08 — per-row commits: which blocks

**Question.** Why does a one-row commit at K = 16 write more under the
split, and is it the end of every attribute's run being rewritten?

**Method.** `overlap-append` with `DIALOG_PERF_TRACE=1` (the blocks of each
of the 50 commits sorted into leaves and index nodes by the key tags they
hold), buffered and with `DIALOG_PERF_CANONICAL=1` (every write buffer
flushed), N = 1,000 and 10,000, K = 1 and 16, both layouts. Natively; the
counters repeat exactly.

**Results.** Measured, leaf blocks written over the 50 commits, by region
(`t1` the AEV region, `t2` VAE, `t7` the split's AVE; a leaf holding two
regions counted under both is listed with them):

| commit | N | K | main t2 leaves | split t2 + t7 leaves | t1 leaves main / split | all blocks main / split |
|---|---|---|---|---|---|---|
| canonical | 1,000 | 16 | 247 + 28 (t2+3) | 92 + 2,706 | 2,612 / 2,612 | 3,242 / 5,743 |
| canonical | 10,000 | 16 | 350 + 41 | 216 + 2,903 | 2,697 / 2,701 | 3,597 / 6,347 |
| canonical | 1,000 | 1 | 240 | 90 + 150 | 336 / 336 | 839 / 789 |
| canonical | 10,000 | 1 | 299 + 50 | 199 + 200 | 391 / 391 | 1,043 / 1,093 |
| buffered | 1,000 | 16 | 94 + 15 | 31 + 468 | 287 / 422 | 596 / 1,111 |
| buffered | 10,000 | 16 | 68 + 4 | 31 + 208 | 348 / 259 | 713 / 800 |
| buffered | 1,000 | 1 | 13 | 7 + 6 | 21 / 21 | 113 / 111 |
| buffered | 10,000 | 1 | 42 + 4 | 26 + 0 | 44 / 35 | 163 / 131 |

**Cause.** Yes. Flushed, a one-row commit at K = 16 rewrites about 54 to
58 leaves of the tag-7 region under the split, which is what the AEV
region rewrites in both layouts (52 to 54): one leaf at the end of each of
the 48 scalar attributes' runs, since every new row's values are each
attribute's latest. Main's value region holds those values in three bands
and rewrites 5 to 8 leaves. Buffered, the index nodes absorb most of it
(9.4 against 2.2 leaves a commit at N = 1,000; 4.2 against 1.4 at 10,000),
and the remainder is the gap the bar measures. At K = 1 the value regions
write the same number of leaves; the split's smaller totals there are the
buffers flushing other regions at other times (t0 and t1 differ too).

Inherent to the layout for values that grow with time, as timestamps do:
an attribute-first order puts each attribute's newest values at its own
run's end, exactly as AEV puts each attribute's newest entity there. Not
a wiring defect, so nothing to fix behind the setting.

**Decision.** The commit bar's failure at K = 16 is the layout's price for
append-heavy attributes, about one more leaf per scalar attribute per
commit before buffering.

## 2026-12-08 — commit-succeed and main's replay in transaction-reads

**Question.** Why does `commit-succeed` run about half the instructions
under the split, and why does main's replay in `transaction-reads` grow
faster than its entities from 350 on?

**Method.** Callgrind on `commit-succeed` (500) and `transaction-reads`
(300, 400), both layouts, per-function inclusive costs; then the
`trace-reshape` build at sizes 100 to 1,000 and 200 to 600; then the same
under `DIALOG_PERF_SALT`, which writes the same layout with other text
values (other key bytes, so other cut coins), and callgrind on four salts.

**Results.** Measured. Instructions outside the allocator: `commit-succeed`
981.9 M main, 410.5 M split (−58%); `transaction-reads` 400: 561.1 M against
375.0 M (−33%); at 300: 250.9 M against 229.6 M. Under main, 467 M of
`commit-succeed` is in `reshape_path` (with `regroup_entries_reusing`,
`merge_forced_run`, `cut_plan`, `frame_cut_positions`) below
`hitchhiker::replay_ops`; the split never enters `reshape_path` there.

Which path the replayed edits take (`trace-reshape`), the
`widened-forced-run` count by region:

| scenario, size | main | split |
|---|---|---|
| commit-succeed 100, 200 | none | none |
| commit-succeed 300 | t2: 1 | t3: 1 |
| commit-succeed 400 | t2: 251 | t3: 1, t5: 1 |
| commit-succeed 500 | t2: 502, t3: 22 | t3: 23 |
| commit-succeed 600 | t2: 398 | t3: 1, t5: 1 |
| commit-succeed 700 | t2: 276, t3: 58 | t3: 59, t5: 1 |
| commit-succeed 800 | t1: 2, t2: 578 | t3: 1, t5: 1 |
| commit-succeed 1,000 | t1: 3, t2: 989, t3: 112 | t1: 3, t3: 113, t5: 2 |
| transaction-reads 300 | t2: 1 | t3: 1 |
| transaction-reads 350 | t2: 151 | t3: 1 |
| transaction-reads 400 | t2: 251 | t3: 1, t5: 1 |
| transaction-reads 450 | t2: 440 | t3: 1, t5: 4 |

Then `commit-succeed` 500 with the text values salted:

| salt | widened, main | widened, split | instructions main | instructions split | split / main |
|---|---|---|---|---|---|
| none | t2: 502, t3: 22 | t3: 23 | 981.9 M | 410.5 M | −58% |
| a | none | none | 245.2 M | 207.0 M | −16% |
| b | none | t5: 2, t7: 53 | 199.6 M | 373.5 M | +87% |
| c | none | none | | | |
| d | t3: 52 | t3: 276 | | | |
| e | t1: 63, t2: 96 | t1: 63 | | | |
| f | none | none | | | |
| g | t2: 107 | none | 403.1 M | 186.7 M | −54% |

`transaction-reads` 400 salted: main's tag-2 forced run is gone under all
seven salts; instructions a: 226.2 M against 209.2 M (−8%), b: 195.8 M
against 242.6 M (+24%).

**Cause.** One mechanism for both. When a leaf frame passes the frame
ceiling (3 × `max_segment`) with no cut drawn, the tree force-splits it,
and the pieces' anchors are a function of the whole run. So
`TransientTree::apply` (`rust/dialog-search-tree/src/tree/transient.rs`)
sends every membership-changing edit into such a run through
`merge_forced_run`, which merges the run back and regroups it whole
(`reshape_path`): a cost per edit in proportion to the run, so a batch of
edits into one run is quadratic. In the unsalted data main's value region
has such a run where the renames land, from 350 entities on, and the
split's region does not. Salting the values moves it: it disappears from
main, or appears in the split's region (salt b, where the split costs 87%
more). It is where the key hashes put the cuts, frozen by a dataset whose
keys repeat from one size to the next: not inherent to the layout, and not
a defect in the variant. The −50% of the catalog is chance in the split's
favour, as the subscriptions' +5% was chance against it.

**Found on the way, about main:** the regroup per edit is main's cost too
(salts e and g, unsalted 350 to 1,000). A batch of n inserts into one
force-split run regroups it n times. It is a property of the search
tree's forced-run widening, not of this research; noted for its own
topic.

**Decision.** `commit-succeed`'s and `transaction-reads`' instruction
differences are not evidence for or against the split. The catalog's
comparison is read with that in mind (below).

## 2026-12-08 — the K sweep under callgrind

**Question.** Do the read bars stand where the macOS sitting put them
when instructions are counted exactly, outside the allocator?

**Method.** `overlap-read` under callgrind (`cgrun.sh`: seeding
uninstrumented, one dump per segment the harness closes, so each kind's
cold pass and first warm pass are counted apart), main and split from one
binary. N = 1,000 and 10,000 at K = 1, 2, 4, 8, 16, 32, three runs each;
N = 100,000 at K = 1, 2, 4, 8, 16, one run each. Instructions are those
outside the allocator, the perf gate's measure; the medians are in the
results file. `text-value-only` under callgrind at N = 1,000 (all K) and
10,000 (K ≤ 4); beyond that it costs up to hundreds of billions of
instructions per point, so its larger points ran natively for blocks.

**Results.** Measured. Blocks and bytes read repeated exactly in every
run, and at N = 1,000 they equal the macOS sitting's block for block
(`int-narrow` main 5, 8, 15, 23, 33, 43; split 5, 5, 5, 5, 6, 6).
Instructions outside the allocator spread by at most 0.11% over three
runs (totals, allocator included, by up to 6.4%: the heap's layout).
Main's K = 16 over its own K = 1 against the split's, by the bar's
measures:

| kind | N | blocks main / split | cold instr main / split | first warm pass main / split |
|---|---|---|---|---|
| int-narrow | 1,000 | 6.60× / 1.20× | 4.96× / 1.10× | 5.43× / 1.01× |
| int-narrow | 10,000 | 2.18× / 1.00× | 1.67× / 1.05× | 3.37× / 1.01× |
| int-narrow | 100,000 | 1.83× / 1.00× | 2.18× / 1.07× | 2.13× / 1.02× |
| float-narrow | 1,000 | 4.00× / 1.25× | 4.19× / 1.12× | 4.94× / 1.01× |
| float-narrow | 10,000 | 1.65× / 1.00× | 2.03× / 1.02× | 2.79× / 0.99× |
| float-narrow | 100,000 | 1.45× / 1.00× | 1.59× / 0.98× | 1.70× / 0.99× |
| text-prefix | 1,000 | 7.75× / 1.17× | 4.98× / 1.06× | 6.13× / 1.01× |
| text-prefix | 10,000 | 1.63× / 1.00× | 1.76× / 1.00× | 2.77× / 0.96× |
| text-prefix | 100,000 | 1.68× / 1.00× | 1.85× / 1.05× | 1.90× / 1.01× |

- The split's own K = 16 is within 1.25× of its K = 1 everywhere: that
  half of the success bar holds at every N.
- Main's half: at least 3× on every measure at N = 1,000 (success); at
  N = 10,000 between 1.63× and 3.37× depending on kind and measure
  (`int-narrow`'s first warm pass clears 3×, its cold pass is under 2×);
  at N = 100,000 under 2× on blocks for all three kinds and on
  instructions for `float-narrow` and `text-prefix` (failure), 2.1–2.2×
  for `int-narrow`'s instructions (middle).
- The same standings as on macOS except two borderline cells that move
  with the measure, not the machine: `int-narrow` at N = 10,000, first
  warm pass, 3.37× here against 2.9× on macOS (retired instructions,
  allocator included), and `int-narrow` at N = 100,000, 2.13× against
  1.97×. The bar does not say which instruction count it means; on the
  gate's measure these two land one category higher.
- Backlinks: blocks equal at N = 1,000 and 100,000 (every K) and at
  N = 10,000 for K ≤ 4; one or two blocks more under the split at
  N = 10,000, K ≥ 8, as before (an index node). Instructions within 1% at
  N = 100,000 and at N = 10,000 for K ≤ 4; +3.9% to +4.7% cold at
  N = 10,000, K = 8 and 16 (the extra node's decode); at N = 1,000 the
  split is 0.5–9.6% cheaper for K ≤ 8 and 2–5% dearer cold at K = 16
  and 32.
- At N = 100,000, K = 1 the split costs more than main again (28 against
  23 blocks, 16.9 against 11.9 M cold): the shape of unknown 2 at these
  probe positions ("larger leaves at N = 100,000, K = 1").
- Not run: N = 100,000 at K = 32. Under valgrind the seed of that point
  outgrew this machine: the split's run was killed by the kernel at
  4.4 GB beside three others, and main's was stopped at 4.6 GB after 2 h
  24 min, still seeding, to let the K = 16 pair finish. K = 32 does not
  enter the bar (K = 16 over K = 1).

**Decision.** The bar's standings are the macOS sitting's: success at
N = 1,000, failure on blocks at N = 10,000 for `float-narrow` and
`text-prefix` and at N = 100,000 for all three, the middle elsewhere.
Nothing to fix in the variant; no bar moved.

## 2026-12-08 — commit and append under callgrind

**Question.** Does the commit bar stand when the write path's
instructions are counted exactly?

**Method.** `overlap-commit` (the seed, measured, about 20,000 claims a
transaction) at N = 300, 1,000 and 10,000 and `overlap-append` (50 rows,
one transaction each, onto N rows) at N = 1,000 and 10,000, K = 1 and 16,
under callgrind. Three runs per point at N ≤ 1,000; one at N = 10,000,
where the three-run points had already shown blocks exact and
instructions outside the allocator within 0.06%.

**Results.** Measured; split against main.

| scenario | N | K | blocks | bytes | instructions |
|---|---|---|---|---|---|
| commit | 300 | 1 | 36 → 37 (+2.8%) | +0.1% | −0.2% |
| commit | 300 | 16 | 231 → 228 (−1.3%) | +0.4% | −0.9% |
| commit | 1,000 | 1 | 96 → 95 (−1.0%) | +0.0% | −0.3% |
| commit | 1,000 | 16 | 856 → 926 (+8.2%) | +13.5% | −14.0% |
| commit | 10,000 | 1 | 1,210 → 1,209 (−0.1%) | −0.3% | −13.0% |
| commit | 10,000 | 16 | 10,007 → 11,328 (+13.2%) | +19.3% | −30.9% |
| append | 1,000 | 1 | 113 → 111 (−1.8%) | +4.8% | −19.1% |
| append | 1,000 | 16 | 596 → 1,111 (+86.4%) | +79.7% | −0.1% |
| append | 10,000 | 1 | 163 → 131 (−19.6%) | −23.1% | −16.6% |
| append | 10,000 | 16 | 713 → 800 (+12.2%) | +9.2% | −2.2% |

Blocks and bytes are the macOS sitting's exactly. Instructions outside
the allocator are lower or equal under the split at every point, down to
−31%; the per-row commits' extra blocks at K = 16 are the leaves of the
attribute-first region each commit rewrites ("per-row commits: which
blocks").

The one disagreement with macOS is `overlap-append` at K = 16, where the
retired instructions there were +13.0% (N = 1,000) and +3.0%
(N = 10,000) under the split. Outside the allocator they are −0.1% and
−2.2% here; with the allocator, callgrind's totals are +3.1%
(4,343 → 4,479 M; the allocator's share 794 → 931 M, +17%) and −6.2%.
So the split's extra instructions on macOS were allocation (inferred: the
allocations of the larger set of rewritten leaves), whose cost depends on the platform's
allocator; the work outside it is the same.

**Decision.** The commit bar fails as on macOS: past 5% on blocks and
bytes at K = 16 whenever more than one transaction writes, at both N.
A one-transaction seed is within the bar (N = 300). Instructions are no
argument either way: they are lower everywhere, partly through main's
forced-run widening ("commit-succeed and main's replay").

## 2026-12-08 — the catalog under callgrind

**Question.** Which gated scenarios does the split regress on the gate's
own measure?

**Method.** `perf sweep` (callgrind, the gate's configuration) three
times under each setting, then `perf compare --base` main against split
for each round, and main against main and split against split across
rounds.

**Results.** Measured. Across rounds each setting is within 0.1% of
itself on every scenario, counters exact. Main against split, identical
in all three rounds, the gate's regressions (instructions over 1%,
counters exact):

| scenario | instructions outside the allocator | counters |
|---|---|---|
| subscribe-fanout | +4.6% | alloc calls +9.5%, alloc bytes +3.2%, put bytes 3,824 → 3,968 |
| subscribe-pulled | +4.5% | alloc calls +9.5%, alloc bytes +2.9%, get bytes 3,824 → 3,968 |
| number-scan | +1.5% | unchanged |
| transaction-reads | −8.5% | realloc'd bytes +28.7% |

and improvements past 1%: `number-range-mixed` −68%, `commit-succeed`
−58%, `number-range-wide` −52%, `first-query` −11%,
`number-range-narrow` −11%, `commit-derived` −8.5%, `query-member`
−2.1%. Every other scenario within 1%. `export-walk` returns 57 items
under the split against 49: the export streams every node, and the
split's value region holds 19 leaves where main's holds 10, for the same
4,000 entries and 0.1% more bytes.

Whether those 8 nodes are the layout or chance: `export-walk` over its
data with the text values salted (`DIALOG_PERF_SALT`, 11 salts and none),
nodes in the whole tree:

| salt | none | a | b | c | d | e | f | g | h | i | j | k |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| main | 49 | 55 | 58 | 54 | 57 | 41 | 54 | 58 | 45 | 52 | 56 | 55 |
| split | 57 | 59 | 56 | 48 | 54 | 44 | 53 | 70 | 48 | 56 | 53 | 54 |

Main averages 52.8, the split 54.3; the split is larger in 6 of 12; the
paired difference is +1.5 ± 1.5 (standard error), not distinguishable
from none. The unsalted +8 is where the cuts fall in that one dataset.

The same as macOS: `subscribe-*` (+5.2% and +5.8% retired there) and
`number-scan` (+2.0%) regress; the counters that move are the same.
`transaction-reads` differs (−0.6% on macOS, −8.5% here); the base moved
from `5a64e18c` to `db993097` between the sittings, and its cost is the
forced-run widening traced above, which depends on where the cuts fall.

**Decision.** The "no gated scenario regresses" bar fails, as on macOS:
`subscribe-fanout`, `subscribe-pulled` and `number-scan` regress past
the gate's 1%. The subscriptions' cause is traced (two more root
children at the catalog's size; "why the subscriptions allocate more
under the split"); the salt test above says such shape differences go
either way between datasets, so the catalog's regressions and its
improvements are both partly where one dataset's cuts fall. The bar is
stated against the catalog as it is, and against it the split fails.

## How to reproduce

From the repository root, in the dev shell or with a stable toolchain:

```sh
cargo build -p dialog-perf --release
# one run: N rows, K attributes per value type, the main layout
DIALOG_PERF_K=16 target/release/perf run overlap-read --size 10000
# the split layout, from the same binary
DIALOG_PERF_K=16 DIALOG_TREE_VALUE_ORDER=1 target/release/perf run overlap-read --size 10000
# commit cost: batched seed, and one row per transaction
DIALOG_PERF_K=16 target/release/perf run overlap-commit --size 10000
DIALOG_PERF_K=16 target/release/perf run overlap-append --size 10000
# the catalog under each layout, with retired instructions (macOS)
DIALOG_PERF_RETIRED=1 target/release/perf sweep --no-callgrind --out-dir "$TMPDIR/main"
DIALOG_PERF_RETIRED=1 DIALOG_TREE_VALUE_ORDER=1 target/release/perf sweep --no-callgrind --out-dir "$TMPDIR/split"
target/release/perf compare --base "$TMPDIR/main" "$TMPDIR/split"
# the variant's tests, and every suite under the split
cargo test -p dialog-corpus split_order
DIALOG_TREE_VALUE_ORDER=1 cargo test -p dialog-search-tree -p dialog-corpus -p dialog-query -p dialog-repository --no-fail-fast
```

The sitting's whole sequence (interleaved runs, then the tables) is
[`results/2026-12-07/scripts/queue.sh`](results/2026-12-07/scripts/queue.sh)
with the scripts beside it; they expect the release binary copied to
`$TMPDIR/split/perf-split2` (and a build of main without the variant at
`$TMPDIR/split/perf-main` for the one sweep that checks main is main).
On a fresh checkout produce them with
`mkdir -p "$TMPDIR/split" && cargo build -p dialog-perf --release && cp target/release/perf "$TMPDIR/split/perf-split2"`,
and for `perf-main` the same build from a checkout of `main`.

The traces (the entries from "tracing: the instruments" on):

```sh
cargo build -p dialog-perf --release
export PERF_BIN="$PWD/target/release/perf"
S=research/split-value-index/results/2026-12-07/scripts
# the tree after the measured phase, any scenario (stderr, `shape` lines)
DIALOG_PERF_SHAPE=1 target/release/perf run subscribe-fanout
# root children against allocation calls over sizes, both layouts
python3 $S/fanout.py "$TMPDIR/fanout" subscribe-fanout 100,150,200,250,300,350,400 1
python3 $S/fanout.py "$TMPDIR/fanout" transaction-reads 200,250,300,350,400,450 1
# census and read paths of the overlap rows; view side by side
python3 $S/trace.py "$TMPDIR/shape" overlap-shape 10000 1,8,16 1 main,split
python3 $S/shapeview.py "$TMPDIR/shape" 10000 1 plain path.
# one read kind, its warm pass repeated
DIALOG_PERF_ONLY=int-exact DIALOG_PERF_REPEAT=200 target/release/perf run overlap-read --size 10000
# allocation stacks (aarch64 macOS only: elsewhere no addresses are
# recorded; use callgrind instead)
DIALOG_PERF_ALLOC_STACKS=main.txt target/release/perf run subscribe-fanout
DIALOG_TREE_VALUE_ORDER=1 DIALOG_PERF_ALLOC_STACKS=split.txt target/release/perf run subscribe-fanout
python3 $S/stacks.py target/release/perf main.txt split.txt --depth 6
```

The callgrind sitting of 2026-12-08 (Linux, valgrind 3.22; the scripts
are in [`results/2026-12-08/scripts/`](results/2026-12-08/scripts/),
`jobs.txt` is the order the runs were queued in):

```sh
cargo build -p dialog-perf --release
export PERF_BIN="$PWD/target/release/perf"
S=research/split-value-index/results/2026-12-08/scripts
mkdir -p "$TMPDIR/runs/read"
# one overlap run under callgrind: seeding uninstrumented, one dump per
# segment the harness closes (setup, cold, warm of each kind), summarised
# to <name>.tsv as label, collected, allocator, outside the allocator
$S/cgrun.sh "$TMPDIR/runs/read" overlap-read 10000 16 main 1
$S/cgrun.sh "$TMPDIR/runs/read" overlap-read 10000 16 split 1
# the same by hand
DIALOG_PERF_K=16 valgrind --tool=callgrind --instr-atstart=no \
  --collect-atstart=no --toggle-collect=dialog_perf_measured --cache-sim=no \
  --dump-before=dialog_perf_segment --callgrind-out-file=cg \
  target/release/perf run overlap-read --size 10000
target/release/perf callgrind cg.1 cg.2 cg   # collected, allocator, outside
# every job of the sitting, three at a time, then the tables and charts
export W="$TMPDIR" S="$PWD/$S" && cp target/release/perf "$W/perf"
mkdir -p "$W"/runs/{read,commit,append,native,sweep}
python3 $S/queue.py $S/jobs.txt "$W/queue.log" 3 12
python3 $S/collect.py "$W/runs/read" "$W/runs/read.json"
python3 $S/report.py "$W/runs" "$W/out/svg" "$W/out/body.md"
python3 $S/catalog.py "$W/runs/sweep"
for r in 1 2 3; do target/release/perf compare --base "$W/runs/sweep/main-r$r" "$W/runs/sweep/split-r$r"; done
# probe positions moved on (unknown 2), and other seed data (unknowns 4, 5)
DIALOG_PERF_SHIFT=37 DIALOG_PERF_ONLY=int-exact target/release/perf run overlap-shape --size 100000
DIALOG_PERF_SALT=a target/release/perf run commit-succeed
# which TransientTree::apply path each commit took, per index tag
cargo build -p dialog-perf --release --features trace-reshape
target/release/perf run transaction-reads --size 400 2>&1 | grep '^reshape'
# per-function difference of two callgrind outputs (inclusive)
python3 $S/incl.py main=main.cg split=split.cg --top 30
```

`jobs.txt` names its paths under `$W` (the runs, and the binary at
`$W/perf`) and `$S` (the scripts); `trace-jobs.txt` holds the probe-shift
runs of unknown 2. A run that closes no segment (commit, append) needs
the `cgrun.sh` here; an older copy failed after valgrind on those, and
`retsv.sh` summarises the dumps such a run left.

`DIALOG_PERF_RETIRED` and every `*.instructions*` counter it feeds are
macOS-only (`proc_pid_rusage`); on Linux they are absent and the
instruction counts come from callgrind (`perf sweep` runs it by
default, or the callgrind sitting's commands above).
`fanout.py` reads `retired.instructions` and prints `None` without it;
`stacks.py` needs `atos` (macOS).
