# Split value index: journal

## Where things stand

**Status: Exploring.** Measured on every axis but soak. By the bars as
written, the split **fails**: it costs more than 5% on commit blocks and
bytes at K = 16 whenever there is more than one commit, and it regresses
gated scenarios (`subscribe-fanout` and `subscribe-pulled` allocate 9.5%
more and run 5–6% more instructions; traced to two more leaves, and so
two more root children, where the leaf boundaries happen to fall at
the catalog's size of 200: at 100, 150 and 400 notes the split
allocates less). The read side is what the
hypothesis said: under the split a per-attribute range, prefix or exact
value costs the same at every K, and main's grows with K; at N = 1,000
main's growth clears the success bar's 3×, at N = 10,000 it does not
(1.6–2.2× on blocks, 2.4–2.9× on instructions), and at N = 100,000 it is
under 2× on both (1.45–1.97×), which is the failure condition's own
words. A wide range keeps growing with K on main at every N (16× in
blocks at N = 100,000). At K = 1 the split reads cost up to 38% more than
main's at N = 10,000 and 100,000: at 10,000 that is all in the first
warm pass after a cold one (steady passes cost the same, cold costs
13% less); at 100,000 the probes land in more and larger leaves.
Backlinks are equal in blocks except one or two at N = 10,000, K ≥ 8:
the same leaves, plus one index node where the smaller VAE region now
straddles an index boundary. A value-only scalar lookup becomes a
scan of every scalar claim (504 billion instructions for 20 lookups at
N = 100,000, K = 16). Moving the
status to Shelved, or asking for a variant that keeps the read gain
without the write cost, is the maintainer's call.

Built, on the branch `research/split-value-index` (ported onto main
`db993097`, see the last entry; every number below was measured before
the port, on the `dialog-tui` head `5a64e18c`): the variant behind `DIALOG_TREE_VALUE_ORDER=1` (a
fresh tree's manifest gets `value_order = 1`); the `overlap-read`,
`overlap-commit` and `overlap-append` scenarios and the retired
instruction counter in `dialog-perf`; the tracing instruments
(`overlap-shape`, `DIALOG_PERF_SHAPE`, `DIALOG_PERF_ALLOC_STACKS`,
`DIALOG_PERF_TRACE`, `DIALOG_PERF_CANONICAL`, `DIALOG_PERF_ONLY`,
`DIALOG_PERF_REPEAT`; journal, "tracing: the instruments"); and a fix
to a bug on main that this found, a value prefix on a named attribute
missing values, now its own pull request (#995).

Tables and charts: [`results/2026-12-07.md`](results/2026-12-07.md);
the traces' tables are in the journal, from "tracing: the instruments"
on.

### Open for the callgrind run

No cause found so far is a defect in the variant; no bar's standing
moved. Still without a cause (commands from a Linux checkout, in the
dev shell, after `cargo build -p dialog-perf --release`; run each with
and without `DIALOG_TREE_VALUE_ORDER=1`):

- **The first warm pass at K = 1, N = 10,000** (+1.47 M instructions
  once, under the split). Measure the measured phase with one warm pass
  and with two, and diff the per-function costs:
  `DIALOG_PERF_ONLY=int-exact DIALOG_PERF_REPEAT=1 valgrind --tool=callgrind --toggle-collect=dialog_perf_measured --callgrind-out-file=r1.cg target/release/perf run overlap-read --size 10000`,
  then `DIALOG_PERF_REPEAT=2` into `r2.cg`, and `callgrind_annotate`
  each.
- **Larger leaves on the K = 1 path at N = 100,000.** Whether they are
  chance at the 20 probe positions: rerun `overlap-shape` with other
  probe positions (change `window` in `overlap.rs`) and compare
  `path.int-exact.level2.bytes`:
  `target/release/perf run overlap-shape --size 100000`.
- **Per-row commits** (+86% blocks at N = 1,000, +12% at 10,000), and
  whether the end of every attribute's run is rewritten: the
  per-commit write census, buffered and canonical:
  `DIALOG_PERF_K=1 DIALOG_PERF_TRACE=1 target/release/perf run overlap-append --size 1000`,
  the same with `DIALOG_PERF_CANONICAL=1`, at N = 1,000 and 10,000 and
  K = 1 and 16; read the `write.leaf.*`, `write.index.*` and
  `write.buffered.*` counters.
- **Why `commit-succeed` runs 50% fewer instructions** under the split:
  `valgrind --tool=callgrind --toggle-collect=dialog_perf_measured --callgrind-out-file=cs.cg target/release/perf run commit-succeed`.
- **Main's replay in `transaction-reads` from 350 entities** (2–4× the
  bytes and up to 38% more instructions than the split, growing faster
  than the entities): the same callgrind command on
  `perf run transaction-reads --size 400`, looking under
  `hitchhiker::replay`.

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

`DIALOG_PERF_RETIRED` and every `*.instructions*` counter it feeds are
macOS-only (`proc_pid_rusage`); on Linux they are absent and the
instruction counts come from callgrind (`perf sweep` runs it by
default, or the commands under "Open for the callgrind run").
`fanout.py` reads `retired.instructions` and prints `None` without it;
`stacks.py` needs `atos` (macOS).
