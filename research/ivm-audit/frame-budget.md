# The 60 FPS line: a single-fact change against a 16 ms frame

Measured on `research/ivm-audit` at the merge of
`perf/premise-query-maintained` (`cbb0480`), whose change touches neither
shape measured here. Release build, one 4-core Intel Xeon at 2.10 GHz in
a cloud container, nothing else running. No tuning: this part measures.

## What was measured

`rust/dialog-perf/examples/frame_budget.rs`. Two views:

- **stored field**: `item/title`, a concept of one stored field, one row
  per item;
- **two-entity join**: `view/employer-name` of a person, a rule reading
  the person's `person/employer` and that company's `company/name`
  (a company per ten people).

Each at 100, 1,000 and 10,000 rows, with the facts held in three ways:

- **durable branch**: the facts in the branch's tree, every change a
  commit (`Branch::transaction ... commit().publish()`);
- **`session:`, stack transaction**: the facts only in a stack's
  `session:` layer, every change a stack transaction writing
  `.at(session_layer())`;
- **`session:`, layer write**: the same facts, every change applied to the
  `session:` layer's `Ephemeral` directly (`Ephemeral::apply`).

The rules (for the join) are in the branch's tree in every case. One
change is one fact: an item renamed, or a person moved to another company,
under cardinality one, so the subscription's delta is that row's old value
retracted and its new one asserted. The time is the write, then
`Subscription::poll` to the delta, on a single-threaded tokio runtime,
through `dialog_perf::env::Env` (a volatile peer, its archive traffic
tallied). Each case: the view built and polled once, 20 untimed changes,
200 timed ones; every timed poll is checked to give a delta of exactly one
asserted and one retracted row and no recompute. The whole program ran
three times; the table gives the median of the three runs' p50 and p99,
with the three runs' range. The raw output is in
[`results/2026-12-01-frame-budget/`](results/2026-12-01-frame-budget/).

"Changes per 16 ms" is 16,000 µs over the change's total, the number of
such changes, each written and polled on its own, that fit in a frame.
A frame that writes several changes and polls once would fit more; that
was not measured.

## Results

| shape | facts held in | rows | write p50 µs | poll p50 µs | total p50 µs | total p99 µs | changes per 16 ms, p50 | at p99 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| stored field | durable branch | 100 | 602 (596–632) | 427 (402–433) | 1,026 (1,013–1,054) | 2,578 (2,517–2,582) | 15 | 6 |
| stored field | durable branch | 1,000 | 405 (380–407) | 415 (407–429) | 835 (785–845) | 2,830 (2,696–4,640) | 19 | 5 |
| stored field | durable branch | 10,000 | 515 (510–517) | 624 (615–638) | 1,150 (1,125–1,150) | 12,252 (11,724–12,398) | 13 | 1 |
| stored field | `session:`, stack transaction | 100 | 113 (112–179) | 41 (40–79) | 156 (152–264) | 428 (215–474) | 102 | 37 |
| stored field | `session:`, stack transaction | 1,000 | 106 (98–109) | 43 (39–44) | 152 (137–156) | 289 (224–441) | 105 | 55 |
| stored field | `session:`, stack transaction | 10,000 | 145 (139–156) | 57 (52–59) | 206 (194–218) | 468 (417–679) | 77 | 34 |
| stored field | `session:`, layer write | 100 | 5 (5–8) | 27 (27–37) | 32 (32–45) | 90 (90–236) | 500 | 177 |
| stored field | `session:`, layer write | 1,000 | 7 (6–9) | 29 (28–41) | 36 (34–50) | 237 (69–287) | 444 | 67 |
| stored field | `session:`, layer write | 10,000 | 9 (8–11) | 31 (31–41) | 40 (39–53) | 92 (84–311) | 400 | 173 |
| two-entity join | durable branch | 100 | 375 (363–381) | 501 (484–508) | 891 (846–927) | 1,721 (1,499–3,837) | 17 | 9 |
| two-entity join | durable branch | 1,000 | 440 (421–486) | 542 (523–598) | 984 (956–1,076) | 3,053 (3,051–3,460) | 16 | 5 |
| two-entity join | durable branch | 10,000 | 422 (389–426) | 1,318 (1,230–1,335) | 1,739 (1,624–1,789) | 16,252 (14,812–18,215) | 9 | 0 |
| two-entity join | `session:`, stack transaction | 100 | 145 (132–158) | 164 (149–176) | 309 (288–337) | 609 (429–1,065) | 51 | 26 |
| two-entity join | `session:`, stack transaction | 1,000 | 174 (161–189) | 243 (217–256) | 431 (393–445) | 683 (495–823) | 37 | 23 |
| two-entity join | `session:`, stack transaction | 10,000 | 217 (215–259) | 329 (312–375) | 551 (540–640) | 810 (671–886) | 29 | 19 |
| two-entity join | `session:`, layer write | 100 | 6 (6–6) | 108 (101–109) | 114 (108–116) | 174 (158–312) | 140 | 91 |
| two-entity join | `session:`, layer write | 1,000 | 8 (8–8) | 135 (120–137) | 144 (128–149) | 299 (217–357) | 111 | 53 |
| two-entity join | `session:`, layer write | 10,000 | 13 (12–13) | 199 (175–209) | 215 (188–224) | 342 (337–560) | 74 | 46 |

```mermaid
xychart-beta
  title "One-fact change to delta, 1,000 rows, p50 µs (release, 3 runs' median)"
  x-axis ["stored/durable", "stored/session tx", "stored/session layer", "join/durable", "join/session tx", "join/session layer"]
  y-axis "µs" 0 --> 1100
  bar [835, 152, 36, 984, 431, 144]
```

What this says against the bar the topic set (a single-fact change to a
view of 1,000 rows within 16 ms, median and p99): **met in every case.**
The worst at 1,000 rows is the join on a durable branch, 984 µs median
and 3,053 µs p99. At 10,000 rows the durable join's p99 is 16.3 ms
(14.8–18.2 over the runs), at the line; its p99 is the commit, not the
poll (write p99 12.5 ms in run 3, poll p99 3.8 ms).

**The maintainer's assumption, that a view over `session:` alone runs as
fast as plain in-memory data**: the poll does not grow with the view (the
stored field's poll is 27–31 µs from 100 to 10,000 rows, the join's
108–199 µs), so the cost is per change, not per row. But it is not the
cost of an in-memory update: 30 µs and 140 µs at 1,000 rows are the
engine's per-poll machinery (below), about 200 thousand and 690 thousand
instructions. And a change written to `session:` through a stack transaction
costs 120–340 µs more, write and poll together, than one written to the
layer directly.

## Where the instructions go

Callgrind over 50 single-fact changes at 1,000 rows per case, after 10
untimed ones, collected inside `measured` alone
(`--toggle-collect='frame_budget::measured'`), bucketed by
`callgrind_annotate --inclusive=yes` (the raw buckets:
[`buckets.txt`](results/2026-12-01-frame-budget/buckets.txt)).
Instructions per change; the rows under "poll" are inclusive costs of the
named functions and can overlap (a read records demand), allocation,
hashing and stream plumbing are the functions' own costs.

| per change | stored, `session:` layer | join, `session:` layer | stored, durable | join, durable |
|---|---:|---:|---:|---:|
| total | 212,842 | 686,268 | 4,364,244 | 4,996,025 |
| write | 39,284 | 40,312 | 2,224,239 | 2,449,095 |
| of which mint (tree write and seal) | – | – | 1,864,253 | 1,994,602 |
| of which signing (`Attest`, ed25519) | – | – | 501,629 | 501,821 |
| poll | 166,076 | 637,251 | 2,133,538 | 2,539,186 |
| change against the cover (instants / tree diff) | 14,638 | 16,182 | 1,634,765 | 1,799,859 |
| discovery: elected and widened cells | 7,166 | 63,619 | 6,677 | 78,009 |
| discovery: affected heads | 11,862 | 189,436 | 11,453 | 52,516 |
| rule assembly (`SelectRules`) | 15,102 | 59,241 | 15,584 | 60,134 |
| planning | from caches; `ConceptRules::plan_exact`, `PlanCache::get` and plan clones about 2% | | | |
| re-derivation (`Subscription::evaluate`) | 86,191 | 218,859 | 97,028 | 201,450 |
| of which the read (`QueryEnv::select`) | 23,634 | 54,177 | 10,549 | 33,200 |
| demand recording | 18,770 | 104,636 | 18,773 | 105,221 |
| environment build and drop (composite, `Branch` clone and drop, `QueryEnv` drop) | 34,372 | 101,616 | 43,768 | 46,689 |
| metadata overlay (`QueryLayer::overlay_at`) | 246 | 414 | 138,191 | 137,739 |
| allocation (malloc, free, realloc) | 81,762 (38%) | 298,484 (43%) | 1,021,813 (23%) | 1,290,207 (26%) |
| stream and async plumbing | 4,041 (2%) | 9,809 (1%) | 19,805 (0.5%) | 27,459 (0.5%) |
| hashing (SipHash) | 11,502 | 31,825 | 80,661 | 111,465 |

The mint figure is `Mint::perform`'s inclusive cost (93,212,666 and
99,730,098 over 50 changes), the seal of the batch inside it (46,453,372
for the stored field).

## The top three costs, and what would remove each

1. **The durable commit** (half of every durable change: 2.2–2.4 M
   instructions, 375–600 µs median, and the whole of the 10,000-row p99).
   Each change mints a revision: the tree write and its seal, about 1.9 M
   instructions, and an ed25519 signature, 0.5 M. One fact per commit pays
   both per fact. What removes it: commit per frame, not per fact (one
   mint and one signature for every change the frame made), or keep
   interactive edits in `session:` and commit them on a slower cadence.
   Neither is engine tuning; both are how a UI should drive the branch.
2. **The cover-scoped tree diff in the durable poll** (1.6–1.8 M
   instructions, 37% of the change, three quarters of the poll).
   `differentiate_covered` walks the changed leaves entry by entry
   (`StreamingLeaf::next_key`, `KeyCursor::next_key`) to find the one fact
   the commit wrote, and it grows with the view (the join's poll is 542 µs
   at 1,000 rows, 1,318 µs at 10,000). The commit already knows exactly
   which facts it wrote. What removes it: a commit hands its instruction
   set to the branch as the session overlay hands its instants, so a
   subscription pinned at the parent revision reads the change from it
   (the path `touched_by` already takes for `session:`), and falls back
   to the diff only when it is more than one revision behind or the
   change came from a pull.
3. **The fixed per-poll machinery, and the allocation it does** (the whole
   of a `session:` poll: 166 thousand instructions for one stored row,
   637 thousand for the join; 38–43% of it in malloc and free). Every
   maintained poll builds a `QueryEnv` and a composite (cloning and
   dropping `Branch` handles), resolves the rule bundle from the rule
   cache, records every range again into the cover, re-derives each head
   through a fresh evaluation stream, and for a join re-runs the discovery
   (resolving each reached concept's rules, a sideways join per changed
   fact). What removes it: keep one prepared environment, rule bundle and
   per-head plan on the subscription between polls, rebuilt only when the
   rule key moves; skip re-recording a range the cover already holds
   before building it; and for a join, derive the moved row from the delta
   (the semi-naive step of `audit.md` section 3) instead of re-deriving
   the head whole.

Stream and async overhead is not among them: 0.5–2% of every case.
Planning is answered from caches. The read itself is 5–11% of a
`session:` poll and under 1% of a durable one.
