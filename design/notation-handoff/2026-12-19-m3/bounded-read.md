# Milestone 3: the bounded read

Criterion 5: for a 50-key window over logs of 512 and 10,000 messages,
storage rows scanned, recomputations and nodes drawn are the same order
of size, and a full-log scan sliced afterwards fails. This file measures
the first of the three, rows scanned, for a window held as facts (the
decided shape). It says where today's engine scans the full log, and it
measures a fix on a throwaway spike.

Measured 2026-12-19 on `origin/feat/layered-todo-m1` at `d9745cad5`
(the baseline), and on `spike/m3-window` at `c9df99098` (that head plus the spike).
Both were run in this session, debug build, volatile store.

## The answer

**Today, a 50-key window held as facts reads the whole log about twice
to open, and about four times on every move.** At 10,000 messages that
is 20,106 rows to open and 40,719 to move by one row. Criterion 5 fails.

**With two changes to `dialog-query`, it reads the same rows at 512 and
at 10,000**: 206 to open, 919 to move by one row, and 1,164 to move to
the adjacent window, back again, or to the head. The spike is about 120
lines and is not production code. The production change is PR 1 of
`plan.md`.

## What was measured

The window is `paging_tests.rs`'s keyed case, which is the chat's shape:

- a list entity with a keyed collection (`<model>.log/<key>` → message),
  with keys `n00000` and up;
- a body field on each message;
- a window entity holding `list`, `lower` and `upper` as facts;
- a rule that reads the window, the log's entries between `lower`
  (included) and `upper` (excluded), and each entry's body.

"Induced" is the same collection with each entry written by an
inductive rule from a message that names its list and key. That is how
a post would write its entry.

`rows_read` is the counting subscription's count of rows taken from the
store (`Subscription::counting`, #924), summed across a step. The
spike's test, `spike_m3_window_walk` (in `paging_tests.rs` on the spike
branch), opens the window in the middle of the log and then moves it
four times: by one row; to the adjacent window (+50); back (−50); and to
the head (keys 0 to 50). Each step's answer is checked: 50 asserted at
the open, 1 in and 1 out for the shift, and 50 in and 50 out for the
rest. The open's positions are asserted exactly.

### Baseline, `d9745cad5`

| shape | size | open | shift +1 | adjacent +50 | reverse −50 | to head |
|---|---|---|---|---|---|---|
| keyed | 512 | 1,130 | 2,767 | 3,012 | 3,012 | 3,012 |
| keyed | 10,000 | 20,106 | 40,719 | 40,964 | 40,964 | 40,964 |
| induced | 512 | 1,130 | 2,767 | 3,012 | 3,012 | 3,012 |
| induced | 10,000 | 20,106 | 40,719 | 40,964 | 40,964 | 40,964 |
| field (for comparison) | 512 | 565 | 2,517 | 2,762 | 2,762 | 2,762 |
| field (for comparison) | 10,000 | 10,053 | 40,469 | 40,714 | 40,714 | 40,714 |

The open and shift columns equal what `paging_tests.rs` pins on the same
head. Its 13 paging and log tests pass on `d9745cad5`, run in this
session.

### Spike, `spike/m3-window`

| shape | size | open | shift +1 | adjacent +50 | reverse −50 | to head |
|---|---|---|---|---|---|---|
| keyed | 512 | 206 | 919 | 1,164 | 1,164 | 1,164 |
| keyed | 10,000 | 206 | 919 | 1,164 | 1,164 | 1,164 |
| induced | 512 | 206 | 919 | 1,164 | 1,164 | 1,164 |
| induced | 10,000 | 206 | 919 | 1,164 | 1,164 | 1,164 |

The same window with constant bounds reads 200 rows to open
(`it_reads_a_window_s_worth_of_a_keyed_collection_under_constant_bounds`).
The spike's open reads that plus the window's facts.

## Where today's engine scans the full log

Two causes. Each alone keeps the full scan.

**1. No run-time range.** A collection's scan takes a key range only
from a comparison with a constant. `Planner::narrow`, through
`proved_ranges` (`rust/dialog-query/src/planner.rs`), collects only the
variables compared with a constant. `ConceptQuery::key_bound`
(`rust/dialog-query/src/concept/query.rs`) reads the range from the key
variable's inferred kind, which carries an interval only from those
constants. The window's `lower` and `upper` are bound by the window
premise while the rule runs, so nothing reaches the scan. This is the
sketch's statement 3, "not built".

**2. A plan that reads the bodies first.** The window's head has two
fields, the key and the body. The rule is evaluated for each, and in
one of those plans the planner reads every message's body and then
looks up its entry. A trace of the planner's steps, on the spike, shows
it:

```
step cost=1300 env=[]                    binds=[window's list, lower, upper]
step cost=1200 env=[window]              binds=[is, this]     <- every body
step cost=1100 env=[window, is, this]    binds=[key]          <- the log, by message
step cost=1    ...                                               the comparisons
```

The log's scan and the body's scan both estimate 1,200 there, and the
tie goes to the body. A comparison bound at run time is not seen by the
estimate (`narrowed_cost`, `ConceptQuery::narrowed_estimate`), only a
constant is. This is H6 of `design/window-bounds/claims.md`, the tie
rule proposed and not built, met again on the run-time path.

The spike's first attempt fixed only cause 1, and the counts did not
move. The trace showed why: the read that held the run-time bound was
the cheap plan, and the plan that cost 20,000 rows never had the window
bound when it read the log.

## What the spike changes

On `spike/m3-window`, three edits to `dialog-query`, each marked
`SPIKE (m3-window)`:

1. `proved_ranges` (planner.rs) also records each comparison of two
   variables, as a relative range: this key, this side, inclusive or
   not, against that variable. A throwaway encoding of these as
   reserved names in the `proved` environment avoids changing any
   signature. PR 1 must give them a type of their own.
2. `relative_cost` (planner.rs). A concept read of a collection whose
   key a relative range bounds, by a variable already bound, is costed
   as a ranged scan (`RANGE_SCAN_COST`). The window then plans as
   window, log, body in every plan.
3. `ConceptQuery::relative_bounds` (concept/query.rs). Each incoming
   row's values of those variables become the collection's attribute
   range, as `key_bound` builds one from a constant. The read is then
   planned and run per row (`evaluate_unsorted`), because each row may
   carry other bounds. The plan is built from the first row only, so
   one plan for all rows would drop rows.

## What is not settled by the spike

- **The move costs about 18 windows, not 2.** A one-row shift reads 919
  rows against the 206 of the open. It is the same at both sizes, so
  criterion 5 holds. H2 ("about two windows") does not. The cause is
  not traced. The delta-join of `concept/query/affected.rs` reads the
  rule on each side of the change, and the head's two fields each
  evaluate the body (the 4 rows per row of the constant window). PR 1
  should trace it and say what is left.
- **Recomputations and nodes drawn**, criterion 5's other two measures,
  are not measured here. They need the notation's `chat` at 10,000
  through `HtmlMount` (`plan.md`, PR 2). Nodes drawn should follow the
  window's 50 rows. Recomputations depend on how the view is folded
  (#992).
- **A count-limited window** (Q1, option B) is a different read: a walk
  of about N rows from an anchor. `QueryLayer::keys` measures 50 rows
  for 50 keys out of 100,000 (`it_reads_about_count_rows_of_a_collection_of_100_000_entries`).
  As a live premise it is not built.
- **Per-row planning** costs a plan per incoming row. A window has one
  row, but a read with many rows carrying bounds would plan each. PR 1
  can group rows by their bound values, or plan once and pass the
  bounds as parameters.
- **Correctness beyond the walk.** The spike checks the answer at each
  step. It does not check bounds of another type (a natural key against
  text bounds), a missing bound, or bounds from two rows at once. PR 1
  needs those tests, and R1: a bound that cannot narrow must still
  filter (the comparisons stay in the plan, as they do here).

## What the spike breaks

Run on the spike in this session:

- `cargo test -p dialog-query --lib`: 1,380 passed, 0 failed, 2 ignored.
- `cargo test -p dialog-repository --lib -- --test-threads=2`: 1,792
  passed, 2 failed, 1 ignored. The two failures are the intended
  change, and nothing else moved:
  - `it_pins_the_rows_a_window_reads_over_a_keyed_collection`: at 512
    it reads (constant, fact open, fact move) = (200, 206, 919), where
    it pinned (200, 1,130, 2,767).
  - `it_pins_the_rows_a_window_reads_over_an_induced_collection`: the
    same.

Not run: `dialog-notation`'s tests (the chat fixture among them), the
wasm targets, and the Perf gate. The first run of the repository suite
at three test threads lost its summary line when a process was killed
for memory; the rerun at two threads above is complete.

## Reproduce

```
git fetch origin spike/m3-window
git worktree add ../m3-spike origin/spike/m3-window
cd ../m3-spike
cargo test -p dialog-repository --lib -- spike_m3 --nocapture   # the spike's numbers
SPIKE_TRACE=1 cargo test -p dialog-repository --lib -- spike_m3 --nocapture 2>&1 | grep SPIKEPLAN   # the plan
```

For the baseline, copy the spike's `paging_tests.rs` onto `d9745cad5`
and run the same test.

## The chat as the notation compiles it (2026-12-19, PR 2)

Measured on `wip/m3-chat-scale` at `a16a5c85a` (on PR 1b, not pushed):
`rust/dialog-notation/tests/chat_scale.rs` writes channels of 512 and
10,000 messages out of key order and subscribes a page's
`(page:… :chat/visible* …)` the way `Live` does, counting rows.

| step | rows read at 512 | rows read at 10,000 | nodes drawn, both sizes |
|---|---|---|---|
| open | 666 | 10,154 | 255 created |
| move by one | 668 | 10,156 | 5 / 5 |
| adjacent window | 668 | 10,156 | 250 / 250 |
| move back | 668 | 10,156 | 250 / 250 |

**Drawing is bounded; reading is not.** Each step reads the channel's
whole log, one row per entry. The notation compiles `(?c :channel/log {?k
?m})` to an **attribute premise** of a keyed collection, not a concept
read. No rule concludes log entries, so it stays a read of written facts
(`collection_read` / `written_only`,
`rust/dialog-query/src/attribute/query/dynamic.rs`). The run-time key
range of #1102 and PR 1b applies only to a concept premise reading the
collection as a field (`relative_cost`, `ConceptQuery::relative_bounds`).
`paging_tests.rs` measured 206 rows because it writes the log read as a
concept premise. The scan is `Selector { entity: channel:…,
attribute_prefix: "xyz.chat.channel.log/", attribute_range: None }`.

**The fix, PR 1c:** give a keyed collection's attribute premise the same
run-time key range: relative bounds on the attribute read's key, costed
in the planner, ranged per incoming row. The other way, lowering keyed
reads to concept premises in the notation, touches the notation's
compile, which milestone 1.1 owns. PR 2's test pins the numbers above,
and its pins move when PR 1c lands.
