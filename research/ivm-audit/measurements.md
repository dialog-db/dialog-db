# The three measurements the DBSP reassessment named

Part of `research/ivm-audit`, on `research/ivm-measurements`. The
reassessment (`dbsp-reassessment.md`, section 5) recommends staying with
the current incremental maintenance and closing gaps in a stated order,
and names three measurements that would decide it. This file states what
each was expected to show, and the bars, before any was taken; the results
follow below the hypotheses once measured.

The bar the maintainer set: one user action reaches its change within a
60 FPS frame (16.6 ms) end to end, and a view, which is several standing
subscriptions, is cheap per open subscription.

## Hypotheses and bars, written before measuring

### 1. Fan-out

**Question.** One committed fact change moves N heads of one standing
query. Does the cost grow with N, as re-deriving each affected head whole
predicts, and where does it leave the frame?

**Workload.** (a) Join: `view/employer-name` (a person's company's name);
one company employs N people, the rest of the view is a fixed 1,000 people
spread over 100 other companies; the change renames the company, which
moves N rows (N retracted, N asserted). (b) Reverse: a fold over a group
of N input rows; the change moves one input row. Two folds: `sum`, which
keeps a running value, and `distinct`, which has none and folds the group
again. N = 10, 100, 1,000.

**Hypothesis.** (a) Linear in N: rows read about 2 to 3 per head, wall
time about N times a per-head re-derivation (on the order of 5 to 20 µs on
the `session:` layer), so N = 1,000 lands at 5 to 20 ms on `session:` and
more on a durable commit. (b) `sum` is flat in N (one running step);
`distinct` grows linearly in N (the group is folded again).

**Success** (leave rows-not-heads where it is in the list): the join at
N = 1,000 has p99 at or under 4 ms on the `session:` layer (the threshold
the reassessment wrote) and under 16.6 ms durable.
**Failure** (rows-not-heads moves up): the join at N = 1,000 has p99 over
16.6 ms on the `session:` layer.
**Middle:** between the two; the maintainer weighs it on the per-head cost.

### 2. Open subscriptions

**Question.** With K standing subscriptions open on one branch or stack,
and one fact change that affects exactly one of them, what does one poll
round over all K cost, and how much of it is the K-1 unaffected ones?

**Workload.** K = 10, 50, 200, three mixes: K concept queries over
disjoint attributes; K queries sharing one hot attribute (each the items
of one list, reading `item/list` and `item/title`); K nested-fold
subscriptions (a notebook's cards, each card with its tags). Each
subscription shows 20 rows. The change renames one item of subscription 0.

**Hypothesis.** An unaffected subscription reads no rows (its cover does
not hold the change) but still finds that out on its own. On a durable
commit each one runs its own cover-scoped tree diff, which the frame
budget measured at 1.6 to 1.8 M instructions (about 300 µs) for one
1,000-row view; if it is that, K = 200 costs on the order of 60 ms a
round. On the `session:` layer each reads the layer's instants since its
pin, a few µs, so K = 200 stays near 1 ms.

**Success** (a commit need not be handed to subscriptions before the
other items): K = 200 durable round p99 at or under 16.6 ms, and the
unaffected share under half of the round.
**Failure** (item 2 of the reassessment moves up, ahead of everything
but the window bound): K = 200 durable round p50 over 16.6 ms, or the
unaffected share over 90% of the round at K = 50.
**Middle:** the maintainer judges.

### 3. Window move and outline

**Question.** What does one move of a window whose bounds are a fact
cost in wall time, against the same window with constant bounds
re-subscribed; and what do insert, delete, and a delete DRed declines
cost on a 1,000-node outline?

**Workload.** `window-joined` (`dialog-perf/src/scenario/window.rs`): a
50-row window over 512, 10,000 and 30,000 messages, its bounds the facts
of a window entity; one move by one row. Against it, the same window as a
rule with constant bounds, a new subscription opened and polled. Outline:
1,000 nodes linked by `outline/next`, a recursive `outline/position`
(position of the first node 0, the next node's position one more);
insert a node in the middle, delete it, and the same delete with a second
rule (a node two steps on is two places on) that reads `outline/next`
twice, which DRed declines.

**Hypothesis.** The joined move reads every message (rows read about 8
per message, as `perf/baseline/window-joined.json` reports 240,410 at
30,000), and its wall time follows: tens of ms at 10,000, hundreds at
30,000. The constant window reads about its 50 rows and stays under a
ms. Outline: an insert in the middle moves about 500 positions, and a
continued fixpoint reads on the order of what it moves (low thousands of
rows, a few ms); a declined delete rebuilds, reading about what the first
poll read.

**Success:** joined move at 10,000 under 16.6 ms p99 (then the planner
bound is not urgent). **Failure:** joined move at 10,000 over 16.6 ms p50
(the fact-held bound stays first in the list, as the reassessment has it).
Outline: success if insert and delete stay under 16.6 ms p99; failure if
the declined delete is over 16.6 ms p50 (multi-position DRed moves up).

### Memory

Bytes retained per subscription, per shape: the heap bytes freed when the
subscription is dropped after its measured polls, read from a counting
global allocator. That excludes caches it shares with the branch (they are
not freed with it), which is the point: what one more open subscription
costs. No hypothesis is set; nothing has been reported before.

## How it is measured

`rust/dialog-perf/examples/ivm_measurements.rs`, release build, on a
single-threaded tokio runtime. Each case is built, polled once, warmed with
20 untimed changes and then timed over 200 changes, each the write (a
durable commit, or an `Ephemeral::apply` on the stack's `session:` layer)
and the poll to the delta, timed apart. Every timed poll is checked for
the delta the change must give. Counted per change: rows the
subscription's fact scans read (`Subscription::counting`, `rows_read`),
recomputes and maintenances (folds: refolds and running steps), and the
allocator's calls during the poll. Both the volatile provider and the
filesystem provider (`NativeSpace` in a temporary directory) run every
case. Wall times from a shared cloud container are indicative; the
conclusions lean on the counts.
