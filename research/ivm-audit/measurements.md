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

## Summary

Measured on 2026-12-01, `origin/main` at `ba3883f` merged in. One 4-core
Intel Xeon at 2.10 GHz in a shared cloud container: wall times are
indicative, and the verdicts lean on the counts (rows read, allocations,
evaluations), which were identical across three runs and both providers.
All three measurements fail the bars written before measuring.

What clears the 16.6 ms frame, at p99:

- a fan-out of up to about 100 heads on `session:` (11 ms at 100);
- a fold with a running value (`sum`) at any N measured (0.1 ms on
  `session:`, 2 ms poll durable), and `distinct` up to N = 1,000 (3 ms on `session:`, 4.5 ms poll durable);
- K = 200 open subscriptions on `session:` (0.8 ms disjoint, 2.8 ms
  nested folds, 11 to 13 ms when they share a hot attribute);
- nothing in the window or outline measurements above 512 messages or
  25 nodes.

What does not, and by how much (p50 unless noted):

- **Fan-out:** 70 to 90 µs and 6 rows read per moved head, linear. 1,000
  heads take 76 to 87 ms (106 to 121 ms p99), 5 to 7 frames. The frame
  holds about 150 to 200 heads.
- **Open subscriptions, durable:** each unaffected subscription reads 0
  rows yet costs 118 to 976 µs for its own tree diff; 94 to 99% of a
  round from K = 50. K = 200 takes 34 ms (disjoint), 71 ms (shared
  attribute), 196 ms (nested folds): 2 to 12 frames. On `session:` a
  shared hot attribute makes all K-1 unaffected subscriptions evaluate.
- **Window:** a one-row move of `window-joined` at 10,000 messages takes
  202 to 218 ms durable and 393 ms on `session:` (12 to 24 frames). It
  reads 80,214 rows, 4 times what the same subscription's first poll
  reads, so maintaining it costs more than re-evaluating it. The
  constant-bound window also reads the whole list (2 rows per message,
  52 ms at 10,000): the bound is not in the scan even when constant.
- **Outline (1,000-node linked list):** with a second rule that makes DRed
  decline, every edit is a rebuild at the cost of a first poll, 62 to
  69 ms (4 frames). Without it, DRed continues the fixpoint at about
  N^2.8: 89 to 110 ms at 25 nodes, 0.6 s at 50, 4.5 s at 100; 1,000 nodes is
  unmeasured (over 10 minutes for one edit). Declining is 700× faster than
  continuing at 100 nodes.

For the reassessment's order: the commit hand-off (item 2) moves up to
share first place with the bound, rows-not-heads enters, and DRed's
continuation path, not multi-position DRed, is the recursive gap. See
[Implications](#implications-for-the-reassessments-ordered-list).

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

## Results

Measured on `research/ivm-measurements` with `origin/main` at `ba3883f`
merged in (merge `ecb8a60`), harness at `9e1fae9`. Release build, one
4-core Intel Xeon at 2.10 GHz in a shared cloud container, 15 GB RAM.
Each case ran three times, volatile and filesystem interleaved; a timing
cell is the median of the three runs' p50 (or p99) with the runs' range in
brackets. Counts (rows read, allocations, retained bytes, evaluations)
were identical in every run and on both providers, unless marked. Raw
output: [`results/2026-12-01-measurements/`](results/2026-12-01-measurements/).
Wall times from a shared container are indicative; the conclusions rest
on the counts.

"Write" is the durable commit or the `Ephemeral::apply`; "poll" is the
subscription's poll to its delta; "total" is the two, per change.

### 1. Fan-out

**Join, one company renamed, N heads move** (view of N + 1,000 rows).
Rows and allocations are per change; "per head" divides the `session:`
poll by N.

| place | provider | N | poll p50 µs | poll p99 µs | total p50 µs | total p99 µs | rows read | allocs | µs per head |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| durable | volatile | 10 | 1,636 (1,535–1,683) | 2,593 (2,121–2,613) | 2,184 (2,036–2,262) | 3,998 (3,786–4,500) | 63 | 8,613 | |
| durable | volatile | 100 | 9,088 (8,649–9,489) | 12,137 (11,760–12,646) | 9,642 (9,174–10,074) | 12,766 (12,254–13,372) | 603 | 57,147 | |
| durable | volatile | 1,000 | 78,796 (77,823–85,827) | 116,738 (104,222–119,742) | 79,691 (78,851–86,722) | 117,752 (105,071–120,927) | 6,003 | 505,778 | |
| durable | filesystem | 10 | 1,896 (1,657–2,088) | 2,744 (2,454–5,022) | 5,342 (3,980–5,496) | 8,382 (5,708–9,014) | 63 | 8,613 | |
| durable | filesystem | 100 | 10,342 (9,549–10,526) | 16,592 (16,579–19,037) | 13,298 (12,778–13,946) | 21,882 (20,396–24,413) | 603 | 57,144 | |
| durable | filesystem | 1,000 | 86,911 (85,736–95,059) | 120,907 (118,197–138,825) | 90,135 (89,082–99,095) | 124,660 (122,116–142,429) | 6,003 | 505,778 | |
| session | volatile | 10 | 934 (875–985) | 1,551 (1,195–1,562) | 945 (884–1,000) | 1,569 (1,214–1,580) | 63 | 6,836 | 93 |
| session | volatile | 100 | 7,694 (7,454–9,165) | 11,344 (11,337–13,308) | 7,713 (7,471–9,187) | 11,368 (11,364–13,345) | 603 | 56,475 | 77 |
| session | volatile | 1,000 | 76,224 (72,375–82,870) | 105,770 (104,619–110,299) | 76,275 (72,399–82,901) | 105,798 (104,659–110,330) | 6,003 | 552,550 | 76 |
| session | filesystem | 10 | 905 (886–958) | 1,673 (1,237–1,687) | 916 (897–969) | 1,692 (1,247–1,704) | 63 | 6,836 | 91 |
| session | filesystem | 100 | 7,132 (6,938–9,072) | 10,543 (10,248–12,816) | 7,156 (6,956–9,112) | 10,563 (10,298–12,849) | 603 | 56,475 | 71 |
| session | filesystem | 1,000 | 80,637 (78,398–89,102) | 114,154 (104,628–129,728) | 80,664 (78,426–89,132) | 114,189 (104,656–129,761) | 6,003 | 552,550 | 81 |

Every change was maintained (200 maintenances, 0 recomputes per case).
The cost per moved head is constant: 6 rows read, about 550 allocations
and 70 to 90 µs. Rows read are `6N + 3` exactly.

**Fold, one input row of a group of N changes** (`sum` keeps a running
value; `distinct` folds the group again). The fold subscription does not
count rows read (`FoldSubscription` has no `counting`), so rows are not
reported.

| aggregator | place | provider | N | poll p50 µs | poll p99 µs | total p50 µs | total p99 µs | allocs | refolds per change |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| sum | durable | volatile | 10 | 643 (611–706) | 1,043 (933–1,242) | 1,042 (975–1,133) | 2,150 (1,977–2,741) | 3,747 | 0 |
| sum | durable | volatile | 100 | 702 (654–872) | 1,254 (1,036–1,389) | 1,101 (1,027–1,413) | 2,824 (2,520–3,647) | 4,024 | 0 |
| sum | durable | volatile | 1,000 | 819 (786–943) | 1,720 (1,583–1,925) | 1,224 (1,158–1,456) | 13,372 (12,791–14,270) | 5,309 | 0 |
| sum | durable | filesystem | 1,000 | 1,007 (897–1,100) | 2,000 (1,748–2,211) | 4,660 (3,157–4,731) | 19,651 (16,295–22,057) | 5,309 | 0 |
| sum | session | volatile | 10 | 51 (49–53) | 92 (77–97) | 57 (56–61) | 107 (93–115) | 470 | 0 |
| sum | session | volatile | 100 | 53 (52–56) | 93 (90–114) | 59 (59–63) | 99 (97–123) | 470 | 0 |
| sum | session | volatile | 1,000 | 53 (52–58) | 101 (85–103) | 60 (59–67) | 111 (91–123) | 470 | 0 |
| distinct | durable | volatile | 10 | 717 (713–736) | 1,163 (1,113–1,729) | 1,125 (1,120–1,132) | 2,565 (2,531–2,752) | 3,955 | 1 |
| distinct | durable | volatile | 100 | 935 (900–940) | 1,786 (1,404–2,398) | 1,353 (1,313–1,357) | 3,281 (3,208–3,986) | 5,994 | 1 |
| distinct | durable | volatile | 1,000 | 2,557 (2,546–2,692) | 3,728 (3,418–4,109) | 2,992 (2,983–3,145) | 16,456 (16,097–17,232) | 24,773 | 1 |
| distinct | durable | filesystem | 1,000 | 3,075 (2,950–3,293) | 4,528 (4,345–5,817) | 6,514 (5,891–6,895) | 21,278 (20,717–21,792) | 24,773 | 1 |
| distinct | session | volatile | 10 | 66 (66–73) | 104 (100–117) | 73 (72–80) | 111 (108–124) | 678 | 1 |
| distinct | session | volatile | 100 | 218 (203–219) | 316 (295–421) | 229 (212–230) | 326 (308–436) | 2,442 | 1 |
| distinct | session | volatile | 1,000 | 1,870 (1,780–1,917) | 3,018 (2,737–3,070) | 1,897 (1,812–1,947) | 3,073 (2,775–3,102) | 19,936 | 1 |
| distinct | session | filesystem | 1,000 | 2,008 (1,989–2,175) | 2,982 (2,641–3,058) | 2,040 (2,019–2,209) | 3,018 (2,727–3,105) | 19,936 | 1 |

The filesystem rows not shown for N = 10 and 100 are within 15% of the
volatile ones on the poll and have the same counts (raw files). The
durable fold's total p99 at N = 1,000 (13 to 20 ms) is the commit, not
the poll (poll p99 1.7 to 4.5 ms): the tree is larger there.

**Verdict.** Failure, by the bar written before: the join at N = 1,000
is 106 to 114 ms p99 on `session:` (6 to 7 frames), and over a frame
already at N = 100 durable on the filesystem (p99 16.6 ms). Cost is
linear in heads, as predicted, but each head costs 70 to 90 µs, four
to fifteen times the guess, so the break-even with the frame is near
N = 150 to 200 heads. `sum` is flat in N (53 µs, 470 allocations at any
N); `distinct` is linear (19,936 allocations at N = 1,000), 2 to 3 ms at
N = 1,000, inside the frame.

### 2. Open subscriptions

K subscriptions open, one change that moves exactly one row of subscription 0, then every subscription polled once. "Round" is the sum of the K polls; "unaffected" the K-1 polls of subscriptions the change did not move; "per unaffected" divides that by K-1. "Evaluated" is how many unaffected subscriptions evaluated (and reported an empty delta) instead of skipping. Rows read are summed over all K; the nested folds do not count them. Filesystem rows are given at K = 200; the rest are in the raw files and track volatile within 15% on time, with identical counts.

| mix | place | provider | K | round p50 µs | round p99 µs | write + round p50 µs | unaffected p50 µs | unaffected share | µs per unaffected | rows read by unaffected | unaffected evaluated | allocs per round | retained bytes per subscription |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| disjoint | durable | volatile | 10 | 1,703 (1,661–1,778) | 3,629 (3,347–3,655) | 2,236 | 1,280 | 75% | 142 | 0 | 0 | 13,168 | 38,861 |
| disjoint | durable | volatile | 50 | 6,137 (6,008–6,417) | 10,382 (8,084–16,086) | 6,701 | 5,778 | 94% | 118 | 0 | 0 | 56,303 | 37,898 |
| disjoint | durable | volatile | 200 | 34,202 (33,833–34,385) | 49,282 (46,360–50,740) | 35,050 | 33,643 | 98% | 169 | 0 | 0 | 378,991 | 37,733 |
| disjoint | durable | filesystem | 200 | 38,411 (38,258–40,564) | 65,913 (59,906–70,895) | na | 37,743 | 98% | 190 | 0 | 0 | 378,991 | 37,733 |
| shared attribute | durable | volatile | 10 | 2,413 (2,377–2,462) | 4,454 (3,794–5,372) | 2,802 | 2,030 | 84% | 226 | 0 | 0 | 15,492 | 64,516 |
| shared attribute | durable | volatile | 50 | 10,770 (10,622–12,121) | 22,259 (21,921–29,645) | 11,282 | 10,346 | 96% | 211 | 0 | 0 | 87,771 | 64,426 |
| shared attribute | durable | volatile | 200 | 71,333 (68,182–75,227) | 116,214 (102,606–118,315) | 71,916 | 70,636 | 99% | 355 | 0 | 0 | 427,234 | 64,485 |
| shared attribute | durable | filesystem | 200 | 80,554 (78,109–81,848) | 130,822 (124,561–139,518) | na | 79,695 | 99% | 400 | 0 | 0 | 427,234 | 64,485 |
| nested fold | durable | volatile | 10 | 4,825 (4,741–5,699) | 7,179 (6,693–9,030) | 5,211 | 3,919 | 81% | 435 | na | 0 | 42,148 | 273,964 |
| nested fold | durable | volatile | 50 | 26,277 (25,578–27,661) | 40,472 (38,678–45,027) | 26,867 | 25,269 | 96% | 516 | na | 0 | 266,015 | 271,934 |
| nested fold | durable | volatile | 200 | 195,664 (187,757–202,973) | 267,783 (264,122–283,418) | 196,568 | 194,185 | 99% | 976 | na | 0 | 2,234,820 | 271,958 |
| nested fold | durable | filesystem | 200 | 205,723 (197,885–221,546) | 308,630 (277,839–329,566) | na | 203,666 | 99% | 1,023 | na | 0 | 2,234,820 | 271,958 |
| disjoint | session | volatile | 10 | 55 (53–63) | 111 (88–113) | 62 | 19 | 35% | 2.1 | 0 | 0 | 621 | 39,048 |
| disjoint | session | volatile | 50 | 146 (136–160) | 235 (199–567) | 156 | 105 | 72% | 2.1 | 0 | 0 | 2,021 | 38,342 |
| disjoint | session | volatile | 200 | 485 (469–602) | 797 (735–1,782) | 495 | 432 | 89% | 2.2 | 0 | 0 | 7,271 | 38,243 |
| disjoint | session | filesystem | 200 | 508 (479–604) | 848 (577–869) | na | 457 | 90% | 2.3 | 0 | 0 | 7,271 | 38,243 |
| shared attribute | session | volatile | 10 | 350 (337–382) | 513 (418–1,070) | 360 | 300 | 86% | 33 | 9 | 9 | 3,021 | 65,063 |
| shared attribute | session | volatile | 50 | 1,817 (1,716–2,020) | 4,045 (2,363–4,648) | 1,833 | 1,759 | 97% | 36 | 49 | 49 | 14,741 | 65,845 |
| shared attribute | session | volatile | 200 | 7,215 (6,731–7,450) | 10,966 (7,128–15,845) | 7,231 | 7,155 | 99% | 36 | 199 | 199 | 58,691 | 66,073 |
| shared attribute | session | filesystem | 200 | 7,485 (7,164–7,671) | 12,593 (10,835–13,187) | na | 7,421 | 99% | 37 | 199 | 199 | 58,691 | 66,073 |
| nested fold | session | volatile | 10 | 156 (155–157) | 203 (191–206) | 164 | 61 | 39% | 6.8 | na | 0 | 2,037 | 275,553 |
| nested fold | session | volatile | 50 | 442 (436–455) | 512 (498–545) | 451 | 338 | 76% | 6.9 | na | 0 | 6,557 | 273,890 |
| nested fold | session | volatile | 200 | 1,806 (1,635–2,441) | 2,813 (1,836–3,441) | 1,825 | 1,647 | 91% | 8.3 | na | 0 | 23,507 | 274,030 |
| nested fold | session | filesystem | 200 | 1,812 (1,804–1,887) | 2,161 (2,074–2,443) | na | 1,660 | 92% | 8.3 | na | 0 | 23,507 | 274,030 |

Each subscription shows 20 rows (a nested fold: 4 notebooks of 5 cards,
each card with two tags). The affected subscription's delta was one row
retracted and one asserted in every round; every other subscription
either skipped or evaluated to an empty delta, checked on every round.

What the counts say:

- **Durable: every unaffected subscription pays for its own tree diff,
  and reads nothing.** Rows read by the unaffected ones are 0 at every K;
  they are not evaluated. Yet each costs 118 to 169 µs (disjoint), 211 to
  355 µs (shared attribute) and 435 to 976 µs (nested fold, three inner
  subscriptions each), about 1,300 to 1,900 allocations apiece, and the
  unaffected share of a round is 94 to 99% from K = 50. The
  per-subscription cost grows with K, probably because the tree grows with
  K (each subscription brings its own 20 rows); that is an inference, not
  measured apart. The frame budget's 1.6 to 1.8 M instructions per
  cover-scoped diff is likely the same cost, also not checked here.
- **`session:`: cheap, except where the instants are matched by
  attribute.** An unaffected disjoint subscription costs 2.1 to 2.3 µs,
  a nested fold 7 to 8 µs. But in the shared-attribute mix every one of
  the K-1 unaffected subscriptions evaluated: 199 maintenances at
  K = 200, each reading 1 row and reporting an empty delta, 36 µs apiece.
  The same mix on the durable path skips all of them, so the `session:`
  path decides what a change touches more coarsely than the tree diff
  does (by attribute, where the tree diff checks the cover's keys). Not
  read in the code; inferred from the counts.

**Verdict.** Failure, by the bar written before. K = 200 durable rounds
are 34 ms (disjoint), 71 ms (shared attribute) and 196 ms (nested fold)
at p50, and the unaffected share is over 90% at K = 50 in every durable
mix. Even K = 50 misses the frame for the shared attribute (10.8 ms p50,
22 ms p99) and the nested folds (26 ms p50). On `session:` every mix
fits a frame at K = 200 (at worst 7.2 ms p50, 11 to 13 ms p99, the
shared-attribute evaluations). The answer to the question: on a durable
commit each subscription diffing the tree is too expensive at 50 open
subscriptions; a commit has to be handed to subscriptions (or diffed
once per commit and shared), and on `session:` a change has to be
matched against each cover by key, not by attribute.

### 3. Window move and outline

Two deviations from the reassessment's wording, both from the task as
given: the smallest window is 512 messages (the perf scenario's size), not
1,000; and the outline is a linked list of 1,000 nodes (depth 1,000), not a
tree of depth about 10. The list is the deepest recursion a 1,000-node
outline can have, so it is the worst case for the fixpoint, not a typical
one. "Before and after the bound is pushed into the scan" is not measured:
this task changes no engine code, so only "before" (main) exists.

**Window: a 50-row window moved by one row (`window-joined`), against a
constant-bound window re-subscribed.** The joined case keeps one
subscription and moves its bounds, which are facts; "first poll" is that
subscription's first evaluation. The constant case opens a new
subscription over a rule with the bounds written in and polls it once per
step (alternating `start` and `start + 1`), so its poll is a first poll.

| shape | place | provider | messages | write p50 µs | poll p50 µs | poll p99 µs | total p99 µs | first poll µs | rows read | first poll rows | allocs | retained bytes |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| joined | durable | volatile | 512 | 721 | 15,455 (14,252–16,662) | 22,615 (17,433–23,906) | 23,334 | 5,830 | 4,310 | 1,026 | 85,463 | 224,561 |
| joined | durable | volatile | 10,000 | 740 | 202,183 (194,542–218,310) | 279,121 (270,746–310,170) | 281,396 | 52,805 | 80,214 | 20,002 | 1,036,027 | 224,865 |
| joined | durable | volatile | 30,000 | 676 | 607,679 (586,816–706,872) | 693,639 (692,392–928,619) | 694,550 | 151,878 | 240,214 | 60,002 | 3,042,949 | 225,269 |
| joined | durable | filesystem | 512 | 2,752 | 16,008 (14,975–18,524) | 29,545 (22,474–29,665) | 33,189 | 6,677 | 4,310 | 1,026 | 85,460 | 224,561 |
| joined | durable | filesystem | 10,000 | 3,580 | 217,756 (199,806–225,067) | 323,781 (246,966–390,462) | 327,710 | 61,366 | 80,214 | 20,002 | 1,036,027 | 224,865 |
| joined | durable | filesystem | 30,000 | 3,181 | 622,317 (585,442–643,800) | 772,183 (692,043–840,904) | 775,585 | 188,986 | 240,214 | 60,002 | 3,042,946 | 225,269 |
| joined | session | volatile | 512 | 24 | 21,803 (20,946–23,692) | 32,982 (30,387–40,740) | 33,021 | 6,650 | 4,310 | 1,026 | 194,907 | 370,795 |
| joined | session | volatile | 10,000 | 38 | 393,267 (385,785–440,454) | 498,507 (474,354–580,939) | 498,544 | 101,388 | 80,214 | 20,002 | 3,193,074 | 3,194,347 |
| joined | session | volatile | 30,000 | 33 | 1,264,138 (1,239,852–1,492,293) | 1,465,364 (1,449,355–1,860,695) | 1,465,400 | 318,365 | 240,214 | 60,002 | 9,513,148 | 8,292,203 |
| joined | session | filesystem | 10,000 | 38 | 396,785 (376,474–400,474) | 481,800 (455,071–526,586) | 481,854 | 98,170 | 80,214 | 20,002 | 3,193,074 | 3,194,347 |
| constant, re-subscribed | durable | volatile | 512 | | 2,801 (2,735–3,152) | 4,951 (4,598–5,367) | 4,951 | | 1,024 | | 16,794 | 96,279 |
| constant, re-subscribed | durable | volatile | 10,000 | | 52,167 (51,961–54,143) | 75,529 (73,723–83,451) | 75,529 | | 20,000 | | 310,992 | 96,343 |
| constant, re-subscribed | durable | volatile | 30,000 | | 153,961 (153,149–180,275) | 225,730 (197,768–246,107) | 225,730 | | 60,000 | | 931,118 | 96,403 |
| constant, re-subscribed | durable | filesystem | 10,000 | | 52,533 (51,383–57,955) | 77,951 (74,875–100,137) | 77,951 | | 20,000 | | 310,992 | 96,343 |
| constant, re-subscribed | session | volatile | 512 | | 4,641 (4,607–5,330) | 6,747 (6,736–9,186) | 6,747 | | 1,024 | | 44,329 | 260,092 |
| constant, re-subscribed | session | volatile | 10,000 | | 109,273 (108,651–120,190) | 164,014 (151,024–169,949) | 164,014 | | 20,000 | | 850,818 | 3,083,506 |
| constant, re-subscribed | session | volatile | 30,000 | | 367,663 (349,594–431,063) | 482,716 (413,626–583,957) | 482,716 | | 60,000 | | 2,550,820 | 8,181,220 |

200 timed steps per run (5 warm-up), three runs per provider. The other
filesystem rows are in the raw files and track volatile within 10% on the
poll, with identical counts. Every joined step was a maintenance (0
recomputes) and moved 2 rows (one out of the window, one in); every
constant step returned the 50 rows of the window.

What the counts say:

- **Both shapes read the whole list on main.** The constant window reads
  exactly 2 rows per message (1,024 at 512, 20,000 at 10,000, 60,000 at
  30,000), not about its 50 rows as the hypothesis said. The bound is not
  pushed into the scan even when it is a constant, so this is not only a
  gap of the fact-held bound.
- **Maintaining the joined window costs four first polls.** A one-row move
  reads `8N + 214` rows (80,214 at 10,000, matching
  `perf/baseline/window-joined.json` at 30,000), while the same
  subscription's first poll reads `2N + 2` (20,002), and takes 4 times the
  first poll's time. Re-evaluating the joined window from scratch on each
  move would be cheaper than maintaining it; re-subscribing the constant
  window is cheaper again by a further factor of 1 to 2.
- **`session:` is slower than durable here, by about 2×,** with the same
  rows read and 3× the allocations (3.19 M against 1.04 M at 10,000). Not
  traced; the `session:` path reads the same rows through more layers.
- **Retained bytes on `session:` grow with the list**, about 280 to 320
  bytes per message for both shapes (3.1 MB at 10,000, 8.2 MB at 30,000),
  while durable stays flat at 225 KB (joined) and 96 KB (constant). What
  holds it is not traced. The constant case's figure is of a subscription
  dropped after one poll, so it is what one open window costs, not a
  leak across steps.

**Verdict: failure**, by the bar written before. The joined move at
10,000 is 202 to 218 ms p50 durable and 393 to 397 ms on `session:`,
12 to 24 frames. Only 512 messages comes near: 15 to 16 ms p50 durable and
22 ms on `session:`, over the frame at p99 on every place. The constant
window re-subscribed misses the frame from 10,000 on as well (52 ms p50).
The hypothesis had the joined time right in kind and the constant window
wrong.

**Outline: 1,000 nodes linked by `outline/next`, recursive
`outline/position`; insert a node in the middle, then delete it.** Two
rule sets. "Continued" is the position rule alone, which DRed maintains
by continuing the fixpoint. "Declining" adds a second rule deriving the
same `outline/position` from two `outline/next` steps; a deletion then
matches two base premises, DRed declines, and the fixpoint is rebuilt.
Every step moves `N + 1` rows of the delta (positions after the edit
point, retracted and asserted, and the inserted node).

| rules | place | provider | nodes | change | poll p50 µs | poll p99 µs | total p99 µs | first poll µs | rows read | first poll rows | allocs | retained bytes |
|---|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| declining | durable | volatile | 1,000 | insert | 63,124 (62,836–63,326) | 103,183 (89,237–114,715) | 104,041 | 55,603 | 3,003 | 2,997 | 570,961 | 2,703,585 |
| declining | durable | volatile | 1,000 | delete | 63,069 (62,934–63,619) | 103,105 (87,466–105,310) | 104,216 | 55,603 | 3,000 | 2,997 | 570,507 | 2,703,585 |
| declining | durable | filesystem | 1,000 | insert | 69,387 (68,236–75,006) | 110,055 (108,682–112,557) | 117,549 | 63,562 | 3,003 | 2,997 | 570,961 | 2,703,585 |
| declining | durable | filesystem | 1,000 | delete | 69,204 (68,551–76,261) | 106,918 (104,078–109,893) | 114,176 | 63,562 | 3,000 | 2,997 | 570,507 | 2,703,585 |
| declining | session | volatile | 1,000 | insert | 61,986 (59,972–62,263) | 91,510 (80,705–104,889) | 91,556 | 60,776 | 3,000 | 2,997 | 567,134 | 2,596,551 |
| declining | session | volatile | 1,000 | delete | 61,863 (60,293–62,130) | 91,471 (81,605–108,301) | 91,518 | 60,776 | 2,997 | 2,997 | 566,760 | 2,596,551 |
| declining | session | filesystem | 1,000 | insert | 65,227 (63,219–66,734) | 100,534 (95,892–110,442) | 100,572 | 64,045 | 3,000 | 2,997 | 567,134 | 2,596,551 |
| declining | session | filesystem | 1,000 | delete | 65,467 (63,367–67,598) | 101,627 (100,924–102,248) | 101,678 | 64,045 | 2,997 | 2,997 | 566,760 | 2,596,551 |
| continued | durable | volatile | 1,000 | either | unmeasured | | | | | | | |
| continued | durable | volatile | 25 | insert | 91,543 | 126,272 | | 1,692 | 65 | 25 | 1,031,956 | 96,879 |
| continued | durable | volatile | 25 | delete | 88,661 | 121,445 | | 1,692 | 62 | 25 | 989,965 | 96,879 |
| continued | durable | volatile | 50 | insert | 688,747 | 863,600 | | 4,945 | 127 | 50 | 6,748,274 | 184,410 |
| continued | durable | volatile | 100 | insert | 4,553,460 | 4,679,140 | | 4,520 | 252 | 100 | 49,567,053 | 363,942 |
| continued | session | volatile | 25 | insert | 97,758 | 147,176 | | 1,572 | 65 | 25 | 1,023,997 | 94,095 |
| continued | session | volatile | 50 | insert | 644,330 | 972,186 | | 2,014 | 127 | 50 | 6,768,323 | 178,976 |
| continued | session | volatile | 100 | insert | 4,477,789 | 4,769,886 | | 4,529 | 252 | 100 | 49,646,078 | 353,208 |
| continued | durable | filesystem | 100 | insert | 4,804,914 | 5,202,585 | | 5,088 | 252 | 100 | 49,567,053 | 363,942 |

The declining rows: 200 timed steps, 20 warm-up, three runs per provider.
The continued rows are one run each: 200 steps at 25 nodes, 20 at 50, 5 at
100 (the run time allows no more), so their p99 at 50 and 100 is close to
a maximum. Deletes and the other filesystem rows are in
`outline-continued_n*.tsv`; they match within 10%, with identical counts.

What the counts say:

- **The declined delete is a rebuild, and it costs a first poll.** Rows
  read per edit (2,997 to 3,003) equal the first poll's (2,997), and so
  does the time (62 to 69 ms against 56 to 64 ms). It is linear in nodes.
- **The continued fixpoint reads little and does a great deal.** It reads
  `2.5N` rows per edit (65, 127, 252), about what it moves, as the
  hypothesis said, but allocations grow by 6.5× and then 7.3× per doubling
  of N (1.0 M, 6.7 M, 49.6 M), and time by 7× per doubling: about N^2.8.
  Extrapolated to 1,000 nodes, about 630 times the 100-node cost, tens of
  minutes per edit. A first try at 1,000 ran for over 10 minutes without
  finishing one edit, so the 1,000-node row is unmeasured.
- **Where it goes** (callgrind, one edit pair at 40 nodes, inclusive
  instructions in
  [`callgrind-outline-continued-n40.txt`](results/2026-12-01-measurements/callgrind-outline-continued-n40.txt)):
  99% in `fixpoint::retract`, 87% in `collect_rule_rows`, 32% in
  `Premise::feasible`, 31% in `Planner::plan`, and 33% in malloc and
  free. Read from
  the code: the cascade advances one level of the chain per round, each
  round checks every suspect row for another derivation by enumerating
  the rule's rows, and each check plans the rule again. On a chain, levels
  times suspects times rows is cubic.
- **The continued path is slower than the declined one everywhere it was
  measured:** at 100 nodes the declining rules rebuild in 6.0 to 7.1 ms
  p50 with 58 K allocations and 297 to 303 rows read
  (`outline-declining_n100_*.tsv`, 200 steps, one run per provider); the
  continued ones take 4.5 to 5.0 s with 49.6 M allocations. Declining is
  the fast path, by about 700×.
- **Retained bytes:** about 2.6 to 2.7 KB per node (declining, 1,000 nodes)
  and 3.6 to 3.9 KB per node (continued, 25 to 100 nodes).

**Verdict: failure** on both bars. Insert and delete are over the frame on
every place and provider: 62 to 69 ms p50 with the declining rules, and
88 ms already at 25 nodes with the continued rules. The declined delete
is over 16.6 ms p50 (62 to 69 ms), so multi-position DRed is not the
whole fix: declining is the cheaper of the two paths, and a rebuild costs
four frames at 1,000 nodes.

## Bytes retained per subscription

What one more open subscription holds, measured as the heap freed when it
is dropped after its measured polls (a counting global allocator). The
figures were identical in every run and on both providers, so the
measure is deterministic. It does not count caches shared with the
branch, which outlive the subscription, and it does not attribute the
bytes to structures; read it as a per-shape order of magnitude.

| shape | size | retained per subscription |
|---|---|---:|
| join, fan-out | N + 1,000 rows | 2.5 to 5.3 MB (about 2.5 KB per row) |
| fold, fan-out | group of N, 1,000 others | 3.7 to 6.9 MB |
| concept query, open subscriptions | 20 rows | 38 KB |
| shared-attribute query | 20 rows | 65 KB |
| nested fold | 20 cards | 272 to 275 KB |
| window joined, durable | 50 of 512 to 30,000 | 225 KB, flat |
| window joined, `session:` | 50 of 512 to 30,000 | 0.37 to 8.3 MB, grows with the list |
| window constant, durable | 50 rows | 96 KB |
| outline, declining | 1,000 nodes | 2.6 to 2.7 MB |
| outline, continued | 25 to 100 nodes | 94 to 364 KB |

## Not measured

- The callgrind split between discovery and re-derivation for the
  fan-out, which the reassessment asked for. Counts were taken instead
  (rows read `6N + 3`, about 550 allocations per head).
- The continued outline at 1,000 nodes (above), and any outline shaped as
  a tree of depth about 10.
- The window after the bound is pushed into the scan (needs an engine
  change).
- Rows read for folds and nested folds: `FoldSubscription` and
  `NestedFoldSubscription` have no `counting`.

## Implications for the reassessment's ordered list

The reassessment (section 5) orders: (1) the fact-held bound; (2) the
commit hand-off and the prepared environment; then rows-not-heads and
multi-position DRed only if these measurements put them over budget. What
the numbers say about each, with the decision left to the maintainer:

1. **The bound stays first, and is wider than the fact-held bound.** The
   constant window reads the whole list too (2 rows per message), so the
   fix is the bound reaching the scan in general, with the fact-held case
   on top. The joined window also maintains at 4 times its own first
   poll; until the bound is in the scan, re-evaluating it would be the
   cheaper path. Neither change alone was measured.
2. **The commit hand-off moves up beside it.** Its own condition (K = 50
   unaffected share over 90%) is met in every durable mix, and at
   K = 200 it costs 2 to 12 frames with nothing to report. It scales with
   the number of open views on every commit, where the bound scales with
   the data under one view; a screen with 50 views pays it on every
   write. Item 2 also needs a `session:` part the list does not have:
   matching a change against a cover by key, not by attribute (inferred
   from the counts, not read in the code).
3. **Rows-not-heads enters the list.** Its condition (N = 1,000 over 4 ms
   p99 on `session:`) is met by a factor of 26 to 29. The frame holds
   about 150 to 200 heads. Whether rows derivation fits the planner's
   evaluation, evidence (b) toward DBSP, is not measured.
4. **The recursive item is DRed's continuation, before multi-position
   DRed.** The reassessment's evidence (c) was "DRed declines on the
   deletions tonk views make". On a linked outline the decline is the
   cheap case: the continued fixpoint is about N^2.8 and spends its time
   enumerating and re-planning, so making DRed decline less would make
   outlines slower, not faster. The order this suggests: fix the
   continuation's cost (or decline whenever the cascade is deep), then
   weigh multi-position DRed against a rebuild, which at 62 to 69 ms for
   1,000 nodes is itself over the frame. Trees of depth about 10, the
   shape the reassessment named, are unmeasured and may behave better.

Does item 2 move up? Yes, by its own bar: to joint first with the bound.
They address different growth (views open, against rows under a view),
and no shape here clears the frame with only one of them fixed: the
window misses on `session:`, where there is no tree diff to hand off.
