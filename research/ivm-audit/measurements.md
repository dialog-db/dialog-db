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
  unaffected share of a round is 94 to 99% from K = 50. The per-subscription
  cost grows with K here because the tree grows with K (each subscription
  brings its own 20 rows); the frame budget's 1.6 to 1.8 M instructions
  per cover-scoped diff is the same cost.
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
