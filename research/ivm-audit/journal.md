# Incremental view maintenance audit: journal

## Where things stand

**Exploring.** Part 1, the audit, is written
([audit.md](audit.md)) with a probe test per shape. A concept query is
maintained per touched head across every rule shape the engine accepts
(entity-local, joins, negation, formulas, ranges, `session:` rules,
cardinality-one elections); a recursive concept is continued
semi-naively. Recomputed whole on every touched commit: a `PremiseQuery`,
a fold subscribed as a plain query, the inner fold of a nested fold, and
a plain rule that reads a recursive concept. A deductive rule admits no
`reduce`. Part 2 is done: a `PremiseQuery` that names its entity is
maintained like the rule its body is, on `perf/premise-query-maintained`
(merged here); the Perf gate's scenarios move by under 0.1% in
instructions and not beyond run-to-run spread in allocations. Part 3,
the frame budget, is measured: a single-fact change to a 1,000-row view
reaches its delta in 36 µs to 984 µs median depending on where the facts
are held, and under 3.1 ms at p99; the three costs that dominate are the
durable commit, the durable poll's tree diff, and the per-poll machinery.
Part 4, the reassessment's three measurements
([measurements.md](measurements.md)), all fail their bars: a fan-out of
1,000 heads takes 76 to 87 ms (70 to 90 µs per head); 200 open
subscriptions take 34 to 196 ms a durable round, 94 to 99% of it the
unaffected ones; a one-row window move at 10,000 messages takes 202 ms
durable; a 1,000-node outline edit is a 62 to 69 ms rebuild when DRed
declines, and DRed's continuation is about N^2.8 (4.5 s at 100 nodes).
Next: the maintainer orders the list; the commit hand-off moves up beside
the bound.

## Datasets

None. Each probe builds its own handful of facts from fixed entity names.

## 2026-12-01 — Which shapes a subscription maintains

**Question.** For each query shape, which path does a poll take on an
unrelated commit, a commit that adds or changes a row, and one that
takes away a row's last derivation?

**Method.** `audit_tests.rs`: one test per shape, each a subscription
with `counting()` over a sequence of commits, classifying each poll by
the change in `recomputes` and `maintenances`, reporting the rows its
fact scans read, and asserting the subscription equals a fresh select
after every step. Run with
`cargo test -p dialog-repository --lib audit_tests -- --nocapture --test-threads=1`
at `853c04c` plus the probes, the `test` profile.

**Results.** Every probe passes, so after each step the subscription
equalled a fresh select. The raw lines:

```
PROBE cardinality-one read with a ranking | first poll | Recomputed | rows read 1 | rows moved 1
PROBE cardinality-one read with a ranking | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE cardinality-one read with a ranking | a newer claim outranks | Maintained | rows read 2 | rows moved 2
PROBE cardinality-one read with a ranking | the winner is retracted | Maintained | rows read 1 | rows moved 2
PROBE one deductive rule | first poll | Recomputed | rows read 1 | rows moved 1
PROBE one deductive rule | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE one deductive rule | add a row | Maintained | rows read 1 | rows moved 1
PROBE one deductive rule | change a row | Maintained | rows read 1 | rows moved 2
PROBE one deductive rule | retract the last derivation | Maintained | rows read 0 | rows moved 1
PROBE concept over stored fields | first poll | Recomputed | rows read 2 | rows moved 1
PROBE concept over stored fields | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE concept over stored fields | add a row | Maintained | rows read 2 | rows moved 1
PROBE concept over stored fields | change a row | Maintained | rows read 2 | rows moved 2
PROBE concept over stored fields | retract a row | Maintained | rows read 1 | rows moved 1
PROBE fold as a plain subscription | first poll | Recomputed | rows read 3 | rows moved 2
PROBE fold as a plain subscription | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE fold as a plain subscription | add a tag | Recomputed | rows read 4 | rows moved 2
PROBE fold as a plain subscription | retract the last tag | Recomputed | rows read 3 | rows moved 2
PROBE standing fold | add a tag | recomputes 2 | refolds 3
PROBE standing fold | retract the last tag | recomputes 2 | refolds 4
PROBE nested fold | first poll | recomputes 2
PROBE nested fold | add a tag | recomputes 3 | inner fold recomputes 2
PROBE nested fold | retract the last tag | recomputes 4 | inner fold recomputes 3
PROBE premise query joining two entities | first poll | Recomputed | rows read 2 | rows moved 1
PROBE premise query joining two entities | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE premise query joining two entities | add the person side | Recomputed | rows read 3 | rows moved 0
PROBE premise query joining two entities | add the company side | Recomputed | rows read 4 | rows moved 1
PROBE premise query joining two entities | rename the joined company | Recomputed | rows read 4 | rows moved 2
PROBE premise query joining two entities | retract the last derivation | Recomputed | rows read 2 | rows moved 1
PROBE premise query with a range comparison | first poll | Recomputed | rows read 1 | rows moved 1
PROBE premise query with a range comparison | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE premise query with a range comparison | add a row below the bound | Recomputed | rows read 2 | rows moved 0
PROBE premise query with a range comparison | cross the bound | Recomputed | rows read 2 | rows moved 1
PROBE recursive rule | first poll | Recomputed | rows read 780 | rows moved 780
PROBE recursive rule | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE recursive rule | add an edge | Maintained | rows read 40 | rows moved 40
PROBE recursive rule | retract an edge near the end | Maintained | rows read 76 | rows moved 78
PROBE recursive rule whose retraction rebuilds | first poll | Recomputed | rows read 857 | rows moved 780
PROBE recursive rule whose retraction rebuilds | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE recursive rule whose retraction rebuilds | add an edge | Maintained | rows read 43 | rows moved 40
PROBE recursive rule whose retraction rebuilds | retract an edge near the end | Maintained | rows read 818 | rows moved 78
PROBE rule joining two entities | first poll | Recomputed | rows read 2 | rows moved 1
PROBE rule joining two entities | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE rule joining two entities | add the person side | Skipped | rows read 0 | rows moved 0
PROBE rule joining two entities | add the company side | Maintained | rows read 4 | rows moved 1
PROBE rule joining two entities | rename the joined company | Maintained | rows read 6 | rows moved 2
PROBE rule joining two entities | retract the last derivation | Maintained | rows read 0 | rows moved 1
PROBE rule reading a formula | first poll | Recomputed | rows read 1 | rows moved 1
PROBE rule reading a formula | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE rule reading a formula | add a row | Maintained | rows read 1 | rows moved 1
PROBE rule reading a formula | change a row | Maintained | rows read 1 | rows moved 2
PROBE rule reading a formula | retract a row | Maintained | rows read 0 | rows moved 1
PROBE rule reading a recursive concept | first poll | Recomputed | rows read 12 | rows moved 6
PROBE rule reading a recursive concept | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE rule reading a recursive concept | rename an ancestor | Recomputed | rows read 12 | rows moved 6
PROBE rule reading a recursive concept | add an edge | Recomputed | rows read 20 | rows moved 4
PROBE rule with a negated premise | first poll | Recomputed | rows read 1 | rows moved 1
PROBE rule with a negated premise | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE rule with a negated premise | add a row | Maintained | rows read 1 | rows moved 1
PROBE rule with a negated premise | the negated fact arrives | Maintained | rows read 4 | rows moved 1
PROBE rule with a negated premise | the negated fact goes | Maintained | rows read 2 | rows moved 1
PROBE rule with a negated premise | retract the last derivation | Maintained | rows read 0 | rows moved 1
PROBE rule with a range comparison | first poll | Recomputed | rows read 1 | rows moved 1
PROBE rule with a range comparison | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE rule with a range comparison | add a row below the bound | Maintained | rows read 1 | rows moved 0
PROBE rule with a range comparison | cross the bound | Maintained | rows read 1 | rows moved 1
PROBE rule with a range comparison | retract a row | Maintained | rows read 0 | rows moved 1
PROBE attribute query | first poll | Recomputed | rows read 1 | rows moved 1
PROBE attribute query | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE attribute query | add a row | Maintained | rows read 1 | rows moved 1
PROBE attribute query | change a row | Maintained | rows read 1 | rows moved 2
PROBE attribute query | retract a row | Maintained | rows read 0 | rows moved 1
PROBE rules in the session layer | first poll | Recomputed | rows read 2 | rows moved 1
PROBE rules in the session layer | a primary commit outside the cover | Skipped | rows read 0 | rows moved 0
PROBE rules in the session layer | a primary commit adds a row | Maintained | rows read 2 | rows moved 1
PROBE rules in the session layer | a session write adds a row | Maintained | rows read 2 | rows moved 1
PROBE rules in the session layer | a session write renames the joined company | Maintained | rows read 17 | rows moved 6
PROBE rules in the session layer | a session retraction removes the last derivation | Maintained | rows read 0 | rows moved 1
```

**Decision.** The table in audit.md section 2 is these lines. Two
findings the brief did not expect: a deductive rule with `reduce` is
refused at compile (`ReduceInOpenRule`), so "a rule with a reduce" is not
a shape a subscription meets; and a recursive concept's retraction that
the retained fixpoint declines is rebuilt from nothing yet counted as a
maintenance (818 rows read against 76 for a continued retraction, same
chain of 40), so `recomputes` under-counts for recursion.

## 2026-12-01 — A premise query maintained as the rule its body is

**Question.** Can a `PremiseQuery` subscription be maintained like a
concept derived by the same body, with no whole evaluation per touched
commit, and at what cost to everything else?

**Method.** Branch `perf/premise-query-maintained`, cut from
`origin/main` at `853c04c` (design: [premise-query.md](premise-query.md)).
Tests first, committed alone (`ba0e1a6`) and failing: four of the five
new tests in `premise_maintenance_tests.rs` failed with
`recomputes` 2 where 1 was asserted, on the first touched commit. Then
the change (`d4cdbdf`): `Application::body`, `PremiseQuery::restrict`,
and `affected_by_body` beside `affected_entities`, the discovery split so
both share the closure, the bottom-up pass and the per-premise delta join.
The branch is merged into `research/ivm-audit` with no other change than
the two probes it moves.

**Results.**

- New tests, after the change: a two-entity join over five commits (a
  fact on each side, a rename of the joined company, the retraction of
  a row's last derivation, an unrelated commit), equal to a fresh select
  after each and `recomputes` 1 throughout, through a branch and through
  a stack with every fact of the sequence in `session:`, on the volatile
  and the filesystem providers; and a premise query with no `this`
  still recomputes and stays equal to a select. All pass.
- The audit probes move: `probe_a_premise_query_joining_two_entities`
  is now `[Recomputed, Skipped, Maintained, Maintained, Maintained,
  Maintained]`, `probe_a_premise_query_with_a_range_comparison`
  `[Recomputed, Skipped, Maintained, Maintained]`.
- Gate, all on the branch: `cargo fmt --all --check` clean;
  `cargo clippy --all --all-targets --all-features -- -D warnings` clean;
  `cargo test --workspace --exclude wbg-pool` 4,502 passed, 0 failed,
  39 ignored, in 107 suites (`wbg-pool` is the wasm runner's host
  binary); `cargo test --no-run --workspace --exclude wbg-pool --exclude
  dialog-baseline --target wasm32-unknown-unknown` builds;
  `cargo test -p dialog-baseline --release` 13 passed, 0 failed.
- Perf: `perf sweep` under callgrind, every scenario, `origin/main` from
  `/home/user/main-wt` and the branch from `/home/user/pq`, each with its
  own target directory, read from the JSON files each wrote:

| scenario | instr. outside allocator, main | branch | Δ % | alloc calls, main | branch | Δ | alloc bytes, main | branch | outcome and counters equal |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| commit-batch | 266,251,499 | 266,378,481 | +0.048 | 161,174 | 161,171 | -3 | 158,163,642 | 158,163,934 | yes |
| commit-derived | 75,906,306 | 75,913,727 | +0.010 | 72,697 | 72,698 | +1 | 43,000,767 | 43,001,131 | yes |
| commit-hot-key | 150,823,651 | 150,812,462 | -0.007 | 112,374 | 112,372 | -2 | 298,518,650 | 298,518,998 | yes |
| commit-rows | 156,299,632 | 156,305,198 | +0.004 | 109,915 | 109,912 | -3 | 298,299,747 | 298,298,847 | yes |
| commit-succeed | 980,955,140 | 980,794,245 | -0.016 | 142,061 | 142,054 | -7 | 588,159,382 | 588,157,682 | yes |
| concept-optional | 133,164,015 | 133,205,682 | +0.031 | 82,180 | 82,181 | +1 | 32,937,998 | 32,940,606 | yes |
| export-walk | 22,561,219 | 22,561,215 | -0.000 | 16,615 | 16,615 | +0 | 3,718,818 | 3,718,818 | yes |
| first-query | 1,325,736 | 1,325,573 | -0.012 | 929 | 929 | +0 | 449,025 | 449,025 | yes |
| number-commit | 739,012,862 | 738,899,532 | -0.015 | 418,044 | 418,048 | +4 | 417,796,625 | 417,796,005 | yes |
| number-point | 20,951,580 | 20,951,598 | +0.000 | 28,894 | 28,894 | +0 | 12,278,344 | 12,278,344 | yes |
| number-range-mixed | 6,551,868 | 6,549,511 | -0.036 | 7,678 | 7,678 | +0 | 2,637,186 | 2,637,186 | yes |
| number-range-narrow | 4,211,322 | 4,210,795 | -0.013 | 6,130 | 6,130 | +0 | 1,435,814 | 1,435,814 | yes |
| number-range-wide | 19,850,123 | 19,850,595 | +0.002 | 26,413 | 26,413 | +0 | 7,182,402 | 7,182,402 | yes |
| number-scan | 20,891,509 | 20,877,172 | -0.069 | 18,733 | 18,733 | +0 | 5,941,704 | 5,941,704 | yes |
| query-join | 49,557,126 | 49,566,359 | +0.019 | 49,204 | 49,205 | +1 | 15,149,855 | 15,150,519 | yes |
| query-member | 85,901,692 | 85,894,188 | -0.009 | 80,454 | 80,455 | +1 | 27,669,832 | 27,670,496 | yes |
| read-point | 11,853,218 | 11,855,955 | +0.023 | 20,676 | 20,676 | +0 | 10,855,855 | 10,855,855 | yes |
| read-scan | 19,957,352 | 19,957,949 | +0.003 | 18,726 | 18,726 | +0 | 5,954,975 | 5,954,975 | yes |
| read-sibling | 17,296,863 | 17,301,704 | +0.028 | 28,844 | 28,844 | +0 | 12,167,955 | 12,167,955 | yes |
| rule-dispatch | 442,153,858 | 442,204,856 | +0.012 | 427,919 | 427,923 | +4 | 287,888,010 | 287,888,850 | yes |
| rule-install | 118,752,295 | 118,769,111 | +0.014 | 157,087 | 157,088 | +1 | 47,998,540 | 47,998,596 | yes |
| rule-overlay | 171,117,344 | 171,128,953 | +0.007 | 312,913 | 312,912 | -1 | 62,709,535 | 62,708,871 | yes |
| rule-point | 27,957,808 | 27,950,561 | -0.026 | 47,417 | 47,417 | +0 | 24,690,758 | 24,690,758 | yes |
| rule-ranked | 35,290,849 | 35,294,974 | +0.012 | 45,178 | 45,178 | +0 | 12,534,914 | 12,534,914 | yes |
| rule-recursive | 430,974,832 | 431,037,376 | +0.015 | 791,854 | 791,853 | -1 | 678,879,409 | 678,878,745 | yes |
| rule-scan | 57,561,632 | 57,600,255 | +0.067 | 60,344 | 60,345 | +1 | 17,449,869 | 17,450,533 | yes |
| rule-session | 38,422,783 | 38,425,297 | +0.007 | 64,906 | 64,906 | +0 | 26,759,655 | 26,759,655 | yes |
| subscribe-fanout | 29,042,777 | 29,039,518 | -0.011 | 50,816 | 50,816 | +0 | 14,996,382 | 14,997,350 | yes |
| subscribe-pulled | 28,882,990 | 28,879,958 | -0.010 | 50,806 | 50,806 | +0 | 16,499,953 | 16,500,921 | yes |
| subscribe-repoll | 6,924,096 | 6,924,027 | -0.001 | 10,875 | 10,875 | +0 | 6,653,003 | 6,653,971 | yes |
| transaction-reads | 250,627,410 | 250,684,297 | +0.023 | 146,325 | 146,325 | +0 | 74,778,101 | 74,778,101 | yes |
| window-constant | 839,523,591 | 840,271,275 | +0.089 | 855,822 | 855,822 | +0 | 230,143,498 | 230,143,498 | yes |

  Every outcome and every step counter is equal. Instructions outside
  the allocator move by -0.07% to +0.09%. Allocation calls move by -7 to
  +4; the sweep's allocation counts are not deterministic between runs
  of one binary, so the rises were rerun without callgrind three times
  each side (`commit-batch` main 161,172 to 161,176, branch 161,173 to
  161,176; every scenario's ranges overlap), and `rule-dispatch`, the one
  whose branch runs sat at or above main's, six times each: main 427,915
  to 427,922, branch 427,919 to 427,921. No scenario's allocation count
  rose beyond its run-to-run spread. Alloc bytes differ by a few hundred
  bytes in some scenarios, which follow the worktree's path length (the
  two checkouts' paths differ by five bytes), not the change.

**Decision.** The premise query gap is closed for a query that names its
entity and holds no resolver premise. The session could not push
`perf/premise-query-maintained` (it may push `research/ivm-audit`
alone); its two commits are on `research/ivm-audit` under the merge
commit "Merge perf/premise-query-maintained", to be taken from there.

## 2026-12-01 — How far a single-fact change is from a 16 ms frame

**Question.** From a one-fact write to the subscription's delta, engine
side, how long, for the simplest maintained view and a two-entity join,
on a durable branch and with the facts in `session:` alone, at 100, 1,000
and 10,000 rows; and where do the instructions go?

**Method.** `rust/dialog-perf/examples/frame_budget.rs`, release build,
200 timed changes after 20 untimed per case, the whole program three
times; then callgrind over 50 changes per case at 1,000 rows, collected
inside `measured` alone. Details and every number in
[frame-budget.md](frame-budget.md).

**Results.** At 1,000 rows, median (p99): stored field 835 µs (2,830) on
a durable branch, 152 µs (289) through a stack transaction into
`session:`, 36 µs (237) written to the layer directly; the join 984 µs
(3,053), 431 µs (683), 144 µs (299). Every case clears 16 ms at 1,000
rows; the durable join at 10,000 rows has a p99 of 16.3 ms, its commit's.
A `session:` poll does not grow with the view. The instructions of a
durable change are half the commit (mint 1.9 M, signature 0.5 M) and
three quarters of the poll is the cover-scoped tree diff (1.6–1.8 M); a
`session:` change is the per-poll machinery, 38–43% of it allocation.

**Decision.** The bar is met. The three costs to remove, and how, are in
frame-budget.md; nothing was tuned.

## 2026-12-01: DBSP, reassessed against the audit

**Question.** Should the engine move to DBSP, or to a hybrid of top-down
hydration and per-operator deltas, given what the audit and the frame
budget found?

**Method.** Reading: the audit, the frame budget, the earlier decision
(`notes/incremental-subscriptions.md`, `notes/dbsp.md`), what changed since
(#916, #901, `feat/nested-fold-levels`, the range and per-entry commits on
`sapling`), the `window-*` perf baselines, and the DBSP paper, Feldera docs,
Zero's `zql/src/ivm` source and datalogui. No new measurement.

**Results.** In [dbsp-reassessment.md](dbsp-reassessment.md). The engine
already is the hybrid minus rows-not-heads for joins, and already holds
operator state for folds and recursion. The one shape known to miss the
frame is a window whose bound is a fact (`window-joined`: 240,410 rows
read, 3.88 G instructions per move at 30,000 messages), which a store
index plus a pushed bound closes without a circuit.

**Decision.** Stay and close the gaps; DBSP's algebra as the specification
of each delta. Not final until fan-out, many-views and window/recursion
are measured (section 5 there).

## 2026-12-01: The reassessment's three measurements, bars set

**Question.** Fan-out, many open subscriptions, and a window or outline
against the frame: the three measurements `dbsp-reassessment.md` named.

**Method.** Hypotheses and success and failure bars written in
[measurements.md](measurements.md) before any run, on
`research/ivm-measurements` with `origin/main` at `ba3883f` merged in.

**Results.** None yet.

**Decision.** Not decided; the bars decide.

## 2026-12-01: Fan-out, measured

**Question.** Does one fact moving N heads cost linearly in N, and where
does it leave the frame?

**Method.** `ivm_measurements fanout`, 200 timed changes after 20 warm-up,
three runs per provider, volatile and filesystem interleaved. Harness
`9e1fae9`.

**Results.** Join: rows read `6N + 3` exactly, about 550 allocations and
70 to 90 µs per head; N = 1,000 is 76 to 87 ms p50, 106 to 121 ms p99.
`sum` flat at 53 µs on `session:`; `distinct` linear, 1.9 ms at 1,000.
Retained 2.5 to 5.3 MB per join subscription. Tables in
[measurements.md](measurements.md#1-fan-out).

**Decision.** Failure by the bar (session p99 over 16.6 ms at N = 1,000):
rows-not-heads enters the list. The frame holds about 150 to 200 heads.

Commits: `b609924`.

## 2026-12-01: Open subscriptions, measured

**Question.** With K subscriptions open and a change that moves one, what
does a poll round cost, and what share is the K-1 unaffected?

**Method.** `ivm_measurements subscriptions`, three mixes (disjoint,
shared hot attribute, nested folds), K = 10, 50, 200, same runs as above.

**Results.** Durable K = 200 round p50: 34, 71 and 196 ms; unaffected
share 94 to 99% from K = 50, and the unaffected read 0 rows. `session:`
fits the frame at K = 200, but a shared hot attribute makes all K-1
unaffected evaluate (36 µs each). Retained 38, 65 and 272 KB per
subscription.

**Decision.** Failure by both bars: the commit hand-off moves up.

Commits: `3a07e52`.

## 2026-12-01: Window move and outline, measured

**Question.** What does one move of a fact-bound window cost against a
constant window re-subscribed, and an insert or delete on a 1,000-node
outline, with DRed continuing and declining?

**Method.** `ivm_measurements window` (5 warm-up) and `outline`
(`IVM_OUTLINE=outline-declining`), 200 timed steps, three runs per
provider. The continued outline at 1,000 nodes did not finish one edit in
over 10 minutes, so it was measured at 25, 50 and 100 nodes
(`IVM_NODES`, 200, 20 and 5 steps), with one callgrind profile at 40
nodes, and the declining outline again at 100 nodes for comparison.

**Results.** Joined move at 10,000: 80,214 rows, 202 to 218 ms durable,
393 ms `session:`; its first poll reads 20,002. Constant window
re-subscribed: 2 rows per message, 52 ms at 10,000. Declining outline at
1,000: 62 to 69 ms per edit, 3,000 rows, the cost of a first poll.
Continued outline: 89 ms, 0.6 s, 4.5 s at 25, 50, 100 nodes, 2.5N rows,
allocations 1.0 M, 6.7 M, 49.6 M (about N^2.8); 99% in
`fixpoint::retract`, 31% re-planning. Declining at 100 nodes: 6 to 7 ms.

**Decision.** Failure on both bars. The bound stays first and covers
constant bounds too; DRed's continuation cost comes before multi-position
DRed.

Commits: see the push after this entry.

## How to reproduce

```
cd rust
CARGO_TARGET_DIR=target cargo test -p dialog-repository --lib audit_tests -- --nocapture --test-threads=1
CARGO_TARGET_DIR=target cargo test -p dialog-repository --lib premise_maintenance
# the perf comparison, from two worktrees with their own target directories
cargo run -p dialog-perf --release -- sweep --out-dir <dir>
# the frame budget
cargo run --release -p dialog-perf --example frame_budget -- 200 20 100 1000 10000
valgrind --tool=callgrind --collect-atstart=no --toggle-collect='frame_budget::measured' \
  target/release/examples/frame_budget profile join session-layer 1000 50
# the three measurements (fanout, subscriptions, window, outline), per provider
cargo run --release -p dialog-perf --example ivm_measurements -- fanout 200 20 volatile
IVM_OUTLINE=outline-declining cargo run --release -p dialog-perf --example ivm_measurements -- outline 200 20 filesystem
IVM_OUTLINE=outline IVM_NODES=25 cargo run --release -p dialog-perf --example ivm_measurements -- outline 200 5 volatile
python3 ../research/ivm-audit/results/2026-12-01-measurements/aggregate.py window
```
