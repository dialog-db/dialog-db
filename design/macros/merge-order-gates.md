# Do the perf and soak gates pass with the merge-order fix?

Two fixes are measured here, in the order they were made. The first,
`80119b55`, fails the perf gate; that is the body of this report. The
second, `26e1dcbb`, passes both gates; it is the section [The reworked
fix](#the-reworked-fix-26e1dcbb) at the end.

Measured 2026-12-24. Nothing was changed, re-recorded or fixed for this
report; it says what the gates do at two commits.

- **base** `a7bad9f5`, a commit of `feat/notation-integration`
- **head** `80119b55`, the tip of `fix/merge-order-on-integration`: three
  commits on the base. The one that changes code is `4b741e45`, which
  makes `ConceptQuery::relation` (`rust/dialog-query/src/concept/query.rs`)
  sort the rows a read of a rule-derived relation gives: by the entity
  where the read leaves it free, by the value where the entity is a
  constant. A read with one row, or with the entity bound by a variable,
  sorts nothing.

## Answer

| gate | at base | at head |
|---|---|---|
| Perf gate, against `perf/baseline` | PASSES | **FAILS** |
| Perf gate, against the base's sweep (the pull-request arm) | (no arm: the base is the reference) | **FAILS** |
| Replication gate, against `soak/baseline` | PASSES | PASSES |
| Replication gate, against the base's sweep | (no arm) | PASSES, no row moved |

The perf gate fails at head on one scenario, `rule-ranked`, on two rows,
in every round and in both arms:

- `allocator.alloc.bytes` grew by 2.38 parts in a hundred, 272,000 bytes,
  where the gate allows one part in a hundred or 8 KB. This row is a
  count of bytes asked of the allocator. It does not depend on the CPU
  or the heap's layout, so it fails wherever the gate runs.
- `instructions.outside_allocator` grew by 1.1 to 1.2 parts in a hundred
  against the base and 1.2 against the recorded file (the table below
  has each round), where the gate allows one. It is over by about 0.2 of
  a part, so this row is close;
  see "What could differ in CI" for when it could pass. The gate fails
  without it.

`rule-ranked` is also the only one of the 44 perf scenarios whose measured
phase runs the new sort. So the other 43 scenarios not moving says
nothing about what the fix costs: none of them takes the path.

`subscribe-recursive`, which was known to sit close to its file, is where
it was: 0.698 (alloc) and 0.709 (free) parts in a hundred over the
recorded calls at base and at head, the same counts to the call. It
passes with 0.29 of a part to spare, and the fix does not touch it.

## How it was run

CI runs both gates in the nix dev shell (`.github/workflows/test.yml`,
jobs `Perf gate` and `Replication gate`; the commands are the `perf:sweep`,
`perf:check`, `soak:sweep` and `soak:check` tasks in `flake.nix`):

```sh
cargo run -p dialog-perf --release -- sweep --out-dir target/perf-current
cargo run -p dialog-perf --release -- compare perf/baseline target/perf-current
cargo run -p dialog-perf --release -- compare --base target/perf-base target/perf-current
cargo run -p dialog-soak --release -- sweep --out-dir target/soak-current --networks none
cargo run -p dialog-soak --release -- compare soak/baseline target/soak-current
cargo run -p dialog-soak --release -- compare --base target/soak-base target/soak-current
```

On a pull request `target/perf-base` and `target/soak-base` hold the sweep
CI recorded for the commit the pull request lands on
(`scripts/ci/base-sweep.sh`), and the gate fails if either comparison
regresses. Here the same commands ran in the same dev shell (`nix
develop`: rustc 1.99.0, valgrind 3.26.0), with `CARGO_INCREMENTAL=0`, and
the base's sweep was made on this machine from `a7bad9f5` in its own
worktree. Both sweeps ran on one CPU (Intel Xeon @ 2.80GHz, flags
`d50fffc067019f18`), so the comparison held instructions to the plain
tolerance, with no cross-CPU allowance.

The perf sweep ran three rounds at each commit, base and head of a round
at the same time in separate worktrees, each built once.

| round | base against the files | head against the files | head against the base's sweep of that round |
|---|---|---|---|
| 1 | PASSES | FAILS | FAILS |
| 2 | PASSES | FAILS | FAILS |
| 3 | PASSES | FAILS | FAILS |

Every failing comparison names the same two rows of `rule-ranked` and no
other.

## The rows that decide it

`rule-ranked` (1,000 accounts, four rules each stating a case of one
ranked field, one read of every account's status). The last three
columns are in parts in a hundred:

| scenario | metric | recorded | base, by round | head, by round | base over recorded (worst round) | head over recorded (worst round) | head over base (medians) |
|---|---|--:|--:|--:|--:|--:|--:|
| rule-ranked | instructions.outside_allocator | 36,604,662 | 36,624,091 / 36,621,365 / 36,630,363 | 37,040,899 / 37,054,864 / 37,042,995 | +0.070 | +1.230 | +1.144 |
| rule-ranked | instructions | 50,416,629 | 50,427,413 / 50,482,091 / 50,458,392 | 50,950,825 / 50,763,635 / 50,770,075 | +0.130 | +1.060 | +0.618 |
| rule-ranked | allocator.alloc.calls | 44,475 | 44,497 / 44,497 / 44,497 | 44,498 / 44,498 / 44,498 | +0.049 | +0.052 | +0.002 |
| rule-ranked | allocator.free.calls | 43,483 | 43,505 / 43,505 / 43,505 | 43,506 / 43,506 / 43,506 | +0.051 | +0.053 | +0.002 |
| rule-ranked | allocator.realloc.calls | 636 | 636 / 635 / 636 | 635 / 636 / 636 | +0.000 | +0.000 | +0.000 |
| rule-ranked | allocator.alloc.bytes | 11,425,806 | 11,426,286 / 11,426,118 / 11,426,286 | 11,698,142 / 11,698,286 / 11,698,286 | +0.004 | +2.385 | +2.380 |
| rule-ranked | allocator.realloc.from.bytes | 1,920,149 | 1,920,149 / 1,919,957 / 1,920,149 | 1,919,981 / 1,920,149 / 1,920,149 | +0.000 | +0.000 | +0.000 |
| rule-ranked | archive.get | 0 | 0 / 0 / 0 | 0 / 0 / 0 | n/a | n/a | n/a |
| rule-ranked | archive.get.bytes | 0 | 0 / 0 / 0 | 0 / 0 / 0 | n/a | n/a | n/a |
| rule-ranked | archive.put | 0 | 0 / 0 / 0 | 0 / 0 / 0 | n/a | n/a | n/a |
| rule-ranked | archive.put.bytes | 0 | 0 / 0 / 0 | 0 / 0 / 0 | n/a | n/a | n/a |

The allowance is one part in a hundred on the instructions outside the
allocator (and 50,000 instructions), and one part in a hundred or 16 calls
or 8,192 bytes on the allocator's counts. One more `alloc` and one more
`free` is within it. The bytes are not: the one allocation is of about
272,000 bytes, the sort's scratch space for 1,000 candidates of 272 bytes each.

Where the instructions went, from the callgrind profiles of round 1: the
call to `sort_by` on the candidates costs 497,906 instructions inclusive
at head and does not exist at base. Across the whole phase `memcpy` grew
from 5,124,419 to 5,521,480 (+397,061) and `memcmp` from 1,003,517 to
1,059,292 (+55,775). So most of the cost is moving 272-byte candidates,
not comparing them. The rows do need the sort here: an instrumented copy
of head (see below) saw the 1,000 survivors arrive out of entity order.
`pick` keeps them in the order each entity was first seen across the four
rules.

`subscribe-recursive`, for the record, since it was the scenario with
little room (last three columns in parts in a hundred):

| scenario | metric | recorded | base, by round | head, by round | base over recorded (worst round) | head over recorded (worst round) | head over base (medians) |
|---|---|--:|--:|--:|--:|--:|--:|
| subscribe-recursive | allocator.alloc.calls | 859,949 | 865,954 / 865,954 / 865,954 | 865,954 / 865,954 / 865,954 | +0.698 | +0.698 | +0.000 |
| subscribe-recursive | allocator.free.calls | 847,518 | 853,523 / 853,523 / 853,523 | 853,523 / 853,523 / 853,523 | +0.709 | +0.709 | +0.000 |
| subscribe-recursive | allocator.alloc.bytes | 391,379,517 | 391,475,597 / 391,475,597 / 391,475,597 | 391,475,597 / 391,475,597 / 391,475,597 | +0.025 | +0.025 | +0.000 |
| subscribe-recursive | instructions.outside_allocator | 407,131,524 | 407,443,922 / 407,398,896 / 407,380,087 | 407,343,979 / 407,384,069 / 407,544,423 | +0.077 | +0.101 | -0.004 |
| subscribe-recursive | instructions | 630,715,473 | 625,045,802 / 630,742,994 / 629,299,696 | 638,610,140 / 624,090,128 / 626,503,975 | +0.004 | +1.252 | -0.444 |

## Every row that moved

Asked: every row where head differs from base outside the spread of the
rounds. Read strictly (head's values and base's do not overlap),
14 gated rows of 824 qualify, but with so few rounds that
test is weak: the README of `dialog-perf` gives six calls and 2 KB as what
one binary moves between sweeps, and most of these rows differ by one to
three calls. The rows that differ by a tenth of a part in a hundred or
more are these 3:

| scenario | metric | recorded | base, by round | head, by round | head less base (medians) | parts in a hundred |
|---|---|--:|--:|--:|--:|--:|
| query-member | instructions.outside_allocator | 86,418,226 | 86,427,688 / 86,443,075 / 86,419,839 | 86,627,783 / 86,485,134 / 86,592,045 | +164,357 | +0.190 |
| rule-ranked | allocator.alloc.bytes | 11,425,806 | 11,426,286 / 11,426,118 / 11,426,286 | 11,698,142 / 11,698,286 / 11,698,286 | +272,000 | +2.380 |
| rule-ranked | instructions.outside_allocator | 36,604,662 | 36,624,091 / 36,621,365 / 36,630,363 | 37,040,899 / 37,054,864 / 37,042,995 | +418,904 | +1.144 |

`query-member` does not reach the changed block, and its row is within
its allowance (one part, and one more for the layout spread the catalog
records for it, 0.26 between sweeps of one binary). Its three head
values spread by 0.17 among themselves. It reads as that layout spread;
that was not traced further.

All of them, for completeness. None but `rule-ranked`'s is past its
allowance:

| scenario | metric | recorded | base, by round | head, by round | head less base (medians) | parts in a hundred |
|---|---|--:|--:|--:|--:|--:|
| number-range-wide | instructions.outside_allocator | 19,206,768 | 19,215,233 / 19,203,287 / 19,205,550 | 19,203,120 / 19,202,625 / 19,202,875 | -2,675 | -0.014 |
| query-member | instructions.outside_allocator | 86,418,226 | 86,427,688 / 86,443,075 / 86,419,839 | 86,627,783 / 86,485,134 / 86,592,045 | +164,357 | +0.190 |
| read-sibling | instructions.outside_allocator | 15,044,173 | 15,052,930 / 15,050,996 / 15,050,875 | 15,047,414 / 15,047,905 / 15,048,416 | -3,091 | -0.021 |
| rule-ranked | allocator.alloc.bytes | 11,425,806 | 11,426,286 / 11,426,118 / 11,426,286 | 11,698,142 / 11,698,286 / 11,698,286 | +272,000 | +2.380 |
| rule-ranked | allocator.alloc.calls | 44,475 | 44,497 / 44,497 / 44,497 | 44,498 / 44,498 / 44,498 | +1 | +0.002 |
| rule-ranked | allocator.free.calls | 43,483 | 43,505 / 43,505 / 43,505 | 43,506 / 43,506 / 43,506 | +1 | +0.002 |
| rule-ranked | instructions.outside_allocator | 36,604,662 | 36,624,091 / 36,621,365 / 36,630,363 | 37,040,899 / 37,054,864 / 37,042,995 | +418,904 | +1.144 |
| subscribe-repoll | allocator.alloc.bytes | 6,694,685 | 6,694,893 / 6,694,893 / 6,694,893 | 6,694,157 / 6,694,157 / 6,694,157 | -736 | -0.011 |
| subscribe-repoll | allocator.alloc.calls | 10,719 | 10,728 / 10,728 / 10,728 | 10,726 / 10,726 / 10,726 | -2 | -0.019 |
| subscribe-repoll | allocator.free.calls | 10,107 | 10,116 / 10,116 / 10,116 | 10,114 / 10,114 / 10,114 | -2 | -0.020 |
| subscribe-repoll | instructions.outside_allocator | 6,995,922 | 6,995,491 / 6,996,040 / 6,996,017 | 6,992,928 / 6,992,838 / 6,992,034 | -3,179 | -0.045 |
| subscribe-repoll-wide | allocator.free.calls | 14,827 | 14,836 / 14,836 / 14,836 | 14,835 / 14,835 / 14,835 | -1 | -0.007 |
| subscribe-repoll-wide | instructions.outside_allocator | 13,041,271 | 13,044,630 / 13,041,268 / 13,043,981 | 13,039,801 / 13,038,950 / 13,039,785 | -4,196 | -0.032 |
| transaction-reads | instructions.outside_allocator | 184,360,221 | 184,301,437 / 184,300,671 / 184,302,772 | 184,320,182 / 184,384,082 / 184,405,619 | +82,645 | +0.045 |

Block counts, archive bytes, engine steps and outcomes:
None: no block count, byte count of the archive, engine step or outcome differs between head and base in any scenario, in any round.

The total instruction count (allocator included) is shown by the gate and
not gated, because it moves by up to several parts in a hundred between
runs of one binary with the heap's layout. Where head's and base's totals
did not overlap:

| scenario | metric | recorded | base, by round | head, by round | head less base (medians) | parts in a hundred |
|---|---|--:|--:|--:|--:|--:|
| number-point | instructions | 24,648,635 | 24,639,534 / 24,531,215 / 24,544,201 | 24,190,562 / 24,363,591 / 24,423,358 | -180,610 | -0.736 |
| query-join | instructions | 61,096,734 | 61,079,027 / 61,078,393 / 61,018,691 | 61,197,895 / 61,081,814 / 61,151,702 | +73,309 | +0.120 |
| read-point | instructions | 16,394,612 | 16,302,561 / 16,372,705 / 16,357,482 | 16,407,591 / 16,516,647 / 16,651,718 | +159,165 | +0.973 |
| rule-ranked | instructions | 50,416,629 | 50,427,413 / 50,482,091 / 50,458,392 | 50,950,825 / 50,763,635 / 50,770,075 | +311,683 | +0.618 |

## Replication gate

Run once at head, as the pull-request arm does, with the base's sweep
from `a7bad9f5` as `target/soak-base`. Both comparisons print `no
regressions`. Against the base's sweep: 228 rows, 0 past tolerance, 0
improved, nothing moved. Since nothing moved it was not run a second
time.

Against the files, lazy join in modeled time: `join-none` 271 ms recorded,
266 ms at base and head; `catchup-none` 146 ms recorded, 36 ms at both;
`writer-none` 63 ms recorded, 61 ms at both.

No soak scenario reaches the changed lines at all (next section), so this
gate has nothing to say about the fix's cost either way.

## Which scenarios run the changed lines

Found by running every scenario in a scratch copy of head with a line
printed to stderr where `relation` reaches the new block and where it
sorts, and a marker around the measured phase. The copy was never
committed. In the measured phase:

| scenario | reaches the block | sorts |
|---|---|---|
| `rule-ranked` | once, entity free, 1,000 rows | **yes**: by entity, 1,000 rows, not already in order |
| `commit-derived` | 200 times, entity a constant, one row or none | no |
| `subscribe-repoll` | 10 times, entity a constant, one row or none | no |
| `subscribe-repoll-wide` | 10 times, entity a constant, one row or none | no |
| the other 40 perf scenarios | never | no |
| soak `join`, `catchup`, `writer` (network `none`) | never | no |

This agrees with the scenarios' source. `rule-ranked`
(`rust/dialog-perf/src/scenario/rule.rs`, `ranked`) reads
`account/status`, a field with `"pick": "top"` that four rules derive,
with `this` free: a read of one derived relation, which `relation`
answers itself. `rule-scan`, `rule-point`, `rule-pinned`, `rule-overlay`,
`rule-session` and `rule-recursive` also read what rules derive, and
their measured phases never reach the block; why was not traced
further than that. `commit-derived` and the `subscribe-repoll` pair
reach it for one entity at a time.

No gate scenario covers the case the fix is for: a read of a derived
relation that is one input of a merge. `rule-ranked` runs the sort but
merges nothing. And none covers the sort by value (entity a constant,
value free).

## The changed path, measured directly

Three shapes, each at 300 and 3,000 entities, as scratch scenarios added
to `dialog-perf` in separate worktrees of base and head (not committed),
swept under callgrind in the release profile, three rounds each. Each is
a premise query of two premises over one entity: the stored `stuff/name`
of `?who`, and a relation a rule derives of `?who`.

- **optional, ordered**: an optional read of `merge/title`, which a rule
  derives from the entity's own name, so its rows are already in entity
  order. The answer is right at base too, so this is the like-for-like
  cost of the fix where it has nothing to reorder.
- **optional, shuffled**: an optional read of `merge/prior`, which a rule
  derives for the entity another entity's `merge/next` names (a
  permutation), so its rows come in another entity's order. This is the
  shape of the bug.
- **required, shuffled**: a required read of `merge/prior`, also written
  for as many filler entities, so the two ranges are of a size and are
  merged. The read gives twice the entities in rows.

The instrumented copy confirmed each runs the sort once in its measured
phase, entity free: 300 and 3,000 rows already in order for the first,
300 and 3,000 out of order for the second, 600 and 6,000 out of order for
the third.

| scenario | quantity | base, three rounds | head, three rounds | head less base (medians) | parts in a hundred |
|---|---|--:|--:|--:|--:|
| merge-optional-ordered-300 | rows | 300 | 300 | +0 | +0.000 |
| merge-optional-ordered-300 | found | 300 | 300 | +0 | +0.000 |
| merge-optional-ordered-300 | outside allocator | 13,815,126 / 13,824,589 / 13,818,191 | 13,837,347 / 13,837,748 / 13,842,742 | +19,557 | +0.142 |
| merge-optional-ordered-300 | instructions | 19,246,770 / 19,281,496 / 19,304,687 | 18,945,249 / 19,232,232 / 19,388,597 | -49,264 | -0.255 |
| merge-optional-ordered-300 | alloc.calls | 22,639 | 22,640 / 22,640 / 22,641 | +1 | +0.004 |
| merge-optional-ordered-300 | free.calls | 22,277 | 22,278 / 22,278 / 22,279 | +1 | +0.004 |
| merge-optional-ordered-300 | realloc.calls | 910 | 910 | +0 | +0.000 |
| merge-optional-ordered-300 | alloc.bytes | 4,483,892 | 4,565,492 / 4,565,492 / 4,566,156 | +81,600 | +1.820 |
| merge-optional-ordered-3000 | rows | 3,000 | 3,000 | +0 | +0.000 |
| merge-optional-ordered-3000 | found | 3,000 | 3,000 | +0 | +0.000 |
| merge-optional-ordered-3000 | outside allocator | 113,849,065 / 113,824,314 / 113,757,466 | 113,967,702 / 114,085,223 / 113,991,749 | +167,435 | +0.147 |
| merge-optional-ordered-3000 | instructions | 164,506,637 / 164,402,921 / 164,374,177 | 164,619,707 / 164,609,429 / 164,510,392 | +206,508 | +0.126 |
| merge-optional-ordered-3000 | alloc.calls | 206,622 / 206,621 / 206,622 | 206,622 / 206,622 / 206,623 | +0 | +0.000 |
| merge-optional-ordered-3000 | free.calls | 206,215 / 206,214 / 206,215 | 206,215 / 206,215 / 206,216 | +0 | +0.000 |
| merge-optional-ordered-3000 | realloc.calls | 6,561 | 6,561 | +0 | +0.000 |
| merge-optional-ordered-3000 | alloc.bytes | 38,654,325 / 38,653,661 / 38,654,325 | 39,469,661 / 39,469,661 / 39,470,325 | +815,336 | +2.109 |
| merge-optional-shuffled-300 | rows | 300 | 300 | +0 | +0.000 |
| merge-optional-shuffled-300 | found | 8 | 300 | +292 | +3650.000 |
| merge-optional-shuffled-300 | outside allocator | 13,527,306 / 13,523,841 / 13,523,618 | 14,484,213 / 14,478,525 / 14,482,528 | +958,687 | +7.089 |
| merge-optional-shuffled-300 | instructions | 18,748,961 / 18,467,846 / 18,644,568 | 19,676,085 / 19,841,112 / 19,689,773 | +1,045,205 | +5.606 |
| merge-optional-shuffled-300 | alloc.calls | 22,276 / 22,275 / 22,276 | 22,027 / 22,028 / 22,028 | -248 | -1.113 |
| merge-optional-shuffled-300 | free.calls | 21,850 / 21,849 / 21,850 | 21,601 / 21,602 / 21,602 | -248 | -1.135 |
| merge-optional-shuffled-300 | realloc.calls | 605 | 1,189 | +584 | +96.529 |
| merge-optional-shuffled-300 | alloc.bytes | 4,792,023 / 4,791,359 / 4,792,023 | 4,923,587 / 4,924,251 / 4,924,251 | +132,228 | +2.759 |
| merge-optional-shuffled-3000 | rows | 3,000 | 3,000 | +0 | +0.000 |
| merge-optional-shuffled-3000 | found | 9 | 3,000 | +2,991 | +33233.333 |
| merge-optional-shuffled-3000 | outside allocator | 105,527,374 / 105,551,440 / 105,634,748 | 123,181,374 / 123,235,075 / 123,205,572 | +17,654,132 | +16.726 |
| merge-optional-shuffled-3000 | instructions | 152,354,231 / 152,407,272 / 152,384,993 | 175,333,216 / 174,952,796 / 174,879,396 | +22,567,803 | +14.810 |
| merge-optional-shuffled-3000 | alloc.calls | 189,967 / 189,966 / 189,966 | 200,339 / 200,340 / 200,340 | +10,374 | +5.461 |
| merge-optional-shuffled-3000 | free.calls | 189,541 / 189,540 / 189,540 | 199,913 / 199,914 / 199,914 | +10,374 | +5.473 |
| merge-optional-shuffled-3000 | realloc.calls | 3,368 | 9,350 | +5,982 | +177.613 |
| merge-optional-shuffled-3000 | alloc.bytes | 39,698,549 / 39,697,885 / 39,697,885 | 42,718,655 / 42,719,319 / 42,719,319 | +3,021,434 | +7.611 |
| merge-required-shuffled-300 | rows | 308 | 600 | +292 | +94.805 |
| merge-required-shuffled-300 | found | 308 | 600 | +292 | +94.805 |
| merge-required-shuffled-300 | outside allocator | 22,088,898 / 22,095,487 / 22,103,429 | 25,244,784 / 25,246,106 / 25,258,177 | +3,150,619 | +14.259 |
| merge-required-shuffled-300 | instructions | 30,781,817 / 30,817,882 / 30,964,673 | 36,216,948 / 36,221,276 / 36,231,011 | +5,403,394 | +17.533 |
| merge-required-shuffled-300 | alloc.calls | 34,926 | 41,351 / 41,351 / 41,352 | +6,425 | +18.396 |
| merge-required-shuffled-300 | free.calls | 34,497 | 40,922 / 40,922 / 40,923 | +6,425 | +18.625 |
| merge-required-shuffled-300 | realloc.calls | 1,253 | 2,130 | +877 | +69.992 |
| merge-required-shuffled-300 | alloc.bytes | 8,154,393 | 9,330,717 / 9,330,717 / 9,331,381 | +1,176,324 | +14.426 |
| merge-required-shuffled-3000 | rows | 3,009 | 6,000 | +2,991 | +99.402 |
| merge-required-shuffled-3000 | found | 3,009 | 6,000 | +2,991 | +99.402 |
| merge-required-shuffled-3000 | outside allocator | 188,454,736 / 188,339,965 / 188,566,033 | 229,259,171 / 229,324,143 / 229,205,565 | +40,804,435 | +21.652 |
| merge-required-shuffled-3000 | instructions | 271,604,020 / 271,840,853 / 271,876,491 | 335,491,395 / 335,992,087 / 335,083,718 | +63,650,542 | +23.415 |
| merge-required-shuffled-3000 | alloc.calls | 313,609 / 313,609 / 313,608 | 392,708 / 392,709 / 392,709 | +79,100 | +25.222 |
| merge-required-shuffled-3000 | free.calls | 313,180 / 313,180 / 313,179 | 392,279 / 392,280 / 392,280 | +79,100 | +25.257 |
| merge-required-shuffled-3000 | realloc.calls | 9,460 | 18,434 | +8,974 | +94.863 |
| merge-required-shuffled-3000 | alloc.bytes | 72,278,846 / 72,278,846 / 72,278,182 | 85,978,968 / 85,979,632 / 85,979,632 | +13,700,786 | +18.955 |

Reading it:

- **Ordered rows** (same answer at both commits): the fix costs 0.14 to
  0.15 of a part in a hundred in instructions outside the allocator
  (about 19,600 at 300 rows, 167,000 at 3,000: some 55 to 65 a row), one
  more `alloc` and `free` at most, and 272 bytes a row of scratch space
  (81,600 and 815,336 bytes: 1.8 and 2.1 parts in a hundred of the
  bytes the read asks for). The byte row alone would fail the gate's
  one-part allowance in a scenario of this shape.
- **Shuffled rows**: base and head cannot be compared as costs, because
  base gives the wrong answer and does less work for it. At base the
  optional read finds 8 of 300 and 9 of 3,000 values; the required read
  gives 308 of 600 and 3,009 of 6,000 rows. Head finds every one. What
  the sort itself costs at head, from the callgrind profiles (inclusive
  cost of `sort_by` on the candidates, round 1): 459,591 instructions for
  300 rows (2.3 parts in a hundred of the phase's total), 7,182,608 for
  3,000 (4.1 parts), and 8,844,942 for the 6,000 rows of the required
  read (2.6 parts). That is roughly 1,500 to 2,400 instructions a row
  where the rows are out of order, against about 500 a row in
  `rule-ranked`, whose rows are in a few ordered runs.

## Tests at head

In the dev shell, in a checkout of `80119b55` (plus, from the second
command on, this report's own interim commit, which changes no code),
debug profile, one command at a time:

| command | result |
|---|---|
| `cargo test -p dialog-query` | passes: 1,549 passed, 0 failed, 3 ignored, across its 8 test targets, doc tests included |
| `cargo test -p dialog-repository --lib` | passes: 1,858 passed, 0 failed, 0 ignored |
| `cargo test -p dialog-repository --test query_fixed_cost` | not run: cargo answers `no test target named query_fixed_cost`; `rust/dialog-repository/tests` holds only `fixtures`, and the name appears nowhere in the tree |
| `cargo test -p dialog-corpus` | passes: 377 passed, 0 failed, 1 ignored, across its 5 test targets, doc tests included |
| `cargo clippy -p dialog-query -p dialog-repository -p dialog-corpus --all-targets --all-features -- -D warnings` | clean, exit 0 |


## What was run

- Perf sweep, all 44 scenarios under callgrind: three rounds at base
  and three rounds at head. `compare` against the files for each, and
  `compare --base` for each round of head.
- Soak sweep (`--networks none`): once at base, once at head; both
  comparisons at head.
- Instrumented copy of head: each perf scenario once without callgrind,
  each soak scenario once.
- Direct scenarios: 6 scenarios, three rounds at base and three at head,
  under callgrind.
- Tests and clippy as listed above.

## Not verified

- What CI's runner would count. The instruction row of `rule-ranked` is
  0.19 to 0.23 of a part past the files' allowance here; the catalog
  gives that scenario a cross-CPU spread of 0.5, so on another CPU model
  that row could land on either side against the files. Against the
  base's sweep CI adds the 0.5 when the base ran on another model, which
  would pass that row (1.16 against 1.5). The byte row fails in every
  case.
- The gates against `main`. The base here is a commit of
  `feat/notation-integration`, and what CI compares a pull request
  against is the sweep of the commit it lands on.
- Whether the fix can be made cheaper. Nothing was tried.
- Wall-clock time. The gates do not measure it and neither did this.
- wasm, and any test suite not listed above.
- That the direct scenarios are the shapes an application runs. They
  were written to take the changed path, and the instrumented copy
  confirms they do; nothing more is claimed of them.

## Calls taken, to confirm

1. **Base and head of a round swept at the same time**, not one after
   the other. A sweep took about an hour on this four-core machine with
   the builds beside it, and six in sequence did not fit. The gated
   quantities are counts (instructions under callgrind, calls, bytes,
   steps), which do not depend on what else the machine is doing; the
   rounds agree to the spread the README gives. Alternative: strict
   alternation, about six hours.
2. **The base's sweep was made here**, from `a7bad9f5`, in place of an
   artifact CI recorded. Alternative: fetch the artifact of the commit a
   pull request would land on, which also brings the cross-CPU allowance
   into play.
3. **The nix dev shell's toolchain** (rustc 1.99.0, valgrind 3.26.0), as
   CI, not the newer stable the host's rustup would pick.
4. **An instrumented scratch copy of head** to learn which scenarios
   take the path, in place of reading the source alone. It was not
   committed and no measured binary was built from it.
5. **The direct measurement as scratch scenarios in `dialog-perf`**, in
   their own worktrees, so the harness and the profile are the gate's.
   Alternative: a separate benchmark.
6. **Soak ran in those scratch worktrees**, whose only difference from
   the commits is the added perf scenarios, which the soak binary does
   not contain. Once at head, since no row moved.
7. **"Outside the spread" read as no overlap** between head's values and
   base's over the rounds, with the rows under a tenth of a part in a
   hundred listed but set apart.
8. **`cargo test -p dialog-repository --test query_fixed_cost` not run**:
   there is no such test target at head.

# The reworked fix, `26e1dcbb`

Measured 2026-12-24, after the report above, which stands as the record
of why the first fix was not taken. `fix/merge-order-on-integration`
gained two commits on `80119b55`: `7907019b`, which orders a derived
relation's rows only where a merge join reads them (`relation` with
`merged` true), in place, and does nothing where they are in order
already; and `26e1dcbb`, a clippy allow. The base is `a7bad9f5` as
before. Nothing was changed, re-recorded or fixed for this section
either.

## Answer

| gate | at the reworked head |
|---|---|
| Perf gate, against `perf/baseline` | PASSES, 3 of 3 sweeps |
| Perf gate, against the base's sweep | PASSES, against each of 4 base sweeps, 12 of 12 |
| Replication gate, against `soak/baseline` | PASSES |
| Replication gate, against the base's sweep | PASSES, 228 rows, none moved |

`rule-ranked` is back at the base's counts: the same bytes and calls,
and instructions outside the allocator at the base's level (two of the
three sweeps inside the range of the base's four, the third 0.04 of a
part in a hundred above it).

No gate scenario reaches the ordering now, in the perf gate or the
replication gate. So the gates passing says the rework costs nothing
where no merge reads a derived relation. It says nothing about what the
fix costs where it runs. The only number for that is the direct
measurement at the end of this section.

## How it was run

As above, in the same dev shell, with these differences:

- The three sweeps of the reworked head ran at the same time, from one
  build, each into its own directory (`target/perf-r1` to `-r3`), by
  the built binary (`target/release/perf sweep --out-dir ...`).
- The base was swept once more beside them (the fourth sweep below).
  The three base sweeps of the first section are the same binary on the
  same machine, and are used as they are.
- Each sweep of the head was compared against the files and against
  each of the four base sweeps.

| sweep of the head | against the files | against base sweep 1 | 2 | 3 | 4 |
|---|---|---|---|---|---|
| 1 | PASSES | PASSES | PASSES | PASSES | PASSES |
| 2 | PASSES | PASSES | PASSES | PASSES | PASSES |
| 3 | PASSES | PASSES | PASSES | PASSES | PASSES |

The base's four sweeps against the files: PASSES / PASSES / PASSES / PASSES.

Regressions any of the comparisons named: none.

## `rule-ranked`, row by row

The last three columns are in parts in a hundred.

| scenario | metric | recorded | base, four sweeps | head, three sweeps | base over recorded (worst) | head over recorded (worst) | head over base (medians) |
|---|---|--:|--:|--:|--:|--:|--:|
| rule-ranked | instructions.outside_allocator | 36,604,662 | 36,624,091 / 36,621,365 / 36,630,363 / 36,604,465 | 36,618,166 / 36,618,195 / 36,646,595 | +0.070 | +0.115 | -0.012 |
| rule-ranked | instructions | 50,416,629 | 50,427,413 / 50,482,091 / 50,458,392 / 50,403,689 | 50,508,999 / 50,334,588 / 50,419,346 | +0.130 | +0.183 | -0.047 |
| rule-ranked | allocator.alloc.calls | 44,475 | 44,497 / 44,497 / 44,497 / 44,497 | 44,497 / 44,497 / 44,497 | +0.049 | +0.049 | +0.000 |
| rule-ranked | allocator.free.calls | 43,483 | 43,505 / 43,505 / 43,505 / 43,505 | 43,505 / 43,505 / 43,505 | +0.051 | +0.051 | +0.000 |
| rule-ranked | allocator.realloc.calls | 636 | 636 / 635 / 636 / 635 | 636 / 635 / 636 | +0.000 | +0.000 | +0.079 |
| rule-ranked | allocator.alloc.bytes | 11,425,806 | 11,426,286 / 11,426,118 / 11,426,286 / 11,426,118 | 11,426,286 / 11,426,118 / 11,426,286 | +0.004 | +0.004 | +0.001 |
| rule-ranked | allocator.realloc.from.bytes | 1,920,149 | 1,920,149 / 1,919,957 / 1,920,149 / 1,919,957 | 1,920,149 / 1,919,957 / 1,920,149 | +0.000 | +0.000 | +0.005 |
| rule-ranked | archive.get | 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 | n/a | n/a | n/a |
| rule-ranked | archive.get.bytes | 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 | n/a | n/a | n/a |
| rule-ranked | archive.put | 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 | n/a | n/a | n/a |
| rule-ranked | archive.put.bytes | 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 | n/a | n/a | n/a |
| rule-ranked | span.resolve_bundle | 9 | 9 / 9 / 9 / 9 | 9 / 9 / 9 | +0.000 | +0.000 | +0.000 |
| rule-ranked | span.resolve_rules | 9 | 9 / 9 / 9 / 9 | 9 / 9 / 9 | +0.000 | +0.000 | +0.000 |
| rule-ranked | outcome.rows | 1,000 | 1,000 / 1,000 / 1,000 / 1,000 | 1,000 / 1,000 / 1,000 | +0.000 | +0.000 | +0.000 |

`subscribe-recursive`, unchanged again:

| scenario | metric | recorded | base, four sweeps | head, three sweeps | base over recorded (worst) | head over recorded (worst) | head over base (medians) |
|---|---|--:|--:|--:|--:|--:|--:|
| subscribe-recursive | allocator.alloc.calls | 859,949 | 865,954 / 865,954 / 865,954 / 865,954 | 865,954 / 865,954 / 865,954 | +0.698 | +0.698 | +0.000 |
| subscribe-recursive | allocator.free.calls | 847,518 | 853,523 / 853,523 / 853,523 / 853,523 | 853,523 / 853,523 / 853,523 | +0.709 | +0.709 | +0.000 |
| subscribe-recursive | allocator.alloc.bytes | 391,379,517 | 391,475,597 / 391,475,597 / 391,475,597 / 391,475,597 | 391,475,597 / 391,475,597 / 391,475,597 | +0.025 | +0.025 | +0.000 |
| subscribe-recursive | instructions.outside_allocator | 407,131,524 | 407,443,922 / 407,398,896 / 407,380,087 / 407,303,840 | 407,760,925 / 407,760,789 / 407,550,254 | +0.077 | +0.155 | +0.091 |

## Every row that moved

Rows where the head's three values and the base's four do not overlap:
6 gated rows. Of those, by a tenth of a part in a hundred or
more (1):

| scenario | metric | recorded | base, four sweeps | head, three sweeps | head less base (medians) | parts in a hundred |
|---|---|--:|--:|--:|--:|--:|
| query-member | instructions.outside_allocator | 86,418,226 | 86,427,688 / 86,443,075 / 86,419,839 / 86,428,716 | 86,506,423 / 86,525,060 / 86,589,531 | +96,858 | +0.112 |

All six are instructions outside the allocator, all six grew, and none
by more than 0.11 of a part against an allowance of one (two for
`query-member`). None of these scenarios reaches the ordering. Six rows
moving the same way is more than the three or four sweeps' spread
would suggest by chance, so read it as a small real cost of the rework
outside the merge (the `merged` flag is threaded through
`planner/conjunction.rs`, `attribute/query/dynamic.rs` and `recall.rs`,
which every read passes), or as the binary's layout; which of the two
was not traced. `subscribe-recursive` is among them: +371,297
instructions, 0.09 of a part, with its allocator counts unchanged.

All of them:

| scenario | metric | recorded | base, four sweeps | head, three sweeps | head less base (medians) | parts in a hundred |
|---|---|--:|--:|--:|--:|--:|
| number-scan | instructions.outside_allocator | 20,868,472 | 20,853,873 / 20,866,510 / 20,869,541 / 20,866,720 | 20,879,255 / 20,882,537 / 20,899,308 | +15,922 | +0.076 |
| query-member | instructions.outside_allocator | 86,418,226 | 86,427,688 / 86,443,075 / 86,419,839 / 86,428,716 | 86,506,423 / 86,525,060 / 86,589,531 | +96,858 | +0.112 |
| read-point | instructions.outside_allocator | 12,065,445 | 12,062,900 / 12,066,504 / 12,064,589 / 12,064,742 | 12,080,168 / 12,069,738 / 12,067,476 | +5,072 | +0.042 |
| rule-point | instructions.outside_allocator | 28,599,489 | 28,604,966 / 28,599,776 / 28,601,401 / 28,601,689 | 28,610,658 / 28,614,041 / 28,625,259 | +12,496 | +0.044 |
| subscribe-recursive | instructions.outside_allocator | 407,131,524 | 407,443,922 / 407,398,896 / 407,380,087 / 407,303,840 | 407,760,925 / 407,760,789 / 407,550,254 | +371,297 | +0.091 |
| transaction-reads | instructions.outside_allocator | 184,360,221 | 184,301,437 / 184,300,671 / 184,302,772 / 184,306,884 | 184,376,410 / 184,332,299 / 184,373,466 | +71,361 | +0.039 |

Block counts, archive bytes, engine steps and outcomes:
None: no block count, archive byte count, engine step or outcome differs between the new head and the base in any scenario, in any sweep.

The ungated total instruction count, where the head's and the base's
values did not overlap:

| scenario | metric | recorded | base, four sweeps | head, three sweeps | head less base (medians) | parts in a hundred |
|---|---|--:|--:|--:|--:|--:|
| read-sibling | instructions | 20,823,026 | 20,750,001 / 20,864,089 / 20,749,318 / 20,846,590 | 21,128,340 / 20,947,874 / 20,941,793 | +149,578 | +0.719 |
| rule-recursive | instructions | 631,200,994 | 631,408,364 / 631,292,882 / 631,164,129 / 631,184,323 | 631,626,769 / 631,588,158 / 631,591,985 | +353,382 | +0.056 |

## Replication gate

Swept once at the reworked head in a clean worktree and compared against
the files and against the base's sweep of the first section. Both print
`no regressions`; against the base 228 rows, 0 past tolerance, 0
improved, nothing moved. `join-none` 266 ms, `catchup-none` 36 ms,
`writer-none` 61 ms of modeled lazy join, as at the base.

## Which scenarios reach the ordering now

Again by a scratch copy, of `26e1dcbb` this time, printing to stderr
where `relation` reaches the block (with `merged`), and inside
`order_by_entity` and `order_by_value`, with a marker around the
measured phase. Never committed. In the measured phase:

| scenario | reaches the block | `merged` | orders |
|---|---|---|---|
| `rule-ranked` | once, entity free, 1,000 rows | false | no |
| `commit-derived` | 200 times, entity a constant, one row or none | false | no |
| `subscribe-repoll`, `subscribe-repoll-wide` | 10 times each, entity a constant, one row or none | false | no |
| the other 40 perf scenarios | never | | no |
| soak `join`, `catchup`, `writer` | never | | no |
| the six direct scenarios below | once each, entity free | true | yes, by entity |

No perf scenario and no soak scenario calls `order_by_entity` or
`order_by_value`. The gates do not cover the path the fix is for, in
either direction: they would not catch it getting dearer, and they do
not show it is cheap.

## The changed path, measured directly

The same six scratch scenarios as in the first section, built on
`26e1dcbb` in their own worktree, three rounds, beside the first
section's three rounds of the base and of the first fix. The scratch
copy confirms each runs `order_by_entity` once in its measured phase:
300 and 3,000 rows already in order (one pass, no sort), 300 and 3,000
out of order, 600 and 6,000 out of order. No direct scenario takes
`order_by_value` (entity a constant, value free); that half is
unmeasured.

| scenario | quantity | base `a7bad9f5` | first fix `80119b55` | reworked `26e1dcbb` | reworked less base (medians) | parts in a hundred | reworked less first fix (medians) |
|---|---|--:|--:|--:|--:|--:|--:|
| merge-optional-ordered-300 | rows | 300 | 300 | 300 | +0 | +0.000 | +0 |
| merge-optional-ordered-300 | found | 300 | 300 | 300 | +0 | +0.000 | +0 |
| merge-optional-ordered-300 | outside allocator | 13,815,126 / 13,824,589 / 13,818,191 | 13,837,347 / 13,837,748 / 13,842,742 | 13,844,175 / 13,836,822 / 13,831,228 | +18,631 | +0.135 | -926 |
| merge-optional-ordered-300 | instructions | 19,246,770 / 19,281,496 / 19,304,687 | 18,945,249 / 19,232,232 / 19,388,597 | 19,198,291 / 19,315,561 / 19,110,613 | -83,205 | -0.432 | -33,941 |
| merge-optional-ordered-300 | alloc.calls | 22,639 | 22,640 / 22,640 / 22,641 | 22,639 | +0 | +0.000 | -1 |
| merge-optional-ordered-300 | free.calls | 22,277 | 22,278 / 22,278 / 22,279 | 22,277 | +0 | +0.000 | -1 |
| merge-optional-ordered-300 | realloc.calls | 910 | 910 | 910 | +0 | +0.000 | +0 |
| merge-optional-ordered-300 | alloc.bytes | 4,483,892 | 4,565,492 / 4,565,492 / 4,566,156 | 4,483,892 | +0 | +0.000 | -81,600 |
| merge-optional-ordered-3000 | rows | 3,000 | 3,000 | 3,000 | +0 | +0.000 | +0 |
| merge-optional-ordered-3000 | found | 3,000 | 3,000 | 3,000 | +0 | +0.000 | +0 |
| merge-optional-ordered-3000 | outside allocator | 113,849,065 / 113,824,314 / 113,757,466 | 113,967,702 / 114,085,223 / 113,991,749 | 113,967,630 / 114,111,472 / 113,921,720 | +143,316 | +0.126 | -24,119 |
| merge-optional-ordered-3000 | instructions | 164,506,637 / 164,402,921 / 164,374,177 | 164,619,707 / 164,609,429 / 164,510,392 | 164,577,518 / 165,118,294 / 164,558,323 | +174,597 | +0.106 | -31,911 |
| merge-optional-ordered-3000 | alloc.calls | 206,622 / 206,621 / 206,622 | 206,622 / 206,622 / 206,623 | 206,622 / 206,621 / 206,622 | +0 | +0.000 | +0 |
| merge-optional-ordered-3000 | free.calls | 206,215 / 206,214 / 206,215 | 206,215 / 206,215 / 206,216 | 206,215 / 206,214 / 206,215 | +0 | +0.000 | +0 |
| merge-optional-ordered-3000 | realloc.calls | 6,561 | 6,561 | 6,561 | +0 | +0.000 | +0 |
| merge-optional-ordered-3000 | alloc.bytes | 38,654,325 / 38,653,661 / 38,654,325 | 39,469,661 / 39,469,661 / 39,470,325 | 38,654,325 / 38,653,661 / 38,654,325 | +0 | +0.000 | -815,336 |
| merge-optional-shuffled-300 | rows | 300 | 300 | 300 | +0 | +0.000 | +0 |
| merge-optional-shuffled-300 | found | 8 | 300 | 300 | +292 | +3650.000 | +0 |
| merge-optional-shuffled-300 | outside allocator | 13,527,306 / 13,523,841 / 13,523,618 | 14,484,213 / 14,478,525 / 14,482,528 | 14,301,812 / 14,300,685 / 14,295,540 | +776,844 | +5.744 | -181,843 |
| merge-optional-shuffled-300 | instructions | 18,748,961 / 18,467,846 / 18,644,568 | 19,676,085 / 19,841,112 / 19,689,773 | 19,637,014 / 19,744,732 / 19,514,332 | +992,446 | +5.323 | -52,759 |
| merge-optional-shuffled-300 | alloc.calls | 22,276 / 22,275 / 22,276 | 22,027 / 22,028 / 22,028 | 22,027 | -249 | -1.118 | -1 |
| merge-optional-shuffled-300 | free.calls | 21,850 / 21,849 / 21,850 | 21,601 / 21,602 / 21,602 | 21,601 | -249 | -1.140 | -1 |
| merge-optional-shuffled-300 | realloc.calls | 605 | 1,189 | 1,189 | +584 | +96.529 | +0 |
| merge-optional-shuffled-300 | alloc.bytes | 4,792,023 / 4,791,359 / 4,792,023 | 4,923,587 / 4,924,251 / 4,924,251 | 4,842,651 | +50,628 | +1.057 | -81,600 |
| merge-optional-shuffled-3000 | rows | 3,000 | 3,000 | 3,000 | +0 | +0.000 | +0 |
| merge-optional-shuffled-3000 | found | 9 | 3,000 | 3,000 | +2,991 | +33233.333 | +0 |
| merge-optional-shuffled-3000 | outside allocator | 105,527,374 / 105,551,440 / 105,634,748 | 123,181,374 / 123,235,075 / 123,205,572 | 119,813,109 / 119,763,481 / 119,695,633 | +14,212,041 | +13.465 | -3,442,091 |
| merge-optional-shuffled-3000 | instructions | 152,354,231 / 152,407,272 / 152,384,993 | 175,333,216 / 174,952,796 / 174,879,396 | 171,070,820 / 170,993,323 / 171,055,696 | +18,670,703 | +12.252 | -3,897,100 |
| merge-optional-shuffled-3000 | alloc.calls | 189,967 / 189,966 / 189,966 | 200,339 / 200,340 / 200,340 | 200,338 / 200,338 / 200,339 | +10,372 | +5.460 | -2 |
| merge-optional-shuffled-3000 | free.calls | 189,541 / 189,540 / 189,540 | 199,913 / 199,914 / 199,914 | 199,912 / 199,912 / 199,913 | +10,372 | +5.472 | -2 |
| merge-optional-shuffled-3000 | realloc.calls | 3,368 | 9,350 | 9,350 | +5,982 | +177.613 | +0 |
| merge-optional-shuffled-3000 | alloc.bytes | 39,698,549 / 39,697,885 / 39,697,885 | 42,718,655 / 42,719,319 / 42,719,319 | 41,902,655 / 41,902,655 / 41,903,319 | +2,204,770 | +5.554 | -816,664 |
| merge-required-shuffled-300 | rows | 308 | 600 | 600 | +292 | +94.805 | +0 |
| merge-required-shuffled-300 | found | 308 | 600 | 600 | +292 | +94.805 | +0 |
| merge-required-shuffled-300 | outside allocator | 22,088,898 / 22,095,487 / 22,103,429 | 25,244,784 / 25,246,106 / 25,258,177 | 25,160,155 / 25,160,270 / 25,174,892 | +3,064,783 | +13.871 | -85,836 |
| merge-required-shuffled-300 | instructions | 30,781,817 / 30,817,882 / 30,964,673 | 36,216,948 / 36,221,276 / 36,231,011 | 36,114,639 / 36,153,722 / 36,111,149 | +5,296,757 | +17.187 | -106,637 |
| merge-required-shuffled-300 | alloc.calls | 34,926 | 41,351 / 41,351 / 41,352 | 41,351 / 41,350 / 41,351 | +6,425 | +18.396 | +0 |
| merge-required-shuffled-300 | free.calls | 34,497 | 40,922 / 40,922 / 40,923 | 40,922 / 40,921 / 40,922 | +6,425 | +18.625 | +0 |
| merge-required-shuffled-300 | realloc.calls | 1,253 | 2,130 | 2,130 | +877 | +69.992 | +0 |
| merge-required-shuffled-300 | alloc.bytes | 8,154,393 | 9,330,717 / 9,330,717 / 9,331,381 | 9,168,181 / 9,167,517 / 9,168,181 | +1,013,788 | +12.432 | -162,536 |
| merge-required-shuffled-3000 | rows | 3,009 | 6,000 | 6,000 | +2,991 | +99.402 | +0 |
| merge-required-shuffled-3000 | found | 3,009 | 6,000 | 6,000 | +2,991 | +99.402 | +0 |
| merge-required-shuffled-3000 | outside allocator | 188,454,736 / 188,339,965 / 188,566,033 | 229,259,171 / 229,324,143 / 229,205,565 | 226,800,331 / 226,729,561 / 226,971,266 | +38,345,595 | +20.347 | -2,458,840 |
| merge-required-shuffled-3000 | instructions | 271,604,020 / 271,840,853 / 271,876,491 | 335,491,395 / 335,992,087 / 335,083,718 | 333,529,892 / 334,280,689 / 333,721,195 | +61,880,342 | +22.763 | -1,770,200 |
| merge-required-shuffled-3000 | alloc.calls | 313,609 / 313,609 / 313,608 | 392,708 / 392,709 / 392,709 | 392,708 / 392,708 / 392,707 | +79,099 | +25.222 | -1 |
| merge-required-shuffled-3000 | free.calls | 313,180 / 313,180 / 313,179 | 392,279 / 392,280 / 392,280 | 392,279 / 392,279 / 392,278 | +79,099 | +25.257 | -1 |
| merge-required-shuffled-3000 | realloc.calls | 9,460 | 18,434 | 18,434 | +8,974 | +94.863 | +0 |
| merge-required-shuffled-3000 | alloc.bytes | 72,278,846 / 72,278,846 / 72,278,182 | 85,978,968 / 85,979,632 / 85,979,632 | 84,347,632 / 84,347,632 / 84,346,968 | +12,068,786 | +16.698 | -1,632,000 |

Reading it:

- **Rows already in order** (the answer is right at the base too, so
  this is like for like): the allocator's counts equal the base's, to
  the call and to the byte. The first fix's 272 bytes a row are gone.
  Instructions outside the allocator are 0.13 parts in a hundred over
  the base at both sizes (+18,631 at 300 rows, +143,316 at 3,000: about
  50 to 60 a row). The rounds of each side spread by under 0.1 of a
  part and the two sides' values do not overlap, so the cost is real,
  and small. Part of it is the one pass that checks the order; part may
  be the same small rise the gate's unrelated scenarios show above (0.04
  to 0.11 of a part). The two were not separated.
- **Rows out of order**: the base still cannot be compared as a cost,
  since it gives the wrong rows (8 of 300, 9 of 3,000; 308 of 600, 3,009
  of 6,000) and does less work for it. The reworked head gives every
  row, as the first fix did. Against the first fix it is cheaper in
  every shape: instructions outside the allocator lower by 181,843 (300
  rows), 3,442,091 (3,000 rows) and 2,458,840 (6,000 rows), and bytes
  lower by 272 a row (81,600; 816,664; 1,632,000), with the calls equal
  to within two.
- **What the ordering itself costs where it sorts**, from the callgrind
  profiles of round 1 (inclusive cost of `order_by_entity`): 278,363
  instructions for 300 rows, 3,779,410 for 3,000 and 6,542,522 for
  6,000. That is 1.4, 2.2 and 2.0 parts in a hundred of the phase's
  total, about 930 to 1,260 instructions a row. The first fix's sort
  cost 459,591, 7,182,608 and 8,844,942 on the same rows.

## What was run for this section

- Perf sweep, 44 scenarios under callgrind: three at the reworked head,
  one more at the base. 3 comparisons against the files and 12 against
  base sweeps for the head; 4 against the files for the base.
- Soak sweep once at the reworked head; both comparisons.
- Scratch copy of `26e1dcbb`: every perf scenario and the six direct
  ones once without callgrind, each soak scenario once.
- Direct scenarios: 6, three rounds at the reworked head.

## Not verified for this section

- The tests and clippy at `26e1dcbb`. They were not asked for and were
  not run; the results in the first section are for `80119b55`.
- CI's runner, the gates against `main`, wall-clock, wasm: as above.
- `order_by_value`. No scenario here, gate or direct, reaches it.
- The rework's author's figures for `rule-ranked` were taken outside the
  dev shell; these were taken inside it, and agree in kind (the head
  within the base's spread).

## Calls taken, to confirm

1. **Not three alternating rounds of base and head**, but three sweeps
   of the head at once beside one fresh sweep of the base, with the
   base's three earlier sweeps reused. The quantities are counts; the
   base's four sweeps agree with each other to the spread the README
   gives, the fresh one included. Alternative: three fresh pairs, about
   two hours more.
2. **The head's sweeps were run by the built binary into `perf-r1` to
   `-r3`**, not by `cargo run` into `perf-current`, so three could share
   one build. The scenario's own process is started the same way either
   way.
3. **The soak comparison used the base's sweep from the first section.**
4. **Scratch copies and scratch scenarios**, as in the first section,
   none committed.
