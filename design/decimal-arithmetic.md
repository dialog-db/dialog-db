# When a computed number misses the fact it should match

**Phase: Building.** The [arithmetic](../rust/dialog-number/src/number/decimal.rs)
and [local checks](../rust/dialog-query/src/type_system/decimal.rs) are
available independently. The rule compiler, attribute declarations and
query evaluator still use their existing numeric types.

## Description

A rule adds two amounts, 0.10 and 0.20, then looks up a fact keyed by
the total. A lookup for 0.30 should find it. Follow the numbers through
the [current implementation](decimal-arithmetic/claims.md) and the two
paths yield different keys.

```text
written 0.30  ────────────────────────────────► key(0.3)
0.10 and 0.20 ─► binary64 addition ─► print ─► key(0.30000000000000004)
```

## Problem

A rule author cannot rely on a computed amount matching the same amount
entered directly. Reading a stored number or combining it with another
can discard digits before comparison. The store then faithfully distinguishes
the results. For a quotient with no finite decimal expansion, authors also
need to know which value a rule will derive on every replica.

## Approach

**Put precision on the type that observes or produces a number.** Follow
the [Numbers guide](https://dialog.foundation/guide/facts.html#numbers).
Keep one exact value in the relation. Extend the existing family of views
with [`decimal:`](decimal-arithmetic/design-precision.md#should-there-be-a-bare-decimal)
for all finite numbers at full stored precision, including whole numbers,
and `decimal:s`, where `s` counts places after the point. This spelling
is proposed. It describes a resolution, with no implied limit on whole digits.

```text
one stored value    number:     decimal:3    decimal:2    integer:
         4.369       4.369         4.369         4.36           4
        −4.369      −4.369        −4.369        −4.37          −5
```

For cardinality one, writing back 4.36 through the two-place view leaves
4.369 intact. Writing 4.37 replaces it. The view rounds down, so looking
up 4.36 is one scan of [4.36, 4.37). An invoice that must round to the
nearest cent should say so explicitly when calculating the charge.

**Accept exact arithmetic when the compiler can prove the result fits.
Otherwise require the author to specify rounding.** Reject incompatible
types at compilation. A scaled result type supplies the number of places.
Only an explicit choice by the author permits discarding digits.

| Decimal expression | Result type | Compiler decision |
|---|---|---|
| `1 / 8` | `decimal:` or `decimal:3` | Accept the exact result 0.125. |
| `1 / 8` | `decimal:2` | Require rounding. Floor gives 0.12 and nearest gives 0.13. |
| `1 / 3` | `decimal:2` | Require a mode even though floor and nearest both give 0.33. |
| `1 / d` for a variable decimal divisor | `decimal:` | Require a scale and mode unless the rule proves exactness. |

Keep floor for reads. A rule constructing a new amount has no implicit
rounding mode. In proposed pseudocode, `quotient(2, 3, round = nearest) → decimal:2`
produces 0.67. Apply the same [static check](decimal-arithmetic/design-precision.md#proving-exactness)
to products, sums and averages. Keep existing integer division and float
operations available under their own contracts.

This preserves the key format. It changes derived values and needs a
versioned rollout. It cannot recover digits already lost to a float.

Read the [alternatives and prior art](decimal-arithmetic/direction.md),
[precision decision](decimal-arithmetic/design-precision.md) and
[worked cases](decimal-arithmetic/use-cases.md). The
[journal](decimal-arithmetic/journal.md) lists what remains before building.
