# Who chooses the precision of a quotient?

**Problem.** A third has no finite decimal expansion. Every replica must
agree on the fact a rule derives, even when readers choose different views.

## What databases do

For **decimal** division with scale-zero operands, the following examples
apply each engine's documented rules. Integer division is a separate case.

- [MySQL](https://dev.mysql.com/doc/refman/8.4/en/arithmetic-functions.html)
  adds four places by default to the dividend's scale, giving 0.3333.
  The increment is configurable.
- [Snowflake](https://docs.snowflake.com/en/sql-reference/operators-arithmetic#division)
  adds six places at this scale, giving 0.333333. Its formula tapers off
  as input scale increases.
- [PostgreSQL](https://github.com/postgres/postgres/blob/master/src/backend/utils/adt/numeric.c#L9240-L9261)
  estimates the quotient's magnitude to retain significant digits and
  takes account of both inputs' display scales.

These engines supply a result when the author omits precision. They differ
on the last digit to keep. Dialog loses the distinction between 1 and
1.000 on storage. Reconstructing a preferred scale from the spelling would
make a round trip through the store change the operation.

[Java BigDecimal](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/math/BigDecimal.html)
offers a different choice. Exact division throws for a repeating quotient.
Its [DECIMAL128 context](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/math/MathContext.html#DECIMAL128)
uses 34 significant digits and half-even rounding. This is a precedent
for an explicit arithmetic context. It says nothing about the unit of a price.

## Decision for new decimal division and mean

| Criterion | Current operand dispatch | Default 34 digits for repeating results | Exact or fail at runtime | Prove exactness or require explicit rounding |
|---|---|---|---|---|
| One divided by three | Integer operands give 0, float operands approximate a third | 34 threes | 🔴 Evaluation fails on this row | With nearest at two places 0.33, at six 0.333333 |
| One divided by eight | Integer operands give 0, floats give 0.125 | Exact 0.125 | Exact 0.125 | Exact 0.125, two places require a mode |
| Preserve cents on a quotient with 35 whole digits and a repeating tail | 🟡 Float spacing exceeds one unit | 🔴 Rounding reaches into the whole digits | No value | 🟢 Two places still means cents |
| Identify missing policy before reading data | Operand types select the operation | Default is part of language version | 🟡 Depends on the reduced denominator | 🟢 Reject unresolved rounding while checking the rule |
| Reuse a rule from two callers | Same operation for fixed inputs | Same default across a language version | Same failure for fixed inputs | The defining rule fixes the result, callers can only view it |
| Author effort | Existing expressions unchanged | Ordinary division needs no annotation | Must handle failure or specify precision | 🟡 A conservative checker may ask for rounding even when the current data divides evenly |

**Choose the static check.** The defining rule must settle every possible
loss of precision before it runs. A typed result binding or a directly
bound head may supply the scale. The author must supply the mode when
rounding may be needed. No caller can change either choice. Keep legacy
rules under their original semantics until explicitly upgraded.

## Proving exactness

Infer the exact expression first. Check its result against the destination
without narrowing the inputs. Reject incompatible types. If every defined
result fits, allow the expression unchanged. Otherwise require an explicit
rounding operation with a locally determined scale and mode. Check that
its output fits the destination too. A bare `decimal:` accepts any finite
decimal and supplies no scale for rounding.

Proposed initial proof rules for finite decimals follow. A scale bound is
an upper bound on places needed, so `decimal:4` includes 0.25.

| Expression | Sufficient bound or proof |
|---|---|
| Constants | Evaluate exactly and remove trailing zeros. Reduce a quotient before testing its denominator, so 3/6 needs just one place. |
| Add or subtract at scales a and b | At most max(a, b) places. |
| Multiply at scales a and b | At most a + b places. A narrower destination needs a stronger proof or explicit rounding. |
| Sum at scale a | At most a places, independent of row count. |
| Divide by a nonzero constant p/q in lowest terms | Multiply by q and divide by p. If the magnitude of p is 2^u × 5^v, at most a + max(u, v) places suffice for a dividend of scale a. A finite dividend of unknown scale still gives a finite quotient in this case. |
| Divide by a variable or average a group of unknown size | Require rounding unless additional facts prove the result fits. A mean is an exact sum divided by the count of present inputs. |

For example, `x: decimal:2` divided by 8 always fits `decimal:5`.
Dividing by 3 may require rounding. A constant 6/3 is exact because
the factor of three cancels. With a variable divisor, inspecting current
rows would make compilation depend on data that can change.

An example diagnostic for `x * y` with two two-place inputs follows.

> The product may need four decimal places. The result allows two.
> Widen the result to decimal:4 or explicitly round to two places.

## What the type promises

For a stored finite value x, `decimal:s` observes floor(x × 10^s) / 10^s
for a nonnegative integer s. This extends the integer floor convention at
zero places wherever both ranges admit x. It composes across resolutions.
Reading thousandths, then hundredths, gives the same hundredths as a direct
read. Nearest rounding does not have this property. Half-even takes
1.24501 to 1.245 then 1.24, while a direct rounding gives 1.25.

```text
exact inputs ─► quotient or sum/count ─► producer's target ─► bound value
                                               │
                                      fixed by rule definition
bound value ─► stored fact ─► each reader's own view
```

- Compute the quotient at the target directly. For a negative dividend,
  −1/3 with explicit floor at two places is −0.34. Checked integer division toward zero stays
  a separate operation. Explicit floor at zero places would give −1.
- For an explicit nearest payment calculation, let the author supply a
  rounding operation with the target and mode together. For example,
  2/3 at two places gives 0.66 by floor or 0.67 by nearest. Once 0.66
  is bound, applying nearest cannot restore the lost digits.
- `number:` preserves an existing exact value. It supplies no rounding
  policy for general division.
- Add and sum the values actually supplied. Two exact 0.009 amounts
  total 0.018, observed as 0.01 at two places. Two inputs already read
  at two places total zero. A result type must never flow backwards
  through the sum and narrow the inputs.
- A fixed number of places can erase tiny quantities. At two places,
  0.00001 becomes zero. An explicit significant-digit view could serve
  relative precision in the future. No such view is needed for cents.

See [claims](claims.md) for the evidence and [cases](use-cases.md) for
the proposed acceptance checks.

## Where rounding belongs

**Problem.** A rule must be able to produce a rounded third even though
there is no finite decimal to pass to a subsequent rounding formula.

| Criterion | Round a bound value later | Encode the mode in the attribute type | Put the mode on quotient and average |
|---|---|---|---|
| Produce a third | 🔴 Exact division has no finite result to bind | Can supply a target when the type is known | 🟢 Use the quotient and remainder directly |
| Keep read behavior stable | Reads unchanged | 🟡 Each mode needs its own scan boundaries and write-back behavior if applied on reads | Reads still floor, writes still check exact fit |
| Reuse the same attribute for different calculations | 🟡 Earlier rounding may already have discarded digits | Requires separate types for different modes | Two calculations can produce values of the same type |

**Recommendation.** The result type specifies the spacing. The operation
selects a neighbor at that spacing. Proposed pseudocode follows.

```text
quotient( 1, 3, round = nearest) → decimal:2    0.33
quotient( 2, 3, round = nearest) → decimal:2    0.67
quotient(-1, 3, round = nearest) → decimal:2   -0.33
quotient(-1, 3, round = floor)   → decimal:2   -0.34
quotient( 1, 8, round = nearest) → decimal:2    0.13
average([0, 1, 1], round = nearest) → decimal:2  0.67
```

Use the existing [Round](../../rust/dialog-query/src/formula/math.rs#L97)
tie convention for nearest, halfway away from zero. Offer floor and
truncate toward zero as in the existing formulas. Even floor must be
requested explicitly when computing a potentially lossy result. A mode alone gives no scale, so reject a
rounded quotient targeting only `decimal:` unless the operation supplies
a more specific target. A zero divisor still has no decimal solution.

Include the resolved mode and target in the rule identity. Apply them
once to the exact ratio, including sum/count for a nonempty mean. For
example, rounding 2/3 after first flooring it to 0.66 cannot yield 0.67.
The resulting 0.67 passes the ordinary exact assertion check.

## Should there be a bare `decimal:`?

**Problem.** An author may want to accept any finite amount without
choosing a smallest unit or admitting infinity.

| Criterion | Only `number:` and scaled views | Bare `decimal:` as a default scale | Bare `decimal:` as all finite decimals |
|---|---|---|---|
| Preserve every digit of 4.369 | `number:` preserves it under the proposed exact reads | 🟡 A two-place default yields 4.36 | 4.369 |
| Exclude infinities without choosing a scale | 🟡 Requires a separate range check | Excludes infinities but also floors | 🟢 One view excludes both infinities |
| Express a third | Supply a scaled view | Default scale chooses the last digit | 🟡 Still needs a rounding target |
| Explain the empty suffix | No bare form | Must learn the default unit | No restriction on decimal places |

**Recommendation.** Include the bare view for finiteness. It admits whole
numbers too. Every finite number in today's domain is a decimal, so this
is the only difference in what `number:` and `decimal:` would read once
exact decoding is available. The finite keys form the open interval between
the infinities. Keep the same interval for scaled decimal views.

A declaration that constrains a stored amount need not settle a quotient.
An eighth fits exactly in `decimal:`. For a third, specify a scale and
mode on the operation before binding its finite result to the bare view.

## Which contradictions can the checker see?

**Problem.** Input types can agree while only some rows produce an exact
result. The checker needs to distinguish a contradiction from a condition
that depends on the data.

| Boundary | Proposed behavior | Example |
|---|---|---|
| Rule definition | Reject a provable contradiction. | A known text result cannot supply a decimal amount. |
| Read | Apply the view, skipping values outside its domain. | At two places, 4.369 reads as 4.36. Infinity is invisible. |
| Assertion | Require the view to return the supplied number unchanged. | Accept 4.360 and reject 4.369 at two places. |
| Exact computation | Check whether the result always fits, sometimes fits or can never fit. | An exact product of two two-place amounts may need four places. |
| Explicit conversion | Apply the chosen projection before using its result. | 0.25 × 0.25 gives 0.0625. Flooring to two places produces 0.06, which can be asserted. |

For a variable divisor d, the same well-typed expression 1/d yields
0.125 for 8, a repeating expansion for 3 and no quotient for 0. The
last two cases cannot be settled by comparing the operand types. Even
an average of finite decimals can have a repeating expansion.

**Decision.** If representability depends on the row, require a rounding
choice at compilation. Silently skipping thirds would yield incomplete
totals. Keep undefined operations separate. Rounding cannot define
division by zero, supply an average for an empty group or resolve
resource exhaustion. The proposal keeps zero divisors without a decimal
solution, empty means absent and resource exhaustion an evaluation error.
