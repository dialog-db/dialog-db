# Which numbers should rules compute with?

**Problem.** Computing or reading an amount can change the number a rule
uses to look up a fact. Choose a domain that preserves equality across
reads, computations, writes and replicas.

| Criterion | Today, binary64 for fractions | Fixed scale per field, scaled integer | Decimal128 for every operation | Reduced rational values | Exact decimals with a result view |
|---|---|---|---|---|---|
| Match 0.10 + 0.20 against 0.30 | 🔴 Sum prints as 0.30000000000000004 | At scale two, 10 + 20 gives 30 cents | Sum is 0.3 | Sum reduces to 3/10 | Sum is 0.3 |
| Carry a large balance and a small adjustment through cancellation | 🔴 At 10^34, adding 0.1 leaves the float unchanged | 🟡 Requires room for 36 digits at scale one | 🔴 At 34 digits the adjustment disappears | Both terms survive | Both terms survive within bounds |
| Preserve a third through multiplication by three | Nearest binary64 third times three rounds to 1 | 🟡 At scale two, 0.33 × 3 gives 0.99 | 🟡 34 threes give 34 nines | 🟢 Exactly 1 even if the third was stored | 🟡 At two places the product is 0.99 |
| Use a result as a fact or range bound | Existing ordered keys | Existing keys, field supplies scale | Existing keys after normalization | 🔴 No finite decimal key represents an exact third | Existing keys, including for the rounded third |
| Combine quantities of different scales | Converts whole operands to binary64 | 🟡 Need result scales for price × rate and intermediate expressions | One precision for every result | Reduce numerator and denominator | 🟡 Potentially lossy results require an explicit scale and mode |
| Bound work | Fixed-width arithmetic | Fixed width with overflow checks | Fixed result width and exponent range | 🟡 Products of coprime denominators grow | 🟡 Coefficients and exponent gaps can grow |
| Adoption cost | No changes | Field declarations and rules for intermediate scales | 🟡 Narrow existing 39-digit integers or keep a second arithmetic path | 🟡 Extend canonical order, identity and wire format or restrict fractions to expressions | 🟡 Change scalar reads, formulas, aggregate types and wire readers |

**Recommendation.** Choose the last column. Dialog already pays for an
ordered decimal domain. Its distinguishing requirement is that the result
of one premise can become the key of the next. Using a rational only
inside a fused expression would make the place where a rule binds a
variable observable. Keeping numerator and denominator as two explicit
facts remains an option for a voting share or ratio that must survive
division exactly.

A fixed scale works for a settled payment. It cannot by itself choose the
scale of an exchange rate or an untyped intermediate. Use the scale as a view at the point the author knows the unit. A decimal128 fast path would be fine if
it returned the same answers as the wider path. A speed advantage for any
new representation has yet to be measured.

## What to borrow

- SQLite4 separates [sortable keys](https://sqlite.org/src4/doc/trunk/www/key_encoding.wiki)
  from [working numbers](https://sqlite.org/src4/doc/trunk/www/decimal.wiki).
  Dialog already uses the former. SQLite4 distinguishes approximate inputs.
  Carrying that flag into key equality would split values Dialog unifies.
  A future diagnostic could report rounding separately.
- [PostgreSQL numeric](https://www.postgresql.org/docs/current/datatype-numeric.html)
  supports unconstrained values and declared column scales. Borrow the
  separation. Its [division algorithm](https://github.com/postgres/postgres/blob/master/src/backend/utils/adt/numeric.c#L9240-L9261)
  uses display scale, which Dialog discards.
- [MongoDB Decimal128](https://www.mongodb.com/docs/manual/reference/bson-types/#decimal128)
  gives a concrete 34-digit interoperability target. Its exponent bounds
  and multiple encodings of equal values do not define Dialog's keys.
- [Python Fraction](https://docs.python.org/3/library/fractions.html)
  demonstrates exact ratios. A reduced denominator with a prime factor
  other than 2 or 5 cannot divide any power of ten. No amount of extra
  decimal storage will capture 1/3. This rules out the **current** key
  format for general rationals, leaving other ordered encodings possible.

[Evidence and judgments](claims.md) · [How much to round](design-precision.md)
