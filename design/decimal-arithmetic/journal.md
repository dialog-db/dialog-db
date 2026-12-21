# Reflective inquiry

**Phase: Building.**

| | Understanding | Activity |
|---|---|---|
| Status | **What do we know?** The key preserves decimal identity. Dynamic reads and computation can lose it. The guide places precision on views. | **Where are we at?** The maintainer settled the static rounding requirement. Arithmetic and local precision checks are implemented. Rule syntax and integration remain open. |
| Agenda | **What do we need to know?** How should the rule compiler retain independent scales for operands and result? | **Where are we going?** Carry exact values across corpus reads and wire boundaries, then connect the scale checks to rule compilation and evaluation. |

## 2026-12-15, Designing — where precision belongs

**Asked.** The earlier investigation compared decimal storage, floats and
rationals. The maintainer wanted a choice informed by industry practice,
had no preference for thirds, then suggested types in light of the
[guide](https://dialog.foundation/guide/facts.html#numbers).

**Learned.** Keys already collapse different spellings. Loss can occur
before encoding, so changing keys alone cannot fix the example. SQL engines
choose different division scales. The guide supplies a reason to choose
a type and a test for its behavior when a reader writes back.

**Backtracked.** From Designing to Directing after reading the guide.
The initial recommendation defaulted repeating results to 34 digits.
That can discard whole units for large quotients, and a subsequent
two-place view cannot recover them. Compared a producer-specified view
with the default and returned to Designing.

**Decided.** Recommend exact finite operations, a floor view for decimal
places, and a locally fixed target for new decimal division and averages.
The weighting is Codex's. The type inference hypothesis remains open.
Requiring explicit local annotations also works if inference fails.
Defer rational keys, significant-digit views and an arithmetic backend
choice. None is needed to decide what the examples should mean.

**Before building.** Specify bounds on scale, coefficient growth, exponent
alignment and aggregate work, including cancellation and recursion. A
digit cap alone cannot guarantee termination. Define visible errors, zero
divisors and infinities, retaining the guide's rejection of NaN. Check
literal parsing, exact scalar decoding, typed comparisons, range bounds,
wire tags, aggregate output types and rule versioning. Verify that old
references still load, new targets affect identity and older replicas
refuse unsupported rules. Compare native and Wasm results on the same
cases. No performance claim or storage rewrite is assumed.

## 2026-12-15, Designing — the bare decimal type

**Asked.** Can the decimal family have an unsuffixed member like `integer:`?

**Learned.** The corpus accepts infinities. A finite-only view therefore
has distinct behavior even though all finite stored numbers are decimals.

**Decided.** Recommend `decimal:` for finite values at their full stored
precision. It does not supply a rounding target. The recommendation rests
on the usefulness of excluding infinities, recorded as an opinion.

## 2026-12-15, Designing — static contradictions and partial results

**Asked.** Would rejecting contradictory rules and constructions while
filtering reads cover all cases?

**Learned.** A read may project a value that a direct assertion must
reject. Compatible operand types alone cannot prove an exact quotient
exists or that a product fits the requested scale.

**Decided.** Keep the three boundary checks. [Partial results](design-precision.md#which-contradictions-can-the-checker-see)
remain a separate decision. The next question is whether a rule author
should be able to opt into losing a row on nonterminating division.

## 2026-12-15, Designing — expressing a rounded third

**Asked.** The maintainer wants to specify rounding for 1/3.

**Learned.** A separate rounding formula cannot consume a third when
exact division has no result to bind. A two-thirds example distinguishes
nearest from floor, and one eighth tests ties.

**Decided.** Recommend [rounding at the operation](design-precision.md#where-rounding-belongs)
with scale on the result type. Floor by default and nearest with ties
away from zero are proposals. Bare exact division remains open.

## 2026-12-15, Designing — prove exactness or require rounding

**Asked.** The maintainer wants compilation to refuse inconsistencies and
force the author to address rounding whenever exactness is unknown.

**Learned.** A destination fixes the available places but cannot choose
between 0.12 and 0.13 for an eighth. Conversely, an eighth fits the bare
view exactly. Requiring a scale for every division was too restrictive.

**Decided.** Supersede the proposed implicit floor for arithmetic and the
blanket target requirement. Keep floor on reads. Require a mode and a
resolved scale wherever the checker cannot prove exact fit. No failed
match for a repeating quotient. The [proof rules](design-precision.md#proving-exactness)
are a proposal for implementing this decision.

## 2026-12-15, Building — exact arithmetic and local checks

**Asked.** Begin implementation with a testable boundary for exactness.

**Learned.** [Formula inference](../../rust/dialog-query/src/rule/types.rs#L595)
unifies cells sharing a scheme label. [Head narrowing](../../rust/dialog-query/src/rule/types.rs#L255)
can propagate a demand into an open body variable and skips equal primitive
memberships. Neither action establishes an independent result scale. A
product of two two-place inputs needs a separate result bound, even
when all three slots belong to the same numeric primitive.

**Decided.** Keep the [local check](../../rust/dialog-query/src/type_system/decimal.rs)
independent of that unification. Feed it the operands first and the
producer's target separately. Use the exact reciprocal of a constant
divisor to infer a sufficient bound. The first implementation bounds
power shifts to the span of the key exponent range and reports a limit
error. This leaves a separate decision about total coefficient work.
No existing rule changes meaning in this step.
