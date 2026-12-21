# Evidence and judgments

| Claim | Kind | Backing | Status |
|---|---|---|---|
| Types interpret one stored number, negative fractions floor under integer reads, and cardinality-one writes preserve unseen detail. | Fact | [Published contract](https://dialog.foundation/guide/facts.html#numbers) and [guide source](../../guide/src/facts.md#numbers) | Holds |
| Canonical numeric keys use base-100 digits and map floats via shortest round-trip text. | Fact | [Encoding and tests](../../rust/dialog-number/README.md#the-encoding), [implementation](../../rust/dialog-number/src/number.rs) | Holds |
| An untyped scalar read can lose decimal digits. | Fact | [read_scalar](../../rust/dialog-number/src/number.rs#L506) and [caller](../../rust/dialog-corpus/src/model/ordvalue.rs#L156) fall back to f64. For example, binary64 parses 0.10000000000000001 and 0.1 identically. | Holds |
| Integer division uses checked integer operations. Mixed fractional arithmetic goes through binary64. | Fact | [Dispatch](../../rust/dialog-query/src/formula/number.rs#L205) and [divide](../../rust/dialog-query/src/formula/number.rs#L438) | Holds |
| Sum and average sort float inputs. Average converts whole samples to floats too. | Fact | [Folds](../../rust/dialog-query/src/reduce.rs#L811) | Holds |
| The primitive type set treats number as a union. Numeric rule constants use canonical number bytes. | Fact | [Type set](../../rust/dialog-query/src/type_system.rs#L186), [references](../../rust/dialog-query/src/rule/reference.rs#L322) | Holds |
| Binary64 addition and a 34-digit context can both lose an adjustment. | Fact | Python 3, 2026-12-15. `repr(0.1+0.2)` gives `0.30000000000000004`. With `with decimal.localcontext() as ctx` and `ctx.prec = 34`, adding Decimal('0.1') to Decimal('1e34') then subtracting the original gives zero. Reversing the cancellation gives 0.1. | Holds |
| Floor at nested decimal scales composes. | Fact | For integer k ≥ 1, floor(floor(y)/k) = floor(y/k). Take k to be the ratio of the two powers of ten. | Holds |
| A repeating third has no finite key in this encoding. | Fact | Every finite decimal has a reduced denominator dividing a power of ten. Three divides none. | Holds |
| Decimal division defaults differ among databases. | Fact | [Engine specifications and worked inputs](design-precision.md#what-databases-do) | Holds |
| Expressing precision as a type appears coherent with Dialog. | Opinion | Maintainer, 2026-12-15, suggested for evaluation | Proposed |
| Preserving exact intermediates and making the producer choose resolution outweigh the convenience of implicit rounding. | Opinion | Codex, 2026-12-15. [Strategy](direction.md) and [precision](design-precision.md) markers record this weighting. | Recommended |
| A rule head can supply the result view without caller-dependent inference. | Hypothesis | Trace an unannotated quotient directly bound to a typed head, a shared intermediate with conflicting uses and two callers. Confirm only if the defining rule alone determines one stable target or reports ambiguity. Otherwise require an explicit binding. | Open |
| The corpus admits both infinities and the number encoding orders them on either side of the finite values. | Fact | [Round trips](../../rust/dialog-corpus/src/model/value/number_tests.rs#L148) and [key order](../../rust/dialog-number/README.md#the-encoding) | Holds |
| A finite-only view is worth a bare decimal spelling. | Opinion | Codex, [comparison](design-precision.md#should-there-be-a-bare-decimal) | Recommended |
| Existing rule tests distinguish impossible head bindings from narrowing an open field. Assertions require unchanged numeric values. | Fact | [Rule head tests](../../rust/dialog-query/src/head_type_tests.rs#L1) and [holds](../../rust/dialog-corpus/src/model/value.rs#L1793) | Holds |
| Reject static contradictions, filter reads and reject contradictory constructions. | Opinion | Maintainer, proposed during review of the bare decimal view | Proposed |
| Rule authors should be able to specify rounding for a repeating quotient. | Opinion | Maintainer, 2026-12-15 | Requested |
| Dialog's existing round formula resolves ties away from zero. | Fact | [Round](../../rust/dialog-query/src/formula/math.rs#L97) | Holds |
| Let the operation choose the mode, default to floor for scaled decimal results and keep nearest consistent with Round. | Opinion | Codex, [rounding comparison](design-precision.md#where-rounding-belongs) | Default superseded by maintainer decision |
| Reject inconsistencies and require explicit rounding when exact fit cannot be proven statically. | Opinion | Maintainer, 2026-12-15 | Decided |
| A known scale bounds the denominator by divisibility into a power of ten. | Fact | A scale-a value is k/10^a. Adding uses a common denominator and multiplying adds exponents. [Proof rules](design-precision.md#proving-exactness) | Holds |
