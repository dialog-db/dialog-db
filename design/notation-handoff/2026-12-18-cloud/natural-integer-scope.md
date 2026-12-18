# Scope: natural/integer comparison, and typing a fact-level `option` read

Status: scoping only, nothing implemented. Written 2026-12-18 for the
maintainer's milestone-1 number rule (`takeover.md`, "The maintainer's
number rule for milestone 1"). Paths are relative to `rust/`, at
`wip/m1-1074` (844e5882). "Unverified" marks what was inferred from the
code and not run.

These claims were checked by reading the code a second time:
- One number band in storage (`dialog-corpus/src/model/ordvalue.rs:46`).
- `Equality::holds` compares by `same_number`
  (`dialog-query/src/constraint/equality.rs:122`).
- `settle_equalities` skips an empty meet (`dialog-query/src/rule/types.rs:470`).
- The notation compiles a fact-level `option` variable untyped
  (`dialog-notation/src/compile.rs:3353` and `:2975`), so the engine widens
  it (`dialog-query/src/optional.rs:124`).

## (a) How it works today

1. **Types are bitsets.** `Primitive` (dialog-query/src/type_system.rs:50-55) has one bit per type: natural = `UnsignedInt` (bit 2), integer = `SignedInt` (bit 3), float = `Float` (bit 4), `Nothing` = bit 9 (:171-176). `Primitive::intersect` is a plain bitwise AND (:226). `any` is `ALL` (:111-113). A sized type such as natural16 or float32 is `Refined(NUMERIC, views)` (:310-318, `Views` :438-), so it reads every number. `Type::intersect` (:1404) meets the bits and the refinements.
2. **Where natural vs integer is refused.** `TypeEnv::infer_for` (dialog-query/src/rule/types.rs:131) unifies each slot's type with its variable (:217-231). Natural AND integer is empty, so it raises `InferenceError::Conflict` ("conflicting kinds", error.rs:1244). Arithmetic is refused the same way: the shared type variable of a math formula's scheme fails to unify (types.rs:785-790).
3. **Ties (#1073).** `settle_equalities` (types.rs:429-495) narrows each group of `=`-tied variables to the meet of their types. When the meet is empty, it leaves the group untouched without refusing. `Equality::holds` (constraint/equality.rs:122-126) then compares by `same_number`, so the engine already accepts `(?x = ?y)` between natural and integer, and also between a whole number and a float. Only the notation refuses these.
4. **Runtime already compares by value.** `same_number` and `cmp_number` (dialog-corpus/src/model/value.rs:243-305) are exact between u128 and i128. The `<` family uses `ordering` (constraint/compare.rs:52-93): numbers of different types order by value, floats included. `Match::bind` reads a value through the variable's type (selection/match.rs:690-731) and merges bindings with `reads_as`. `ConceptNarrowing.exact_declared` (concept/query.rs:1658-1710, 216-231) requires `same_number` when a declared field binds a variable of another type.
5. **Storage already normalises numbers.** Under `NUMBER_BAND`, all numbers share one key band in dialog-number encoding (dialog-corpus/src/model/ordvalue.rs:46-58, value.rs:1863-1875). Every new tree uses it (dialog-search-tree/src/manifest.rs:66-71, :435). A probe for an exact number becomes a one-number range (dialog-corpus/src/model/selector.rs:857-892). A natural 3 probe therefore finds an integer 3. Trees with per-type bands (`value_encoding` 0) still key the exact type, and are "read only to be rewritten" (tree/rekey.rs).
6. **Arithmetic at runtime.** `Numeric::binary` (formula/number.rs:206-245) computes natural with integer as an integer. A natural above i128::MAX gives no value. A whole number with a float is computed as floats, which loses precision. A difference of two naturals is an integer (:436-450).
7. **The `option` bug is in the notation compile, not in inference.** The notation annotates `(option (integer ?y))` (dialog-notation/src/phase/resolve.rs:1451). `Compiler::optional` (dialog-notation/src/compile.rs:3326-3363) then emits `is` through `self.term`, which drops the type of a variable (:2975). The engine's attribute head also has no `as` field. `OptionalAttributeQuery::schema` (dialog-query/src/optional.rs:117-134) therefore widens `None` to `ALL|Nothing`. A typed `is` would already be typed "T or Nothing", which is what happens for record members. The notation mirrors the gap in `typed_reads` (resolve.rs:1921).
8. **Notation refusals.** `read_as_disjoint_types` / `primitives` / `disjoint_refused` (resolve.rs:1809-2050) refuse natural vs integer reads, and so does `tied_across_number_types` (:1686). `arithmetic_mixed` (phase/view.rs:1127-1240) refuses mixed arithmetic. Sized types read every number, so `natural` joined with `float32` is accepted today: an implicit comparison between a float and a whole number (CHANGELOG.md:41).

## (b) Steps

1. **Type fact-level `option` reads (S, low risk, lands alone).** In compile.rs:3353, emit `is` as a typed variable (`{"?":{"name":..,"type":..}}`, term.rs:713-733). Do not add `as` to the head: `deny_unknown_fields` at proposition/attribute.rs:41 would make older peers fail to decode the rule. In resolve.rs:1921, stop skipping `option` reads and type them as "T or missing". The test at tests/joined_reads.rs:238 then flips to refused (`Unsupported`, "planned"). Stored rules keep their spelling, so their answers do not change. Rules compiled again get a new identity (unverified).
2. **Meet of natural and integer = natural (M, medium risk).** Add a number-aware meet used by slot unification (types.rs:217-231, unifier.rs:195-265) and by `settle_equalities`. Do not change `Primitive::intersect` globally: `SIGNED_NUMERIC` and the scheme bounds rely on it being disjoint. `Kind::normalized` (type_system.rs:1375) already treats a non-negative integer as a natural. The re-typed integer scan then reads through the natural type, and the `exact_declared` merge drops negative integers.
3. **Joins against per-type-band trees (S, low risk).** When the bound value's storage type differs from the scan's type, mark the selector `across_numbers` (attribute/query/all.rs:1320). Otherwise a probe could miss on a per-type-band tree. Number-band trees need no change.
4. **Arithmetic (M, medium risk).** In `infer_formula` (types.rs:702-792), give a numeric scheme over natural and integer the type integer, the join of the two rather than the meet. `settle_signed` (:388) stays. The runtime already computes this.
5. **Relax the notation (S).** Let `primitives` and `disjoint_refused` accept natural vs integer, along with `tied_across_number_types`, `arithmetic_mixed` and `mixed`. Keep refusing float against natural or integer.

## (c) Decisions for the maintainer

- Meet of natural and integer: natural (the set both types can hold, recommended), or a new "whole" lattice point.
- Sized float types (float32, float64) read every number today. Under the rule, does `natural` vs `float32` become refused? Do natural16 vs integer8 stay accepted?
- `any` is unchanged.
- Engine-side float refusal. Refusing float ties or arithmetic in `TypeEnv` would quarantine rules peers have stored that answer today. Recommendation: refuse in the notation only, and keep the engine reading by value.
- Result types: sum, product and difference of natural with integer give integer. Modulo: which sign? Quotient stays float.
- Stored rules that peers wrote with a natural/integer join fail inference today and are quarantined (`dialog.rule/invalid`). After step 2 they start answering. Is a release note enough?
- Per-type-band trees: is a full-scan fallback acceptable, or are they always rewritten before any read?

## (d) Tests

- **Refused input:** each float vs natural/integer pair, joined or tied, is refused at the check as `Unsupported` (extend the pair matrix in joined_reads.rs). An `option` read disjoint from another read is refused.
- **Accepted input:** natural/integer joins and ties in both premise orders, run through select, subscribe and a rule, with negative integers, values above i128::MAX and `0`. `(?x < ?y)`. Arithmetic, including overflow. Files: number_tests.rs, equality_number_tests.rs, mixed_arithmetic_tests.rs, rule/types.rs tests.
- **As a peer:** a stored rule body with a natural/integer join answers after the change. A stored rule with a float join keeps answering as before (or is quarantined, per the decision above).
- **Legacy trees:** a per-type-band tree (`DIALOG_TREE_VALUE_ENCODING=0`) answers the same join.

## (e) Perf

Likely to move: query-join, concept-optional, read-scan, number-point, number-scan, number-range-narrow, number-range-wide, number-range-mixed, rule-scan, rule-point, rule-install, first-query, window-joined. Run `sweep` and `compare` against perf/baseline, again with `DIALOG_TREE_VALUE_ENCODING=0`. No scenario covers a join across number types; add one.

## (f) Size and order

| Step | Size | Can land separately? |
|---|---|---|
| 1. `option` typing | S | Yes, first, alone |
| 2. Natural/integer meet | M | |
| 3. Per-type-band probe | S | |
| 4. Arithmetic | M | |
| 5. Notation relax | S | |

Steps 2, 3 and 5 make one change; step 4 can follow it. Engine semantics in (a) were read in code. Runtime behaviour of the steps is unverified.
