# Legacy removal, number ruling: the worker's final state (unreviewed)

Branch `wip/m1-legacy-fixes-3`: 0524c4b83 ("wip(notation): number ruling, unfinished") on 4cc45c049 on
aee5b96bf (`feat/m1-legacy-removal`). Signed. Code, tests and docs are done by the worker's account; the two
full suites were NOT run on 0524c4b83 and nothing here has had an independent review.

## What 4cc45c049 holds (from the earlier round)

Number typing at the check (`phase/claim.rs` `bits` / `number_holds` / `as_number` / `fits_float`;
`phase/view.rs` `formula_result` / `arithmetic`; `tests/numbers.rs`); a list or record send typed
(`view.rs bound_types`); a premised assert/retract in a self-held loop (`document.rs:832`); self-held through
a map, a called concept, two lists or a constant is `Circular` (`expand/closure.rs`, `document.rs`
`concept_bindings` / `inlined_bindings`); `any` narrowing (`phase/resolve.rs` `demands` / `sent_types` /
`narrowing` / `narrowed`; `tests/narrowing.rs`); left-out on live updates in a single evaluation
(`subscription.rs`, `fold.rs FoldInput::left_out`, `live.rs`, `leveled.rs`, `shape.rs answer_reported`);
`commands.rs:1341 it_routes_a_received_command_into_a_named_channel_for_its_tick`; CHANGELOG.

## What 0524c4b83 adds: the maintainer's number ruling (2026-12-14)

Ruling, verbatim: "We share one number band but if two type annotations disagree that should be a compile
error". Read with https://dialog.foundation/guide/facts.html#numbers (one stored number; `integer`,
`natural`, `float` and the sized words are lenses of an attribute).

1. `number_holds` (`claim.rs` ~368) unchanged in logic. Accepted: a natural into an integer; a sized value
   into a field of its kind with no fewer bits. Everything else between two annotations is `Error::Mistyped`.
2. `as_number`: a finite float with no fraction written where a natural or integer lens stands is checked as
   the whole number it is, so `5.0` fits natural, integer, float and `natural8`. Still refused: `-3` into a
   natural, `300` into a `natural8`, `2.5` into an integer or natural. `as_number` only decides acceptance
   (called from `Type::misfit`), it never converts what is stored.
3. Storage and number reads unchanged. The one read change is the separate `any` narrowing ruling in
   4cc45c049: a rule or view reading a relation typed `any` into a field of type T reads it typed T; such
   rules get a new rule identity (CHANGELOG compatibility bullet covers it).
4. Three older tests rewritten, every row kept, refusals asserted with `matches!` on
   `Error::Mistyped { variable "?n", declared, bound }`.
5. `tests/numbers.rs` header, CHANGELOG `## Unreleased` and `design/notation-integration.md` name the ruling
   as the maintainer's.

## Old to new

`tests/accepted.rs` `it_runs_a_write_between_numbers_of_any_size`
(`(claim (:a/n FROM) :x.a/n)(claim (:b/n TO) :x.b/n)(rule (?x :b/n ?n) (?x :a/n ?n))`, data `(e:1 :a/n V)`):

| from -> to, value | Old | New |
|---|---|---|
| integer -> integer64, 7 | ran, `7` | `Mistyped` declared integer64, bound integer |
| integer64 -> integer, 7 | ran, `7` | ran, `7` |
| natural -> integer, 7 | ran, `7` | ran, `7` |
| float32 -> float, 1.5 | ran, `1.5` | ran, `1.5` |
| integer -> float32, 7 | ran, `7.0` | `Mistyped` float32 / integer |
| natural8 -> natural, 7 | ran, `7` | ran, `7` |
| integer -> integer8, 300 | concluded nothing | `Mistyped` integer8 / integer |
| integer -> natural, -3 | concluded nothing | `Mistyped` natural / integer |

`tests/accepted.rs` `it_refuses_a_write_whose_value_cannot_be_its_fields_type`, last part:
`(assert (?m :message/any ?n) (?m :message/n ?n))` ran `any: 7` -> unchanged;
`(assert (?m :message/score ?n) (?m :message/n ?n))` (integer into float) ran `score: 7.0` -> `Mistyped`
float / integer, submit refused.

`tests/display_macro.rs` `it_accepts_a_send_its_field_holds_whatever_binds_it`: the row `(:app/n! {:n ?n})`
with `(?p :board/num* (max ?x)) (?x math/floor ?n)` was accepted -> `Mistyped` natural / integer
(`math/floor` gives an integer). The other 7 rows unchanged.

## Results the worker saw

- On the tree that became 0524c4b83: `cargo test -p dialog-notation --all-features --test accepted --test
  display_macro --test numbers` pass (5, 30, 5); clippy all targets all features `-D warnings` exit 0; the
  `markup` rustc clean; `cargo fmt --all` clean.
- On 4cc45c049: notation/query/html/corpus 2605 passed, 3 failed (the three tests above), 7 ignored;
  dialog-repository 1694 passed, 0 failed, 9 ignored.

## Left

- Both full suites on 0524c4b83. Watch for any other test that writes a literal like `5.0` into a
  whole-number field and expected a refusal.
- Retitle the wip commit, push to `feat/m1-legacy-removal` (fast-forward), independent review.

## Open against the ruling (for the maintainer)

- `({:of ?x :with 1.0} math/sum ?n)` is still typed a float, as the engine computes it; a send of it into a
  natural field stays refused. Under one band `1.0` is 1. Left as the engine computes it.
- Natural into float is `Mistyped`. Supervisor's reading of "disagree" = "the value's type is not contained
  in the field's type"; flagged to the maintainer, not answered.
- A written number the lens cannot hold exactly (`2.5` into an integer) is a compile error. Supervisor's
  choice; flagged, not answered.
- "Stored as the one number it is" was checked through read-backs and the corpus band doc
  (`dialog-corpus/src/model/ordvalue.rs` ~149 `decode_number`), not by inspecting stored bytes.

## Answered by the maintainer (2026-12-14 to 2026-12-15)

Their words, verbatim:

- "We share one number band but if two type annotations disagree that should be a compile error".
- "Yeah wider type can't flow int narrower one so your A." This answers the reading of "disagree": a
  value's type that is not contained in the field's type is a compile error, so natural into float is fine
  and float into natural is not.
- "Sure but if it's constant flowing into float it's probably fine, unless it's out of bound. We want to use
  general inference to decide types". This answers `1.0` in a formula: a literal takes its type from where
  it flows, so `({:of ?x :with 1.0} math/sum ?n)` with `?x` natural, into a natural, is accepted.
- 2026-12-15, asked "Should a literal flowing into a float type take the nearest value of that type and be
  refused only past its range? (a), with integer fields keeping the exact rule (2.5 into an integer
  refused)", they answered with a thumbs-up.

Supervisor's reading, to confirm: `0.1` and `16777217` into `float32` are accepted and stored as the
nearest `float32` (`16777217` reads back `16777216`). A literal past a float type's range is refused at the
check with `Error::Refused`. `2.5` into an integer or natural stays refused.

## Division (answered 2026-12-15)

The case asked: `?x` an `any` holding 3, `(?r = (?x / 2.0))`, gave 1.5 and after fix round 1 gave 1.0.
The supervisor recommended computing in the type of the field the result flows into.

The maintainer, verbatim: "If I understand correctly you're saying R should be inferred as float ? I tihnk
it probably should be inferred as float even if it's / 2 no ?"

Supervisor's reading, to confirm:
- `/` (`math/quotient` in notation) is always a float operation, whatever its operands' types. `(?x / 2)`
  with `?x` 3 is 1.5.
- Its result is a float, so it can't flow into an integer or natural field (the ruling "wider type can't
  flow into narrower one"): that is `Error::Mistyped` at the check.
- Integer division is written `math/floor` (or `math/round`, `math/truncate`) of the quotient. Those
  already yield an integer.
- The float's size is inferred like any other float: `float32` where it flows into a `float32` field,
  otherwise `float`.
- This is a notation typing rule. The engine's `math/quotient` keeps its Rust API.
- Division by zero is unchanged: it concludes nothing (#1042).

## Answered by the maintainer (2026-12-16)

- Division under `unless` with a divisor a premise binds and a result
  that is `_` or a variable (`(unless ({:of ?x :by ?d} math/quotient _))`):
  option (a), refused at the check as `Unsupported` for milestone 1, with
  negating several premises together filed for after it. Their words:
  "A sound fine". The supervisor's addition, to confirm: the refusal's
  suggested workaround is corrected, since binding the quotient where it
  must hold drops the rows a whole-zero divisor gives, which `unless` keeps.
- A natural or integer value read from data into a float field: (x),
  refused as `Mistyped`, as the code and the changelog already say. Their
  word: "X". This replaces the supervisor's earlier reading, recorded
  above, that a natural into a float is fine.

## Answered by the maintainer (2026-12-16, evening)

The supervisor proposed, after legacy re-review 5 found 5 MUST findings: in milestone 1, a formula, by name
or infix, is accepted only when every operand and its result are read as one declared number type (natural,
integer, float or float32) or are constants that fit it. Every other mix, `any` included, is refused at the
check. Reviewer probes that expect rows for such a mix, including the three division-under-`unless` rows and
the two constant-tied-across-types rows, change to expect the refusal, and no other assertion in them
changes. The maintainer: "Approve narrowing". Exactness across number types is milestone 1.2.

The maintainer, right after: "I'm ok with not allowing mixed-type arithmetic, but we should at least have
formulas to go between the types otherwise you may not be able to handle cases where types do not align".
Added to legacy round 6: `float/from`, `float32/from`, `integer/from` and `natural/from`. Each answers
nothing for a value outside its target's range, and the one-type refusal suggests the conversion. The names
follow `text/from` and `entity/from`; the maintainer confirmed them: "Keep these names".

**Superseded the same evening.** The maintainer wanted names that say whether a conversion loses precision
or gives no row: "formulas should be clear about whether they loose precession or filter out", and then "I
think maybe we should just do float/approximate and float/try-from which I think clear that it will try but
may not succeed". So:
- `<type>/try-from` converts exactly or gives no row, for float, float32, integer and natural. integer and
  natural also take a float that is a whole number in range.
- `<type>/approximate` always gives a row, possibly with loss, for float and float32. Beyond float32's range
  it gives ±infinity.
- A float becomes a whole number through `math/floor`, `math/round` and `math/truncate`, which name how they
  approximate. There is no `integer/approximate` or `natural/approximate`. *That last part is the
  supervisor's reading, to confirm.*

## Answered by the maintainer (2026-12-16, late): round and truncate, into the type's band

**Supersedes `try-from` / `approximate` above.** The maintainer: "Actually I can't think of a case where I'd want
to drop so try-from seems like a footgun. Maybe we should just adopt /truncate /round in general". On
infinity: "I consider Infinity to not be part of any number besides number: itself so rounding and truncation
should bring value into the band of the type. And documentation should clearly call out what happens with
such a case. Alternatively we have to maybe address devision by 0 to eliminate potential for ever producing
infinity, but I don't want to bloat the m1 with that".

So, for milestone 1:
- `<type>/round` (nearest) and `<type>/truncate` (toward zero) for float, float32, integer and natural. Every
  one always answers; none gives no row.
- A value the target holds exactly converts exactly under both.
- A value outside the target's range, ±infinity among them, becomes the nearest end of the target's range:
  integer max or min, natural max or 0, the largest or smallest float32, the largest or smallest float.
  *Supervisor's reading, to confirm:* this holds for float and float32 too, so `float32/round` of `1e300` is the
  largest float32, not +infinity, and `float/round` of a stored +infinity is the largest float.
- The docs of each formula state the range-edge case and the infinity case in words and with an example.
- There is no NaN case: NaN is never a value (#593), and a float operation that would give NaN already gives no
  row.
- `math/floor`, `math/round` and `math/truncate` stay as they are.
- Keeping division by a float zero from ever producing infinity is not milestone 1; it is filed.

**Narrowed the same night.** The maintainer: "do we need <type>/truncate and <type>/round or would math/truncate
and math/floor suffice, because given the inference I'd expect that it should work. If it is not lets no
toverthing it and do <type>/round for now and maybe file a issue to make math/round and math/truncate capable of
doing it". They can't today: the engine's `Round` and `Truncate` output an `i128` integer whatever the input, so
they can't produce a float, float32 or natural, and they drop ±infinity. So milestone 1 builds only
`float/round`, `float32/round`, `integer/round` and `natural/round`; no `<type>/truncate`. Inferring the output
type of `math/round` and `math/truncate` is #1060.

## Answered by the maintainer (2026-12-16, 21:35)

"Approve both", to:
- the non-reviewer tests that assert a mix of number types is accepted (`quotient.rs`, `numbers.rs`, `live.rs`
  `any + 1` in a view, `legacy4_neighbours.rs`, `legacy5_neighbours.rs`) change to expect the refusal, in the
  separate approved expectation commit, with a single-type row kept where the behaviour is still reachable;
- sized words count as their base type for the one-type check (`natural8` is a natural); float32 stays its own type.

## The rule (the maintainer, 2026-12-16, 21:45)

"Like if type does not contradicts we use usage to infer if it contradicts we raise it at compile time asking user
to use conversion that it is". This is the number-typing rule; everything above is its application. Applied:
- Different declared number types contradict, sized types included: `natural8 + natural` is refused. This replaces
  the "natural8 counts as natural" reading approved at 21:35.
- A literal takes the type its use needs; one out of range is refused at the check.
- The refusal names the contradicting types and the conversion to use where one exists (`math/floor`, `math/round`,
  `math/truncate`, float into integer). Where none exists yet it says so and names #1064.
- `/` keeps its rule: any number type in, a float out.
The model is Roc's (one type per operation, literals adapt, explicit conversion), with no runtime error where Roc
crashes: no row, documented.

## 2026-12-17: two numbers.rs rows follow the one-type rule

The maintainer: "Approve both rows". In `numbers.rs`:
- `it_refuses_a_send_of_a_number_of_another_kind_or_size`: a natural8 product sent into a natural8 field is now accepted. It is one type; this was re-review 6's F4.
- `it_types_a_number_written_in_a_formula_by_where_it_flows`: a natural8 product concluded into a natural relation is now refused as `Unsupported`, being two types in M1. Lossless widening, which would accept it, is M1.2.

## 2026-12-17: reads follow the guide (F5 closed as not a defect)

The maintainer: "read follow https://dialog.foundation/guide/facts.html#numbers and they should". The guide (`guide/src/facts.md`, Numbers) says a type is a lens over one universal number: in range, the number is viewed at the type's precision, with a fraction always rounded down; out of range, it "is simply not there"; `float` reads the nearest 64-bit float, and sized types are fitted to a width.

So a typed read floors fractions and float32 reads the nearest value, both by specification. A peer's rule that reads a relation through another lens is another attribute over that relation, and it answers what that lens observes. It is not mixed-type data to set aside. Re-review 6's F5 and its two probes assumed otherwise; the probes are rewritten to pin the guide's behaviour, and the CHANGELOG line "keeps running" stays. The supervisor's options A and B (making typed reads exact) would have contradicted the guide and are withdrawn.

Not yet squared, for M1.2: the 2026-12-16 rule that lossy conversion must be explicit applies to arithmetic and conversions at the check. A lens read that floors is the guide's documented observation, not a conversion in a formula. Whether those two should be reconciled is an open question.

## 2026-12-17: re-review 7 NOT READY; the supervisor's reading of G5 (to confirm)

Re-review 7 (probes `review/legacy-probes-7` ef555da26) found:
- F2 incomplete: a result tied to the head by `=`, or sent from a view, escapes the head-type check (G1, G2);
- an infix float sum tied to a float32 read answers differently from its by-name spelling (G6);
- newly accepted sized forms answer past their range (G3: 400 in a natural8 field; G4: integer8 -200 answers 0; G5: natural8 300 stored by an assert rule, and read through an `any` claim of a deduced relation).

The supervisor's reading, not yet confirmed by the maintainer: the guide says "writes go through the same lens", and this applies to a rule's conclusion as well as to an assert. A value the head's type cannot hold is neither stored nor concluded, so no other lens over that relation sees it. Round 8 builds that, and the maintainer can overrule it.

## G5 decided (2026-12-17)

The maintainer, asked whether an out-of-range result should produce nothing or clip, first asked "I'd say it clips to upper bound if it's out of bound. Is that how arithmetics usually works in typed systems?". After the answer (no: languages stop or wrap by default and clip only when asked, e.g. Roc's `Num.addSaturated`; clipping by default would be a silent lossy conversion against R41 and against the guide's lens), they decided: "Sounds good and maybe we document it in docs and in the future add version pf sum that clips and once we have reports we report".

- A rule's conclusion or a write past its head's number type produces nothing, for every reader, for every sized type. No wrap, no clip. (Option 1.)
- The guide documents it in milestone 1.
- An explicit clipping sum, and reporting of dropped results once reports exist, are after milestone 1: dialog-db/dialog-db#1069.
- G4 is withdrawn: a probe artefact (rules accumulated in one notebook), amended by the reviewer in a8509a63c.
- G6: the check merges the reads of `=`-tied variables before "one number type" (option (a)); the supervisor's application of the narrowing, not a new rule.

## Data from unreleased builds (decided 2026-12-17)

Asked whether rules that an earlier unreleased build stored with an untyped sized integer head (they still conclude out-of-range values that `any` readers see) need a fix, the maintainer said: "I don't care about anything between 0.5 and next one we'll release".

- Nothing is built for it: no engine check and no quarantine. The test fbeaf9781 and the CHANGELOG note stay as they are.
- The supervisor's reading, to confirm: compatibility work is owed only to what a released version (v0.5.0 today) stored or synced. Data that only builds between releases wrote needs no migration, fix or review finding.

## 2026-12-17: v0.5.0 and sets (accepted)

A v0.5.0 replica fails a read whose scan crosses a set fact this release writes (read from v0.5.0's source, not run). The maintainer: "Accept v0.5.0 break". The CHANGELOG states it under Compatibility and migration, and #1062 is marked breaking.

## 2026-12-17: an undeclared value type is a type hole

The maintainer: "So we don't really have any type we have type hole I think is actual frame and in notation you don't actually say `any` you just don't specify type". For milestone 1, the engine already infers this way, and its two-premise join defect (H2) is fixed on #1062. The check side, which replaces the 2026-12-16 narrowing for undeclared types, is part of milestone 1 (dialog-db/dialog-db#1071), done by an agent the maintainer starts and reviewed by the supervisor. The maintainer: "I want to make fix for inference part of M1 ... I just don't think it is usable until this is fixed properly." Journal: design/updates, 2026-12-17.

A v0.5.x patch that sets aside values it cannot read, instead of failing, is wanted later: dialog-db/dialog-db#1072 ("if we can release 5.1 or something that can ignore things it can't read from 0.6 that would be better, but we can do it later").

2026-12-17, later: the maintainer moved #1071 to milestone 1.1: "Actually if we can do it as M1.1 and finish the what's left here that would be best". Milestone 1 keeps the 2026-12-16 narrowing (safe: refused at the check) and the engine join fix on #1062.

## 2026-12-18: #1074 is fixed before milestone 1 closes

Two rules that pass the check and then fail at select (natural `=` integer; a concept read first whose rule reads an undeclared relation). Both are on feat/layered-todo-m1 already at 6be6d9e65, so legacy did not introduce them. The maintainer: "Fix before M1".
