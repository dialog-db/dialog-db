# Milestone 1.1: status

Running note of the milestone 1.1 session. Brief:
`design/notation-handoff/2026-12-18-cloud/prompt-m1.1.md`. Integration
branch: `feat/m1.1`, cut from `feat/layered-todo-m1` at c2e7dc36.

## Landed

- #1077, a value read through a fact-level `(option …)` keeps its type:
  PR #1086, squash 68ab6b5 into `feat/m1.1` (2026-12-19). Review READY
  after two rounds; all checks green on d4949bf.
- Fact-level `option` problem A, a select with a required read beside
  one that may be missing failed after the check: PR #1095, squash
  491467a into `feat/m1.1` (2026-12-19). Review READY after three
  rounds; Lint Rust, Lints and native debug green on dafbf46. Problems
  B to G filed as #1091–#1094.
- #1071, an undeclared value type is a type hole that usage narrows:
  PR #1085, squash d61b6e4 into `feat/m1.1` (2026-12-19). Review READY
  after eight rounds; Lint Rust, Lints and native debug green on
  bdc7bc4. Includes an engine fix: a scan pinned under a sized float is
  kept out of merge joins. Issues filed from its reviews: #1100, #1101,
  #1106, #1110, #1111.

## Open

- #1078, number types meet as the numbers both hold: draft PR #1114.
  Independent review running. Exact comparison above 2^53 left to its
  own PR (re-keys stored floats); the new perf scenario needs a baseline
  file, the maintainer's.
- float32/float64 are dropped (the maintainer, 2026-12-19, R78(6)).
- Number work after #1114 is target change C3 with R78, split by the
  coordinator (2026-12-19):
  - on `feat/m1.1`, only additions: exact `float:` ties (so nothing
    #1085 accepts is refused when sized floats go), the #1064
    conversions in the engine, exact-arithmetic groundwork;
  - on `feat/m1.2`, after C2 (#1097) lands: everything that removes or
    refuses (the float32/float64 drop with a peer set-aside test and a
    migration note, `/` refusing natural and integer) and all notation
    C3 (lossless widening, conversion spellings).
- #1082–#1084 wait for the supervisor's go.

## Changed expectations awaiting the maintainer's approval

The brief for #1071 says each changed expectation is approved by the
maintainer before it changes. Each is a case the issue names.

| Test | Before | After |
|---|---|---|
| `legacy5_review_probes.rs` `it_answers_the_reads_of_two_types_the_narrowing_keeps`: `(?p :a/any ?x) (?p :a/f32 ?x) (?x = 0.1)`, both orders, and through `(?y = 0.1) (?x = ?y)` | refused, `Unsupported` | accepted; answers x:1 and x:2, as `(?x <= 0.1) (?x >= 0.1)` does in the same test |
| `legacy6_one_type.rs` `it_refuses_every_mix_of_number_types_at_the_check`: `(?p :a/any ?x) (?p :a/f32 ?x) ({:of ?x :with 1} math/sum ?r)` | refused, `Unsupported` | removed from the refused list; accepted and computed in `float32` (`type_hole.rs`) |
| `legacy6_one_type.rs` `it_refuses_a_number_tied_to_a_field_read_as_two_number_types`: a concept field read as `any` and `float32`, tied to `0.1` | refused, `Unsupported` | accepted; the refusal is kept for a field read as `float` and `float32` |
| `legacy4_review_probes.rs` `it_types_a_variable_read_by_several_claims_by_all_of_them`: `(?p :a/any ?x) (?p :a/f32 ?x) (?x = 0.1)`, both orders | refused, `Unsupported` | accepted; answers x:1 and x:2 |
| `legacy5_neighbours.rs` `it_refuses_a_number_written_out_tied_to_a_variable_of_two_number_types`: `any` and `float32` tied to `0.1` or `1`, in a select, rule and concept | refused, `Unsupported` | accepted; the rule concludes x:1 |
| same test: `any` and `natural` tied to `0.1` | refused, `Unsupported` ("two number types") | refused, `Refused` ("no value is both"); tied to `1`, accepted |
| same test: the refused rule writes nothing | used `any` and `float32` | uses `float` and `float32`, still refused |

## Decisions taken by the M1.1 session, to confirm

The supervisor session relayed on 2026-12-19 that the M1.1 session
decides and records rather than waiting; each below is "taken by the
M1.1 session 2026-12-19, to confirm".

- The changed expectations of #1085 and #1086 (tables in each pull
  request's body and above) stand as proposed.
- Arithmetic of a variable only `any` reads, which nothing narrows,
  stays `Unsupported`: row by row it could mix a float with a whole
  number, which #1079 keeps refused.
- The fact-level `option` problems found while testing #1077 (A to E in
  #1086's body) are fixed in M1.1 where each is small, and filed as
  issues otherwise.
- A number tied to an `any` read the check cannot read it through (a
  concept's field, a record member, or a read under `unless` beside one
  that must hold) stays `Unsupported`, as before #1071.
- Without a tied number, a hole read under `unless` is not narrowed, by
  #1073's design; recorded in #1085 for the maintainer, not changed.

## 2026-12-20

- **#1114 (#1078):** reviews 6 and 7 came back NOT READY, and their findings are fixed.
  - Whether a read may be missing now comes from the same code that types the read (`typed_reads`, `may_be_missing`), not from matching spellings.
  - Two facts that may both be missing, across number types, are newly refused.
  - A value read as integer and float, concluded into a float claim, is `Unsupported` until widening.
  - Review 8 follows the full run.
- **#1120:** review 4 found that a rule identity merges `1` and `1.0` while the engine matches a constant through its own type (#1145). Decided by the coordinator, to confirm: compare a numeric constant in a read by exact value, on `feat/m1.2`, after #1114 lands and `feat/m1.1` is merged into `feat/m1.2`. Option 2 (an identity that distinguishes number types) and option 3 (keying caches on the body) are rejected.
- **Filed from the reviews**, all already on `feat/m1.1`:
  - #1134: under `unless`;
  - #1135: `claim/one`;
  - #1136: set aside a peer rule whose optional reads cross number types (C3);
  - #1142: float32 with integer, and an optional float beside `any`;
  - #1143: the `of:`/`is:` spelling;
  - #1144: a head from an optional read;
  - #1145: identity.
- **Next after #1120**, in this order: #1144, #1143, #1142.

## 2026-12-21

- **#1114 (#1078)** landed on `feat/m1.1` (1f5d28355).
- **#1168** merged `feat/m1.1` into `feat/m1.2`. The review found that the select fix missed the select's own fact, which counts as a read. With that fixed, the select == deduce assertion is kept, so nothing was dropped.
  - A number a read under `unless` cannot hold, tied to a variable a positive read also reads, is answered as on `feat/m1.1` (x:3 for `(?p :a/i ?x) (unless (?p :a/n ?x)) (?x = -3)`). The coordinator first chose to refuse it, then reversed that, because refusing would narrow what `feat/m1.1`'s deduce answered correctly. Whether every spelling should accept such an `unless` is #1171.
- **Branches.** As the maintainer's words are relayed by the coordinator, notation work now collects on `feat/notation-integration` (#1172) and lands on `main` as one squash (#1022). The coordinator retargets this milestone's PRs there; M1.1 does not touch that branch.
- **#1120 rework** (decided by the coordinator, to confirm). The engine compares a number in a read by its value (`same_number`), not through the constant's type (#1145, option 1). This covers written constants, joins across number types, the point scan, the cardinality-one no-op and induce. `Value::reads_as` is removed.
  - Out of scope, filed as follow-ups: comparison bounds (#1174), and the planner's now-redundant `exact` flag (#1175).
  - Accepted divergence: a peer's `4.3` under an `integer` claim is missed by `(?p :a/i 4)` but read as `4` by a variable.
  - "`any` beside `float` accepted" is no longer part of #1120.
