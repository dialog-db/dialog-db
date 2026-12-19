# Milestone 1.1: status

Running note of the milestone 1.1 session. Brief:
`design/notation-handoff/2026-12-18-cloud/prompt-m1.1.md`. Integration
branch: `feat/m1.1`, cut from `feat/layered-todo-m1` at c2e7dc36.

## Landed

Nothing yet.

## Open

- #1071, an undeclared value type is a type hole that usage narrows:
  draft PR #1085 (`wip/m1.1-1071` into `feat/m1.1`). Check-side change
  in `dialog-notation`, tests in `tests/type_hole.rs`. The full
  `dialog-notation` suite and clippy pass locally. Independent review
  running. Existing expectations flip and need the maintainer's approval
  (listed below) before it merges.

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

## Decisions needed

- Arithmetic of a variable that only `any` reads (nothing narrows it)
  stays refused as `Unsupported`, as in milestone 1. The issue's rule
  says such a variable "reads values as stored", which is about reads;
  arithmetic of it could mix a float with a whole number row by row,
  which #1079 keeps refused. Kept as is unless the maintainer says
  otherwise.
