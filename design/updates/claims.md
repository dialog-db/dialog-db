# Claims: updates

| claim | kind | backing | status |
|---|---|---|---|
| Actions defined as relations, with definitions that expand them into assertions and retractions, may simplify rules and settle when rules go away; revoking `:todo/toggle!` should remove its rule | opinion | the maintainer, 2026-12-13 (top story, description) | open |
| `update` could be a macro compiling to the `induce` that exists | opinion | the maintainer, 2026-12-13, relayed by the coordinator | leading approach |
| The shape of B (head a fact on the action, subject the thing acted on, effects trailing, cases, name owns the cases, top-level writes once) | opinion | the coordinator, 2026-12-13 | examined as one column; recommended, not decided |
| The layered todo has 18 `command` declarations and 30 rules that write (16 `assert`, 11 `retract`, 3 `assert*`), all 30 triggered by a command | fact | `tests/fixtures/layered-todo.clj` at `b94aaccc3`, counted ([survey](survey.md)) | holds |
| The agreed-spelling fixtures have 37 commands and 50 rules that write, 50 triggered by a command and none by state alone | fact | [survey](survey.md), table | holds |
| Standing reactions to state appear in tests (`layers.rs`, `forms.rs`, `commands.rs`, `round_trip.rs`) and in no application fixture | fact, from a grep | [survey](survey.md), "Tests"; the grep was not exhaustive | holds as far as searched |
| A command is a row of `channel:`, never committed, gone after its tick | fact | `rust/dialog-repository/src/stack.rs` module comment; `transaction/induce.rs` step 3; `stack/arrivals.rs` | holds |
| Sibling inductive rules in a round read identical state, and all effects of one round land in one commit | fact | `transaction/induce.rs`, module comment, steps 2 and 3 | holds |
| A send from a rule head feeds the next round of the same commit; a runaway is stopped after 16 rounds, failing the commit for a rule it installs, setting an earlier rule aside | fact | `induce.rs` `MAX_ROUNDS`; `repository/error.rs` `InductionDivergence` | holds |
| A rule's `:name` is not stored and not part of its identity | fact | `phase/compile.rs` `Compiled::name` ("Nothing stores it yet"); `phase/core.rs` | holds |
| A rule is removed only by `(retract rule:<hash>)` | fact | `phase/expand.rs`; `compile.rs` `Step::Unrule`; `tests/retract_rule.rs` | holds |
| A send written with a subject is accepted and fires as that entity (F1(b)) | fact, reported | port finding F1(b), 2026-12-13; the older pipeline's refusal in `tests/notation.rs` near line 664; not re-run here | open defect |
| Assert, retract, assert of one fact in one document leaves nothing in the agreed spelling (F8) | fact, reported | port finding F8, 2026-12-13; the older spelling's passing test `tests/apply.rs` `it_runs_a_write_written_again_in_its_place`; not re-run here | open defect |
| H1. A rule premised on a command is evaluated in the first round of its dispatch only, so it is not re-fired in a later round of the same commit when an earlier round changes its other premises | hypothesis | `induce.rs` step 2 says a round reads "this round's transients", which suggests the command is not in round 2. Confirmed by a test in which a drop's own move changes a premise of the drop's rule (`:layer/rank`) and the rule fires once; refuted if it fires twice | open |
| H2. The macro alone changes no behaviour: the layered todo ported to B1 passes `tests/layered_todo.rs` unchanged | hypothesis | confirmed by porting and running; refuted by any changed op or answer | open |
| H3. An inductive rule fires on a concept derived from a channel fact, so A could write the drag's cleanup once | hypothesis | `induce.rs`: "a candidate premised on an attribute that changed derivedly … is evaluated in full". Confirmed by a test of one `retract` premised on such a concept | open |
| H4. F8's cause is in how premise-less writes of one document are staged into one commit | hypothesis | the port finding names two candidates (writes deduplicated across a document; statements applied as one batch); a test of each order and across two documents decides | open |
| H5. `#{}` in a rule-about-syntax pattern matches only an empty set | hypothesis | confirmed by an expander test; if refuted, the empty-update refusal needs another test | open |
| H6. An `induce` with an empty `:assert` or `:retract` is accepted by the core form | hypothesis | confirmed by a test; if refuted, two more prelude rules drop an empty key | open |
| H7. A member pattern such as `(assert ?effect)` stands in a set beside `... ?premise`; the prelude has no test for `_` | hypothesis | the `:unless` rule does the first with `(unless ... ?not)`; the tests listed in `prelude.clj` include none for a blank | first likely; second holds as read |
| H8. A rule-about-syntax template can add a key to a record taken whole, `{:subject ?s ... ?fields}` | hypothesis | no prelude rule does it; an expander test decides | open |
| H9. Effect relations derived over the channel (D) are re-derived every tick by the engine, at a cost a subscription sees | hypothesis | not measured; D is not recommended, so not worth measuring now | open, parked |
| B makes the layered todo's command handling 27 forms and 114 lines; B1 49 and 138; A 48 and 142 | fact | counted over [approaches](approaches.md) and the fixture with the same script | holds |
| Two replicas toggling one todo at once both write the same value, and one toggle is lost | fact, by reasoning | each reads false at arrival and writes true; sync elects one write of true | holds |
