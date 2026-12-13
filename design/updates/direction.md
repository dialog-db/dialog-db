# Direction: updates

**Decision (open):** how an application says what an action does, and
how that definition is held, checked and removed. **For:** the
[problem](../updates.md#problem).

The columns are the approaches in [approaches](approaches.md). B1 is B
built as a prelude macro and nothing more. The maintainer's remark
("update could just be a macro also compiling to induce we already
have") makes it the leading column. B is where B1 goes with the later
steps of the [migration](migration.md). C is B with the effects in the
head.

| criterion \ approach | A. Status quo: `command` plus `assert`/`retract` rules premised on it | B1. `update` as a prelude macro to `induce`; today's command shape | B. `update`, subject-shaped, types inferred, named and revocable | C. as B, effects listed after the action, premises last | D. rules derive effect records the system applies |
|---|---|---|---|---|---|
| one place per action | 🟡 found by searching premises; `:todo/drop-layer!` is 4 rules in two blocks, `:page/begun!` 3 rules in two sections | 🟢 every case begins with its action; cases may still sit apart in the document | 🟢 as B1, and the name collects them in storage | 🟢 as B | 🟡 as A: a rule is keyed by its effect, not its action |
| lines and rules, command handling of the layered todo | 48 forms, 142 lines | 49 forms, 138 lines (two internal actions end a drag) | 27 forms, 114 lines; 26 and 110 with retraction by pattern; plus 18 lines where `command` stays | as B | about A's |
| revoking by the action's name | 🔴 one `(retract rule:<hash>)` a rule; hashes are not in the document | 🟡 the `induce` carries `:name`, which nothing stores; revoking needs `dialog.rule/name` and a form ([approaches](approaches.md), B1) | 🟢 one form retracts every case | 🟢 as B | 🔴 as A |
| atomicity | every rule on one command fires in the first round of one commit | the same, unchanged: each case one `induce`, all in one round | the same, now part of the contract of an action | as B | effects derived in one tick, applied in one commit |
| ordering within a document | 🟡 top-level `assert` means a write once or a rule forever, by its premises; F8 open | as A: the macro removes nothing | top-level `assert`/`retract` are writes once; `update` is a definition, so where it sits does not matter; F8 still to fix | as B | as B |
| lifetime of the action's fact | one tick in `channel:`, the first round, never committed (H1) | as A | as A; "consumed after apply" needs no engine work if H1 holds | as B | the effect records live as long as the action does: one tick |
| layers | `:in ?layer` on each head; a command in `channel:`, or the layer its `command` names | as A | as A | as A | 🟡 a deduced fact is in no layer, so the layer is a field of the record, checked at apply where it is not a constant |
| typing of the payload | `command` declares it; reads from the page are typed against it | as A: `command` stays; an `update` of an undeclared action is refused | 🟡 inferred from the cases where they determine it; `:todo/add!`'s `:at` reaches only `entity/from`, so it keeps a declaration or is refused (Q3) | as B | 🔴 `:is` of an effect record is `any`; typed at check only when `:the` is a constant |
| actions with no natural subject | every action is subjectless; a subject is accepted and misfires (F1(b)) | subject is the invocation, as today; F1(b) unchanged | 🟢 the subject is the thing acted on; `(_ :page/begun!)` stays subjectless; a send that mismatches its action's signature is refused at check | as B | as A |
| cases and negation between cases | each rule alone; exclusive cases guard with `unless` | all cases apply; the same guards | as B1 | as B1 | as A |
| chaining and termination | a send from a rule head feeds the next round of the same commit; a cycle is caught at run time after 16 rounds | 🟡 as A: the macro sees one form, not the graph | 🟢 which actions an action sends is in the cases, so a cycle can be refused at check | 🟢 as B | 🟡 as A |
| standing reactions to state | `(assert FACT premise…)` with no command is one; no fixture has one, tests do ([survey](survey.md)) | stay as they are | 🟡 the spelled form goes; `induce` stays, or a second form is kept (Q1) | as B | 🟡 natural, but level-triggered: fires each tick it holds, not when it comes to hold |
| incremental maintenance and subscriptions | `induce` rules run at commit, seeded by the delta; no deductive maintenance | the same rules; no cost added | the same; the name index is read only when revoking | as B | 🟡 effect relations are deductive over the channel; each tick re-derives them (H9) |
| sync and peers | commands never sync; rules sync as `dialog.rule/*`; a peer's rule this replica cannot use is quarantined | as A | as A, plus the name facts; a peer's revocation removes cases here as any retraction of a rule does; two replicas cannot apply one action, since actions are local, so effects merge by election (toggle loses one of two concurrent toggles) | as B | as A; an effect record from a peer's rule this replica cannot type is set aside at apply |
| what is accepted runs | 🔴 F1(b) accepted and misfires; a cycle of sends accepted and fails at commit | 🟡 as A | 🟢 signature, payload types and acyclic sends refused at check | 🟢 as B | 🔴 effect records checked at apply, not at check, where not constant |
| cost to build | none | 🟢 prelude rules only ([approaches](approaches.md), B1); a few hypotheses about the expander (H5 to H7) | the macro, then a stored name and a revoke form, then check-time inference and refusals; engine work only if H1 fails | as B, and a head parse that tells a list of effects | 🔴 a new apply step in the engine, reserved relations, typing at apply |

## Reading the matrix

- B and C are one approach. They differ in one cell: whether a send
  among the effects needs a rule about where actions may be read (B) or
  is known by its place (C). The choice between them is about how the
  forms read (Q5).
- B1 changes little by itself. It gives one place per action and a
  name, at almost no cost, and it is the step every later one builds on.
  What the problem asks for (removal by name, refusal at the check)
  comes with B.
- A is not as bad as its column looks on duplication. The drag's cleanup
  could be written once with a concept (H3). What A cannot give is
  ownership: nothing says which rules are the action's.
- D is the only column that changes the engine, and the only one that
  weakens the check. Its one gain, effects as data a query can show
  before they apply, is not something any fixture needs.
- No column is all green. B's yellows are typing (an action whose
  payload the cases do not determine) and standing reactions (whether
  they keep a spelled form).

**Bottom line.** B, built from B1 up. It is recommended, not decided:
it rests on H1 (the action is seen in the first round only), and on the
answers to [Q1 to Q7](questions.md).
