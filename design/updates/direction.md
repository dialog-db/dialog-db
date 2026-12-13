# Direction: updates

**Decision (open):** how an application declares an action, attaches
what it does, and how both are held, checked and removed. **For:** the
[problem](../updates.md#problem).

Revised 2026-12-13. The maintainer: "I want to be able to decompose so
you can define causes separately from their effects." Decomposition is
now a criterion, the first row. Column E, the status quo decomposed, is
added. "One place per action" became "an effect found from its cause".
Revoking is split into revoking one effect and revoking the cause.

The columns are the approaches in [approaches](approaches.md).

| criterion \ approach | A. Status quo: `command` plus `assert`/`retract` rules premised on it | E. A decomposed: the cause stored, effects named, retraction by pattern | B1. `update` as a prelude macro to `induce` | B. `update`, subject-shaped | C. as B, effects listed after the action | D. rules derive effect records the system applies |
|---|---|---|---|---|---|---|
| decomposition: a cause declared alone, effects attached apart (another document, author, layer or peer), each installed and revoked on its own | 🟡 effects are separate rules already; the cause is not stored, so it cannot stand, travel or be retracted alone | 🟢 the cause is stored data, valid with no effect; each effect a named rule | as E for effects; the cause as A unless E's storage is built too | as B1 | as B1 | as A |
| an effect found from its cause | the trigger index, `dialog.rule/on`, relates each rule to the command it watches; not exposed to a document's query | 🟢 a query over `dialog.rule/on` | as E | as E | as E | 🟡 a deduction has no trigger entry; found by reading bodies |
| revoking one effect | 🔴 `(retract rule:<hash>)`; the hash is not in the document | 🟢 by its stored `:name` (Q7) | as E, with the same storage work | as E | as E | as E for deductions |
| revoking the cause | 🔴 nothing to retract: a claim is not stored | 🟢 retracting the stored `command` makes its effects dormant; reasserting wakes them (Q9) | as A unless E's storage is built | as B1 | as B1 | as A |
| lines and rules, command handling of the layered todo | 48 forms, 142 lines | 🟢 44 forms, 123 lines: the drag's cleanup is 5 rules and 8 lines, not 9 and 27 | 49 forms, 138 lines | 45 forms, 132 lines; 44 and 128 with retraction by pattern | as B | about A's |
| atomicity | every rule on one command fires in the first round of one commit | as A | as A | as A | as A | effects derived in one tick, applied in one commit |
| several effects, assert and retract mixed, in one firing | written out as `induce`; `assert*` and `retract*` do not mix | as A | 🟢 one `update` mixes them | 🟢 as B1 | 🟢 as B1 | `deduce*` over both relations |
| ordering within a document | 🟡 top-level `assert` means a write once or a rule kept, by its premises; F8 open | as A | as A: the macro removes nothing | top-level writes once, if the premised `assert` is retired (Q1); F8 still to fix | as B | as B |
| lifetime of the action's fact | one tick in `channel:`, the first round, never committed (H1) | as A | as A | as A | as A | the effect records live one tick |
| layers | `:in ?layer` on each head; a command in `channel:` | as A; a cause is stored where rules are, and its sends stay in `channel:` | as A | as A | as A | 🟡 a deduced fact is in no layer, so the layer is a field of the record, checked at apply where it is not a constant |
| typing of the payload | `command` declares it | 🟢 `command` declares it; an effect over an undeclared action refused at check, naming `command` (Q3) | as E | as E, with the subject declared | as E | as A for the cause; 🔴 `:is` of an effect record is `any` |
| actions with no natural subject | every action is subjectless; a subject is accepted and misfires (F1(b)) | 🟢 `command` declares a subject or none; a mismatched send or premise refused at check | as A: the subject is the invocation | 🟢 as E | 🟢 as E | as A |
| cases and negation between cases | each rule alone; exclusive cases guard with `unless` | as A | as A | as A | as A | as A |
| chaining and termination | a send from a rule head feeds the next round of the same commit; a cycle is caught at run time after 16 rounds | 🟢 which causes an effect sends is in its head, so a cycle among causes is refused at check (Q4) | as E | as E | as E | 🟡 as A |
| standing reactions to state | the premised `assert` with no command | as A, unchanged | as A | 🟡 the spelled form goes if `update` replaces it (Q1) | as B | 🟡 level-triggered |
| incremental maintenance and subscriptions | `induce` at commit, seeded by the delta | as A; dormancy is read per firing (H10) | as A | as A | as A | 🟡 effect relations re-derived each tick (H9) |
| sync and peers | commands never sync; rules sync; a peer's rule this replica cannot use is quarantined | causes and effect names sync with rules; a peer's effect for a cause retracted here, or not stored here, is dormant and reported; a peer's retraction of a cause makes the effects here dormant | as A for causes | as B1 | as B1 | as A; an effect record this replica cannot type is set aside at apply |
| what is accepted runs | 🔴 F1(b) accepted and misfires; a cycle of sends accepted, fails at commit | 🟢 signature, undeclared cause and cycles refused at check; a send of a retracted cause that reaches a dispatch is set aside and reported | 🟡 as A | 🟢 as E | 🟢 as E | 🔴 effect records checked at apply where not constant |
| cost to build | none | storage of causes and of effect names, a revoke form, dormancy, check-time refusals, retraction by pattern; no new effect form; engine work only if H1 fails | 🟢 prelude rules only (H5 to H7) | B1 plus E's storage and checks, plus the subject in sends | as B | 🔴 a new apply step in the engine |

## Reading the matrix

- Decomposition is something every approach already has for effects,
  because each compiles an effect to its own rule. What no approach has
  today is a cause that is data. That is storage work, and it serves E,
  B1, B and C alike.
- With the cause apart, B1, B and C add one thing over E: several
  effects, assert and retract mixed, in one firing, with the trigger
  written first. Today's `induce` already does it when written out, and
  the layered todo never needs it.
- The measured duplication, the drag's cleanup, goes with retraction by
  pattern in E, without `update`.
- D still costs the engine and the check, and gains nothing decomposition
  needs.
- E's yellow risk is H10: whether dormancy can be checked per firing
  without a cost a subscription sees.

**Bottom line.** E: keep `command` as the declared cause and store it,
keep `assert`/`retract` rules as effects with stored names, make a
retracted cause's effects dormant, and add retraction by pattern. `update`
is not needed for any of it. It stays a cheap macro to add later as a
spelling, if retiring the premised `assert` (Q1) is chosen. This is
recommended, not decided: it rests on H1 and H10, and on the answers to
[Q1 to Q9](questions.md).
