# Direction: updates

**Decision (open):** how an application declares an action, attaches
what it does, and how both are held, checked and removed. **For:** the
[problem](../updates.md#problem).

Revised 2026-12-13. The maintainer: "I want to be able to decompose so
you can define causes separately from their effects." Decomposition is
now a criterion, the first row. Column E, the status quo decomposed, is
added. "One place per action" became "an effect found from its cause".
Revoking is split into revoking one effect and revoking the cause.

Revised again the same day: column F, the maintainer's idea that every
relation has a read definition (`concept`, or storage for a claim) and a
write definition (an effect, or storing for a claim), with `!` marking a
write ([read and write](read-and-write.md)). One row is added for it, a
write to a concept, which no other column gives a meaning.

Revised a third time the same day, after the maintainer corrected F's
scope: he proposed effects on actions, with storing as a claim's
built-in effect, not a read and a write definition for every relation
([the correction](read-and-write.md#correction-2026-12-13-what-the-maintainer-proposed)).
The table was not recomputed then; a list of the cells that predated
the correction stood here.

Revised a fourth time the same day, after the maintainer answered the
core of Q18: "`!` just means assert relation and when claim is asserted
builtin effect persists it". The cells that list named are re-rated in
the table: F's header; "a write to a concept" (F); "chaining and
termination" (E, B1, B, C and F: the cycle refusal is withdrawn and the
existing `MAX_ROUNDS` bound is the answer, Q14); "lifetime of the
action's fact" (F); "typing of the payload" (F); "standing reactions to
state" (F); "sync and peers" (F); "what is accepted runs" (E and F);
"cost to build" (F). What is still open inside them is said in the
cells: the form that declares a payload's types once `command` goes as
a separate kind, and whether a declaration names the relation with or
without `!` (Q18's remaining part); whether `!` on a relation with
neither a claim nor an effect is refused (Q22); and how a removal is
spelled (Q12).

Revised a fifth time the same day, after the maintainer answered Q18's
remaining part ("claim could absorb it instead and ! will signal it's
not retained"). Re-rated in F: "typing of the payload" (every `!`
assertion is typed against a claim), "what is accepted runs" (Q22
narrowed to a `!` on a concept's relation), "lines and rules" (recounted:
unchanged, 44 forms and 131 lines, 18 of them `claim`s), "decomposition"
(the relation is declared by a claim), and "cost to build" (no new
declaring form, no rename of the 27, the 10 gain `!`). Still open in
them: confirming the spelling of a not-retained claim (Q18), Q22, Q12.

The columns are the approaches in [approaches](approaches.md).

| criterion \ approach | A. Status quo: `command` plus `assert`/`retract` rules premised on it | E. A decomposed: the cause stored, effects named, retraction by pattern | B1. `update` as a prelude macro to `induce` | B. `update`, subject-shaped | C. as B, effects listed after the action | D. rules derive effect records the system applies | F. effects on actions: `(s :r! v)` asserts `:r` for one round, a claim's built-in effect persists it, an `effect` reacts to any relation |
|---|---|---|---|---|---|---|---|
| decomposition: a cause declared alone, effects attached apart (another document, author, layer or peer), each installed and revoked on its own | 🟡 effects are separate rules already; the cause is not stored, so it cannot stand, travel or be retracted alone | 🟢 the cause is stored data, valid with no effect; each effect a named rule | as E for effects; the cause as A unless E's storage is built too | as B1 | as B1 | as A | 🟢 as E: the relation declared once by a `claim` (named with `!` when not retained), stored; each `effect` its own named rule, from any document, author, layer or peer |
| an effect found from its cause | the trigger index, `dialog.rule/on`, relates each rule to the command it watches; not exposed to a document's query | 🟢 a query over `dialog.rule/on` | as E | as E | as E | 🟡 a deduction has no trigger entry; found by reading bodies | 🟢 as E: an effect's trigger is its head's relation, in `dialog.rule/on` |
| revoking one effect | 🔴 `(retract rule:<hash>)`; the hash is not in the document | 🟢 by its stored `:name` (Q7) | as E, with the same storage work | as E | as E | as E for deductions | 🟢 as E, the same storage work; spelling open (Q7) |
| revoking the cause | 🔴 nothing to retract: a claim is not stored | 🟢 retracting the stored `command` makes its effects dormant; reasserting wakes them (Q9) | as A unless E's storage is built | as B1 | as B1 | as A | 🟢 as E: retracting a relation's declaration makes its effects dormant |
| lines and rules, command handling of the layered todo | 48 forms, 142 lines | 🟢 44 forms, 123 lines: the drag's cleanup is 5 rules and 8 lines, not 9 and 27 | 49 forms, 138 lines | 45 forms, 132 lines; 44 and 128 with retraction by pattern | as B | about A's | 44 forms (18 `claim`, 26 `effect`), 131 lines, recounted after Q18; the drag's cleanup 5 effects and 14 lines |
| atomicity | every rule on one command fires in the first round of one commit | as A | as A | as A | as A | effects derived in one tick, applied in one commit | as A; within one effect every read sees the state before its writes, which apply together |
| several effects, assert and retract mixed, in one firing | written out as `induce`; `assert*` and `retract*` do not mix | as A | 🟢 one `update` mixes them | 🟢 as B1 | 🟢 as B1 | `deduce*` over both relations | 🟢 one effect mixes `!` writes that assert and `!` writes whose value is wrapped in `(retract …)` |
| ordering within a document | 🟡 top-level `assert` means a write once or a rule kept, by its premises; F8 open | as A | as A: the macro removes nothing | top-level writes once, if the premised `assert` is retired (Q1); F8 still to fix | as B | as B | as B: top-level writes once if the premised `assert` is retired (Q1); F8 still to fix |
| lifetime of the action's fact | one tick in `channel:`, the first round, never committed (H1) | as A | as A | as A | as A | the effect records live one tick | as A: an assertion with `!` holds one round as a row of `channel:`, never committed; for a claim, its built-in effect persists the fact |
| layers | `:in ?layer` on each head; a command in `channel:` | as A; a cause is stored where rules are, and its sends stay in `channel:` | as A | as A | as A | 🟡 a deduced fact is in no layer, so the layer is a field of the record, checked at apply where it is not a constant | `:in` on a `!` write as on a head; a write to a relation with no storage takes `:in` only where its effect's head names one |
| typing of the payload | `command` declares it | 🟢 `command` declares it; an effect over an undeclared action refused at check, naming `command` (Q3) | as E | as E, with the subject declared | as E | as A for the cause; 🔴 `:is` of an effect record is `any` | 🟢 as E; every `!` assertion typed against its relation's claim, retained or not (the maintainer: "Without a claim shape / type will be ambiguous for the effect so I think it needs a claim") |
| actions with no natural subject | every action is subjectless; a subject is accepted and misfires (F1(b)) | 🟢 `command` declares a subject or none; a mismatched send or premise refused at check | as A: the subject is the invocation | 🟢 as E | 🟢 as E | as A | 🟢 as E |
| cases and negation between cases | each rule alone; exclusive cases guard with `unless` | as A | as A | as A | as A | as A | as A; constants in a head are cases; effects of one relation independent, all that match apply |
| chaining and termination | a send from a rule head feeds the next round of the same commit; a cycle is caught at run time after 16 rounds | as A: the existing bound is the answer (the maintainer, 2026-12-13; Q4, Q14); a runaway rule fails the commit that installs it and is set aside after | as A | as A | as A | 🟡 as A | as A: a `!` assertion is seen in the next round, self-writes the same rule; the existing bound (Q14) |
| standing reactions to state | the premised `assert` with no command | as A, unchanged | as A | 🟡 the spelled form goes if `update` replaces it (Q1) | as B | 🟡 level-triggered | 🟢 an effect may be triggered by any relation: a claim or a concept holding (the queue), or a `!` assertion; a claim's storing is its built-in effect, which effects never replace (Q13); a circumstance of several conditions is a concept, or the trigger lists several (Q21) |
| incremental maintenance and subscriptions | `induce` at commit, seeded by the delta | as A; dormancy is read per firing (H10) | as A | as A | as A | 🟡 effect relations re-derived each tick (H9) | as A: effects are inductive rules at commit; no deduction added; dormancy as E (H10) |
| sync and peers | commands never sync; rules sync; a peer's rule this replica cannot use is quarantined | causes and effect names sync with rules; a peer's effect for a cause retracted here, or not stored here, is dormant and reported; a peer's retraction of a cause makes the effects here dormant | as A for causes | as B1 | as B1 | as A; an effect record this replica cannot type is set aside at apply | 🟢 as E; an effect triggered by a `!` assertion is local, since the assertion never syncs; one triggered by a stored relation fires on a peer's writes at the next local commit, its audience named by a field or a layer (Q16) |
| what is accepted runs | 🔴 F1(b) accepted and misfires; a cycle of sends accepted, fails at commit | 🟢 signature and undeclared cause refused at check; a runaway fails the commit that installs it, where its writer can act; a send of a retracted cause that reaches a dispatch is set aside and reported | 🟡 as A | 🟢 as E | 🟢 as E | 🔴 effect records checked at apply where not constant | 🟢 as E, and a handler without `!`, a `!` on an undeclared relation, and a mention of a not-retained relation without `!` refused at check; a `!` on a concept's relation refused (recommended, Q22) |
| a write to a concept (a derived relation) | refused at check: a concept has no write side | as A | as A; a later step ([writing through](writing-through.md)): an `update` whose head is the concept, routed in resolve | as B1 | as B1 | 🟡 an effect record names the concept's attribute; nothing defines what it means | as A: a concept has no write side in F (the maintainer, 2026-12-13); a concept derives whenever its conditions hold, so "once" does not apply to it; what a `!` on a concept's relation does is part of Q22 |
| cost to build | none | storage of causes and of effect names, a revoke form, dormancy, check-time refusals, retraction by pattern; no new effect form; engine work only if H1 fails | 🟢 prelude rules only (H5 to H7) | B1 plus E's storage and checks, plus the subject in sends | as B | 🔴 a new apply step in the engine | 🟡 E's storage and checks; resolve reads `!` on a mention as an assertion and on a claim's name as "not retained"; an `effect` macro; `command` removed, its 27 `!`-named declarations becoming claims with their names, the 10 others gaining `!` in declaration and sends; no cycle check, no writing through a concept |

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
- F's green cells are mostly E's: decomposition, finding, revoking and
  dormancy are E's storage work, which F reuses whole. F's own, as
  corrected and re-rated on 2026-12-13, are three: one notation for an
  assertion, `(s :r! v)` (a send, a handler, an effect's head and its
  body's assertions; a claim's built-in effect persists it); effects
  triggered by any relation, stored state included (the queue); and who
  reacts said by the relation (a `!` assertion is local, a stored
  relation names its audience). For the layered todo it is B's size, 131
  lines against E's 123. Its cost over E is the surface: `!` as an
  assertion in resolve, a form, and `claim` absorbing `command` (a `!`
  on the declared name for "not retained", the maintainer's answer to
  Q18); its open points are Q8, Q11, Q12, Q13, Q15, Q19, Q20, Q22 and
  confirming Q18's spelling.
- So F is E's storage work plus a different surface, not an alternative
  to it. The column that would compete with F is B, and F replaces B: it
  is B with assertions marked by `!`. (Until 2026-12-13 this said
  "generalised to every relation"; the maintainer did not propose that.)

**Bottom line.** E: keep `command` as the declared cause and store it,
keep `assert`/`retract` rules as effects with stored names, make a
retracted cause's effects dormant, and add retraction by pattern. `update`
is not needed for any of it. This is recommended, not decided: it rests
on H1 and H10, and on the answers to [Q1 to Q9](questions.md).

F is the surface to put on E, if one is put on it: in place of B's
`update` as the optional later step, with Q10 (`!` as a mode) answered
first. Building E first loses nothing F needs. Whether F's surface is
taken is the maintainer's call, on Q10 to Q16. (Revised 2026-12-13:
Q10 is closed and Q18's core answered, `!` asserts the relation; what
F's surface still waits on is Q18's remaining part, then Q22, Q11 and
Q12. Revised again: Q18 is answered, a `claim` named with `!` declares
a relation that is not retained; what waits now is confirming that
spelling, then Q22, Q8, Q11 and Q12.)
