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

Revised a sixth time, 2026-12-14, with the direction
([read and write](read-and-write.md#the-direction-2026-12-14)): F's
column is re-rated whole as the direction, `effect` a macro over
`induce` with `(assert …)` and `(retract …)` in its body and the cause a
claim in the channel. Every F cell was rewritten; the marker that
changed is "cost to build" (🟡 to none: no resolve change for `!`, no
Rust formula, no rename). What is still open inside the cells: Q23,
Q24, Q25, Q26, Q27, Q9. The F cells before this revision are in the
git history of this file. Later the same day the maintainer closed Q23
and Q24 and decided Q25 for now; the cells that named them say so, and
what stays open in them is Q26, Q27 and Q9.

The columns are the approaches in [approaches](approaches.md).

| criterion \ approach | A. Status quo: `command` plus `assert`/`retract` rules premised on it | E. A decomposed: the cause stored, effects named, retraction by pattern | B1. `update` as a prelude macro to `induce` | B. `update`, subject-shaped | C. as B, effects listed after the action | D. rules derive effect records the system applies | F. the direction (2026-12-14): `effect` a prelude macro over `induce`, its writes `(assert …)` and `(retract …)` in its body; the cause a claim in the channel; `!` no rule |
|---|---|---|---|---|---|---|---|
| decomposition: a cause declared alone, effects attached apart (another document, author, layer or peer), each installed and revoked on its own | 🟡 effects are separate rules already; the cause is not stored, so it cannot stand, travel or be retracted alone | 🟢 the cause is stored data, valid with no effect; each effect a named rule | as E for effects; the cause as A unless E's storage is built too | as B1 | as B1 | as A | 🟢 as E: the cause a claim in the channel, declared once; each `effect` its own rule, stored with its name and trigger as facts, from any document, author, layer or peer |
| an effect found from its cause | the trigger index, `dialog.rule/on`, relates each rule to the command it watches; not exposed to a document's query | 🟢 a query over `dialog.rule/on` | as E | as E | as E | 🟡 a deduction has no trigger entry; found by reading bodies | 🟢 as E: the trigger stored as a fact of the effect (`effect/on` recommended, Q26), and in `dialog.rule/on` |
| revoking one effect | 🔴 `(retract rule:<hash>)`; the hash is not in the document | 🟢 by its stored `:name` (Q7) | as E, with the same storage work | as E | as E | as E for deductions | 🟢 an ordinary retraction found by a query on its head signature, narrowed by its `:name` (the maintainer, Q23; `:name` a built-in relation on the effect's entity, R40, Q24); needs E's stored name, a stored head (Q26) and retraction by pattern |
| revoking the cause | 🔴 nothing to retract: a claim is not stored | 🟢 retracting the stored `command` makes its effects dormant; reasserting wakes them (Q9) | as A unless E's storage is built | as B1 | as B1 | as A | 🟢 as E: retracting the cause's claim makes its effects dormant (Q9); needs the claim stored, an open row of NI §5 |
| lines and rules, command handling of the layered todo | 48 forms, 142 lines | 🟢 44 forms, 123 lines: the drag's cleanup is 5 rules and 8 lines, not 9 and 27 | 49 forms, 138 lines | 45 forms, 132 lines; 44 and 128 with retraction by pattern | as B | about A's | 44 forms (18 claims in the channel, 26 `effect`), 131 lines, recounted 2026-12-14; the drag's cleanup 5 effects and 14 lines |
| atomicity | every rule on one command fires in the first round of one commit | as A | as A | as A | as A | effects derived in one tick, applied in one commit | as A; within one effect every read sees the state before its writes, which apply together |
| several effects, assert and retract mixed, in one firing | written out as `induce`; `assert*` and `retract*` do not mix | as A | 🟢 one `update` mixes them | 🟢 as B1 | 🟢 as B1 | `deduce*` over both relations | 🟢 as B1: `(assert …)` and `(retract …)` mix in one effect |
| ordering within a document | 🟡 top-level `assert` means a write once or a rule kept, by its premises; F8 open | as A | as A: the macro removes nothing | top-level writes once, if the premised `assert` is retired (Q1); F8 still to fix | as B | as B | as B: top-level writes once if the premised `assert` is retired (Q1); F8 still to fix |
| lifetime of the action's fact | one tick in `channel:`, the first round, never committed (H1) | as A | as A | as A | as A | the effect records live one tick | as A: a claim in the channel holds one round as a row of `channel:`, never committed; `assert` on a retained claim persists it |
| layers | `:in ?layer` on each head; a command in `channel:` | as A; a cause is stored where rules are, and its sends stay in `channel:` | as A | as A | as A | 🟡 a deduced fact is in no layer, so the layer is a field of the record, checked at apply where it is not a constant | as A: `:in` on an asserted fact as on a head; the channel as a claim's layer is what makes it an instant |
| typing of the payload | `command` declares it | 🟢 `command` declares it; an effect over an undeclared action refused at check, naming `command` (Q3) | as E | as E, with the subject declared | as E | as A for the cause; 🔴 `:is` of an effect record is `any` | 🟢 as E: the claim in the channel declares the payload's types; how it says its attribute and cardinality is open (Q27) |
| actions with no natural subject | every action is subjectless; a subject is accepted and misfires (F1(b)) | 🟢 `command` declares a subject or none; a mismatched send or premise refused at check | as A: the subject is the invocation | 🟢 as E | 🟢 as E | as A | 🟢 as E; an omitted subject derived from the relation's name and value (Q2) |
| cases and negation between cases | each rule alone; exclusive cases guard with `unless` | as A | as A | as A | as A | as A | as A; constants in a head are cases; effects of one relation independent, all that match apply |
| chaining and termination | a send from a rule head feeds the next round of the same commit; a cycle is caught at run time after 16 rounds | as A: the existing bound is the answer (the maintainer, 2026-12-13; Q4, Q14); a runaway rule fails the commit that installs it and is set aside after | as A | as A | as A | 🟡 as A | as A: an asserted instant is seen in the next round; the existing bound (Q14) |
| standing reactions to state | the premised `assert` with no command | as A, unchanged | as A | 🟡 the spelled form goes if `update` replaces it (Q1) | as B | 🟡 level-triggered | 🟢 an effect may be triggered by any relation: a retained claim, a concept holding (the queue), or an instant; one relation in its head (Q21; a head required for now, the maintainer, Q25); persisting is what `assert` on a retained claim does |
| incremental maintenance and subscriptions | `induce` at commit, seeded by the delta | as A; dormancy is read per firing (H10) | as A | as A | as A | 🟡 effect relations re-derived each tick (H9) | as A: effects are inductive rules at commit; an effect whose relation is never asserted is never loaded (`induce.rs` module doc); dormancy as E (H10) |
| sync and peers | commands never sync; rules sync; a peer's rule this replica cannot use is quarantined | causes and effect names sync with rules; a peer's effect for a cause retracted here, or not stored here, is dormant and reported; a peer's retraction of a cause makes the effects here dormant | as A for causes | as B1 | as B1 | as A; an effect record this replica cannot type is set aside at apply | 🟢 as E; `effect` is a rule about syntax, stored and synced as data (R33); an effect on an instant is local, since the instant never replicates; one on a retained claim runs wherever the fact arrives, its audience by a field or a layer (Q20) |
| what is accepted runs | 🔴 F1(b) accepted and misfires; a cycle of sends accepted, fails at commit | 🟢 signature and undeclared cause refused at check; a runaway fails the commit that installs it, where its writer can act; a send of a retracted cause that reaches a dispatch is set aside and reported | 🟡 as A | 🟢 as E | 🟢 as E | 🔴 effect records checked at apply where not constant | 🟢 as E; no `!` rule to check; a claim in the channel the claim form cannot yet carry (Q27) is to be refused at the check until it is supported |
| a write to a concept (a derived relation) | refused at check: a concept has no write side | as A | as A; a later step ([writing through](writing-through.md)): an `update` whose head is the concept, routed in resolve | as B1 | as B1 | 🟡 an effect record names the concept's attribute; nothing defines what it means | as A: a concept has no write side; a concept that reads an instant is just a concept and holds while its premises do |
| cost to build | none | storage of causes and of effect names, a revoke form, dormancy, check-time refusals, retraction by pattern; no new effect form; engine work only if H1 fails | 🟢 prelude rules only (H5 to H7) | B1 plus E's storage and checks, plus the subject in sends | as B | 🔴 a new apply step in the engine | E's storage work (an effect's name stored, retraction by pattern, dormancy); an `effect` macro in the prelude, with no Rust formula; `command` replaced by a claim in the channel, with Q27's changes to the claim form; `Claim::inferred` stops trimming `!`; no command, send or handler renamed |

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
- 2026-12-14: F is now the direction. Its green cells are still mostly
  E's storage work; what F adds over E is a prelude macro, `effect`
  (B's `update` under that word), and the claim in the channel in place
  of `command`. It no longer costs a resolve change: `!` is no rule.
  For the layered todo it stays 44 forms and 131 lines, against E's 123.
  The bullets below describe F as of 2026-12-13 and are kept as history.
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

**Bottom line, 2026-12-14.** The direction: F as re-rated, the
`effect` macro over E's storage work, agreed to by the maintainer as a
whole ("effect as a macro seems visible now and arguably a better
choice", meaning viable), its lines to confirm where he has not spoken
to them. The order of work is the
[migration](migration.md#the-path-under-the-direction-2026-12-14).
The bottom line below is as of 2026-12-13, kept as history.

**Bottom line (2026-12-13).** E: keep `command` as the declared cause and store it,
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
