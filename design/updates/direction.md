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
The table was not recomputed. These cells predate the correction:

- F's header, and the row "a write to a concept": a concept has no write
  side in F; that row's F cell describes the agent's extension
  ([writing through](writing-through.md)).
- "chaining and termination", E to C and F: the cycle refusal at the
  check is withdrawn; the existing bound, `MAX_ROUNDS`, is the answer
  (the maintainer; Q14).
- "standing reactions to state", F: an effect may be triggered by any
  relation, stored state included (the queue), not only by writes of a
  claim.
- "sync and peers", F: an effect triggered by a `!` relation reacts only
  where the write is made; one triggered by a stored relation reacts to
  a peer's writes (Q16, closed).
- "cost to build", F: under the one-round formulation (Q18), the 27
  declarations named with `!` keep their names, and `!` is not a write
  mode in resolve; the cycle check and writing through a concept drop
  out.

The columns are the approaches in [approaches](approaches.md).

| criterion \ approach | A. Status quo: `command` plus `assert`/`retract` rules premised on it | E. A decomposed: the cause stored, effects named, retraction by pattern | B1. `update` as a prelude macro to `induce` | B. `update`, subject-shaped | C. as B, effects listed after the action | D. rules derive effect records the system applies | F. a read and a write definition per relation: `concept` reads, `effect` interprets a write, `!` marks writes |
|---|---|---|---|---|---|---|---|
| decomposition: a cause declared alone, effects attached apart (another document, author, layer or peer), each installed and revoked on its own | 🟡 effects are separate rules already; the cause is not stored, so it cannot stand, travel or be retracted alone | 🟢 the cause is stored data, valid with no effect; each effect a named rule | as E for effects; the cause as A unless E's storage is built too | as B1 | as B1 | as A | 🟢 as E: the relation declared once by `claim` or `command`, stored; each `effect` its own named rule, from any document, author, layer or peer |
| an effect found from its cause | the trigger index, `dialog.rule/on`, relates each rule to the command it watches; not exposed to a document's query | 🟢 a query over `dialog.rule/on` | as E | as E | as E | 🟡 a deduction has no trigger entry; found by reading bodies | 🟢 as E: an effect's trigger is its head's relation, in `dialog.rule/on` |
| revoking one effect | 🔴 `(retract rule:<hash>)`; the hash is not in the document | 🟢 by its stored `:name` (Q7) | as E, with the same storage work | as E | as E | as E for deductions | 🟢 as E, the same storage work; spelling open (Q7) |
| revoking the cause | 🔴 nothing to retract: a claim is not stored | 🟢 retracting the stored `command` makes its effects dormant; reasserting wakes them (Q9) | as A unless E's storage is built | as B1 | as B1 | as A | 🟢 as E: retracting a relation's declaration makes its effects dormant |
| lines and rules, command handling of the layered todo | 48 forms, 142 lines | 🟢 44 forms, 123 lines: the drag's cleanup is 5 rules and 8 lines, not 9 and 27 | 49 forms, 138 lines | 45 forms, 132 lines; 44 and 128 with retraction by pattern | as B | about A's | 44 forms, 131 lines; the drag's cleanup 5 effects and 14 lines |
| atomicity | every rule on one command fires in the first round of one commit | as A | as A | as A | as A | effects derived in one tick, applied in one commit | as A; within one effect every read sees the state before its writes, which apply together |
| several effects, assert and retract mixed, in one firing | written out as `induce`; `assert*` and `retract*` do not mix | as A | 🟢 one `update` mixes them | 🟢 as B1 | 🟢 as B1 | `deduce*` over both relations | 🟢 one effect mixes `!` writes that assert and `!` writes whose value is wrapped in `(retract …)` |
| ordering within a document | 🟡 top-level `assert` means a write once or a rule kept, by its premises; F8 open | as A | as A: the macro removes nothing | top-level writes once, if the premised `assert` is retired (Q1); F8 still to fix | as B | as B | as B: top-level writes once if the premised `assert` is retired (Q1); F8 still to fix |
| lifetime of the action's fact | one tick in `channel:`, the first round, never committed (H1) | as A | as A | as A | as A | the effect records live one tick | as A: a write of a command, or of a concept, is a row of `channel:` for one tick, never committed |
| layers | `:in ?layer` on each head; a command in `channel:` | as A; a cause is stored where rules are, and its sends stay in `channel:` | as A | as A | as A | 🟡 a deduced fact is in no layer, so the layer is a field of the record, checked at apply where it is not a constant | `:in` on a `!` write as on a head; a write to a relation with no storage takes `:in` only where its effect's head names one |
| typing of the payload | `command` declares it | 🟢 `command` declares it; an effect over an undeclared action refused at check, naming `command` (Q3) | as E | as E, with the subject declared | as E | as A for the cause; 🔴 `:is` of an effect record is `any` | 🟢 as E; every `!` write typed against the relation's claim, command or concept |
| actions with no natural subject | every action is subjectless; a subject is accepted and misfires (F1(b)) | 🟢 `command` declares a subject or none; a mismatched send or premise refused at check | as A: the subject is the invocation | 🟢 as E | 🟢 as E | as A | 🟢 as E |
| cases and negation between cases | each rule alone; exclusive cases guard with `unless` | as A | as A | as A | as A | as A | as A; constants in a head are cases; effects of one relation independent, all that match apply |
| chaining and termination | a send from a rule head feeds the next round of the same commit; a cycle is caught at run time after 16 rounds | 🟢 which causes an effect sends is in its head, so a cycle among causes is refused at check (Q4) | as E | as E | as E | 🟡 as A | 🟢 a `!` write to a relation with effects is interpreted in the next round; self-writes the same rule; a cycle among relations refused at check (Q14) |
| standing reactions to state | the premised `assert` with no command | as A, unchanged | as A | 🟡 the spelled form goes if `update` replaces it (Q1) | as B | 🟡 level-triggered | 🟢 an effect on a claim is one: a claim's fact is always persisted after its round, effects react in addition (Q13); a reaction to a join is one effect per premise, or stays `induce` |
| incremental maintenance and subscriptions | `induce` at commit, seeded by the delta | as A; dormancy is read per firing (H10) | as A | as A | as A | 🟡 effect relations re-derived each tick (H9) | as A: effects are inductive rules at commit; no deduction added; dormancy as E (H10) |
| sync and peers | commands never sync; rules sync; a peer's rule this replica cannot use is quarantined | causes and effect names sync with rules; a peer's effect for a cause retracted here, or not stored here, is dormant and reported; a peer's retraction of a cause makes the effects here dormant | as A for causes | as B1 | as B1 | as A; an effect record this replica cannot type is set aside at apply | as E; an effect on a claim also fires on a peer's writes as they enter the branch, as standing reactions do today (Q16) |
| what is accepted runs | 🔴 F1(b) accepted and misfires; a cycle of sends accepted, fails at commit | 🟢 signature, undeclared cause and cycles refused at check; a send of a retracted cause that reaches a dispatch is set aside and reported | 🟡 as A | 🟢 as E | 🟢 as E | 🔴 effect records checked at apply where not constant | 🟢 as E, and a write to a relation with no write side, a read of a command, a handler without `!` refused at check; read-back (lens laws) not checked, by design |
| a write to a concept (a derived relation) | refused at check: a concept has no write side | as A | as A; a later step ([writing through](writing-through.md)): an `update` whose head is the concept, routed in resolve | as B1 | as B1 | 🟡 an effect record names the concept's attribute; nothing defines what it means | 🟢 the same mechanism as a send: the concept's `effect` interprets it; read-back need not hold (lens laws, not checked) |
| cost to build | none | storage of causes and of effect names, a revoke form, dormancy, check-time refusals, retraction by pattern; no new effect form; engine work only if H1 fails | 🟢 prelude rules only (H5 to H7) | B1 plus E's storage and checks, plus the subject in sends | as B | 🔴 a new apply step in the engine | 🟡 E's storage and checks; resolve reads `!` as a write mode (names, sends, handlers); an `effect` macro; 27 declarations renamed and 10 commands' sends given `!`; writing through a concept (a channel row per write, in resolve) last |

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
  dormancy are E's storage work, which F reuses whole. F's own are three:
  one notation for a write (a send, a handler, an effect's head and its
  body's writes), a write to a concept given a meaning by the same
  mechanism, and standing reactions as effects on claims. For the layered
  todo it is B's size, 131 lines against E's 123. Its cost over E is the
  surface: `!` as a write mode in resolve, a rename of 27 declarations,
  and a form; and its open points are Q10 to Q16.
- So F is E's storage work plus a different surface, not an alternative
  to it. The column that would compete with F is B, and F replaces B: it
  is B with writes marked by `!` and generalised to every relation.

**Bottom line.** E: keep `command` as the declared cause and store it,
keep `assert`/`retract` rules as effects with stored names, make a
retracted cause's effects dormant, and add retraction by pattern. `update`
is not needed for any of it. This is recommended, not decided: it rests
on H1 and H10, and on the answers to [Q1 to Q9](questions.md).

F is the surface to put on E, if one is put on it: in place of B's
`update` as the optional later step, with Q10 (`!` as a mode) answered
first. Building E first loses nothing F needs. Whether F's surface is
taken is the maintainer's call, on Q10 to Q16.
