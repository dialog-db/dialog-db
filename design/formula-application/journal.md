# Journal

## Reflective inquiry

|  | Understanding | Activity |
|---|---|---|
| **Status** | What do we know? <br>Every formula, constraint and resolver, and their cells, rows and binding behaviour ([inventory](inventory.md)). <br>No concept requires a bound parameter. <br>No formula runs backwards. <br>Stored rule bodies hold cell names. <br>**Decided:** C, as a spelling the notation maps onto today's cells. | Where are we at? <br>**Designing.** The direction is decided ([direction.md](direction.md#decided)). <br>To be built on the notation branch before 0.6. |
| **Agenda** | What do we need to know? <br>The implementation decisions C leaves open, starting with the four below. | Where are we going? <br>One `design-<decision>.md` per open decision, each read with the maintainer before the notation branch builds it. |

## 2026-12-01, Directing: the topic opened from the inventory

**Asked.** No sitting with the maintainer yet. The coordinating session relayed:
- the problem in the maintainer's words (three parts);
- five approaches to compare;
- the criteria to judge them by;
- "leave the decision blank".

**Learned.** From the inventory of the engine's registry:
- "One bare part is `of`" fits the engine's math, `length`, the case changes and the `dialog/*` decompositions.
- Ten formulas have no `of` cell, and seven have no `is`.
- No concept has a mode that requires a bound parameter: every rule is planned with nothing bound, or refused.
- Stored rule bodies hold formula cell names, so renaming a cell is likely a stored-format change (the identity hypothesis is open).

**Decided.** Nothing. The matrix's decision cell is blank on purpose. Two observations go to the next sitting:
- A and B are separated only by reading well.
- D changes the engine's semantics, not only the spelling, and may need its own topic.

## 2026-12-01, Directing to Designing: C, as a spelling only

**Asked.** The maintainer decided, relayed by the coordinating session. The decision, with the maintainer's words quoted, is in [direction.md](direction.md#decided).

**Learned.**
- Mapping tuple positions onto the engine's existing cell names keeps C's brevity without its cost: no engine cell is renamed, and nothing stored changes.
- So the open hypothesis on rule identity no longer bears on this decision.
- D is not pursued. The maintainer's reason: a concept's body holds only attribute lines, a rule's head is a concept, and the compiler already requires every formula input to be bound in the body. Loosening that is possible but not wanted now.

**Decided.**
- C, spelling only, built on the notation branch before 0.6, while respelling costs nothing.
- D not pursued now.
- E left open.

The decision rests on the maintainer's opinion about the cost of change before and after 0.6 (ledger), and on no open hypothesis.

**Open for Designing.** These are the 🟡 cells of C that the decision leaves as implementation decisions, each needing its own matrix:
1. **Non-commutative calls** (`−`, `/`, `mod`). The subject is tuple position 0 by convention. The question is whether `(/ ?a by: ?b is: ?q)` is also accepted, or refused, since "one spelling per meaning" is a row the matrix kept.
2. **Formulas without an `of` cell.** `concatenate`, `like`, `not`, `text/from`, the parses and `dialog/position` need a per-formula map from tuple position to cell. The map belongs to the notation, and each formula's order has to be chosen.
3. **Multi-output and many-row formulas.** For `dialog/revision`, `key-part` and `revision-parent`, "the result is always `is:`" has no `is`. Their outputs stay named, and a nested call cannot supply them. The question is whether a nested call of a many-row formula is allowed, given that it reads as one value.
4. **Nested lists.** A nested call in value position against a list pattern, which `==` accepts: how the parser tells them apart.
