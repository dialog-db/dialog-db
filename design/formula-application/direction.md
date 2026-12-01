# Direction

**Decision:** how an application of a formula, constraint or resolver is written in the notation, and whether the engine's relations gain binding-pattern modes. **Decided 2026-12-01: C, spelling only.** The maintainer decided; the coordinating session relayed it. See [Decided](#decided).

**For:** the [problem](../formula-application.md#problem). Its three parts: an application is not mistaken for a concept read, or the difference does not matter; brief without positional parameters becoming the rule; required inputs are said.

**Notation:** examples use `math/sum` as `+` and `math/quotient` as `/`. What the notation spells today was relayed by the coordinating session, not read here: the notation is not in this repository.

**The families:**
- commutative math: `+`, `*`, `and`, `or`;
- non-commutative math: `−`, `/`, `mod`;
- multi-output: `dialog/revision`, `key-part`, `attribute-parts`;
- many-row: `key-part`, `revision-parent`, `tree/span`;
- no `of` subject: `concatenate`, `like`, `not`, the parses, `dialog/position`.

[inventory.md](inventory.md), Q3, has every formula.

| criterion \ approach | **A. Status quo:** one bare subject; the second operand under the empty name `:` | **B. All named:** each cell under its own name | **C. Pack into `of`:** bare parts pack into `of` (one is the value, several a tuple), results named; a nested call in value position supplies `is` | **D. C plus modes:** a concept may require bound parameters, and a formula is a relation with restricted modes | **E. A distinct form:** a form of its own for applying a formula, constraint or resolver |
|---|---|---|---|---|---|
| Reads well: commutative math | `(+ 2 : 3 is: ?f)`; the second operand's role is unnamed | 🟡 `(+ 2 with: 3 is: ?f)`, the spelling the maintainer calls tedious | 🟢 `(+ 2 3 is: ?f)`, or `(= (+ 2 3) ?f)` | 🟢 as C | ? depends on the form chosen |
| Reads well: non-commutative math | 🟡 `(/ ?a : ?b is: ?q)`: the subject is bare, the divisor unnamed | `(/ ?a by: ?b is: ?q)` | 🟡 `(/ ?a ?b is: ?q)`: the subject is position 0, by convention only | 🟡 as C | ? |
| Reads well: multi-output | names every output: `(dialog/revision ?r this: ?t branch: ?b)` | the same as A | 🟡 "a nested call supplies `is`" has no `is` to supply. The nested form does not apply, and each output is named as in A. | 🟡 as C | ? |
| Reads well: many-row | `is:` reads as "the result" while each row has its own | the same as A | 🟡 `(= (key-part ?k) ?p)` reads as one value, but it is N rows | 🟡 as C | ? a distinct form could say "each" |
| Reads well: no `of` subject | 🟡 the bare operand must map to `first`, `text`, `value` or `member` per formula | `(text/concatenate first: ?a second: ?b is: ?t)` | 🟡 the tuple maps to `first`/`second`, `text`/`pattern`, `left`/`right` per formula; `dialog/position`'s three inputs as a tuple are unreadable | 🟡 as C | ? |
| One spelling per meaning | ? whether `:` and the named cell are both accepted | 🟢 one: each cell has one name | 🟡 two for a binary call: one bare operand plus a named rest, or a tuple. A nested call is a third. | 🟡 as C | ? |
| Parseable without the definition | 🟡 which cell `:` names needs the formula's definition; that it is a formula and not a concept read also needs the name table | 🟡 the names say each operand's role. Whether the premise is a formula or a concept read still needs the name table. | 🟡 a nested list in value position could also be a list pattern (`==` takes lists) | 🟡 as C. With modes, whether it is a formula matters less: problem part 1, "or the difference should not matter" | 🟢 the form says it is an application, before any lookup |
| Keeps a backwards mode possible | binds by position and `:`, so any input could be the bound one | 🟢 names say which operand is which, whichever is bound | 🟡 a nested call in value position says "computed from these", one direction | 🟢 the mode is the point: a formula is a relation, and which operands are bound picks its mode | ? depends on whether the form names a result |
| Engine cell renames needed | none | none: the notation's names are the engine's | the tuple `of` is a cell shape the engine does not have. Either ten formulas are renamed, or the notation maps per formula. | as C, plus the three engine changes (claims ledger) | none if the form maps to today's cells |
| Is a cell rename a stored-format change | - | - | 🔴? stored rule bodies hold cell names (fact). A rename likely changes rule identity (open hypothesis), so it needs a migration and a CHANGELOG compatibility entry. | 🔴? as C | - |
| Says which operands must be bound | 🟡 no: a premise looks the same whatever its inputs | 🟡 no | 🟡 no | 🟢 modes say it, for concepts and formulas alike | 🟢 the form can mark the inputs |
| Size | none | notation only | notation, plus a per-formula map or engine cell renames with a migration | the largest: C, plus planner and analysis changes, a plan that may fail per binding pattern, and an error at query time | notation only, ? unless the form needs engine support |

## Notes on the matrix

- **No row separates A from B except reading well.** B is A with every name spelled out. If the only difference is brevity, a criterion may be missing: what a reader needs to know at a glance.
- **D is a different decision.** It changes what the engine answers, not only how a call is spelled. It may belong in a topic of its own, with the spelling decided under today's modes.
- **E has `?` in most rows.** No form has been proposed, so it cannot be judged until one is.

## Decided

**2026-12-01: approach C, as a spelling only.** The maintainer's decision, relayed by the coordinating session.

- **Bare parts are the call's `of`.** One bare part is that value; several are a tuple.
- **The result is always `is:`.** Everything else is named.
- **Nothing in the engine changes.** The notation maps tuple positions onto the engine's existing cell names: `(+ 2 3 is: ?f)` is `math/sum` with `of: 2`, `with: 3`, `is: ?f`. No engine cell is renamed, and nothing stored changes.
- **The exception: equality and range predicates.** `=`, `!=`, `<`, `<=`, `>`, `>=` take two bare operands and no `is:`.
- **A nested call in value position supplies `is`:** `(= (+ 2 3) ?five)`.
- **An attribute read writes its value as `is:`.**
- **When:** built on the notation branch before 0.6. The reason, in the maintainer's words: "None of this has shipped so costs of change are negligible today, they become non negligible as soon as 0.6 ships."

**Not pursued now: D** (binding-pattern modes). In the maintainer's words: "in dialog concepts can't have formulas just attribute lines… all rules also have concepts in the head which means any formula use should operate on things bound in body which is enforced at compile time. This could potentially be loosened but for now I'm hesitant to do so."

**Left open: E** (a distinct form). Neither chosen nor dropped.

**What this decision rests on:**
- The stored-cell-name row no longer blocks: C renames nothing in the engine, so the open identity hypothesis does not bear on it.
- The matrix's 🟡 cells for C stand. Each is now an implementation decision; see the [journal](journal.md)'s agenda.
