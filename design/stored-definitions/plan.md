# Building stored definitions: the order of work

The design is the guide chapter `guide/src/definitions.md` on
`docs/guide-definitions-v2` and the journal beside this file. This is
the order it is built in. The release it lands in is one breaking
change, so steps need not be compatible with each other, only each
green on its own gates.

Each step is one pull request, a worker's, reviewed before the next
starts. A step names its criterion before it is built: what is true
after it that was not, and the test that says so.

## Engine, against `main`

1. **The layer of a read is in a rule's identity.** Today the same rule
   reading `control:`, any layer, or `memory:` stores three bodies under
   one entity, and installing two stops the rule firing (run,
   2026-12-06). Criterion: the three have three identities; both
   installed, both fire. A fix on its own account, and the ground for a
   layer in the fact pattern.
2. **A type is stored by its name.** Typed variables and the `type`
   constraint write the wire name of a type, not the bit mask of the
   query's lattice. Criterion: a stored body holds no `bits`; reordering
   the lattice's bits changes no identity.
3. **A head is a set of writes.** One body; each write its own entity,
   relation, value and, for an inductive rule, polarity. A deductive
   head may conclude of several entities; an inductive rule may assert
   and retract. This is the new body format, and the primitive forms
   `deduce` and `induce` are its spelling. Criterion: the toggle with an
   explicit retraction is one stored rule; a rule concluding of two
   entities evaluates its body once.
4. **One read for stored and deduced.** A deduced row carries a layer
   (the one its write spells, else inferred from what it cites) and
   says it was deduced; an attribute read sees deduced facts as a
   concept read does; a read narrowed to a layer honours it for deduced
   rows; a read may ask for, or filter on, whether a fact was deduced.
   Criterion: the five runs of `scratch_whatif_tests.rs` W5 and
   `scratch_stored_deduced_tests.rs` q7, with the answers the design
   gives.
5. **Picking and retracting within a cell.** `max` and `min` beside
   one and many in the read's stored form (they exist as `pick`); a
   retraction that names no value, of the winner or of every claim.
   Criterion: the runs of `scratch_mixed_type_tests.rs` m3b without a
   rule that reads the value first.
6. **Aggregation in a stored deductive rule.** Lift
   `ReduceInOpenRule`; an aggregator on a concluded value, the write's
   other terms being the group. Open before it starts: where a computed
   value belongs now that a read does not default to written facts.
   Criterion: a count for each list, maintained under a subscription.
7. **The identity of a body is checked where it arrives.** A check on
   pull and on every other way in, then the check at load goes. Paths
   listed in the chapter's warts. Criterion: a test for each path; a
   scenario for cold hydration in `dialog-perf`, gated.
8. **The relations over syntax are renamed and give forms.**
   `notation/read` and `notation/analyze` become `syntax/read` and
   `syntax/analyze`; the cell `tree` becomes `form` and holds the form
   as the notation's own data; `start-character` and `end-character`
   become `start-column` and `end-column`.

## Notation, against the notation branch

9. **The agreed fact spelling and `claim`.** `(subject :relation
   value)`, a fact of several relations, `claim` as a base form.
10. **The primitive forms, read and printed.** `deduce`, `induce`, the
    fact pattern, formulas, constraints, resolvers: matched
    exhaustively against the engine's body types, with a test that
    fails when a variant has no spelling.
11. **The written forms.** `concept`, `view`, `assert`, `retract` and
    their starred forms as rules about syntax over 10.
12. **Resolving, and the source map.** Short names to attributes;
    each use recorded with the hash it referred to and the name it
    had; the source map stored beside the definition and never hashed.
13. **Names as roots.** A definition acts only while a name reaches
    it; moving a name writes no retraction. Built on the naming design
    (`design-binding.md`).
14. **The phase relations.** `syntax/expand`, `syntax/expand-once`,
    `definition/resolve`, `definition/canonical`, `definition/shown`.
15. **Stored macros**, so a fold can be checked later.

## Not in this plan

Explaining a result (what ran, why a fact holds, why not); masking a
deduced conclusion in a what-if; a stored `select`; views of lists
beyond what 6 gives.

## Open, and which step each blocks

- The layer inferred when premises lie in several layers (4).
- Where a computed value belongs (6).
- The spelling of a keyed collection (10).
- Whether `assert head :name … premises…` is the written form (11).
- How a relation reads names when a resolver may read
  content-addressed storage only (14).
