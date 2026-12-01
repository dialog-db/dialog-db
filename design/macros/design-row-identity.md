# What a derived row is: tuple or attribute claims

Status: Directing. Nothing is built. The decision is the maintainer's.

## The problem

Two rules of one head, for one entity, told apart by a constant, cross:

```
(rule (thing/label ?x is: ?l display: :tui) (thing/kind ?x is: ?l))
(rule (thing/label ?x is: ?l display: :gui) (xyz.thing/size of: ?x is: ?l ...) (< ?l : 10))
```

`(select (thing/label thing:a is: ?l display: ?d))` answers four rows, not
two; with `display: :tui` it answers `:small` and `3`. Pinned by
`it_selects_one_of_two_rules_for_one_entity_by_a_constant` and
`it_answers_each_of_two_rules_for_one_entity_once`
(`rust/dialog-notation/tests/head_constants.rs`).

The constant is not the cause; it makes the cause visible. Any two
derivations that conclude different values for two fields of one entity
cross, with or without a constant.

## Why it does that

It is a decision of the engine, written down. `notes/attribute-heads.md`:
a rule head is a set of attribute triples, "a rule with several triples
is exactly the set of single-triple rules sharing its body", and
"Cross products are the EAV model, not a bug ... Asserting those two
instances as facts gives the same answer today. A relationship with more
than two parts is an entity; a rule that wants `(group, role)` to stay
paired derives a membership entity carrying both."
`rust/dialog-query/src/rule/deductive/head.rs` builds it: one rule per
head field (an `Origin` over the shared body), joined on `this` by the
concept read.

So the note's central claim, "whatever is true of asserted facts must be
true of derived ones", is what produces the crossing. `thing/label` is
derived under the concept `thing`: its fields are attributes of `?x`, and
`display` is one more attribute of `thing:a`.

The standard Datalog reading is different: `label(x, tui, small)` is one
tuple of a ternary relation, and `display` is part of the row's identity.
The two readings agree whenever one entity has one derivation.

## Approaches

| criterion \ approach | (i) a relation of whole tuples | (ii) the row's entity derived from its fields | (iii) attribute claims grouped per derivation |
|---|---|---|---|
| what a row is | a tuple; set semantics, the standard Datalog reading | an entity whose identity is the tuple's (or its identifying fields'), with attribute claims, one value each | attribute claims of the written entity, each tagged with the derivation it came from |
| storage | not stored: a tuple has no EAV form. Matches the maintainer's 2026-11-18 opinion that queries and getters "derive, and what they derive is not stored" (`design-view-maintenance.md`), and the 2026-11-16 ask for "a relation kind for getters: identity and a name rules and views read, no attributes" | unchanged: EAV facts of a content-derived entity, storable as any fact | unchanged facts, plus a derivation tag no stored fact has |
| identity | the relation's name; a row is its values | the derived entity, `id` of the tuple; the notation already makes one for a query with no entity (`ROW_ENTITY`, the `id` formula, expand/query.rs ~940) | the entity plus a derivation id, which must be stable across re-evaluation |
| the three indexes | do not apply; the engine needs a relation index or a scan of the rules | apply as they do; a read by the written entity (`thing:a`) becomes a read by a field's value, which the VAE index serves | apply, but a join must also match tags |
| cardinality | none: a set of tuples | each field has one value per row entity: cardinality one by construction | as today, per attribute |
| incremental maintenance | a new kind for subscriptions to maintain | unchanged | tags must be maintained and retracted with their derivation |
| derived = asserted (`attribute-heads.md`) | holds for concepts; the new kind is outside it, by design | holds: it is the note's own remedy ("derives a membership entity") | broken: an asserted instance and a derived one of the same concept read differently |
| engine change | large: a relation kind, its planning and maintenance | possibly none: the notation writes the head with an `id` entity. Hypothesis, to test first | large, and in the join itself |
| what the asker writes | as now | as now, if the notation maps the head's entity `?x` to a field and keys the row by the tuple; the asker never sees the derived entity | as now |

(iii) is ruled out on the table's own terms: it keeps the cost of (i) and
breaks the property the engine was built on.

(ii) with the identity taken from the whole tuple is (i)'s semantics in
(ii)'s storage: a set of tuples, each an entity named by its values. That
is the combination I would examine first.

## What would decide it

1. Hypothesis: (ii) needs no engine change. Confirmed if a notation-only
   lowering of the two rules above (head entity `id` of `x`, `display`,
   `is`; `x` a field) answers exactly two rows and the `:tui` ask one;
   refuted if the engine refuses a head entity built by `id` with a
   variable among its parts, or if the read by `thing:a` misses rows.
2. Which fields identify a row. Datalog: all of them. If `is:` is part of
   the identity, two derivations with different values are two rows (set
   semantics), never a conflict; nothing elects between them. Is that
   wanted for derived heads under a declared concept, where today two
   values for a cardinality-one attribute are elected between?
3. Whether this applies to every derived head, or only to heads that are
   not a declared concept's attributes (`thing/label` is derived under
   `thing`; a declared concept's head is stored and competes, per
   2026-11-18). The test above is the first kind.

Open hypotheses go to the ledger when this is decided.
