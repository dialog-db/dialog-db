# Later step: writing through a concept

Separate from the rest of this topic, and after it. Nothing here is
needed for actions.

## The idea

An `update` whose head is an ordinary relation, not a `!` action,
defines what a write to that relation means. A concept is derived, so a
write to it has no meaning today. With this step, the author gives it
one. It is an `INSTEAD OF` trigger ([prior art](prior-art.md)).

Example: the layered todo reads `:todo/status {:done ?done}`, a concept
elected over the shown layers. Writing it means writing `:todo/done`
into the layer edits go to:

```clj
(update (assert (?todo :todo/status {:done ?done}))
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/done ?done :in ?layer)))
```

A rule or a top-level form may then write `(assert (?todo :todo/status
{:done true}))`, and the check finds the definition by the relation
and the kind of write. The head names the kind, `(assert …)` or
`(retract …)`, since a retraction of a derived record means something
else. Retracting `:todo/status` might retract `:todo/done` in the
editing layer, or in every shown layer.

## How it would use the same mechanism

- A write to a relation that has such a definition is an action. Its
  relation is the relation's, and the kind of write is part of its name.
  Its payload is the record written, and its subject is the subject
  written.
- So the definition is an `update`, expanded by the same macro to an
  `induce` premised on that action. It is stored and named the same way,
  and revoked by the same form (Q7).
- The check refuses a write to a derived relation that has no such
  definition, as it refuses one today.

## What it would cost

- A write to a derived relation, top-level or in a rule's head, has to
  be turned into the action's send. That is a notation change in
  resolve, not in the prelude, since only resolve knows a relation is
  derived.
- A rule head writing a derived relation is a chained send (Q4). It
  fires in the next round of the commit and joins the action graph that
  the cycle check reads.
- Each derived relation that can be written gains a second definition
  to keep consistent with its first, its reading.

## Risks

- **Reading back what was written.** In the layered todo, writing
  `{:done true}` into the selected layer reads back false when a higher
  shown layer says false. That is right for this notebook, but it breaks
  the law lenses keep, that a read after a write gives what was
  written. The check cannot see it: whether the read gives
  the write back depends on the data at run time. So the definition has
  to say so, in its description.
- **Hidden effects.** A plain `(assert (?todo :todo/status …))` now
  writes something else, into a layer chosen by data. A reader of the
  rule that writes no longer sees where it writes without finding the
  definition.
- **Two writers for one relation.** A peer's document could define a
  write of the same relation differently. Cases add (Q8), so both would
  apply.
- **Scope creep.** Every concept becomes a candidate for a write path.
  Each one is a second definition to maintain.

**Recommendation (opinion):** do not start this until actions are built
through step 3 of the [migration](migration.md). Then build it for one
relation an application needs, with the read-back risk written into its
definition.
