# Writing through a concept

**2026-12-14: still not part of F.** Under the direction a concept has
no write side, and a concept that reads an instant is just a concept;
`!` is no rule, so the spelling below, a `!` on a concept's relation,
has no meaning. Kept as the record of the agent's extension.

**Revised again 2026-12-13: not part of F.** The maintainer did not
propose a write side for concepts: "I did not mean to imply that every
concept has write either" (maintainer statement). F is effects on
actions, with storing as a claim's built-in effect
([the correction](read-and-write.md#correction-2026-12-13-what-the-maintainer-proposed)).
What follows is the agent's extension, kept as a possible later step
and not recommended now. The text below predates this revision; where
it says "In F", read "in this extension".

Agent's reading, under the one-round formulation (Q18, to confirm):
the extension may need no mechanism of its own. `:todo/status!` would
be a `!` relation with no stored counterpart, which is what a command
is, and its effect writes `:todo/done` into the editing layer. What
would be left to decide is whether the check lets a command share its
name with a concept; nothing in resolve would route a write of a
derived relation.

Revised later on 2026-12-13, after the maintainer answered Q18's core,
"`!` just means assert relation". `(?todo :todo/status! {…})` then
asserts the relation `:todo/status` itself, which is a concept: derived
whenever its conditions hold, with no claim to persist an assertion.
What an assertion of a concept's relation does (refused, or held one
round and triggering the effects defined on it) is open under Q22. The
paragraph above, which read `:todo/status!` as a separate relation, no
longer follows from the answer.

Revised again the same day: every relation asserted with `!` is
declared by a claim (the maintainer: "I think it needs a claim"), and a
concept has none. Q22 now recommends (coordinator, to confirm) that a
`!` on a concept's relation is refused at the check. If that is taken,
this extension has no spelling at all: writing "the status" means
asserting the claims it reads, as F's toggle does with `:todo/done`.

Revised 2026-12-13 for approach F ([read and write](read-and-write.md)).
The first version of this file kept writing through a concept as a
separate, later step, with an `update` whose head was the concept's
relation. In F it is not separate: a write to a concept and a send of a
command are the same thing, a write interpreted by the relation's
effects. What stays later is the work in resolve and the engine that a
write to a concept needs and a send does not.

## The idea

A concept is derived, so a write to it has no meaning today. In F the
author gives it one with an `effect` whose head is the concept's
relation. It is an `INSTEAD OF` trigger ([prior art](prior-art.md)).

Example: the layered todo reads `:todo/status {:done ?done}`, a concept
elected over the shown layers. Writing it means writing `:todo/done`
into the layer edits go to:

```clj
(effect (?todo :todo/status! {:done ?done})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (?todo :todo/done! ?done :in ?layer))
```

A toggle, a check, a top-level form or a handler may then write
`(?todo :todo/status! {:done true})`. A retraction of the status is
interpreted only by an effect whose head is a retraction, `(effect
(?todo :todo/status! (retract _)) …)`, since retracting a derived record
can mean several things: retract `:todo/done` in the editing layer, or
in every shown layer.

## How it uses the same mechanism

- A write to a relation with effects is a row of `channel:` for one
  tick, as a send is, never committed. For a command the row is the
  command's, as today. For a concept it is kept under an attribute the
  concept's name derives, as the prelude derives one for a `(max ?rank)`
  field, so it does not meet the concept's own facts under one attribute
  (`notation-integration.md` §3, A4).
- The effect is an `induce` premised on that row, stored, named and
  revoked as any effect is (Q7).
- A write to a concept with no effect is refused at the check, naming
  `effect`, as a write to a derived relation is refused today.
- A write to a concept from an effect's body is a chained write (Q14):
  it is interpreted in the next round, and it is on the graph the cycle
  check reads.

## What it costs over a send

- Resolve turns a write of a derived relation, top-level, in a body, or
  in a handler, into that channel row. Only resolve knows a relation is
  derived, so this is not prelude work.
- Each concept that can be written has a second definition to keep in
  step with its first.

## Risks

- **Reading back what was written.** In the layered todo, writing
  `{:done true}` into the editing layer reads back false when a higher
  shown layer says false. That is right for this notebook, but it breaks
  PutGet, the lens law that a read after a write gives what was written
  ([read and write](read-and-write.md#e-read-your-write)). The check
  cannot see it: it depends on the data. The check can warn only where
  an effect of a concept writes nothing the concept reads, so the effect
  says so in its `:description`.
- **Hidden effects.** A plain `(?todo :todo/status! {:done true})`
  writes something else, into a layer chosen by data. A reader of the
  write does not see where it lands without the effect. With `!`, it at
  least sees that it is a write.
- **Two writers for one relation.** A peer's document can attach another
  effect to the same concept. Effects add (Q8, Q13), so both apply.
- **Scope creep.** Every concept becomes a candidate for a write path.

**Recommendation (agent's opinion):** in F, build it with the rest of the
surface, after E's storage (steps 1 to 5 of the [migration](migration.md)),
for the one relation an application needs first, the layered todo's
status, with the read-back risk in its description. Outside F, it stays
the later step it was.
