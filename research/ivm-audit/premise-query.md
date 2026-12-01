# A premise query maintained like the rule its body is

## Why it is not restricted today

`Subscription::maintain` (`subscription.rs:1195`) finds the heads a change
touches in one of two ways: through `Application::concept`, which runs the
delta-join discovery over the concept's rules (`affected_entities`), or,
for a query that is not a concept, by taking the changed facts' subjects.
It then re-derives each head through `Application::restrict`.

`PremiseQuery` (`dialog-query/src/query/premises.rs`) implements neither.
So it takes the subjects branch, and the first subject meets the default
`restrict`, `Restriction::Unsupported`: `maintain` answers `Ok(None)` and
the poll recomputes. The subjects branch would be wrong for it anyway:
its body joins entities, so a rename of a company moves the rows of the
people it employs, whose subject is not the company.
(`probe_a_premise_query_joining_two_entities`, five touched commits, five
recomputes.)

## Why not compile it to a rule

"Planning it as the anonymous rule it is" is the obvious change, and it
is not available as stated. A premise query exists to ask what a rule
may not hold: `DeductiveRule` refuses a formula or resolver supplied from
outside the engine (`TypeError::SuppliedInRule`, `dialog-query/src/supplied.rs`),
and `notation/read` and `notation/analyze` are asked in a premise query
alone. A rule also has to be *found*: the discovery resolves rules by
concept through `SelectRules`, from what the layers store, and an
anonymous rule is stored nowhere. So the change takes the rule path
without the rule: the discovery and the restriction are made to work on a
body, which is what they read of a rule in the first place.

## The change

1. **Restriction.** A premise query that names its entity (`this`)
   restricts by pinning that variable: the restricted query seeds each
   evaluation with the variable bound to the entity, and runs a plan of
   the same premises planned with the variable bound (planned once per
   subscription and shared by every restriction of it). Its rows are the
   original query's rows whose `this` is the entity, which is what
   `Restriction::Scoped` promises, and they are the same values, so a
   maintained row and a recomputed one are equal with no `adopt`.
2. **Discovery over a body.** `affected.rs` reads three things of a rule:
   its premises, their inferred types (to plan the sideways join) and the
   head variable (`?this`). A new `Application::body` gives those for a
   query that is a body; `affected_entities` is split so that the closure
   of concepts a body's concept premises reach is resolved and computed
   bottom-up exactly as for a rule's, and the body's own heads are then
   found by the same per-premise delta join (`rule_heads`), with the head
   variable the query's `this`. The elected-attribute widening is
   computed over the body the same way.
3. **What still recomputes.** A premise query with no `this` (its rows
   are all kept under one placeholder entity, `UNKEYED`): there is no
   entity to restrict to. A body holding a resolver premise: a resolver
   reads through the environment (`notation/analyze` selects facts, which
   records demand), and the discovery cannot bind a changed fact into it,
   so it would miss the heads that change; it is refused, as today.
   Recursion anywhere the body reaches: as for a rule, `None`.

## Is it sound

The argument is the one the module docs of `affected.rs` make for a
non-local rule, unchanged: every row a change moves has a derivation on
exactly one side of the change through a premise the changed fact
matches; binding the fact into that premise and joining the rest on that
side finds the row's head; concept premises take their target's affected
heads, computed first. A formula or a comparison reads nothing, so a
change reaches a row only through an attribute or concept premise. The
discovery over-approximates and re-derivation settles each head, so a
head found needlessly costs a restricted evaluation and changes no row.

## What it costs

- A poll that touches the query: the discovery (one sideways join per
  changed fact and premise it matches, plus resolving the reached
  concepts' rules, which the rule cache answers) and one restricted
  evaluation per head, 16 at a time, in place of one whole evaluation.
- Planning the restricted body once per subscription.
- Nothing for any other query: `Application::body` defaults to `None`, and
  the concept path is the same code, the rule's premises handed to it.
