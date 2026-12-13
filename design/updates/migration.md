# Migration sketch

Revised 2026-12-13 for the recommendation E: causes declared apart from
their effects. In order. Each step lands alone, keeps every test green,
and is useful without the next. The first draft's step "an `update`
macro first" moved to the end, as optional.

## 1. Retraction by pattern: prelude, or compile

- `(retract (s :a _))`, and the same in `retract*`, retracts every value
  of the attribute, and nothing where there is none.
- In the prelude: one rule about syntax for each pattern, concluding
  one `(syntax (induce …))` member per pattern, each reading its fact
  with a fresh variable for `_` and retracting it. A `retract*` of three
  patterns yields three forms. It needs a syntax test for `_` (H7).
  Without one, it is a change in compile.
- Port the drag's cleanup to it: 9 rules and 27 lines become 5 and 8
  ([approaches](approaches.md), E).
- Tests: the cleanup on drag end, on drop and on `:page/begun!`, with
  one, both or neither fact present, through `tests/layered_todo.rs`.

## 2. An effect's name is stored and revocable: notation and repository

- Store `:name` beside an `induce` the notation installs:
  `<rule> dialog.rule/name <name>`, many-valued, outside the rule's
  identity, synced with the other `dialog.rule/*` facts. `assert`,
  `retract`, `assert*`, `retract*` and `induce` all take `:name` today.
- A revocation form (Q7), resolved at apply time into one
  `Step::Unrule` for each rule holding the name. It is refused when none
  does.
- A query a document can write from a cause to its effects, over
  `dialog.rule/on`.
- Tests as a peer, per `design-principles.md`: a peer's name fact on a
  rule this replica cannot use leaves that rule quarantined as before. A
  peer's revocation removes the effect here, and what it wrote stays.
  Storage tests run on the filesystem provider as well as the volatile
  one.

## 3. The cause is stored: notation and repository

- Store a `command` declaration on the branch, as rules are stored, and
  sync it. It is valid with no effect.
- This settles, for commands, the open row in
  `design/notation-integration.md` §5: "Decide whether claims are to be
  stored and synced." Once claims are synced, the set-aside half of that
  row is owed for commands.
- A peer's declaration that does not decode is set aside and reported,
  and every other cause and effect answers as before.

## 4. Dormancy: repository

- An effect whose cause is retracted, or not stored on this replica,
  does not fire, and is reported where a query can ask why, beside
  `dialog.rule/quarantined`. Reasserting the cause wakes it (Q9).
- A send of a retracted cause that reaches a dispatch writes nothing,
  and is set aside and reported.
- H10: the dormancy check runs per firing at a cost a subscription does
  not see. Measure it with the perf gate's existing scenarios before
  building more on it.
- Tests as a peer: a peer retracts a cause, and the effects here go
  dormant while unrelated rules answer as before. It reasserts the cause
  and they fire again. A peer's effect for a cause this replica never
  stored is dormant and reported.

## 5. The cause's contract at the check: notation

- An effect over an undeclared cause is refused, naming `command` (Q3).
- The subject: `command` declares one or none (Q2). A send or an
  effect's premise that does not match is refused with a specific
  variant. This fixes F1(b). Making the subject the thing acted on,
  rather than the invocation, is the prelude-or-engine choice in
  [approaches](approaches.md), B1.
- A cycle among causes, an effect that sends its own cause directly or
  through others, is refused at check, naming the causes on it (Q4).
- A send of a cause with no effect is accepted and writes nothing. The
  warning the older pipeline gave, "no rule reads this command" (port
  findings F2 and F3), stays a warning, not a refusal: the cause may be
  in one document and its effects in others.

## 6. Engine work, only if needed

- **H1 fails.** If an effect can be re-evaluated in a later round of
  the same commit while its action is still visible, restrict a channel
  row to the first round of its dispatch.
- **Inline chaining** (Q4, if before-state is chosen): expand a sent
  action's effects in the same round.

## 7. Optional: `update` as a spelling

The prelude rules in [approaches](approaches.md), B1, and nothing else.
Take this only if the premised top-level `assert` is retired (Q1), and
effects then need a form of their own. F8 is fixed on the top-level
write path either way.

## Not on this path

D, and the later step of writing through a concept
([writing through](writing-through.md)).
