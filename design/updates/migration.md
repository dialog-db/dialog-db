# Migration sketch

Revised 2026-12-13 for the recommendation E: causes declared apart from
their effects. In order. Each step lands alone, keeps every test green,
and is useful without the next. The first draft's step "an `update`
macro first" moved to the end, as optional. Step 8, added the same day,
is approach F's surface over E's steps; steps 1 to 5 are common to E and
F, and step 1 is the smallest first step for both.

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
  (Withdrawn 2026-12-13: the existing `MAX_ROUNDS` bound is the answer,
  the maintainer's; Q14.)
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
write path either way. If F is chosen, step 8 takes this one's place:
`effect` is the same macro with writes marked by `!`.

## 8. If F is chosen: its surface, over E

*Predates the 2026-12-13 correction of F's scope*
([read and write](read-and-write.md#correction-2026-12-13-what-the-maintainer-proposed)).
Under it: sub-step 2 changes if Q18 is confirmed (`!` names a one-round
relation rather than a write mode, and the 27 `!`-named declarations
keep their names); sub-step 4 is dropped, since the existing bound
answers termination (Q14); sub-step 5 is not part of F (writing through
a concept is the agent's extension). Not rewritten until Q18 is
answered.

F ([read and write](read-and-write.md)) reuses steps 1 to 5 whole: the
stored declaration, stored effect names, dormancy, the check's refusals,
retraction by pattern. What it adds, in order:

1. **`effect` as a prelude macro over today's `induce`.** The same shape
   as B1's: an intermediate form holding the head, the premises and the
   writes found so far, one rule moving each `!` premise out of `:when`
   into `:assert`, as B1's moved each `(assert …)`, one moving each `!`
   premise whose value is wrapped, `(s :a! (retract v))`, into
   `:retract`, with a fresh variable for `_`, and a last rule making the `induce`
   with the head among its premises. With today's `!`-named commands,
   the head needs no change: `(effect (_ :todo/add! {…}) …)` reads the
   command as today's premise does. What the prelude cannot do alone is
   take the `!` off an ordinary relation, `:todo/title!` → `:todo/title`:
   no syntax test or formula gives a keyword without its suffix. That is
   one formula over syntax (`expand/formula.rs` takes such formulas,
   `(input syntax/name output)`), a small change in Rust. A fact of
   several relations, `(?layer :layer/type! :branch :layer/label! ?name)`,
   needs the rule to take each relation in turn, or a refusal of mixed
   reads and writes in one fact.
   Tests: the layered todo ported to F passes `tests/layered_todo.rs`
   unchanged (H12).
2. **`!` as a mode on a mention, in resolve (Q10).** A mention `:R!` in a
   write position (a body's write, an effect's head, a send, a handler)
   names R; in a read position it is refused, naming R. A declaration
   written with `!`, `(command (:todo/add! {…}) …)`, is accepted as the
   name without it, so documents port one at a time. `*!` when both
   apply; `!*` refused, naming `*!` (`phase/claim.rs`, `undeclared`, whose
   near names change). Handlers in markup are expanded in Rust, not by
   the prelude (`expand.rs`, "Not a rule about syntax"), so they change
   there.
3. **Port the fixtures.** 27 declarations lose their `!`
   (`layered-todo.clj`, `table-views.clj`); the sends and handlers of the
   10 other commands gain one; the 50 rules become effects. Then a read
   of a command is refused (Q15), and the transitional declaration with
   `!` is refused, naming the name without it.
4. **The cycle check over every relation with effects** (Q14), reading
   the branch's stored effects as well as the document's: E's step 5,
   widened from causes to relations.
5. **Writing through a concept** ([writing through](writing-through.md)):
   resolve routes a write of a derived relation to a row of `channel:`
   under an attribute its name derives. Engine work, if any, is in
   making that row the stimulus of a round, which today's channel rows
   already are. Build it for one relation first, the status.

What is a macro and what is not: step 1 is a macro but for one formula;
steps 2, 4 and 5 are resolve and check work in Rust; step 3 is porting.
Nothing in F needs the engine beyond what E needs, unless H1 fails.

## Not on this path

D. Writing through a concept, outside F ([writing through](writing-through.md)).
