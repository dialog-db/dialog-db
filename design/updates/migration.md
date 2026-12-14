# Migration sketch

## The path under the direction, 2026-12-14

The steps are the coordinator's, with the direction
([read and write](read-and-write.md#the-direction-2026-12-14)); the
detail under each is the agent's, marked where it rests on an open
question. Each lands alone and keeps every test green. Steps 4 to 6 are
the engine work the direction leaves (an effect's name stored,
retraction by pattern, dormancy); steps 1 to 3 are notation. Step 5
needs no decision and can land first (agent's opinion), as the earlier
sketch's step 1 said.

1. **Remove `command` in favour of a claim in the channel.** A claim
   whose layer is `:channel` is the cause. Today `command` expands to
   `(claim … {:the attr :cardinality :many :in :channel})` (fact,
   `phase/expand.rs`, the module table, line 13), so what it ran stays.
   What changes in the claim form waits on Q27: accepting `:in
   :channel` after the head, an attribute inferred when none is said,
   and a channel claim many by its layer (today a document's
   unstarred `:many` claim is refused, `Claim::unstarred_many`). Port
   the 37 `command` declarations in the fixtures (18 in the layered
   todo) to claims; their names, sends and handlers do not change.
   `command` is removed with no special refusal (a removed form fails as
   any unknown form does, the maintainer's rule of 2026-12-13 on
   `query`). Tests: `tests/layered_todo.rs` passes unchanged; a claim in
   the channel is not retained after its commit and does not sync.
2. **Stop trimming `!`.** `Claim::inferred` (`phase/claim.rs`, line
   864) trims a trailing `*` and `!` from a name to derive its
   attribute; it stops trimming `!`. The maintainer, 2026-12-14: "I
   don't recall on last one, but I'm not super worried about it either
   way". The compatibility check is closed: `git ls-tree v0.5.0 rust/`
   lists no `dialog-notation` crate (fact), so v0.5.0 stored no attribute
   derived from a notation name, and no compatibility bullet is owed.
3. **Add the `effect` macro** to the prelude, a rule about syntax like
   `concept` (macros are data, R33). The shape is B1's: one rule moving
   each `(assert FACT)` premise into `:assert` and each `(retract FACT)`
   into `:retract`, a fresh variable for each `_`, and a last rule
   making the `induce` with the head among its premises and `:name`
   carried. With no `!` to take off, no Rust formula is needed (the
   earlier step 8 needed one). Port the 50 rules of the fixtures to
   effects. Tests: the layered todo ported to `effect` passes
   `tests/layered_todo.rs` unchanged (H12).
4. **Store an effect's name**, as the earlier step 2 below, with its
   trigger stored beside it so a query finds effects by head signature
   and narrows by name (the maintainer, Q23). `:name` is written after
   the head and is a built-in relation on the effect's entity (R40,
   Q24); the attribute that stores it is an implementation choice. What
   marks the head is Q26: today's `dialog.rule/on` lists every attribute
   the premises read, not the head alone. A name holds a set (Q8).
5. **Retraction by pattern**: a retraction that selects its targets by
   premises, `(retract (s :a _))` for the drag's cleanup (the earlier
   step 1 below), and the same mechanism removing effects found by
   head signature, then narrowed by name (the maintainer's answer to
   Q23). Its spelling for effects is not settled.
6. **Dormancy on a revoked trigger**, as the earlier step 4 below,
   with a claim in the channel as the cause (Q9). An effect whose
   relation is never asserted already costs nothing (fact, `induce.rs`
   module doc, lines 1 and 9 to 13).

The earlier sketch follows as history. Its steps 1, 2 and 4 are steps 5,
4 and 6 above; its step 3 (storing the cause) depends on whether claims
are stored and synced, an open row of `design/notation-integration.md`
§5; its step 5's refusals stay recommended with "`command`" read as "a
claim in the channel"; its steps 7 and 8 are superseded by steps 1 to 3
above.

## The earlier sketch, as of 2026-12-13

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

*Superseded 2026-12-14 by steps 1 to 3 of the path above: no `!` in
resolve, no `!`-named claim, no refusal of a `!` on a concept's
relation.*

Rewritten 2026-12-13 after the correction of F's scope
([read and write](read-and-write.md#correction-2026-12-13-what-the-maintainer-proposed))
and the maintainer's answer to Q18's core: "! just means assert
relation and when claim is asserted builtin effect persists it". The
earlier version had a cycle check over every relation with effects
(dropped: the existing bound answers termination, Q14) and writing
through a concept (dropped: not part of F). Revised again the same day
after his answer to Q18's remaining part: "claim could absorb it
instead and ! will signal it's not retained". Still marked below where
they depend on open questions: the spelling of a not-retained claim
(the coordinator's reading, to confirm, Q18), the refusal of a `!` on a
concept's relation (Q22), and the retraction wrapper (Q12).

F ([read and write](read-and-write.md)) reuses steps 1 to 5 whole: the
stored declaration, stored effect names, dormancy, the check's refusals
but for the cycle refusal (withdrawn), retraction by pattern. What it
adds, in order:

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
   unchanged (H12). The `:retract` rule waits on Q12: `!` only asserts,
   and whether a retraction is still written wrapped inside a `!`
   mention is open.
2. **A not-retained claim** (the spelling marked: the coordinator's
   reading, to confirm, Q18). A claim whose name ends in `!`,
   `(claim (entity :todo/toggle! {:at float}))`, declares a relation
   that is asserted and never retained: its facts are rows of `channel:`
   for one round, with no layer or attribute in the definition (the
   attribute derived from the name, as an inferred claim's is,
   `phase/claim.rs` `inferred`). Today `command` expands to a claim
   `{:cardinality :many :in :channel}` (`phase/expand.rs`, module table),
   so this is that expansion written directly. A document declaring both
   `:r` and `:r!` is refused. `command` is removed, with no special
   refusal (a removed form fails as any unknown form does, the
   maintainer's rule of 2026-12-13 on `query`).
3. **`!` as an assertion of the relation, in resolve.** A mention `:R!`
   in an assertion position (a body's assertion, an effect's head, a
   send, a handler) asserts the claim it names for one round: a
   retained claim `:R`, as a durable head persisted by its built-in
   effect (stored at the end of the round, read from the next,
   `induce.rs` step 3); a not-retained claim `:R!`, as its row of
   `channel:`, persisting nothing. A mention of a not-retained relation
   without `!` is refused (Q15). `*!` when both apply; `!*` refused,
   naming `*!` (`phase/claim.rs`, `undeclared`, whose near names
   change). Handlers in markup are expanded in Rust, not by the prelude
   (`expand.rs`, "Not a rule about syntax"), so they change there.
4. **Port the fixtures.** The 27 `command` declarations named with `!`
   (`layered-todo.clj`, `table-views.clj`) become claims keeping their
   names; the 10 commands named without `!` become claims named with
   one, and their sends and handlers gain it. The 50 rules become
   effects.
5. **Refuse a `!` on a concept's relation** (Q22, a coordinator
   recommendation, marked): a concept has no claim to assert, so the
   check refuses it with a specific error. A claimed relation with no
   effect yet stays accepted (decomposition).

What is a macro and what is not: step 1 is a macro but for one formula;
steps 2, 3 and 5 are resolve and check work in Rust; step 4 is porting.
Nothing in F needs the engine beyond what E needs, unless H1 fails.

## Not on this path

D. Writing through a concept, which is not part of F
([writing through](writing-through.md)). A cycle refusal at the check
(the existing bound answers termination, Q14).
