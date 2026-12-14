# Glossary: updates

Revised 2026-12-14 with the direction. Terms it adds come first; terms
it supersedes stay below, each marked with the date.

- **Instant.** A claim placed in the channel, `(claim (:todo/toggle {})
  :in :channel)`, and a fact of it: it holds one round, is not retained
  and does not replicate. An effect on an instant runs only where it was
  asserted. What `command` expands to today (`phase/expand.rs`, the
  module table, line 13). The coordinator's word, in the direction.
- **Retained claim.** A claim in any layer but the channel: `assert` on
  it persists the fact, which replicates, and an effect on it runs
  wherever the fact arrives.
- **`!` (in a name).** Since 2026-12-14 no rule of the language: a
  character a name may hold, by habit; nothing enforces or interprets
  it, and a derived attribute keeps it. Every meaning given to `!` below
  is superseded.

- **Action.** A relation whose facts are requests to change state, named
  with a trailing `!`, held in `channel:` for one tick. Today's word is
  *command*, and `command` is the form that declares its claim. This
  topic says *action* for the thing and keeps `command` for the
  declaration. (In F, as answered 2026-12-13, an action is a
  not-retained claim and there is no `command` form. Since 2026-12-14,
  an action is an instant, a claim in the channel, and its name need not
  end in `!`.)
- **Send.** A fact of an action, written by a page's handler, a host, a
  top-level form or an effect. Today a send has no subject:
  `(:todo/rename! {…})`. In B, a send may have one: `(?todo
  :todo/toggle!)`.
- **Invocation.** The entity of a send's fact today, derived from the
  relation and the payload (`prelude.clj`, `:send`).
- **Subject (of an action).** In B, the entity the action is about,
  written first in its head and its sends. In A and B1, the invocation.
- **Cause.** An action as declared by `command`: its name, its subject
  or none, its payload's types. Valid with no effect. Since 2026-12-14,
  declared by a claim in the channel.
- **Dormant.** Of an effect whose cause is retracted or not stored here:
  kept, not fired, reported; it fires again once the cause is declared.
  An effect whose trigger is never asserted already costs nothing: it is
  never loaded (`induce.rs` module doc).
- **Update.** (2026-12-14: `effect` is this form under another word.)
  A definition of what an action does: its head is the
  action's fact; its body is premises and effects. Proposed word (Q6).
- **Case.** One effect of an action among several. All whose premises
  match apply. The first draft gave an action's cases to its name; that
  is withdrawn.
- **Effect.** A rule that reacts to one cause: today an `assert`,
  `retract`, `assert*` or `retract*` premised on the command, or one
  `update`; in F, one `effect` form, whose head is the write it
  interprets. Installed, named and revoked on its own. Its writes apply in
  the commit that carries the action. Since 2026-12-14: `effect` is a
  prelude macro over `induce`, one relation in its head as its trigger,
  premises in its body, its writes `(assert FACT)` and `(retract FACT)`
  there; stored with its name and trigger as facts, so it is removed by
  a retraction found by a query.
- **Statement.** A top-level write with no premise, made once where it
  stands in the document (`compile.rs`, `Step::Assert`, `Step::Retract`).
- **Standing reaction.** An inductive rule premised on state alone, not
  on an action, for as long as it is stored. It is evaluated in each
  round in which an attribute it watches is touched, writes while its
  match holds, and stops contributing once a write changes nothing
  (`induce.rs`, module comment; revised 2026-12-13 from "whenever its
  match comes to hold"). The queue is one, written as an effect
  triggered by a concept.
- **One-round relation.** Superseded 2026-12-13 by the maintainer's
  answer to Q18's core, "`!` just means assert relation": there is no
  separate one-round relation. `(s :r! v)` is an **assertion** of the
  relation `:r`, which holds for one round: never stored by itself,
  never synced. What a command was is now a not-retained claim (below).
  "Once" does not apply to a concept, which holds while its conditions
  do.
- **Assertion (`!` on a mention).** *Superseded 2026-12-14: an effect asserts with `(assert FACT)`.* `(s :r! v)`: the relation holds for
  one round. `!` only asserts; removal is spelled otherwise (Q12, open).
- **Not-retained claim (`!` on a declared name).** *Superseded 2026-12-14 by the instant: the layer, not `!`, says a claim is not retained.* A claim whose name
  ends in `!`, `(claim (entity :todo/toggle! {}))`: its relation is
  asserted and never retained, so it does not replicate and only the
  replica that asserted it reacts. The maintainer, 2026-12-13: "claim
  could absorb it instead and ! will signal it's not retained"; "! assertion is
  command so it isn't retained hence does not replicate and therefor
  other peers can't react". It replaces `command`; its definition may
  name no layer. The spelling is the coordinator's reading, to confirm
  (Q18).
- **Built-in effect (of a claim).** *Superseded 2026-12-14 in wording: persisting is what `assert` on a retained claim does.* Persisting what is asserted: "every
  claim has builtin effect because well that is what asserting claim
  does"; "when claim is asserted builtin effect persists it" (the
  maintainer, 2026-12-13). A not-retained claim persists nothing, and
  its assertion only triggers the effects defined on it. A user-defined
  effect does not replace or intercept it.
- **Keyword on a form.** A keyword written after a form's head is a
  relation asserted on the form's own entity; un-namespaced ones
  (`:name`, `:in`) are built-ins, an application's or a library's are
  namespaced (the maintainer, 2026-12-14; R40 in
  `design/notation-requirements.md` on branch
  `origin/docs/notation-requirements`).
- **Head signature.** What an effect is found by before it is narrowed
  by name (the maintainer, 2026-12-14): its head's relation; whether
  more than the relation is meant is Q26.
- **Effect name.** `:name` after an effect's head, a built-in relation
  on the effect's entity (R40; Q24 closed), so a name holds a set
  (Q8 closed as "adds", the coordinator's reading of the maintainer's
  sketch of 2026-12-14, to confirm). An effect is removed by a
  retraction that finds it by name, by trigger, or both.
- **Revoke.** Retract an effect by its stored name, or a cause by its
  declaration (which makes its effects dormant).
- **Chaining.** An effect that sends another action.
- **Read side (of a relation).** How it is read: a `concept`'s
  definitions, or, for a claim with none, its stored facts. Approach F
  as first written; the correction of 2026-12-13 gives no relation a
  second, write definition.
- **Write side (of a relation).** How a write to it is interpreted: its
  effects, and, for a claim, storing. Approach F as first written. As
  corrected, effects are defined on actions, and a concept has no write
  side.
- **Write mention.** *Superseded 2026-12-14: `!` is no rule.* In F, reading 2 of Q10: a relation written with a
  trailing `!` at a use site, `(?todo :todo/status! {:done true})`,
  meaning "this is a write". The relation is `:todo/status`; `!` is not
  part of its name. With a star, `*!`. Q10 is closed into Q18, where
  `!` names a one-round relation.
- **Tick.** A round of one commit's induction: what a round writes is
  read by the next (`stack.rs`). Dedalus's timestep, in one commit.
- **Void.** *Withdrawn 2026-12-14 with Q12's closing: removal is `retract` (coordinator's reading, to confirm).* A candidate word, the maintainer's, for the retraction
  wrapper in F's `!` write, `(?t :todo/tag*! (void "x"))`, `(void _)`
  for whatever is there, beside `retract` (Q12, open). Chosen, it would
  rename retracting to voiding across the notation; the engine would
  keep "retract" for removing a fact from a tree.

