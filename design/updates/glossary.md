# Glossary: updates

- **Action.** A relation whose facts are requests to change state, named
  with a trailing `!`, held in `channel:` for one tick. Today's word is
  *command*, and `command` is the form that declares its claim. This
  topic says *action* for the thing and keeps `command` for the
  declaration.
- **Send.** A fact of an action, written by a page's handler, a host, a
  top-level form or an effect. Today a send has no subject:
  `(:todo/rename! {…})`. In B, a send may have one: `(?todo
  :todo/toggle!)`.
- **Invocation.** The entity of a send's fact today, derived from the
  relation and the payload (`prelude.clj`, `:send`).
- **Subject (of an action).** In B, the entity the action is about,
  written first in its head and its sends. In A and B1, the invocation.
- **Cause.** An action as declared by `command`: its name, its subject
  or none, its payload's types. Valid with no effect.
- **Dormant.** Of an effect whose cause is retracted or not stored here:
  kept, not fired, reported; it fires again once the cause is declared.
- **Update.** A definition of what an action does: its head is the
  action's fact; its body is premises and effects. Proposed word (Q6).
- **Case.** One effect of an action among several. All whose premises
  match apply. The first draft gave an action's cases to its name; that
  is withdrawn.
- **Effect.** A rule that reacts to one cause: today an `assert`,
  `retract`, `assert*` or `retract*` premised on the command, or one
  `update`; in F, one `effect` form, whose head is the write it
  interprets. Installed, named and revoked on its own. Its writes apply in
  the commit that carries the action.
- **Statement.** A top-level write with no premise, made once where it
  stands in the document (`compile.rs`, `Step::Assert`, `Step::Retract`).
- **Standing reaction.** An inductive rule premised on state alone, not
  on an action, that writes whenever its match comes to hold, for as
  long as it is stored.
- **Revoke.** Retract an effect by its stored name, or a cause by its
  declaration (which makes its effects dormant).
- **Chaining.** An effect that sends another action.
- **Read side (of a relation).** How it is read: a `concept`'s
  definitions, or, for a claim with none, its stored facts. Approach F.
- **Write side (of a relation).** How a write to it is interpreted: its
  effects, and, for a claim, storing. Approach F.
- **Write mention.** In F, reading 2 of Q10: a relation written with a
  trailing `!` at a use site, `(?todo :todo/status! {:done true})`,
  meaning "this is a write". The relation is `:todo/status`; `!` is not
  part of its name. With a star, `*!`.
- **Tick.** A round of one commit's induction: what a round writes is
  read by the next (`stack.rs`). Dedalus's timestep, in one commit.
- **Void.** A candidate word, the maintainer's, for the retraction
  wrapper in F's `!` write, `(?t :todo/tag*! (void "x"))`, `(void _)`
  for whatever is there, beside `retract` (Q12, open). Chosen, it would
  rename retracting to voiding across the notation; the engine would
  keep "retract" for removing a fact from a tree.

