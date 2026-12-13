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
- **Update.** A definition of what an action does: its head is the
  action's fact; its body is premises and effects. Proposed word (Q6).
- **Case.** One `update` form of an action. All cases whose premises
  match apply.
- **Effect.** An `(assert …)` or `(retract …)` in an update, or a send.
  A case's effects apply together, in the commit that carries the
  action.
- **Statement.** A top-level write with no premise, made once where it
  stands in the document (`compile.rs`, `Step::Assert`, `Step::Retract`).
- **Standing reaction.** An inductive rule premised on state alone, not
  on an action, that writes whenever its match comes to hold, for as
  long as it is stored.
- **Revoke.** Retract every stored rule an action's name holds.
- **Chaining.** An effect that sends another action.
