# Migration sketch

In order. Each step lands alone, keeps every test green, and is useful
without the next. Steps 1 to 3 touch the notation only. Engine work
appears only in step 5, and only if a hypothesis fails.

## 1. `update` as a prelude macro (B1): prelude only

- Add the `:update` rules about syntax to
  `rust/dialog-notation/src/phase/prelude.clj`, before the `:send`,
  `:unless` and `:unequal` rules, which then apply to the `induce` they
  make. The rules are written out in [approaches](approaches.md), B1.
- Settle H5 to H7 against the expander first: an empty set in a pattern,
  an empty `:assert` or `:retract` in an `induce`, and a member pattern
  beside `... ?premise` in a set. Where one fails, the fix is one or two
  more rules, or a test the expander adds.
- Tests: each case of an action fires on its action; all cases' effects
  land in one commit; a case with no effect is refused at check, at the
  head; a head that is no fact is refused; an effect may be a send,
  which fires in the same commit; the layered todo, ported to B1, passes
  `tests/layered_todo.rs` unchanged.
- Port the layered todo to B1 (49 forms, 138 lines). `command` stays.

What this gives: one place per action, cases, one firing per case, a
rule named by its action in what the check reports. What it does not
give is listed in [approaches](approaches.md), B1, "What the macro does
not give".

## 2. The name is stored, and an action is revoked by it: notation and repository

- Store `:name` beside an `induce` the notation installs:
  `<rule> dialog.rule/name <action>`, many-valued, outside the rule's
  identity, synced with the other `dialog.rule/*` facts.
- A revocation form (Q7) that the notation resolves at apply time into
  one `Step::Unrule` for each rule holding the name. It is refused when
  none does.
- Tests as a peer, per `design-principles.md`: a peer's name fact on a
  rule this replica cannot use leaves that rule quarantined as before,
  and every other rule answering. A peer's revocation removes the cases
  here, and what they wrote stays.
- Storage tests run on the filesystem provider as well as the volatile
  one (`authority-tests.md`).

## 3. The action's contract at the check: notation

- The action's signature: a subject or none, fixed by its cases (Q2). A
  send that does not match is refused with a specific variant. This
  fixes F1(b).
- Acyclic sends: the graph of which action sends which, from the cases,
  with a cycle refused at check, naming the actions on it (Q4).
- A send in markup of an action no `update` handles is refused. That
  replaces the missing warning "no rule reads this command" (port
  findings F2 and F3).
- Payload inference, where `command` is absent (Q3). A field the cases
  leave undetermined is refused, with `command` as the remedy.

## 4. Subject-shaped actions: prelude and notation

- `(?todo :todo/toggle!)` in an `update` head and in a send. The first
  way is the prelude-only rewrite to `{:subject ?todo …}` (needs H8),
  plus the same rewrite where markup sends are expanded in Rust
  (`expand.rs`). The second is an engine change: the fact's entity is
  the subject, and the invocation is derived from subject, relation and
  payload.
- Port `haiku-todo.clj` and `table-views.clj`, which read the invocation
  entity, to derive their own entity.
- Port the layered todo to B (27 forms, 114 lines, plus whatever
  `command` stays).

## 5. Retire the premised top-level `assert` and `retract`: prelude, breaking

- Narrow the prelude's `:assert` and `:retract` rules to a head with no
  premise. A premised one is refused at check, naming `update` and
  `induce` (Q1).
- Port `layers.rs` `NOTES`, the state-only retract in `forms.rs`, and
  `PING` in `commands.rs` and `round_trip.rs` to `induce`.
- Fix F8 on the path that is left. Top-level writes are applied in the
  order written.
- A `CHANGELOG.md` entry, marked breaking. No stored data changes:
  rules already installed keep running, and only what a document may
  say changes.

## 6. Engine work, only if needed

- **H1 fails.** If a case can be re-evaluated in a later round of the
  same commit while its action is still visible, restrict a channel row
  to the first round of its dispatch, so an action is seen once against
  the state at arrival. That is "consume on apply".
- **Inline chaining** (Q4, if before-state is chosen). Expand a sent
  action's cases in the same round. This is a change to `induce.rs`'s
  round loop.
- **Retraction by pattern**, `(retract (s :a _))`. It can be done in the
  prelude, as one `induce` for each pattern with the effect's fact as a
  premise, once the expander has a test for `_` (H7). Otherwise it is
  engine work.

## Not on this path

D, and the later step of writing through a concept
([writing through](writing-through.md)), which reuses steps 1 to 3.
