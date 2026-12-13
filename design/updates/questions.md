# Open questions for the maintainer

Each question has an example, the trade-off and a recommendation. The
recommendations are the agent's opinion. None is decided.

## Q1. Do standing reactions to state stay, and in what form?

Example: `(assert (?n :note/echo ?t) (?n :note/title ?t))` from
`tests/layers.rs`. Every title is echoed, from now on, whatever writes
the title. No action is involved.

- *Keep the spelled form.* `(assert FACT premise…)` stays a standing
  rule beside `update`. Nothing breaks. But the top-level `assert` keeps
  two meanings, and these rules keep the question "when do they go
  away", with no name to remove them by.
- *Drop the spelled form, keep `induce`.* Top-level `(assert …)` and
  `(retract …)` write once. A standing reaction is written as the core
  form, `(induce {:when … :assert … :name :note/echo})`, which is
  explicit and rare. Its `:name` can be revoked as an update's can, once
  names are stored.
- *A second spelled form*, such as `(react (?n :note/echo ?t) premise…)`.
  This adds a word for something no application fixture uses.

Trade-off: the 50 rules of the fixtures all react to commands, and none
to state ([survey](survey.md)). Three tests use standing reactions, to
test layers, a retraction and a send.

**Recommendation:** drop the spelled form. A premised top-level
`assert` or `retract` is refused at check, naming `update` and `induce`.
Keep `induce` as the form for a standing reaction. Add a spelled one
only when an application needs it.

## Q2. Actions without a natural subject

Example: the host posts `(:page/begun! {})` when it sends a page its
stream from `Begin`. It knows the command's name, not what the notebook
calls its root. Adding a todo has the list as a natural subject, but
the new todo is derived, not given.

- *Subject optional, part of the signature.* `(update (_ :page/begun!)
  …)` declares a subjectless action, and a send of it with a subject is
  refused. `(update (?todo :todo/toggle!) …)` declares one with a
  subject, and a send without one is refused. This closes F1(b).
- *Subject always required.* The host would have to know an entity to
  name, such as its page or its session. That moves notebook knowledge
  into the host, which milestone 1.5 avoided.

**Recommendation:** subject optional, fixed per action by its cases.
All cases of an action agree on it, or the check refuses the second.

## Q3. Is `command` kept, or is the payload's type inferred?

Example: `(update (?todo :todo/rename! {:title ?title}) … (assert
(?todo :todo/title ?title :in ?layer)))` determines `:title` as text,
from the claim of `:todo/title`. But in `(update (cfg:sidebar :todo/add!
{:title ?title :at ?at}) ({:title ?title :at ?at} entity/from ?todo)
…)`, `?at` reaches only `entity/from`, which takes any value. The page
fills it from `.timeStamp`, and that read is typed against the field
(`notation-integration.md`, calls 2026-12-13, "What a page reads off an
event is typed").

- *Infer, as a concept of a short name infers its claim.* No `command`
  lines, and the type comes from use. But an undetermined field must be
  refused at check (accepted runs) or typed `any`, which lets the page
  send anything.
- *Keep `command` as the claim.* 18 lines in the layered todo, and the
  types are said once, where a reader looks for them.
- *Both, as concepts do.* A declared `command` wins, and an undeclared
  action is inferred. A field the cases leave undetermined is refused,
  and the remedy names `command`.

**Recommendation:** both. B1 keeps `command` required. Inference comes
later, with the refusal.

## Q4. Chaining: may an update send another action, and what does it see?

Example: a drop ends the drag. In B, `(update (?onto :todo/drop-layer!)
(cfg:sidebar :todo/drag-end!))`. In B1, `(assert (:sidebar/clear-drag!
{}))`.

- *Next round, after-state (today).* The sent action is the next
  round's stimulus in the same commit, and it reads what earlier rounds
  wrote. This needs no engine work. A cycle is caught after 16 rounds,
  at run time.
- *Inline, before-state (Datomic).* The sent action's cases are expanded
  in the same round, against the state before the commit. All effects
  then come from one state, but this is engine work, and the two
  actions cannot see each other's writes.
- Either way, the action graph is known from the cases. A cycle, an
  action that sends itself directly or through others, can be refused
  at check.

**Recommendation:** keep the next round, which is what is built, and
refuse cycles at check with a specific error naming the actions on the
cycle. That moves `InductionDivergence` for actions from commit to
check.

## Q5. Effects in the body (B) or in the head (C)?

Example, the same case both ways:

```clj
(update (?todo :todo/rename! {:title ?title})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/title ?title :in ?layer)))

(update (?todo :todo/rename! {:title ?title})
  [(assert (?todo :todo/title ?title :in ?layer))]
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
```

- *Body.* It reads in order, from the state read to the change made, as
  in the maintainer's sketch. The head is only the action, as a
  concept's head is only its relation. But a send among the effects is a
  bare fact, so it needs the rule that an action is read nowhere but in
  an `update`'s head.
- *Head.* It reads as `assert*` does: what it writes first. An effect is
  known by its place. But the head is then two things, the action and
  its effects.

**Recommendation:** body (B). The macro accepts effects anywhere in the
body, so the trailing order is a convention a formatter can keep.

## Q6. The word

Candidates: `update`, `action`, `on`, `handle`, `when`.

- `update` is Elm's word for this function (`Msg -> Model -> Model`),
  and the maintainer's. It does not clash with any form today. It could
  be read as "update a fact", which the later step,
  [writing through a concept](writing-through.md), would make true.
- `action` names the thing, not the definition. `on` and `handle` read
  as event handlers. `when` was a former word in the older spelling and
  is refused there (`design/macros/primitive.md`).

**Recommendation:** `update`.

## Q7. How is an action revoked by name?

Example: removing every case of `:todo/toggle!`.

- `(retract (update :todo/toggle!))`. It reads as retracting the
  definition, and mirrors how it was written.
- `(retract :todo/toggle!)`. Shorter, but the same shape as retracting
  a rule by its entity, `(retract rule:…)`, with a keyword where an
  entity was.
- `(revoke :todo/toggle!)`. A new word.

What it does in every spelling: retracts every stored rule whose
`dialog.rule/name` is the action, as `(retract rule:…)` does for one.
It removes cases that another document added under the same name,
since the name, not the document, owns them. A revocation of a name
with no stored cases is refused at apply with a specific error, as
`(retract rule:…)` of an unknown rule is (`apply.rs`: "no rule is stored
under …").

**Recommendation:** `(retract (update :todo/toggle!))`.

## Q8. Does defining an action again add cases or replace them?

Example: a notebook is edited and applied again, and its
`:todo/toggle!` case now writes into `:memory` instead of the selected
layer. A rule is named by its content, so the edited case is a new
rule, and the old case still fires beside it.

- *Add (today's behaviour for every rule).* Removing the old case
  takes a revocation first.
- *Replace per document.* Applying a document replaces every case of
  each action it defines. That is closer to how a function is redefined
  at a REPL. But a document would then own its actions, and two
  documents defining cases of one action would remove each other's.

**Recommendation:** add, with revocation by name as the way to replace.
Keep the question open until a second application needs otherwise.
