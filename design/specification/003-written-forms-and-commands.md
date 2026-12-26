# 003 Written forms and commands

- Status: draft
- Builds on: [specification 000](000-foundation.md)
- Implementations: `dialog-notation` on `feat/notation-integration`, except where a section says otherwise
- Explored in: `design/notation-requirements.md` on `docs/notation-requirements`, R7 and R45 to R62

## Introduction

Ana's page has a button that adds a to-do. A click has to reach the rule that
writes the to-do, and nothing of the click should stay behind. In Dialog the
click is an ordinary fact. It is written into a layer that keeps facts for one
turn, the channel. The mark `!` is the short way to say so.

This specification lists the forms that an author writes at the top level, and
states what `!` means, how a command is declared, invoked and received, and what
becomes of it. It replaces the `command` form and the `:control` layer, which
older texts still show.

```clj
; declare it, as any claim, without `!`
(claim (:todo/add {:text text}) :app.todo/add)
(claim (:todo/title text) :app.todo/title)

; receive it
(effect (?todo :todo/add! {:text ?text}) @name :app.todo/create
  (assert (?todo :todo/title ?text)))

; invoke it
(:todo/add! {:text "Buy milk"})
```

## The written forms

These are the forms at the top level of a source text.

| Form | Example | What it does |
| --- | --- | --- |
| `claim` | `(claim (:grocery/name text) :demo.grocery/name)` | Says what a relation holds. A `*` at the end of the name means many values a subject; without it, one. |
| `concept` | `(concept (?t :todo/item {:title ?x}) (?t :todo/title ?x))` | Derives a relation while its premises hold, and declares the relation's claim. |
| `effect` | `(effect (?t :todo/done! {}) @name :app.todo/finish (assert (?t :todo/status :done)))` | Writes when a fact of its trigger, the first fact, comes to hold. |
| `view/html` | `(view/html (?t :todo/row [:li ?x]) (?t :todo/title ?x))` | A concept whose value is markup. |
| `select` | `(select (?t :todo/title ?x))` | Asks. |
| `assert`, `retract` | `(assert (todo:1 :todo/title "Milk"))` | Writes one fact, once. |
| a command | `(:todo/add! {:text "Milk"})` | Invokes it. The only fact that may stand with no form around it. |
| `deduce`, `induce` | `(deduce {:when #{…} :assert #{…}})` | The core forms that the others expand to. `induce` also takes `:retract`. |

- An `assert` or `retract` at the top level takes no premises. To find
  something and then write to it, define an effect and assert or invoke its
  trigger.
- `(unless …)` is a premise. It is not a form of its own, and neither is an
  equality such as `(?view = [:li ?name])`, which is a constraint among the
  premises.
- These are gone: `command`, `query`, `rule`, `assert*`, `retract*`, `(all …)`,
  a plain fact with no form around it, and premises on `assert` or `retract`.
- The short `(deduce HEAD premise…)` and `(deduce* [HEAD…] premise…)` go too.
  The maintainer, 2026-12-24: "Remove short deduce". `concept` is the short way to
  write one. Both are still accepted by the code (#1625).
- A definition is named with `@name`, a fact beside it and no part of it. An
  `effect` still takes `:name` in the code (#1481, #1556).

## The layer of a fact

A fact that names no layer is in one, and the rule is the same for reading and
for writing:

| Written | Layer |
| --- | --- |
| `(?t :todo/title ?x)` | `:memory` |
| `(?t :todo/add! {:text ?x})` | `:channel` |
| `(?t :todo/title ?x :in :session)` | the one it names |

Only two reads cross layers, and both say so. `:in ?layer` gives a value for each
layer and binds the layer. `:in _` gives one value elected out of all of them, or
every value where the relation has a star. Both include the channel. The
maintainer said this again on 2026-12-24: "without :in it's :memory by default if
there is ! suffix than it's :channel and only cross layer read is `:in ?layer` or
`:in _`".

The rule holds for a premise inside a definition too. A premise of a concept, a
view or a `deduce` with no `:in` reads `:memory`, or `:channel` where the relation
ends with `!`. It MUST NOT take the layer the definition is read in. The
maintainer on 2026-12-25: "General rule was that read without :in means read from
:memory unless relation ends with ! in which case it means read from :channel".
The code still does otherwise: it reads such a premise in the layer the definition
is read in, which agents took on 2026-12-19 (#1261, changed in #1591).

## What `!` means

1. `!` after a relation's name means the layer `:channel`, and nothing else.
   These two are one fact:

   ```clj
   (assert (?e :todo/add! {:text "Milk"}))
   (assert (?e :todo/add {:text "Milk"} :in :channel))
   ```

2. The same holds where a fact is read. `(?e :todo/add! {:text ?t})` reads the
   channel. `(?e :todo/add {:text ?t})`, with neither `!` nor `:in`, reads the
   memory, so it never receives a command.
3. A fact with `!` MUST NOT also name a layer with `:in`. To write into another
   channel, leave out `!`: `(assert (:mail/send {…} :in channel:outbox))`.
4. `!` belongs to the fact. A claim is declared by its plain name. One declared
   as `:todo/add!` is refused, and the refusal names the plain name to declare.
5. For a relation with many values the star comes first: `:demo/tag*!`.
6. A concept or a view cannot conclude a relation with `!`, or any relation in a
   channel. What a definition derives is in `:memory` where its head names no
   layer, and in the memory or session layer the head names otherwise.

The mark makes no relation special. Any claim can be written into the channel
with `!`, and the same claim can be written into the memory by its plain name.

## Invoking a command

1. At the top level a command stands alone, `(:todo/add! {:text "Milk"})`. It
   means the same as `(assert (:todo/add! {:text "Milk"}))`.
2. A command that names its subject is written in an `assert`:
   `(assert (todo:1 :todo/done! {}))`.
3. An effect invokes one the same way, with `(assert …)` in its body, and can
   name another channel.
4. A handler in markup invokes one, `{:onclick (:todo/add! {:text ?t})}`. It
   MUST NOT name a layer: where a command goes is not the page's to decide. An
   effect can receive it and pass it on to another channel.

## The entity of an invocation

A command written without a subject gets its entity from the relation and the
value, so that the invocation has a name a rule can use. In full:

```clj
({:relation :app.todo/add :payload {:text "Milk"}} entity/from ?e)
(?e :todo/add {:text "Milk"} :in :channel)
```

1. The relation is the attribute that the claim gives, `:app.todo/add`. The
   layer is no part of it, so one payload gives one entity in every channel.
2. Two equal invocations in one source text are one. The effect runs once.
3. Two equal invocations evaluated one after the other are one entity, and the
   effect runs twice. A toggle flips and flips back. An effect that creates
   something under that entity creates nothing new.
4. To make two of something, make the payloads differ.
5. A fact read without a subject, `(:todo/add! {:text ?t})`, is read of any
   subject. A `retract` MUST name its subject.

This holds for every relation, not only in the channel: `(assert (:note/text
"x"))` writes a fact of the entity its relation and value give.

Open: the name of the formula. It is `entity/from` in the code. The maintainer
suggested `entity/derive` on 2026-12-16 ("Maybe this should be called
entity/derive") and wrote it so again on 2026-12-24.

## What becomes of a command

1. A fact in a channel lives for one turn. The rules of that commit can read it.
   It is not stored.
2. It is not synced. Another device never receives it, so only rules here react.
3. To have another device react, write the plain relation into a layer that is
   shared. An effect on it runs wherever the fact arrives.
4. Every effect whose trigger is the command runs. One does not replace another.

## Differences from older texts

| An older text says | What holds |
| --- | --- |
| `(command (:todo/add {…}) :app.todo/add)` | `(claim (:todo/add {…}) :app.todo/add)`, invoked and read as `:todo/add!` |
| a claim with `:in :channel` or `:cardinality :many` in its head | A claim names no layer, and its star says how many |
| `:control` | `:channel` |
| `!` is only a character of the name, or marks a claim as not kept | `!` means the layer `:channel`, on the fact |
| `!` marks a write that stays, `assert!` | No form carries `!` |

The guide's chapter "Definitions" (`docs/guide-definitions-v4`, 2026-12-07),
`design/updates.md` on `design/target-notation` and the row of 2026-12-14 (C34)
in `design/notation-integration.md` each hold one of these.

## Decisions

| What | The maintainer's words | Where |
| --- | --- | --- |
| `!` is the channel, on a write and on a read, and takes no `:in` | "maybe ! implying just assertion to :channel and on read from channel and removing ability to specify :in gets all the benefits without any of the tradeoffs" (2026-12-14) | R46 |
| There is no `command` | "Yeah we use claims, just assert them on a channel and most often on :channel via ! suffix" (2026-12-15) | R47, R48 |
| Another channel is named with `:in` | "simply to `(assert (:mail/send {}) :in channel:outbox)` when you want to send to other channels" (2026-12-14) | R46 |
| No mark and no `:in` means the memory | "`(e :r ?v)` is shortcut for `(e :r ?v :in :memory)` then" (2026-12-16) | R45 |
| The entity comes from the relation and the payload | "I would start with attribute identifier + payload and consider adding revision in the future if it proves problematic" (2026-12-14) | R49 |
| A page names no channel, an effect may, a definition concludes into none | "it's not handlers job to decide where command goes"; "Inductive rules can write deductive rules can't" (2026-12-14) | R50 |
| A definition concludes into a layer | "we definitely should be able to deduce things from across layers into some, potentially different, layer" (2026-12-26) | #1848; replaces "a deduction is in no layer" of R50 |
| A command is not kept and not synced | "I meant ! assertion is command so it isn't retained hence does not replicate and therefor other peers can't react" (2026-12-13) | R62 |
| Several effects on one relation all run | "allowing only one would really be problematic especially in our setting where others could define effects also" (2026-12-13) | R59 |
| A command alone at the top level; equal ones are one | "yes, commands only at top level, identical creates make one" (2026-12-22) | `design/macros/design-clauses.md` |
| `assert` and `retract` are core and take no premises | "yes keep assert and retract as core, drop the macros. On the gap we just define effect and assert effects" (2026-12-22) | `design/macros/design-clauses.md` |
| A command is invoked, not sent | "It is command invoked not send" (2026-12-24) | `design/macros/design-clauses.md` |

Taken by agents, to confirm: that a claim declared under a `!` name is refused
(2026-12-20), and the order `*!` for a relation with many values.

## Tests

In `rust/dialog-notation/tests` on `feat/notation-integration`:

- `channel_shorthand.rs`: `it_reads_bang_as_the_channel`,
  `it_refuses_a_bang_fact_naming_a_layer`,
  `it_places_a_fact_with_no_subject_in_the_layer_it_names`,
  `it_refuses_a_claim_declared_under_a_bang_name`,
  `it_refuses_a_definition_of_a_bang_name_and_still_sends`,
  `it_names_a_starred_claims_channel_star_then_bang`.
- `commands.rs`: `it_receives_each_send_of_a_turn_under_its_own_invocation`,
  `it_receives_one_invocation_from_data_a_rule_and_a_handler`,
  `it_writes_and_reads_any_claim_with_no_subject`,
  `it_routes_a_received_command_into_a_named_channel_for_its_tick`.
