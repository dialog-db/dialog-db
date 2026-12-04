# Stored definitions: what a document writes, fact by fact

One small library, form by form: the source, then the entities and facts
it would leave on the branch. Read it beside
[the top story](../stored-definitions.md).

How to read the tables:

- **built** means the code on `feat/notation-poc` at `7aea9d73` produces
  this today. The entity names and canonical forms marked built were
  printed by running that code on 2026-12-03, and are shortened here to
  their first six characters.
- **proposed** means this document proposes it and nothing writes it yet.
- Every attribute is under `dialog.` (maintainer, 2026-12-03). The plan
  this replaces wrote `syntax.*`.

## The vocabulary, in one place

Three kinds of entity, and one that exists already.

| entity | what it is | facts | ever changes? |
|---|---|---|---|
| `definition:<hash>` | what a concept, query or macro **means**. The hash is of its kind and its canonical form, so it has no name, no labels and no variable names in it | `dialog.definition/kind` (`:concept`, `:query`, `:macro`), `dialog.definition/is` (the canonical form, a record) | no. Asserted or retracted whole |
| `source:<hash>` | what an author **wrote**, and what each name in it meant at that moment. The hash is of the written form and its references | `dialog.source/form` (the form as written, a record), `dialog.source/references` (one `{name, entity}` per name used), `dialog.source/definition` (what it compiled to: a `definition:` or a `rule:`), `dialog.source/labels` (the head's labels, in the order of the canonical positions), `dialog.source/description` (the comment above the form) | only the description |
| `binding:<hash>` | a **name**. The hash is of the signature: the name, the kind, the parameter names and the head's constants | `dialog.binding/name`, `dialog.binding/signature`, `dialog.binding/source` (cardinality one) | yes: `dialog.binding/source` is the one fact in this design that is ever overwritten |
| `rule:<hash>` | a rule the engine runs. Exists today | `dialog.rule/*`, as today | no |

A name is resolved in two hops: the binding points at a source, and the
source points at a definition. Why the binding points at the source and
not straight at the definition is decision 1 of the top story.

## 1. A concept

```clojure
; A thing to do.
(concept (todo ?t title: ?x done: ?d)
  (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one)
  (xyz.todo/done of: ?t is: ?d as: :boolean cardinality: :one))
```

The canonical form (built):

```clojure
(concept (@ ?v2 #0: ?v0 #1: ?v1)
  (xyz.todo/title ?v2 as: :text cardinality: :one is: ?v0)
  (xyz.todo/done ?v2 as: :boolean cardinality: :one is: ?v1))
```

The name became `@`, the labels became positions, the variables were
renamed by the engine's rule labelling, and the lines were sorted.

| entity | attribute | value | status |
|---|---|---|---|
| `definition:EjS9qm…` | `dialog.definition/kind` | `:concept` | entity built, fact proposed |
| `definition:EjS9qm…` | `dialog.definition/is` | the canonical form above, as a record | proposed |
| `source:<S1>` | `dialog.source/form` | the form as written, as a record | proposed |
| `source:<S1>` | `dialog.source/references` | none: a concept's lines name attributes only | proposed |
| `source:<S1>` | `dialog.source/definition` | `definition:EjS9qm…` | proposed |
| `source:<S1>` | `dialog.source/labels` | `["title" "done"]`: `title:` is `#0`, `done:` is `#1` | proposed |
| `source:<S1>` | `dialog.source/description` | `"A thing to do."` | proposed |
| `binding:2WoQcm…` | `dialog.binding/name` | `"todo"` | hash built (today's `name:2WoQcm…`), fact proposed |
| `binding:2WoQcm…` | `dialog.binding/signature` | `{subject: concept, parameters: [done title]}` | proposed |
| `binding:2WoQcm…` | `dialog.binding/source` | `source:<S1>` | proposed |

Today this form writes nothing at all: the concept lives in the
analyzer's memory.

## 2. The same concept under another name

```clojure
(concept (task ?e name: ?n finished: ?f)
  (xyz.todo/done of: ?e is: ?f as: :boolean cardinality: :one)
  (xyz.todo/title of: ?e is: ?n as: :text cardinality: :one))
```

The canonical form is the one above, character for character, so the
definition is the same entity (built: both print `definition:EjS9qm…`).

| entity | attribute | value |
|---|---|---|
| `definition:EjS9qm…` | | nothing new: both facts are already there |
| `source:<S2>` | `dialog.source/definition` | `definition:EjS9qm…` |
| `source:<S2>` | `dialog.source/labels` | `["name" "finished"]` |
| `binding:EK8GMD…` | `dialog.binding/name` | `"task"` |
| `binding:EK8GMD…` | `dialog.binding/source` | `source:<S2>` |

One concept, two names, each with its own labels (maintainer,
2026-12-02: "Giving same concept two names is totally fine").

## 3. Changing a relation: another concept takes the name

```clojure
(concept (todo ?t title: ?x done: ?d)
  (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one)
  (xyz.todo/done of: ?t is: ?d as: :boolean cardinality: :one)
  (xyz.todo/due of: ?t is: ?due as: :text cardinality: :one))
```

Another set of lines is another concept: `definition:7gQ61y…` (built).
The signature is unchanged (`todo`, `title:` and `done:`), so the
binding is the same entity as in step 1.

| entity | attribute | before | after |
|---|---|---|---|
| `definition:7gQ61y…` | `dialog.definition/kind`, `/is` | absent | written |
| `source:<S3>` | all five | absent | written, pointing at `definition:7gQ61y…` |
| `binding:2WoQcm…` | `dialog.binding/source` | `source:<S1>` | `source:<S3>` |
| `definition:EjS9qm…` | | stored | still stored, untouched |
| `source:<S1>` | | stored | still stored, untouched |

Nothing is retired. `task` still names the first concept, a rule that
asserts the first concept still runs, and the first concept is still
found by its entity. One fact moved.

Had the head changed instead, say `(todo ?t title: ?x)`, the signature
would differ (built: `name:86Fejd…`), and the two would stand side by
side as two bindings named `todo`. A call picks by the labels it writes.

## 4. A query

```clojure
; To-dos still open.
(query (open ?t is: ?x)
  (todo ?t title: ?x done: false))
```

What the code makes today (built), with `todo` kept as a name:

```clojure
(query (@ ?v1 is: ?v0) (todo ?v1 done: false title: ?v0))     ; definition:6D3Jun…
```

What is proposed to be stored: the call replaced by what `todo` means at
the moment of writing, so the definition is closed and depends on no
name. Its entity will differ from `6D3Jun…`.

```clojure
(query (@ ?v1 is: ?v0)
  (xyz.todo/title ?v1 as: :text cardinality: :one is: ?v0)
  (xyz.todo/done ?v1 as: :boolean cardinality: :one is: false))
```

| entity | attribute | value |
|---|---|---|
| `definition:<Q1>` | `dialog.definition/kind` | `:query` |
| `definition:<Q1>` | `dialog.definition/is` | the closed form above |
| `source:<S4>` | `dialog.source/form` | the form as written, with `todo` in it |
| `source:<S4>` | `dialog.source/references` | `{name: "todo", entity: definition:7gQ61y…}` |
| `source:<S4>` | `dialog.source/definition` | `definition:<Q1>` |
| `source:<S4>` | `dialog.source/labels` | `[]` (`is:` is kept as written) |
| `source:<S4>` | `dialog.source/description` | `"To-dos still open."` |
| `binding:AENt3t…` | `dialog.binding/name` | `"open"` |
| `binding:AENt3t…` | `dialog.binding/source` | `source:<S4>` |

The source map answers "what did `todo` mean when this was written", and
the definition never asks. If `todo` is rebound tomorrow, `open` keeps
answering as it did until someone writes `open` again.

A query that is defined and never asked costs nothing: nothing runs it
(maintainer, 2026-12-02: "they don't do anything unless selected or
subscribed to").

## 5. A view, once per renderer

```clojure
(query (todo/row ?t is: ?v display: :ui)
  (todo ?t title: ?x ...)
  (view ?v [:li {:class "todo"} ?x]))

(query (todo/row ?t is: ?v display: ?d)
  (todo ?t title: ?x ...)
  (== ?d is: :tui)
  (view ?v [:line ?x]))
```

A view is a query, stored as any query is. The head constant is part of
the signature, so these are two bindings under one name (built):

| | signature constants | binding | definition today |
|---|---|---|---|
| first | `display: :ui` | `binding:AjyNGS…` | `definition:DLYnWZ…` |
| second | `display: :tui` | `binding:9QFEm8…` | `definition:ADSoco…` |

The second writes the constant as an equality in the body. The canonical
form lifts it into the head, so both spellings of that query are one
signature and one entity (built). The template stays in the definition as
syntax, and a reader lays it out under its own policy, never trusting
the writer's check.

Each writes the same seven kinds of fact as step 4.

## 6. A rule that derives

```clojure
(concept (todo/loud ?t title: ?x)
  (xyz.todo.loud/title of: ?t is: ?x as: :text cardinality: :one))

; Every to-do's title, loud.
(rule (todo/loud ?t title: ?x) (todo ?t title: ?x ...))
```

The concept writes what step 1 writes. The rule (built, printed from a
test branch):

| entity | attribute | value | status |
|---|---|---|---|
| `rule:FXV6b1…` | `dialog.rule/source` | the rule's canonical body, bytes | built |
| `rule:FXV6b1…` | `dialog.rule/conclusion` | `concept:EH1Q7P…` | built |
| `rule:FXV6b1…` | `dialog.rule/derives` | `on:xyz.todo.loud/title` | built |
| `rule:FXV6b1…` | `dialog.rule/reads` | `on:xyz.todo/title`, `on:xyz.todo/done` | built |
| `rule:FXV6b1…` | `syntax.meta/description` | `"Every to-do's title, loud."` | built; moves to the source |
| `source:<S6>` | `dialog.source/form` | the rule as written | proposed |
| `source:<S6>` | `dialog.source/references` | `{name: "todo/loud", entity: definition:<loud>}`, `{name: "todo", entity: definition:7gQ61y…}` | proposed |
| `source:<S6>` | `dialog.source/definition` | `rule:FXV6b1…` | proposed |
| `source:<S6>` | `dialog.source/description` | `"Every to-do's title, loud."` | proposed |

A rule has no binding: nothing calls a rule by name. Its source map is
what makes "every rule written against definition D" one query.

When rule skipping is built ([design-retraction.md](design-retraction.md)),
this rule also reads, once per evaluation:

```clojure
(dialog.definition/kind of: definition:<loud> is: :concept)
```

Only the concept in the head gets that read. `todo` in the premise does
not (maintainer, 2026-12-02: "Concept in premise does not really produce
anything, wheres concept in the conclusion does").

## 7. A command and a rule that writes

```clojure
(concept (todo/finish todo: ?t)
  (xyz.todo.finish/todo of: ?c is: ?t as: :entity in: :control cardinality: :one))

(concept (done ?t is: ?d)
  (xyz.todo/done of: ?t is: ?d as: :boolean cardinality: :one))

(rule (assert (done ?t is: true)) (todo/finish todo: ?t))
```

A command is a concept whose head names no entity. It is stored as a
concept is (built: `definition:BDeTbM…`, binding hash `B4rP2k…`). The
rule (built):

| entity | attribute | value |
|---|---|---|
| `rule:5phgv2…` | `dialog.rule/source` | the body, bytes |
| `rule:5phgv2…` | `dialog.rule/induces` | `concept:6ULMAJ…` |
| `rule:5phgv2…` | `dialog.rule/on` | `on:xyz.todo.finish/todo` |

and, proposed, a `source:` as in step 6, referencing `done` and
`todo/finish`.

## 8. A macro

```clojure
; A field that holds text.
(rule (syntax (concept (?name ?t is: ?x)
                (?name of: ?t is: ?x as: :text cardinality: :one)))
  (expand (text-field ?name)))

(text-field xyz.note/body)
```

Today the macro is kept in memory and `Definition::of` refuses it
("rule defines nothing"), so every row here is proposed.

The macro itself:

| entity | attribute | value |
|---|---|---|
| `definition:<M>` | `dialog.definition/kind` | `:macro` |
| `definition:<M>` | `dialog.definition/is` | the canonical form: its own word `@`, its variables labelled |
| `source:<S8>` | `dialog.source/form`, `/definition`, `/description` | as for a concept |
| `binding:<B8>` | `dialog.binding/name` | `"text-field"` |
| `binding:<B8>` | `dialog.binding/source` | `source:<S8>` |

The form that uses it is expanded before anything is stored. What it
writes is what the expansion writes, a concept, exactly as in step 1,
with one difference in the source map:

| entity | attribute | value |
|---|---|---|
| `definition:<N>` | `dialog.definition/kind`, `/is` | the concept the macro produced |
| `source:<S9>` | `dialog.source/form` | `(text-field xyz.note/body)`, as written |
| `source:<S9>` | `dialog.source/references` | `{name: "text-field", entity: definition:<M>}` |
| `source:<S9>` | `dialog.source/definition` | `definition:<N>` |
| `binding:<B9>` | `dialog.binding/name` | `"xyz.note/body"` |

So a stored definition never mentions a macro. Redefining `text-field`
changes what the next document means and nothing already stored.

## 9. Taking things back

Every stored thing is retracted by its entity. `(retract rule:…)` is
built; the other three are proposed.

| form | facts removed | what stops | what does not |
|---|---|---|---|
| `(retract rule:FXV6b1…)` | every `dialog.rule/*` fact of that rule | the rule: it derives nothing from the next read | its source map; what an inductive rule already wrote |
| `(retract binding:2WoQcm…)` | `dialog.binding/name`, `/signature`, `/source` | the name `todo` with those labels: a new document that calls it is refused as it would be had it never been defined | the definition, its rules, `task`, every stored query that used `todo` |
| `(retract definition:EjS9qm…)` | `dialog.definition/kind`, `/is` | every rule that asserts this concept is skipped, on every replica that sees the retraction. `todo` and `task`, if still bound to it, resolve to nothing | rules and queries that only read it; facts already written under its attributes; the source maps |
| `(retract source:<S1>)` | every `dialog.source/*` fact of it | a binding that points at it resolves to nothing | the definition |

Asserting a retracted definition again (writing the same form again
does it) brings its rules and names back: the entity is the same,
because it is made of the content.

Walking steps 1 to 6 through one retraction, `(retract definition:<loud>)`:

- `rule:FXV6b1…` is still stored, and is skipped. `(select (todo/loud ?t title: ?x))` answers nothing.
- A new document that writes `(todo/loud …)` is refused: the name resolves to nothing.
- `(rule (shout ?t is: ?x) (todo/loud ?t title: ?x))`, had one been stored, is unaffected as a rule. It reads `xyz.todo.loud/title`, which now nobody derives, so it answers nothing either, for that reason.
- Writing the `todo/loud` concept again un-skips the rule.
