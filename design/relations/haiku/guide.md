# The notation (draft guide, round 3)

> 2026-12-06: commands rewritten: a command is claimed with no subject,
> sent by asserting it and received by reading it; `:invoke!`,
> `:perform!` and the library rule are gone. Every `:the` has a dotted
> domain, a claim is identified by its name and signature, a record is
> one value, and a concept's relation is a claim. See
> `design/stored-definitions/journal.md`, 2026-12-06, "the check-in
> after the first night".

Everything in a space is a **fact**: `(subject :relation value)`.

```clj
(todo:1 :todo/title "Buy milk")
```

Variables start with `?`. `_` matches anything. `;` starts a comment.

Names with no namespace (`:name`, `:the`) belong to the runtime.
Everything a library defines has one (`:todo/title`).

## claim: declare a relation that is stored

```clj
; A todo's title.
(claim (entity :todo/title text)
  {:the :app.todo/title :cardinality :one})
```

- `(entity :todo/title text)`: the subject's type, the relation's name, the
  value's type.
- `:the` is the attribute the facts are stored under. It is
  `domain/name`, and the domain holds a `.`: `:app.todo/title`, never
  `:todo/title`.
- `:cardinality :one`: a new value replaces the old one. `:many`: values
  accumulate.
- `:in :control` (optional): facts of this relation are transient. They
  trigger rules and are not kept.

A claim is identified by its name and its signature, the types written
beside the name. Two claims of one name and different types are both
allowed; a use goes to the one its values fit, and a use that fits both,
or neither, is refused.

Value types: `text`, `entity`, `boolean`, `natural`, `float`, `keyword`,
an enum `[:todo :done]`, a record `{:title text :due (option text)}` (a
member typed `(option …)` may be left out), a list `(list text)`, and a
keyed collection `{text entity}` (one entry per key; `:cardinality` then
applies per key).

A value spelled as one value is stored as one value. A record is one
value under the claim's attribute, not an attribute per member.

## Reading facts

A premise reads facts. Several relations of one subject go in one form:

```clj
(?todo :todo/title ?title :todo/status ?status)
```

`option` reads a value that may be missing. The row still matches when
it is absent, and the variable then has no value:

```clj
(?todo :todo/due (option ?due))
```

A record is read by naming the members you want:

```clj
(?todo :todo/card {:title ?title})
```

A relation with many values gives one row per value. `distinct` gathers
them into one set instead, in a query:

```clj
(?todo :todo/tag (distinct ?tags))
```

`({…} entity/from ?e)` gives the entity derived from the record. The
same record always gives the same entity.

An entity is written as a literal, `todo:1`. `(?text entity/parse ?e)`
gives the entity a text names, for text that arrives as text. A capture
in a page's path needs neither: it is read as a literal, so in
`/todos/todo:1` the capture is the entity `todo:1`.

## query: name a relation that is computed

```clj
; A todo with its title, its due date if it has one, and all its tags.
(query (?todo :todo/card {:title ?title :due (option ?due) :tags (distinct ?tags)})
  (?todo :todo/title ?title
         :todo/due (option ?due)
         :todo/tag (distinct ?tags)))
```

The head `(?todo :todo/card {...})` is what the query answers. The forms
after it are premises; all must hold. The definition is stored; the rows
it answers are computed, not written as facts. A premise reads a query
exactly as it reads a stored relation. Several queries with the same
relation name in their heads all contribute rows.

A variable read with `option` is written `(option ?due)` in the head
too, and one gathered with `distinct` is written `(distinct ?tags)`
there. Written bare in the head, the query does not compile.

## concept: name a relation that is derived

A concept is a rule that derives a relation. It gets no `:the` of its
own: its relation is a claim declared for it.

```clj
; An item of the list, as one record.
(claim (entity :grocery/item {:name text :done boolean})
  {:the :demo.grocery/item :cardinality :many})

; Something on the list.
(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))
```

Or the head spells its relation in full, with a dotted domain, and the
concept declares the claim of it itself:

```clj
(concept (?item :demo.grocery/entry {:name ?name})
  (?item :grocery/name ?name))
```

A concept of a short name with no claim declared for it is refused, and
so is a concept that says `:the`. Its record is one value under the
claim's attribute. A `view` is written the same way, its markup bound
in its body.

## assert: state facts, or a rule that states them

`assert` takes one head: one subject with one or more of its relations.
With nothing after the head it is plain data:

```clj
(assert (todo:1 :todo/title "Buy milk" :todo/status :todo))
```

With premises after the head it is a rule. The head is what gets
asserted; every form after it in parentheses is a premise, a condition
that is read and never asserted. Whenever all the premises hold, the
head is asserted. If a premise has no match, nothing is asserted:

```clj
(assert (?todo :todo/archived true)
  (?todo :todo/status :done))
```

`assert*` is the same with several heads, in a list. Use it when the
facts are about more than one subject:

```clj
(assert* [(?todo :todo/archived true)
          (?list :list/dirty true)]
  (?todo :todo/status :done)
  (?list :list/item {_ ?todo}))
```

An optional variable is `(option ?x)` in a head as well. When it has no
value, that one relation is not asserted and the rest of the head is:

```clj
(assert (?copy :todo/title ?title :todo/due (option ?due))
  (?todo :todo/title ?title :todo/due (option ?due))
  ({:copy-of ?todo} entity/from ?copy))
```

## Attributes on a definition

Pairs of a keyword and a value written right after the head of any
definition are facts about that definition, not conditions and not part
of what it means. Premises are always in parentheses; attributes never
are. `:name` names a rule; names are unique. The name is not part of
what the rule is: the same rule under another name is the same rule.
How a name is kept (an assertion a built-in rule reacts to, or a
reversed relation), and whether a rule that writes may go without one,
are not decided. The comment above a form is its `:description`.

```clj
; A finished todo is archived.
(assert (?todo :todo/archived true)
  :name :todo/archive-done

  (?todo :todo/status :done))
```

## Commands

A command has two ends, like a channel: you send something, and a rule
receives it. Asking for a command and the invocation that work happens
under stay two things.

A command is a relation whose subject is derived. Its claim has no
subject:

```clj
; Create a todo.
(claim (:todo/create {:title text :due (option text)})
  {:the :app.todo/create :cardinality :many :in :control})
```

The entity of each of its facts, the **invocation**, is derived from
what the fact says: its attribute and its payload. The same command
with the same payload is the same invocation. Its channel is its layer:
a command goes `:in :control`, so its facts are not kept and only
trigger rules.

To send it, assert it with no subject:

```clj
(:todo/create {:title "Buy milk"})
```

A rule receives it by reading it in a premise. A rule that wants no
receipt leaves the subject out:

```clj
(assert (?todo :todo/title ?title :todo/status :todo :todo/due (option ?due))
  :name :todo/add

  (:todo/create {:title ?title :due (option ?due)})
  ({:title ?title} entity/from ?todo))
```

Sending it twice with the same title derives the same `?todo`, so there
is still one todo.

A rule that works under the invocation binds it as the subject, and can
report how the command ended by writing `:command/status` on it:

```clj
(assert* [(?todo :todo/status :done)
          (?task :command/status :done)]
  :name :todo/finish

  (?task :todo/complete {:todo ?todo}))
```

Two writes are refused. A command asserted under a subject it names,
`(task:1 :todo/create {…})`, is refused: its subject is derived, never
spelled. A relation claimed with a subject and written with none,
`(:todo/title "x")`, is refused too: a subject left out by mistake does
not become a derived one.

Nothing is checked when a command is delivered. Checks, when there are
any, assert more facts on the same invocation, a refusal among them.
Where those checks live is not decided.

## Pages

A page is a query on the tab's `?site` with a `:route/path`. It answers a
view whose `:html/render` is markup:

```clj
; One todo on its own page.
(query (?site :todo/page ?view)
  :route/path "/todos/{todo}"
  (?site :site/param {:todo ?todo})
  (?todo :todo/title ?title :todo/due (option ?due))
  (?view :html/render
    [:article
      [:h1 ?title]
      [:p "Due " ?due]
      [:button {:onclick (:todo/complete {:todo ?todo})} "Done"]]))
```

- `{todo}` in the path captures a part of the URL, read with
  `(?site :site/param {:todo ?todo})`.
- Markup is `[:tag {attributes} children…]`.
- An event attribute such as `:onclick` holds a send: the command to
  send when the event fires, written as you would send it.
- An element that uses an optional variable with no value is left out:
  a todo with no due date gets no `[:p "Due " …]`.
- `(... X)` repeats `X` once per row the premises match:

```clj
(query (?site :todo/index ?view)
  :route/path "/todos"
  (?todo :todo/title ?title)
  (?view :html/render
    [:ul (... [:li [:a {:href (str "/todos/" ?todo)} ?title]])]))
```

How the rows of a repeat are ordered is not decided. Today they come in
the sort order of the records the premises answer, which is an accident
and not a stated order.
