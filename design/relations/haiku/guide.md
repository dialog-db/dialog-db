# The notation (draft guide, round 3)

> 2026-12-07: a command is declared with `command`, sent by its name and
> payload, and received as an ordinary fact whose subject is the
> invocation. A rule that writes and has no name is stored but not
> active, and `:name` is an assertion a built-in rule reacts to. A
> repeat's rows follow the positional attribute they are read from. See
> `design/stored-definitions/journal.md`, 2026-12-07.
>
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
`:name` is an assertion a built-in rule reacts to, and a name is what
keeps a definition active: a rule that writes and has no name is stored
but not active. The comment above a form is its `:description`.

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

A command is declared with `command`, its name, its payload's type and
its attribute:

```clj
; Create a todo.
(command (:todo/create {:title text :due (option text)})
  {:the :app.todo/create})
```

`command` is a written form, like `concept` and `view`. It expands to an
ordinary claim, of any entity, with the rest filled in:

```clj
(claim (entity :todo/create {:title text :due (option text)})
  {:the :app.todo/create :cardinality :many :in :control})
```

Its channel is its layer: a command goes `:in :control`, so its facts
are not kept and only trigger rules.

To send it, write its name and its payload, from a view's handler, a
rule's conclusion, or as data:

```clj
(:todo/create {:title "Buy milk"})
```

The entity of the fact a send writes, the **invocation**, is derived
from the relation and the payload by an ordinary formula, `entity/from`.
A send in a rule expands to that formula as a premise and the write, so
the primitive forms gain nothing new:

```clj
:when   #{({:relation :app.todo/create :payload ?payload}
           entity/from ?invocation)}
:assert #{(:control claim/many
            {:the :app.todo/create :of ?invocation :is ?payload})}
```

The payload is stored as one value. Two sends with equal payloads are
one invocation.

A rule receives a command by reading it as an ordinary fact whose
subject is the invocation. A receive always writes the subject: a rule
that works under the invocation binds it, and can report how the
command ended by writing `:command/status` on it:

```clj
(assert* [(?todo :todo/title ?title :todo/status :todo :todo/due (option ?due))
          (?task :command/status :done)]
  :name :todo/add

  (?task :todo/create {:title ?title :due (option ?due)})
  ({:todo ?task} entity/from ?todo))
```

Sending it twice with the same payload is one invocation, which derives
the same `?todo`, so there is still one todo.

A rule that wants no receipt writes `_` for the subject:

```clj
(assert (?todo :todo/status :done)
  :name :todo/mark-done

  (_ :todo/complete {:todo ?todo}))
```

The short form is a send only. Written in a rule's `:when` or `:unless`,
`(:todo/complete {:todo ?todo})` is refused, and the error shows the
receive spelling, `(?invocation :todo/complete {…})` or
`(_ :todo/complete {…})`.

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

The rows of a repeat come in the order of the positional attribute they
are read from: on the list page of `todo.clj`, the positions of
`:list/item`, which `:list/entry` reads. To order them by something
else, derive a second positional relation keyed by it, and read the rows
from that.
