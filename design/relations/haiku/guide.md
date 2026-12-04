# The notation (draft guide, round 2)

Everything in a space is a **fact**: `(subject :relation value)`.

```clj
(todo:1 :todo/title "Buy milk")
```

Variables start with `?`. `_` matches anything. `;` starts a comment. The
comment above a form is its description.

## claim: declare a relation that is stored

```clj
; A todo's title.
(claim (entity :todo/title text)
  {:the :app.todo/title :cardinality :one})
```

- `(entity :todo/title text)`: the subject's type, the relation's name, the
  value's type.
- `:the` is the attribute the facts are stored under.
- `:cardinality :one`: a new value replaces the old one. `:many`: values
  accumulate.
- `:in :control` (optional): facts of this relation are transient. They
  trigger rules and are not kept.

Value types: `text`, `entity`, `boolean`, `natural`, `float`, `keyword`,
an enum `[:todo :done]`, a record `{:title text :due text}`, a list
`(list text)`, and a keyed collection `{position entity}` (one entry per
key; `:cardinality` then applies per key).

## Reading facts

A premise reads facts. Several relations of one subject go in one form:

```clj
(?todo :todo/title ?title :todo/status ?status)
```

A value that may be missing is read with `option`. The row still matches
when it is absent:

```clj
(?todo :todo/due (option ?due))
```

A record is read by naming the members you want:

```clj
(?todo :todo/item {:title ?title})
```

## query: name a relation that is computed

```clj
; A todo with its title and status.
(query (?todo :todo/item {:title ?title :status ?status})
  (?todo :todo/title ?title :todo/status ?status))
```

The head `(?todo :todo/item {...})` is what the query answers. The forms
after it are premises; all must hold. A query stores nothing, and a
premise reads it exactly as it reads a stored relation. Several queries
with the same relation name in their heads all contribute rows.

`option` is written only in a premise. A record member whose variable
has no value is left out of the record.

## assert: state facts, or a rule that states them

`assert` takes one head: one subject with one or more of its relations.
With nothing after the head it is plain data:

```clj
(assert (todo:1 :todo/title "Buy milk" :todo/status :todo))
```

With premises after the head it is a rule. The head is what gets
asserted; every form after it in parentheses is a premise, a condition
that is read and never asserted. Whenever all the premises hold, the
head is asserted:

```clj
(assert (?todo :todo/archived true)
  (?todo :todo/status :done))
```

This reads: a todo whose status is done is archived.

`assert*` is the same with several heads, in a list. Use it when the
facts are about more than one subject:

```clj
(assert* [(?todo :todo/archived true)
          (?list :list/dirty true)]
  (?todo :todo/status :done)
  (?list :list/item {_ ?todo}))
```

A premise may read a stored relation or a query, in the same way.

`({…} entity/from ?e)` is a premise that gives the entity derived from
the record. The same record always gives the same entity, so a rule that
runs twice on the same input names the same entity and adds nothing.

## Attributes on a definition

Pairs of a keyword and a value written right after the head of any
definition (`claim`, `query`, `assert`, `assert*`) are facts about that
definition: its name, a description, how a tool should present it. They
are not conditions and not part of what it means. Premises are always in
parentheses; attributes never are.

```clj
(assert (?todo :todo/archived true)
  :name :todo/archive-done
  :description "A finished todo is archived"

  (?todo :todo/status :done))
```

## Commands

A command is a claim whose subject is `:invoke!`, in `:control`:

```clj
; Create a todo.
(claim (:invoke! :todo/create {:title text})
  :palette/verb ["add" "new todo"]
  :palette/role {:title :object}
  {:the :app.todo/create :cardinality :many :in :control})
```

- `:palette/verb`: the words the command palette knows it by.
- `:palette/role`: the slot each member fills in a typed sentence:
  `:object` (the thing acted on), `:goal` (to what), `:source` (from
  what).
- Every command a page or the palette can invoke has a claim like this.

To invoke it, assert it. Because it is `:in :control` the fact is not
kept; it only triggers rules:

```clj
(:invoke! :todo/create {:title "Buy milk"})
```

A rule gives the command its effect by reading the invocation:

```clj
(assert (?todo :todo/title ?title :todo/status :todo)
  :name :todo/add
  :description "Makes a new todo"

  (:invoke! :todo/create {:title ?title})
  ({:title ?title} entity/from ?todo))
```

Invoking it twice with the same title derives the same `?todo`, so there
is still one todo.

When something has to report back, read the **task** instead. The
standard library turns every invocation into one:

```clj
(?task :perform! {:todo/create {:title "Buy milk"}})
```

`?task` is an entity derived from the command's name and its payload, so
the same invocation is always the same task. `:perform!` and
`:command/status` are `:in :control` too. A rule writes a receipt on the
task, and whoever invoked the command reads it there:

```clj
(assert* [(?todo :todo/status :done)
          (?task :command/status :done)]
  :name :todo/complete

  (?task :perform! {:todo/complete {:todo ?todo}}))
```

An **offer** tells the palette on which pages a command can run and what
is already known there. It is a query. Its subject is the page's site;
its value is the command's name with the part of the payload that is
known. The palette asks for the rest:

```clj
(query (?site :palette/offer {:todo/complete {:todo ?todo}})
  (?site :site/param {:todo ?todo}))
```

## Pages

A page is a query on the tab's `?site` with a `:route/path`. It answers a
view whose `:html/render` is markup:

```clj
; One todo on its own page.
(query (?site :todo/page ?view)
  :route/path "/todos/{todo}"
  (?site :site/param {:todo ?todo})
  (?todo :todo/title ?title :todo/status ?status)
  (?view :html/render
    [:article
      [:h1 ?title]
      [:p ?status]
      [:button {:onclick (:invoke! :todo/complete {:todo ?todo})} "Done"]]))
```

- `{todo}` in the path captures a part of the URL. It is read with
  `(?site :site/param {:todo ?todo})`.
- Markup is `[:tag {attributes} children…]`.
- An event attribute such as `:onclick` holds the fact to assert when the
  event fires.
- `(... X)` repeats `X` once per row the premises match:

```clj
(query (?site :todo/index ?view)
  :route/path "/todos"
  (?todo :todo/title ?title)
  (?view :html/render
    [:ul (... [:li [:a {:href (str "/todos/" ?todo)} ?title]])]))
```
