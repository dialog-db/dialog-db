# The notation (draft guide, round 1)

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
after it are premises; all must hold. A query stores nothing. Several
queries with the same name all contribute rows.

## assert: state facts, or a rule that states them

With no premises it is plain data:

```clj
(assert [(todo:1 :todo/title "Buy milk")
         (todo:1 :todo/status :todo)])
```

With premises it is a rule. Whenever the premises hold, the facts in the
list are asserted:

```clj
(assert [(?todo :todo/archived true)]
  (?todo :todo/status :done))
```

`(?e entity/from {…})` as a premise gives an entity derived from the
record: the same record always gives the same entity.

## Attributes on a definition

Key and value pairs written after the head of a definition are facts
about that definition. They are not part of what it means.

```clj
(assert
  :db/name :archive-done
  [(?todo :todo/archived true)]
  (?todo :todo/status :done))
```

## Commands

A command is a claim whose subject is `:invoke!`, in `:control`:

```clj
; Create a todo.
(claim (:invoke! :todo/create {:title text})   ; title: what to do
  :palette/verb ["add" "new todo"]
  :palette/role {:title :object}
  {:the :app.todo/create :cardinality :many :in :control})
```

- `:palette/verb`: the words the command palette knows it by.
- `:palette/role`: which grammatical slot each member fills.

To invoke it, assert it:

```clj
(:invoke! :todo/create {:title "Buy milk"})
```

The standard library turns every invocation into a **task**:

```clj
(?task :perform! {:todo/create {:title "Buy milk"}})
```

`?task` is an entity derived from the command's name and its payload. A
command's rule reads `:perform!`, never `:invoke!`, and may write a
receipt on the task:

```clj
(assert
  :db/name :create-todo
  [(?todo :todo/title ?title)
   (?todo :todo/status :todo)
   (?task :command/status :done)]
  (?task :perform! {:todo/create {:title ?title}})
  (?todo entity/from {:todo ?title}))
```

An **offer** tells the palette where a command can run and what is
already known there. Its subject is the page's site; its value is the
command's name with part of its payload:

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
