# The notation (draft guide, round 3)

Everything in a space is a **fact**: `(subject :relation value)`.

```clj
(todo:1 :todo/title "Buy milk")
```

Variables start with `?`. `_` matches anything. `;` starts a comment.

Names with no namespace (`:name`, `:the`, `:invoke!`) belong to the
runtime. Everything a library defines has one (`:todo/title`).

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
an enum `[:todo :done]`, a record `{:title text :due (option text)}` (a
member typed `(option …)` may be left out), a list `(list text)`, and a
keyed collection `{text entity}` (one entry per key; `:cardinality` then
applies per key).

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
are. `:name` names a rule; names are unique. The comment above a form is
its `:description`.

```clj
; A finished todo is archived.
(assert (?todo :todo/archived true)
  :name :todo/archive-done

  (?todo :todo/status :done))
```

## Commands

A command is nothing new: it is a claim that rules read, on whatever
subject suits it. `:invoke!` is an entity every space has, for a command
that is not about one entity in particular:

```clj
; Create a todo.
(claim (:invoke! :todo/create {:title text :due (option text)})
  {:the :app.todo/create :cardinality :many :in :control})
```

A command usually goes `:in :control`, so that its facts are not kept
and only trigger rules. Nothing requires it.

To invoke it, assert it:

```clj
(:invoke! :todo/create {:title "Buy milk"})
```

`:invoke!` says a command was invoked. A rule gives it its effect:

```clj
(assert (?todo :todo/title ?title :todo/status :todo :todo/due (option ?due))
  :name :todo/add

  (:invoke! :todo/create {:title ?title :due (option ?due)})
  ({:title ?title} entity/from ?todo))
```

Invoking it twice with the same title derives the same `?todo`, so there
is still one todo.

What is special about `:invoke!` is one rule of the standard library:
every fact asserted on it is also scheduled as a **task**:

```clj
(?task :perform! {:todo/create {:title "Buy milk"}})
```

`?task` is an entity derived from the command's name and its payload.
Read `:perform!` only when the rule has to report how the command ended;
it then writes `:command/status` on the task. Both are transient.

```clj
(assert* [(?todo :todo/status :done)
          (?task :command/status :done)]
  :name :todo/finish

  (?task :perform! {:todo/complete {:todo ?todo}}))
```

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
      [:button {:onclick (:invoke! :todo/complete {:todo ?todo})} "Done"]]))
```

- `{todo}` in the path captures a part of the URL, read with
  `(?site :site/param {:todo ?todo})`.
- Markup is `[:tag {attributes} children…]`.
- An event attribute such as `:onclick` holds the fact to assert when the
  event fires.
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
