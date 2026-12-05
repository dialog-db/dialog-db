# From what an author writes to what a branch holds (draft)

2026-12-05. The maintainer asked on 2026-12-04 for "all the phases of
the specific forms": what parsing gives, what analysis gives, what the
canonical form is, where macros expand, what a nested concept becomes,
and what a reverse lookup becomes; and on 2026-12-05 for "how things get
stored and indexed inside db". This is a draft by the supervising
session, in the relation notation as it stands in
[`relations/core.md`](../relations/core.md).

Each step is marked:

- **built**: the notation branch does this today, for today's notation;
- **decided**: the maintainer decided it, and nothing does it yet;
- **proposed**: the supervising session's, an opinion;
- **open**: nobody has an answer, and the step after cannot be drawn
  without one.

His three corrections of 2026-12-04 are applied: an entity's prefix
says what kind of form it is; what is kept of the source is a map back
to it and not the source; canonical variables are `?$0`, `?$1`.

## The library

```clj
; A to-do's title.
(claim (entity :todo/title text)
  {:the :app.todo/title :cardinality :one})

(claim (entity :todo/status [:todo :done])
  {:the :app.todo/status :cardinality :one})

; The to-dos on a list.
(claim (entity :list/item entity)
  {:the :app.list/item :cardinality :many})

(claim (:invoke! :todo/complete {:todo entity})
  {:the :app.todo/complete :cardinality :many :in :control})

; A to-do as one record.
(concept (?todo :todo/card {:title ?title :status ?status})
  (?todo :todo/title ?title :todo/status ?status))

; The cards of a list. It reads a concept, and it reads `:list/item`
; from the list to the to-do while the to-do is what it is about.
(concept (?todo :todo/listed {:list ?list :title ?title})
  (?list :list/item ?todo)
  (?todo :todo/card {:title ?title}))

; Completing a to-do makes it done.
(assert (?todo :todo/status :done)
  :name :todo/finish
  (:invoke! :todo/complete {:todo ?todo}))
```

## The phases

| | phase | takes | gives | status |
|---|---|---|---|---|
| 1 | read | text | a tree for each form, each part with where it was written; the comment above a form | built |
| 2 | expand | a tree | trees of base forms only: `claim` and `do` | built for today's forms; `do` on `feat/notation-core-form`, pull request 964 |
| 3 | resolve | a base form | the same with every name replaced by what it names | built for today's forms; **open** for a derived relation, below |
| 4 | canonicalize | a resolved form | one spelling for everything that means the same | built for today's forms (`definition.rs`, `closure.rs`) |
| 5 | identify | a canonical form | an entity: a prefix and a hash | built, with one prefix |
| 6 | map | the tree of 1 and the form of 4 | what is needed to print the author's form back from the canonical one | proposed |
| 7 | store | 5 and 6 | facts, in the commit that applies the document | built for rules; proposed for the rest |
| 8 | lower | a stored `do` | what the engine runs | built for today's rules; **open** for the relation notation |

Each phase below is shown for the three kinds of form in the library.

## 1. Read

Nothing is interpreted. `(?todo :todo/title ?title :todo/status
?status)` is an application of four parts after its first. The comment
above a form is kept with it (decided: a comment is sugar for
`:description`).

## 2. Expand

Rules about syntax rewrite until only `claim` and `do` are left.

```clj
(concept (?todo :todo/card {:title ?title :status ?status})
  (?todo :todo/title ?title :todo/status ?status))
```
becomes
```clj
(do {:effect #{(deduce (?todo :todo/card {:title ?title :status ?status}))}
     :when   #{(?todo :todo/title ?title)
               (?todo :todo/status ?status)}
     :description "A to-do as one record."})
```

Three things happened, each by a rule about syntax: `concept` became
`deduce` and then a `do`; the fact with two relations became two facts
(proposed as the reader's work, [`core.md`](../relations/core.md)); the
comment became a key.

```clj
(assert (?todo :todo/status :done)
  :name :todo/finish
  (:invoke! :todo/complete {:todo ?todo}))
```
becomes
```clj
(do {:effect #{(assert (?todo :todo/status :done))}
     :when   #{(:invoke! :todo/complete {:todo ?todo})}
     :name   :todo/finish
     :description "Completing a to-do makes it done."})
```

A `claim` is a base form and is not expanded.

After this phase no macro is left in anything. Redefining a macro
changes what the next document means and nothing already stored
(decided, 2026-12-03: macros are stored and their uses are expanded
before storing).

## 3. Resolve

A relation's short name is replaced by what it names, so that nothing
stored follows a name (decided, 2026-12-02: "a stored rule is never
recompiled; nothing stored follows a name").

For a relation a `claim` declares, what it names is the claim's
attribute, with its type, cardinality and layer:

```clj
(?todo :todo/title ?title)
```
becomes
```clj
(?todo :app.todo/title ?title)      ; text, one, kept
```

So a `claim` is what the earlier design called a binding: the one
place a short name is tied to what it means. Writing the claim again
with another `:the` moves the name and changes nothing already stored.

The reverse lookup needs nothing of its own. `(?list :list/item
?todo)` is a read of `:app.list/item` whose value is the variable the
concept is about. Which side of a fact a concept's subject stands on
is not a property of the form; it is a choice of index when the read
runs (phase 8).

**Open: what a read of a derived relation becomes.** `(?todo
:todo/card {:title ?title})` reads a concept. The earlier design
replaced a call with the body of what it called, so that a stored
definition was closed. That rested on a query having one body. On
2026-12-04 the maintainer decided that definitions of one concept are
alternatives, each adding rows, and a library may add one later. A
body cannot be put in the place of a read whose bodies are several and
not all written yet. Three ways it could go:

| | the read becomes | a definition added later | follows a name |
|---|---|---|---|
| A | the bodies of the definitions that exist when it is written, as alternatives | is not seen by what is already stored | no |
| B | the name | is seen | yes, against the decision of 2026-12-02 |
| C | an attribute, as for a stored relation: the concept's relation is claimed too, `{:the :app.todo/card}`, and every definition deduces that attribute | is seen, since it deduces the same attribute | no: the attribute is not a name, it is what the name meant when written |

The supervising session leans to C, an opinion. It is how a stored
relation already works, and how the engine already ties a rule to what
it concludes (`dialog.rule/derives` is an attribute). What it costs:
a derived relation needs its `:the` said somewhere, by a `claim` of its
own or by `concept` making one, and its value's type with it.

## 4. Canonicalize

One spelling for everything that means the same (built for today's
forms): variables are renamed in the order the engine's rule labelling
gives them, the members of a set and the keys of a record are put in
order, an equality to a constant is carried into the place it
constrains, and keys that say something about the definition are left
out.

```clj
(do {:effect #{(deduce (?$0 :app.todo/card {:status ?$1 :title ?$2}))}
     :when   #{(?$0 :app.todo/status ?$1)
               (?$0 :app.todo/title ?$2)}})
```

`:name` and `:description` are not in it (decided, 2026-12-04:
attributes on a definition are not part of what it is). So the same
`do` written with other variable names, under another short name for a
relation, in another order, or with another description is one
canonical form.

A `claim`'s canonical form is its attribute, the subject's type, the
value's type, its cardinality and its layer. The short name is not in
it: two names for one attribute are one claim.

## 5. Identify

An entity is a prefix and the hash of the canonical form. Proposed
prefixes, by what the base form is and not by the word the author
used, since `concept`, `deduce` and `view` are one base form:

| base form | entity | today |
|---|---|---|
| `claim` | `relation:<hash>` | the engine has an entity for a concept by its attributes, `concept:<hash>`; whether an attribute alone has one was not read |
| `do` that deduces, asserts or retracts | `rule:<hash>` | `rule:<hash>`, for a rule of one head |
| `do` that concludes syntax | `macro:<hash>` | none; a macro is kept in memory |

**Open**, from [`core.md`](../relations/core.md): a primitive rule has
one head, so today a `do` with three effects is three `rule:` entities
and not one.

## 6. Map

What is kept of what the author wrote is what the canonical form lost,
and no more (the maintainer, 2026-12-04: "we would not store source
but rather store source mapping info so that original source could be
derived from the definition").

For the concept above:

| lost in | what | kept as |
|---|---|---|
| 2 | the word, `concept` | `:form :concept` |
| 2 | that two facts were written as one | which premises share a form |
| 3 | the short names, `:todo/title` for `:app.todo/title` | attribute to name, as written |
| 4 | the variables' names | `[?todo ?status ?title]`, by position |
| 4 | the order of premises and of a record's keys | a permutation |

A use of a macro a library defined is kept the same way: the word and
what its pattern bound, enough to print `(text-field xyz.note/body)`
back from what it expanded to.

Two authors who spell one definition differently share the `rule:`
entity and have a map each. So a map cannot be a fact of cardinality
one on the rule. **Open**: whether a map is an entity of its own,
`source:<hash>`, as in the earlier design, or a record among many on
the rule.

## 7. Store

A `claim`:

| entity | attribute | value | status |
|---|---|---|---|
| `relation:<R>` | `dialog.relation/the` | `:app.todo/title` | proposed |
| `relation:<R>` | `dialog.relation/subject` | `entity` | proposed |
| `relation:<R>` | `dialog.relation/value` | `text` | proposed |
| `relation:<R>` | `dialog.relation/cardinality` | `:one` | proposed |
| `relation:<R>` | `dialog.relation/in` | none: kept | proposed |
| `relation:<R>` | `dialog.relation/name` | `:todo/title`, many | proposed: the short names it is known by |

A `do`:

| entity | attribute | value | status |
|---|---|---|---|
| `rule:<D>` | `dialog.rule/source` | the canonical form | built, for a rule's body |
| `rule:<D>` | `dialog.rule/derives` | `:app.todo/card` | built, as `on:<attribute>` |
| `rule:<D>` | `dialog.rule/reads` | `:app.todo/status`, `:app.todo/title` | built |
| `rule:<D>` | `dialog.rule/induces`, `dialog.rule/on` | for a `do` that asserts: what it writes and what wakes it | built |
| `rule:<D>` | `dialog.name` | `:todo/finish` | proposed: `:name`, a relation the runtime claims |
| `rule:<D>` | `dialog.description` | the comment | built as `syntax.meta/description` |
| `rule:<D>` or `source:<S>` | the map of phase 6 | | proposed, open as above |

A library's own key, `:route/path "/todos/{todo}"`, is a fact about
the `rule:` entity under the attribute its own claim gives it.

Everything a document defines is written in the one commit that
applies it, and a refused document writes none of it (decided).

## How it is found

A branch keeps every fact findable by its entity, by its attribute and
by its value. So "indexing" here is choosing which facts to write
beside a definition so that each question is one range read and never
a scan of every definition. The questions, and the fact that answers
each:

| question | asked by | read |
|---|---|---|
| what does `:todo/title` mean | phase 3, for a new document | `dialog.relation/name` by value |
| which rules deduce `:app.todo/card` | a select or a subscription of it | `dialog.rule/derives` by value (built) |
| which rules does a change to `:app.todo/status` wake | a commit | `dialog.rule/on`, `dialog.rule/reads` by value (built) |
| what is the rule named `:todo/finish` | a retraction, a listing | `dialog.name` by value |
| what does this space define | a listing | every entity with `dialog.relation/the`; every entity with `dialog.rule/source` |
| which views does this space have | a host | the rules that derive a relation whose value's type is a collection from display to markup |
| what is this rule's page | a router | `:route/path` by value |
| how was this written | an editor, an inspector | the map, from the rule's entity |

## 8. Lower

What the engine runs. Built for today's rules. **Open** for the
relation notation, and not drawn here: the engine concludes a concept,
a set of attributes of one entity, and a relation whose value is a
record, `{:title ?title :status ?status}`, has to become that or
something new. The port of 2026-12-04 found the pieces
(`relations/port/FINDINGS.md`); nobody has put them in order.

## What is open, in the order it blocks

1. What a read of a derived relation becomes (phase 3). It decides
   what a concept's entity is and whether `concept` needs a `claim`.
2. Whether a `do` is one stored entity or one for each effect (phase
   5).
3. Whether a map is an entity of its own (phase 6).
4. What a record-valued relation lowers to (phase 8).
