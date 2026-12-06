# Definitions

The [Queries](./queries.md) chapter ended with rules: Bob's phone pulls a rule Alice wrote and starts using it. This chapter follows one rule from the text Bob types to the facts his replica stores, and back to text when someone asks to see it. It is a specification of a design that is not built yet, so every statement carries one of four labels:

- **decided**: the maintainer has agreed it, and it is stated as the design (journal, `design/stored-definitions/journal.md`, entry of 2026-12-06, "two forms, agreed");
- **proposed, not settled**: the supervising session's proposal, which the maintainer has not confirmed;
- **run**: measured, with the run cited. Runs on `main` at `9459be00` are scratch tests in `rust/dialog-repository/src/repository/branch/` that are not committed; runs of the notation are on the branch `feat/notation-stored-do` (`61181712`), in `rust/dialog-notation/tests/scratch_guide_definitions.rs`, also not committed;
- **read**: taken from the engine's source on `main`, with a file and line.

Every listing in this chapter is in the spelling of the design. Where a run was made on a branch that reads an older spelling, the chapter gives the result and not the older text.

## The design in five sentences

A rule is one of two forms, and cannot be both (decided):

```clj
(deduce {:when #{…} :unless #{…} :assert #{…}})
(induce {:when #{…} :unless #{…} :assert #{…} :retract #{…}})
```

A **deductive** rule, `deduce`, concludes facts that hold while its match holds and are never kept; it has no `:retract`, because retracting a deduction does nothing: the fact is concluded again the next time it is asked for. An **inductive** rule, `induce`, writes when a match comes to hold; the assertions and retractions of one match land in one commit, retractions first. Every member of every set is a **fact pattern**, a formula or a constraint; formulas and constraints are relations too, named by reference. A definition is stored as one canonical form and addressed by its hash; a **source map** beside it, never hashed, holds the hash and the names it was written with, so it can be shown back as written.

## What Bob wrote

Bob's list has names, done flags and tags. Each item shows a checkbox. Ticking it invokes a command, and a rule reads the command and flips whether the item is done. Here is everything, in the written forms of `design/relations/haiku/guide.md` (*proposed, not settled*: only `deduce` and `induce` are decided; `claim`, `concept`, `view` and the short `assert` are written forms that expand to them):

```clj
; A grocery item's name.
(claim (entity :grocery/name text)
  {:the :demo.grocery/name :cardinality :one})

; Whether it has been picked up.
(claim (entity :grocery/done boolean)
  {:the :demo.grocery/done :cardinality :one})

; Labels. An item can have several.
(claim (entity :grocery/tag text)
  {:the :demo.grocery/tag :cardinality :many})

; Toggling an item. A command: it wakes rules and is not kept.
(claim (:invoke! :grocery/toggle {:item entity})
  {:the :demo.grocery/toggle :cardinality :many :in :control})

; Something on the list.
(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))

; Toggling an item flips whether it is done.
(assert (?item :grocery/done ?flipped)
  :name :grocery/flip

  (:invoke! :grocery/toggle {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped))

; An item as a line of the list.
(view (?item :grocery/row {:html ?view})
  (?item :grocery/item {:name ?name :done ?done})
  (?view = [:li
             [:input {:type "checkbox" :checked ?done
                      :onchange (:invoke! :grocery/toggle {:item ?item})}]
             ?name]))
```

A **claim** declares a stored relation: its short name, its value type, its cardinality and the attribute its facts are kept under (`:the`). A **command** is a claim like any other, here on `:invoke!`, an entity every space has for a command that is not about one entity in particular, and `:in :control`, so its facts are not kept and only wake rules (`guide.md`, "Commands"). A **concept** declares a derived relation and the rule that derives it; a **view** derives markup. Both expand to a `deduce`. The short **`assert`** is a head, its name, and its premises, and expands to an `induce`. The flip is the engine's `boolean/not` (`rust/dialog-query/src/formula/logic.rs:57`).

In the view, `:onchange` is an event attribute: it "holds the fact to assert when the event fires" (`guide.md`, "Pages"). Ticking the box asserts `(:invoke! :grocery/toggle {:item ?item})` for that row's item, and the rule does the rest. The standard library also schedules a task on `:perform!` for every `:invoke!` (`guide.md`, "Commands"; `todo.clj`, `:command/perform`); this chapter does not need it.

The toggle has no `:retract`. `:grocery/done` is of cardinality one, and an assertion through `claim/one` replaces the value the cell holds (*run*, `scratch_toggle_tests.rs`, in the [warts](#what-does-not-work-yet-and-what-might-not-work)).

## The way down

A definition goes through five steps on its way into the store. Each step throws something away, and the source map catches what can be given back:

<figure class="dg">
<svg class="dg" viewBox="0 0 680 250" width="680" height="250" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Text is read, expanded, resolved, canonicalized and stored; each step but the last sends what it lost to the source map, which is stored beside the rule and never hashed">
<defs><marker id="def-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<rect x="10" y="40" width="90" height="40" rx="4"/>
<text class="label" x="55" y="64" text-anchor="middle">text</text>
<rect x="120" y="40" width="100" height="40" rx="4"/>
<text class="label" x="170" y="64" text-anchor="middle">read</text>
<rect x="230" y="40" width="100" height="40" rx="4"/>
<text class="label" x="280" y="64" text-anchor="middle">expand</text>
<rect x="340" y="40" width="100" height="40" rx="4"/>
<text class="label" x="390" y="64" text-anchor="middle">resolve</text>
<rect x="450" y="40" width="100" height="40" rx="4"/>
<text class="label" x="500" y="64" text-anchor="middle">canonicalize</text>
<rect class="hash" x="570" y="40" width="100" height="40" rx="4"/>
<text class="label" x="620" y="64" text-anchor="middle">store</text>
<line x1="100" y1="60" x2="118" y2="60" marker-end="url(#def-arrow)"/>
<line x1="220" y1="60" x2="228" y2="60" marker-end="url(#def-arrow)"/>
<line x1="330" y1="60" x2="338" y2="60" marker-end="url(#def-arrow)"/>
<line x1="440" y1="60" x2="448" y2="60" marker-end="url(#def-arrow)"/>
<line x1="550" y1="60" x2="568" y2="60" marker-end="url(#def-arrow)"/>
<text class="small muted" x="170" y="96" text-anchor="middle">forms</text>
<text class="small muted" x="280" y="96" text-anchor="middle">deduce, induce</text>
<text class="small muted" x="390" y="96" text-anchor="middle">fact patterns</text>
<text class="small muted" x="500" y="96" text-anchor="middle">?$0 …, in order</text>
<text class="small hash" x="620" y="96" text-anchor="middle">rule:&lt;hash&gt;</text>
<line class="dashed" x1="170" y1="104" x2="170" y2="168"/>
<line class="dashed" x1="280" y1="104" x2="280" y2="168"/>
<line class="dashed" x1="390" y1="104" x2="390" y2="168"/>
<line class="dashed" x1="500" y1="104" x2="500" y2="168"/>
<text class="small" x="166" y="128" text-anchor="end">comment</text>
<text class="small critical" x="166" y="142" text-anchor="end">layout lost</text>
<text class="small" x="276" y="128" text-anchor="end">each macro</text>
<text class="small" x="276" y="142" text-anchor="end">call</text>
<text class="small" x="386" y="128" text-anchor="end">each use:</text>
<text class="small" x="386" y="142" text-anchor="end">hash, name</text>
<text class="small" x="496" y="128" text-anchor="end">names,</text>
<text class="small" x="496" y="142" text-anchor="end">written order</text>
<rect class="attribute" x="120" y="170" width="430" height="36" rx="4"/>
<text class="label" x="335" y="193" text-anchor="middle">source map: never part of the identity</text>
<polyline points="550,188 620,188 620,108" marker-end="url(#def-arrow)"/>
<text class="small muted" x="614" y="150" text-anchor="end">beside it</text>
<text class="small muted" x="340" y="236" text-anchor="middle">Each step loses something. What can be given back is kept in the source map.</text>
</svg>
</figure>

Each step is a relation a query can ask, so a reader can walk the way down one step at a time, and an editor or an inspector asks the same relations. The engine has two kinds (*read*). A **formula** computes from its input alone: `compute` is "Pure computation: given bound inputs, produce output instances" (`rust/dialog-query/src/formula.rs:150-151`). A **resolver** reads what the environment holds, by content address: it "selects by content address over the immutable block universe", and a resolver "may select only from content-addressed (immutable) storage" (`resolver.rs:13-14`, `:25-28`). So a step that computes from its input is a formula, and a step that has to read the store (names, declarations, stored macros, a definition by hash) is a resolver, reading at a given revision, whose tree is content-addressed.

Two of them, `syntax/read` and `syntax/analyze`, are declared on `main` and supplied by the notation crate on a branch; the rest are *proposed, not settled*. They fall in two families, after Racket's names. `syntax/…` needs only text and forms, as the notation already says `(syntax template)` for a macro's conclusion; `definition/…` needs what a name refers to, or a hash, so it works on a definition with an identity (where the line falls is not settled). Each section below gives the input, the query, what comes out as a table, and a line for each cell. Every example is what the design gives, not what a branch gives today; where today differs, the [warts](#what-does-not-work-yet-and-what-might-not-work) and the [coverage table](#coverage) say so. One thing is followed all the way down: Bob's toggle.

## Reading

**Input.** Three of Bob's forms, as text:

```text
; Toggling an item. A command: it wakes rules and is not kept.
(claim (:invoke! :grocery/toggle {:item entity})
  {:the :demo.grocery/toggle :cardinality :many :in :control})

; Something on the list.
(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))

; Toggling an item flips whether it is done.
(assert (?item :grocery/done ?flipped)
  :name :grocery/flip

  (:invoke! :grocery/toggle {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped))
```

`main` declares this relation as `notation/read`, with the form in a cell `tree` and the columns as `start-character` and `end-character` (`rust/dialog-query/src/supplied.rs:185-218`). The design renames them `syntax/read`, `:form`, `start-column` and `end-column` (decided by the maintainer, not yet in the engine); the rest of the chapter uses only the new names.

**Query**, the text bound as a constant string, written in full:

```clj
("; Toggling an item. A command: it wakes rules and is not kept.
(claim (:invoke! :grocery/toggle {:item entity})
  {:the :demo.grocery/toggle :cardinality :many :in :control})

; Something on the list.
(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))

; Toggling an item flips whether it is done.
(assert (?item :grocery/done ?flipped)
  :name :grocery/flip

  (:invoke! :grocery/toggle {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped))"
 syntax/read
 {:at ?at :form ?form
  :start-line ?start-line :start-column ?start-column
  :end-line ?end-line :end-column ?end-column})
```

**What comes out**, in the design (the relation and its cells decided, the `:description` *proposed*):

| at | form | start-line | start-column | end-line | end-column |
|---|---|---|---|---|---|
| 0 | listing F0 | 1 | 0 | 2 | 62 |
| 1 | listing F1 | 5 | 0 | 6 | 50 |
| 2 | listing F2 | 9 | 0 | 14 | 31 |

Each `form` is the form itself, as the notation's own data, shown quoted. The comment above a form is sugar for its `:description` (`design/relations/haiku/guide.md`), so reading puts it in the form.

Listing F0:

```clj
'(claim (:invoke! :grocery/toggle {:item entity})
   :description "Toggling an item. A command: it wakes rules and is not kept."
   {:the :demo.grocery/toggle :cardinality :many :in :control})
```

Listing F1:

```clj
'(concept (?item :grocery/item {:name ?name :done ?done})
   :description "Something on the list."
   (?item :grocery/name ?name :grocery/done ?done))
```

Listing F2:

```clj
'(assert (?item :grocery/done ?flipped)
   :description "Toggling an item flips whether it is done."
   :name :grocery/flip
   (:invoke! :grocery/toggle {:item ?item})
   (?item :grocery/item {:done ?done})
   (?done boolean/not ?flipped))
```

The cells, in the engine's words where it has them (`supplied.rs:185-218`):

- `text` (in): "the text".
- `at`: "the form's place among the forms read, from zero". A comment is not a form of its own: it becomes the `:description` of the form below it.
- `form`: the form, quoted. What reading gives is data a later phase can read, not a typed syntax record; a structured description of a form, if one is wanted, is the analyzer's to give.
- `start-line`: "the line it starts on, from zero". Line 0 is the first comment.
- `start-column`: "the UTF-16 unit it starts at on that line, from zero". The range is the form's own parentheses; the comment above is outside it.
- `end-line`: "the line it ends on, from zero".
- `end-column`: "the UTF-16 unit just past its end on that line, from zero". Form 0 ends at column 62 of line 2, just past its closing parenthesis.

## Analyzing

Analyzing says what is wrong with a list of forms, without storing anything. `main` declares it under its older name, renamed as above (`supplied.rs:229-257`).

**Input.** The three forms reading gave, F0, F1 and F2, in order, as one list. Bob's forms are well formed, so to show a row, F2 here has a slip: its head says `?flip` where the body binds `?flipped`.

```clj
'(assert (?item :grocery/done ?flip)
   :description "Toggling an item flips whether it is done."
   :name :grocery/flip
   (:invoke! :grocery/toggle {:item ?item})
   (?item :grocery/item {:done ?done})
   (?done boolean/not ?flipped))
```

**Query**, the list bound as a constant (F0 and F1 elided here; they are the listings above, in full):

```clj
(['(claim (:invoke! :grocery/toggle {:item entity}) …)
  '(concept (?item :grocery/item {:name ?name :done ?done}) …)
  '(assert (?item :grocery/done ?flip) …)]
 syntax/analyze
 {:at ?at :severity ?severity :code ?code :message ?message :path ?path})
```

**What comes out**, in the design (the relation decided, the code and message *proposed*):

| at | severity | code | message | path |
|---|---|---|---|---|
| 2 | `"error"` | `"unbound"` | `"?flip is asserted but nothing in the body binds it"` | `[1 2]` |

With Bob's F2 as written, the query gives no rows.

The cells, in the engine's words (`supplied.rs:229-257`):

- `forms` (in): "the document's forms, in the order written, each as data", as `syntax/read` gives a form's `:form`.
- `at`: "the place among the forms of the form it is said of, from zero". 2 is the `assert`.
- `severity`: "\"error\" for a refusal, \"warning\" for what is said without refusing".
- `code`: "the kind of what is said, as a word".
- `message`: "what is said".
- `path`: "the way to the part of the form it is said of". `[1 2]` is the form's second element, the head, and the head's third, `?flip`.

Both relations are refused inside a stored rule (`rule/analyzer.rs:430-448`): they answer queries only.

## Expanding

Expanding rewrites a form with **rules about syntax**, macros written in the notation itself, until only `deduce` and `induce` remain. A resolver, because stored macros are read from the store (*proposed, not settled*).

**Input.** F2, the `assert`, as reading gave it.

**Query**, one step, the form bound as a constant and the revision to the head of Bob's branch, `revision:‹bob›` (‹…› stands for a hash):

```clj
({:form '(assert (?item :grocery/done ?flipped)
           :description "Toggling an item flips whether it is done."
           :name :grocery/flip
           (:invoke! :grocery/toggle {:item ?item})
           (?item :grocery/item {:done ?done})
           (?done boolean/not ?flipped))
  :revision revision:‹bob›}
 syntax/expand-once
 {:form ?next :macro ?macro :path ?path})
```

**What comes out**, in the design (*proposed*):

| form | macro | path |
|---|---|---|
| listing E1 | `macro:‹assert›` | `[]` |

Listing E1, an `induce` still in short names:

```clj
'(induce
   {:when        #{(:invoke! :grocery/toggle {:item ?item})
                   (?item :grocery/item {:done ?done})
                   (?done boolean/not ?flipped)}
    :assert      #{(?item :grocery/done ?flipped)}
    :name        :grocery/flip
    :description "Toggling an item flips whether it is done."})
```

- `form` (in): the form to rewrite. `revision` (in): the revision whose macros are read.
- `form` (out): the form after one rewrite.
- `macro`: the macro that made it, by hash; `‹assert›` stands for a hash no code computes yet.
- `path`: where in the form it was applied; `[]` is the whole form.

`({:form F2 :revision revision:‹bob›} syntax/expand {:form ?expanded})` rewrites until no macro applies, F2 standing for the quoted form above. For the toggle one step is all, so it gives one row, E1 as well.

`concept` and `view` expand to a `deduce` the same way. F1, `item`, gives E2; the view gives E3:

```clj
'(deduce
   {:when        #{(?item :grocery/name ?name)
                   (?item :grocery/done ?done)}
    :assert      #{(?item :grocery/item {:name ?name :done ?done})}
    :name        :grocery/item
    :description "Something on the list."})

'(deduce
   {:when        #{(?item :grocery/item {:name ?name :done ?done})
                   (?view = [:li
                             [:input
                              {:type "checkbox" :checked ?done
                               :onchange
                               (:invoke! :grocery/toggle {:item ?item})}]
                             ?name])}
    :assert      #{(?item :grocery/row {:html ?view})}
    :name        :grocery/row
    :description "An item as a line of the list."})
```

Written with a variable in its head and the markup bound in its body, a `view` expands exactly as a `concept` does, the markup an ordinary `=` constraint in `:when`; what still sets a view apart is only how a later definition succeeds an earlier one (see the warts). The source map records each macro call, so a shown definition can fold the parts back into the call.

## Resolving and inlining

A **reference** is the entity a name names. Resolving replaces each name with its entity, and inlining replaces each use with the fact pattern it stands for, so the stored form holds no name and no call. After this step nothing in the form needs resolving (decided). A resolver, because it reads names and declarations (*proposed, not settled*).

**Input.** E1, and Bob's revision.

**Query**, E1 bound as a constant (written out above) and the revision as before:

```clj
({:form '(induce {:when #{…} :assert #{…} :name :grocery/flip …})
  :revision revision:‹bob›}
 definition/resolve
 {:primitive ?primitive :uses ?uses})
```

**What comes out**, in the design (*proposed*):

| primitive | uses |
|---|---|
| listing R1 | listing U |

Listing R1, the toggle fully primitive:

```clj
'(induce
   {:when   #{(:control claim/many
                {:the :demo.grocery.toggle/item :of :invoke!
                 :is (entity ?item)})
              (_ claim/one
                {:the :demo.grocery.item/done :of ?item
                 :is (boolean ?done)})
              (?done boolean/not ?flipped)}
    :assert #{(:memory claim/one
                {:the :demo.grocery/done :of ?item :is ?flipped})}})
```

Listing U, one use for each short name, with the part of E1 it produced (‹…› stands for a hash):

```clj
[{:name :grocery/toggle :refers claim:‹toggle›   :produced [:when 0]}
 {:name :grocery/item   :refers concept:‹item›   :produced [:when 1]
  :args {:done ?done}}
 {:name :grocery/done   :refers claim:‹done›     :produced [:assert 0]}]
```

- `form` (in): the expanded form. `revision` (in): the revision whose names and declarations are read.
- `primitive`: the form with every name resolved and every use inlined.
- `uses`: for each use, the name written, the hash it referred to, its arguments, and the part it produced. `[:when 0]` is the first member of `:when` as E1 lists it.

The read of `item/done` has no `:deduced`: a read sees written and deduced facts alike unless its author asks otherwise (decided). `:name :grocery/flip` and `:description` are not in R1. A key other than the sets is "a fact about the definition … not part of what the definition is" (`design/relations/core.md`, decided 2026-12-04): the name goes to the binding.

**The command's payload is a record.** `{:item entity}` on `:invoke!` under `:demo.grocery/toggle` is lowered here as a concept's record is lowered in this chapter, a member an attribute: `demo.grocery.toggle/item`, of the entity `:invoke!`. That lowering is the chapter's assumption. The other, one attribute `demo.grocery/toggle` whose value is the whole record, is equally open (`evidence-2026-12-05.md` §2, B).

E2, `item`, resolved, gives one row, its `primitive`:

```clj
'(deduce
   {:when   #{(_ claim/one
                {:the :demo.grocery/name :of ?item :is (text ?name)})
              (_ claim/one
                {:the :demo.grocery/done :of ?item :is (boolean ?done)})}
    :assert #{(_ claim/one
                {:the :demo.grocery.item/name :of ?item :is ?name})
              (_ claim/one
                {:the :demo.grocery.item/done :of ?item :is ?done})}})
```

and its `uses`:

```clj
[{:name :grocery/name :refers claim:‹name›  :produced [:when 0]}
 {:name :grocery/done :refers claim:‹done›  :produced [:when 1]}]
```

E3, the view, resolved. Its handler is a fact inside a value: its short names are resolved like any other use, and the command it asserts is the same claim the rule reads. Its `primitive`:

```clj
'(deduce
   {:when   #{(_ claim/one
                {:the :demo.grocery.item/name :of ?item :is (text ?name)})
              (_ claim/one
                {:the :demo.grocery.item/done :of ?item
                 :is (boolean ?done)})
              (?view = [:li
                        [:input
                         {:type "checkbox" :checked ?done
                          :onchange (:control claim/many
                                      {:the :demo.grocery.toggle/item
                                       :of :invoke! :is ?item})}]
                        ?name])}
    :assert #{(_ claim/one
                {:the :demo.grocery.row/html :of ?item :is ?view})}})
```

and its `uses`, the handler's among them, with the path inside the markup to the part it produced:

```clj
[{:name :grocery/item   :refers concept:‹item›
  :produced [[:when 0] [:when 1]] :args {:name ?name :done ?done}}
 {:name :grocery/toggle :refers claim:‹toggle›
  :produced [:when 2 2 1 1 :onchange]}]
```

The head names the view itself, so it is not a use: its attribute, `demo.grocery.row/html`, comes from the view's declaration (below).

`[:when 2 2 1 1 :onchange]` is the third member of `:when`, the constraint; its third part, the markup; the `[:input …]` in it; that element's attributes; and their `:onchange`.

A fact pattern as a value inside markup is a construct the grammar needs and the engine's stored body has no counterpart for. A pattern in a body holds terms, maps and lists of patterns (`Pattern`, `rust/dialog-query/src/pattern.rs:56-62`), and a value is bytes, an entity, a boolean, text, a number, a record of bytes, a symbol, or a map or list of values (`Value`, `dialog-corpus/src/model/value.rs:45`). Neither holds a fact. Stored today, the handler could only be data, a map that names `:grocery/toggle` as a keyword, which no resolution reaches and no rename updates. It is in the grammar as proposed and in the warts.

A concept's or view's relation needs an attribute, a type and a cardinality for each member. Where they come from is *proposed, not settled*: every relation has a **declaration**, and `concept` and `view` write one when none exists, the attribute from the name (`demo.grocery.item/done`) and the types from the body; a later definition must fit it. A declared attribute survives a rename of the concept, alternatives share it, and every replica compiling one reader stores the same read.

What each part of a fact pattern is (decided unless marked):

- **The layer**, first: an entity (`:memory`, `:control`, a session layer such as `session:state`), `_` for any layer, or a variable, which tells which layer the fact was found in. In a write, the layer is the one its claim spells; `:grocery/done` spells none, so the toggle's write lands in the primary, `:memory` (`placement.rs:16-20`). A deduction whose claim spells no layer, as a concept's and a view's do not, takes it from what it was deduced from (decided), written `_`; from several layers, the layer of the newest fact cited (*proposed, not settled*).
- **The relation**, by reference: `claim/one`, `claim/many`, and for picking within a cell `claim/max` and `claim/min` (decided); never a keyword. Cardinality is in the relation's name because a field can be a variable and cardinality cannot.
- **`:the`**, the resolved attribute; **`:of`**, the entity; **`:is`**, the value.
- **A type** is written only on a variable or a hole, `(text ?name)`, `(text _)`. A constant carries its own: `false` is a boolean. All numbers are one band, so `7` and `7.0` meet. A value may be a record whose members follow the same rule.
- **Whether the fact was deduced** is a boolean field of the claim record, `:deduced`, that a read can filter on or observe (decided). A read leaves it out unless its author asks, and a bare read sees written and deduced facts alike (decided). **`:cause`**, the fact this one follows, and **`:this`**, the fact's own hash, are reserved read-only fields (*proposed, not settled*).

The one place this chapter writes `:deduced` is where it is meant. Bob wants the items someone ticked by hand, and not those a rule concluded:

```clj
(_ claim/one {:the :demo.grocery/done :of ?item :is true :deduced false})
```

`:deduced true` reads only what rules concluded; `:deduced ?how` reads both and says which. With no `:deduced` on a read, two things are open again. Someone can store into a relation a rule deduces, and the stored fact competes with the deduction by recency (*run*, under [cardinality one](#how-a-fact-of-cardinality-one-behaves)); an author's means against it are the two-rule pattern, a `deduce` with `:unless` over the stored fact, and an explicit `:deduced`. And the engine's reason for refusing aggregation in a stored rule is answered only by concluding a computed value into a relation of its own (see [collecting](#selecting-and-collecting-many-values)). Both are open.

Every variable in `:assert` or `:retract` is bound by `:when`. The fact pattern is the engine's attribute premise spelled again: `{assert: {the, cardinality, pick?, optional?}, where: {of, is, cause?, in?}}` (*read*, `rust/dialog-query/src/proposition/attribute.rs:33-73`), the only premise today that can bind a fact's cause or the layer it came from. One pattern for stored and deduced facts is to be made true (decided); today it is not (see the warts).

<figure class="dg">
<svg class="dg" viewBox="0 0 720 240" width="720" height="240" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Bob's toggle as written on the left; on the right the three fact patterns and the formula it becomes, each with the use that produced it">
<text class="title" x="10" y="18">as written</text>
<text class="title" x="440" y="18">what each part became</text>
<text class="small" x="10" y="44">(assert (?item :grocery/done ?flipped)</text>
<text class="small" x="24" y="64">:name :grocery/flip</text>
<text class="small" x="24" y="84">(:invoke! :grocery/toggle {:item ?item})</text>
<text class="small" x="24" y="104">(?item :grocery/item {:done ?done})</text>
<text class="small" x="24" y="124">(?done boolean/not ?flipped))</text>

<rect class="value" x="440" y="26" width="270" height="30" rx="3"/>
<text class="small value" x="448" y="39">A0 :memory claim/one done ?$2</text>
<text class="small muted" x="448" y="51">via the claim grocery/done</text>
<rect class="entity" x="440" y="62" width="270" height="30" rx="3"/>
<text class="small entity" x="448" y="75">P1 :control claim/many toggle/item</text>
<text class="small muted" x="448" y="87">via the command grocery/toggle</text>
<rect class="entity" x="440" y="98" width="270" height="30" rx="3"/>
<text class="small entity" x="448" y="111">P0 _ claim/one item/done ?$1</text>
<text class="small muted" x="448" y="123">via the concept grocery/item</text>
<rect x="440" y="134" width="270" height="30" rx="3"/>
<text class="small" x="448" y="147">P2 boolean/not ?$1 ?$2</text>
<text class="small muted" x="448" y="159">a formula: no use, kept as written</text>
<line class="value" x1="268" y1="40" x2="438" y2="41"/>
<line class="entity" x1="300" y1="80" x2="438" y2="77"/>
<line class="entity" x1="262" y1="100" x2="438" y2="113"/>
<line x1="236" y1="120" x2="438" y2="149"/>
<text class="small muted" x="10" y="180">One use, one fact pattern. P: a read; A: an assertion.</text>
<text class="small muted" x="10" y="198">Numbers are canonical positions.</text>
<text class="small muted" x="10" y="226">Each use is kept in the source map with the hash and name it had.</text>
</svg>
</figure>

## Canonicalizing and the source map

Two authors who write the same rule with other variable names, or in another order, should store one rule. Canonicalizing makes that so, and the engine does it today (*read*, `rust/dialog-query/src/rule/canonical.rs`): it renames every variable by a labelling that depends only on the rule's structure, sorts the premises by their encoding under that labelling, and rewrites a variable used once as a blank. The rule's **identity** is `rule:` and the base58 of the merkle reference of its canonical spelling. A formula, since it needs nothing but its input (*proposed, not settled*).

**Input.** R1, and the uses U.

**Query**, R1 and U bound as constants (written out above), with the written order and the comment the source map keeps:

```clj
({:primitive '(induce {:when #{…} :assert #{…}})
  :uses      [{:name :grocery/toggle …} {:name :grocery/item …}
              {:name :grocery/done …}]
  :written   '(induce {:when #{…} :assert #{…} :name :grocery/flip …})}
 definition/canonical
 {:canonical ?canonical :this ?rule :source-map ?map})
```

**What comes out**, in the design (*proposed*):

| canonical | this | source-map |
|---|---|---|
| listing C1 | `rule:‹toggle›` | listing S1 |

Listing C1. The premises are in the order `main`'s canonical spelling gives the same toggle today: the read of `done`, the command, the formula.

```clj
'(induce
   {:when   #{(_ claim/one
                {:the :demo.grocery.item/done :of ?$0 :is (boolean ?$1)})
              (:control claim/many
                {:the :demo.grocery.toggle/item :of :invoke!
                 :is (entity ?$0)})
              (?$1 boolean/not ?$2)}
    :assert #{(:memory claim/one
                {:the :demo.grocery/done :of ?$0 :is ?$2})}})
```

Listing S1, the source map (field names *proposed, not settled*):

```clj
{:of      rule:‹toggle›
 :word    :assert
 :description "Toggling an item flips whether it is done."
 :names   {?$0 "?item" ?$1 "?done" ?$2 "?flipped"}
 :when    [(use 0 P1) (use 1 P0) P2]     ; written order of the premises
 :uses    [{:name :grocery/toggle :refers claim:‹toggle›   :produced P1}
           {:name :grocery/item   :refers concept:‹item›   :produced P0
            :args {:done ?$1}}
           {:name :grocery/done   :refers claim:‹done›     :produced A0}]}
```

- `primitive`, `uses` (in): the resolved form and its uses. `written` (in): the expanded form, for its order, names and description.
- `canonical`: the form in canonical order with canonical variables. It is what is hashed and stored.
- `this`: the definition's identity.
- `source-map`: what is given back on showing, never hashed. P0, P1, P2 and A0 are canonical positions. A part no use produced, the formula P2, appears bare.

A concept is addressed by its hash. It is not changed: a new one is defined and its name moved (decided).

<figure class="dg">
<svg class="dg" viewBox="0 0 700 230" width="700" height="230" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="The written order on the left and the canonical order on the right, joined by lines that cross where the orders differ">
<text class="title" x="20" y="20">as written (from the source map)</text>
<text class="title" x="440" y="20">canonical (in the definition)</text>
<rect class="attribute" x="20" y="36" width="300" height="22" rx="3"/>
<text class="small" x="28" y="51">head (?item :grocery/done ?flipped)</text>
<rect class="attribute" x="20" y="64" width="300" height="22" rx="3"/>
<text class="small" x="28" y="79">(:invoke! :grocery/toggle {:item ?item})</text>
<rect class="attribute" x="20" y="92" width="300" height="22" rx="3"/>
<text class="small" x="28" y="107">(?item :grocery/item {:done ?done})</text>
<rect class="attribute" x="20" y="120" width="300" height="22" rx="3"/>
<text class="small" x="28" y="135">(?done boolean/not ?flipped)</text>
<rect class="hash" x="440" y="36" width="250" height="22" rx="3"/>
<text class="small" x="448" y="51">:assert A0 done ?$0 ?$2</text>
<rect class="hash" x="440" y="64" width="250" height="22" rx="3"/>
<text class="small" x="448" y="79">:when P0 item/done ?$0 ?$1</text>
<rect class="hash" x="440" y="92" width="250" height="22" rx="3"/>
<text class="small" x="448" y="107">:when P1 toggle/item :invoke! ?$0</text>
<rect class="hash" x="440" y="120" width="250" height="22" rx="3"/>
<text class="small" x="448" y="135">:when P2 boolean/not ?$1 ?$2</text>
<line x1="320" y1="47" x2="440" y2="47"/>
<line x1="320" y1="75" x2="440" y2="103"/>
<line x1="320" y1="103" x2="440" y2="75"/>
<line x1="320" y1="131" x2="440" y2="131"/>
<text class="small muted" x="350" y="172" text-anchor="middle">?$0 ?$1 ?$2 are shown as ?item ?done ?flipped</text>
<text class="small muted" x="350" y="192" text-anchor="middle">The premises in the order main's canonical spelling gave them (run).</text>
<text class="small muted" x="350" y="212" text-anchor="middle">Only the right side is hashed. The left is rebuilt from it and the source map.</text>
</svg>
</figure>

## Storing

Storing writes the canonical body, its index facts and the source map, in one commit. It needs no new relation: what was stored is read back with ordinary fact patterns.

**Input.** C1, its identity `rule:‹toggle›`, and S1.

**Query**, three reads, each with the rule bound as a constant; their rows together:

```clj
(_ claim/many {:the :dialog.rule/source  :of rule:‹toggle› :is ?value})
(_ claim/many {:the :dialog.rule/on      :of rule:‹toggle› :is ?value})
(_ claim/many {:the :dialog.rule/induces :of rule:‹toggle› :is ?value})
```

**What comes out**, in the design (the index attributes are `main`'s; their values for the toggle *proposed*):

| attribute | value |
|---|---|
| `dialog.rule/source` | C1, encoded |
| `dialog.rule/on` | `on:demo.grocery.toggle/item` |
| `dialog.rule/on` | `on:demo.grocery.item/done` |
| `dialog.rule/induces` | `on:demo.grocery/done` |

- `dialog.rule/source`: the canonical body, the only part hashed.
- `dialog.rule/on`: one for each relation the rule reads; a commit probes it to find the inductive rules its writes wake. A deductive rule gets `dialog.rule/derives` and `dialog.rule/reads` in its place.
- `dialog.rule/induces`: the relation the head writes.

The source map is stored beside the rule as facts of its own, one for the hash of each use's target, so finding the uses of a definition is a read by value (field names *proposed, not settled*):

```clj
(_ claim/many {:the :dialog.source/of     :of ?map :is rule:‹toggle›})
(_ claim/many {:the :dialog.source/refers :of ?map :is ?target})
```

| map | target |
|---|---|
| `source:‹S1›` | `claim:‹toggle›` |
| `source:‹S1›` | `concept:‹item›` |
| `source:‹S1›` | `claim:‹done›` |

- `dialog.source/of`: the definition the map shows.
- `dialog.source/refers`: a definition one of its uses refers to.

Today `main` stores the same shape for a toggle written by hand, with `on:demo.grocery/done` in place of `item/done`, since that toggle reads the stored claim directly (*run*, see the warts).

## Formulas and constraints are relations

A **formula** computes: given some fields, it binds others. A **constraint** checks, or binds one side from the other. Both are relations, and both may stand in `:when` and in `:unless` (decided). Their name is a reference, as `claim/one` is.

The shape is the one in `design/relations/core.md` (well-formedness rule 5): a formula is `(input name output)`, its name a reference. A formula with one input takes it bare, `(?done boolean/not ?flipped)`; one with several takes a record of its named parts, `({:of ?a :with ?b} math/sum ?c)`. The output follows the same rule: a term for one, a record for several. Which it is comes from the formula's signature, so a bare input that is itself a record is still read as the one input. A constraint is `(term name term)`. The first position of a fact pattern is its layer; the first position of a formula is its input, so a formula has no layer. The shape is decided; each formula's part names below are the engine's own (*read*, `rust/dialog-query/src/formula/query.rs:134-166`).

**A formula in `:when`.** Bob wants a spare of everything he buys. The engine's `math/sum` takes `of` and `with` and gives `is`, all three of one number type (*read*, `formula/math.rs:14`):

```clj
(deduce
  {:when   #{(_ claim/one
               {:the :demo.grocery/quantity :of ?item :is (natural ?n)})
             ({:of ?n :with 1} math/sum ?total)}
   :assert #{(_ claim/one
               {:the :demo.grocery.order/quantity :of ?item :is ?total})}})
```

The constant `1` carries its own type, a natural; the engine converts a literal to the row's number type when that loses nothing (`formula/query.rs:189`).

**A constraint in `:unless`.** What Bob still has to buy, leaving out the milks. `starts-with` holds when `of`, a text, begins with `prefix` (*read*, `constraint/starts_with.rs:57`):

```clj
(deduce
  {:when   #{(_ claim/one
               {:the :demo.grocery.item/done :of ?item :is false})
             (_ claim/one
               {:the :demo.grocery.item/name :of ?item :is (text ?name)})}
   :unless #{(?name starts-with "Oat")}
   :assert #{(_ claim/one
               {:the :demo.grocery.shopping/name :of ?item :is ?name})}})
```

The engine has no `!=`: "not equal" is `(?a = ?b)` in `:unless`. Every variable in `:unless` must be bound in `:when`; a negation never binds (*read*, `negation.rs:47-60`).

## Layers

A **layer** is a place a fact lies. It is an entity, and every stack has three (*read*, `rust/dialog-repository/src/placement.rs:20-31`): `memory:`, the primary, the branch; `session:`, the in-memory layer of one stack, gone when the stack is; and `control:`, the loopback a command lands in, which holds a row for one tick (`placement.rs:49-55`). A primary can declare more: a durable `memory:<name>`, a `session:<name>`, and channels, each by a type fact such as `session:state dialog.layer/type session:` (`placement.rs:10-14`). A write that names no layer lands in the primary; a read that names none reads every layer (`placement.rs:16-20`). In a stored rule the layer is the `in` of an attribute premise or of a field's descriptor, a head's field included, so a rule's write can land in a channel or in `control:` (`placement.rs:47-55`). What makes a command land in `control:` today is not in the rule at all: a fact `dialog.concept/transient` on the command's concept (`rust/dialog-repository/src/rules.rs:96-111`). In the model a command is a claim declared `:in :control` (*proposed, not settled*).

What was measured on `main` at `9459be00` (*run*, `scratch_stored_deduced_tests.rs` and `scratch_whatif_tests.rs`, volatile provider):

- A read naming no layer sees every layer. A session layer's write stands past every committed edition, so on a fact of cardinality one it wins the election.
- A deduced row carries no layer. A read restricted to `memory:` or to `session:` returns it all the same, and a variable in the layer position is left unbound for it. The layer is a field of an attribute scan only (*read*, `rust/dialog-query/src/attribute/query/all.rs:71`).

What a layer means for a `deduce` (decided): deducing into `:memory` means reads of that layer see the conclusion, not that it is kept. Deducing into `:control` is allowed. There are no priorities between layers. A deduction lands in the layer its asserted claim spells, and when it spells none, in the layer of what it was deduced from; from several layers, the layer of the newest fact cited (*proposed, not settled*). The supervising session reads the session layer's win above as the same election by recency, not a priority (*proposed, not settled*). Today none of this holds for a deduction, since its row has no layer; making it hold is new work in the rule read path, not a tag the engine already honours.

## What-if, through a session layer

"What if this stored fact were not true" works today, with no rule (*run*, `scratch_whatif_tests.rs` on `9459be00`). A retraction written into a session layer masks the primary's fact for a read through the stack, for cardinality one and many, and what a rule deduces from that fact goes too; a read of the branch alone is unchanged. An assertion in a session layer is deduced from through the stack, and nothing is stored. The mask applies even to a read restricted to `memory:`.

A deduced fact cannot be masked this way. Retracting a fact that holds only by deduction returns `Ok`; on the branch nothing is written, and in a session layer a tombstone is stored while the deduced fact is still read. Not run: whether that tombstone later hides a stored fact of the same value. This is the decided rule for `deduce` showing up at the API: retracting a deduction does nothing.

## How a fact of cardinality one behaves

A fact of **cardinality one** may still be held by several claims: two replicas wrote at once, or a value of another type was written. A read **elects** one. Measured on `main` at `9459be00` (*run*, `scratch_mixed_type_tests.rs`), one cell, `probe/a`:

- **The type is applied before the election.** With `7` and `"seven"` in one cell, a natural read gives `7` and a text read `"seven"`, whichever was written later; a read with no type gives the later.
- **A write replaces the newest claim of its own type group.** All numbers are one group (*read*, `rust/dialog-corpus/src/tree.rs:1942`, `model/value.rs:665`). Writing `7`, then `"seven"`, then a cardinality-one `9` leaves `"seven"` and `9`. With `7` and `8` both held, writing `9` leaves `7` and `9`.
- **Retracting the winner brings the earlier value back.** With `7` and `8` held, retracting `8` makes a read give `7`. A retraction takes no cardinality.
- **No API retracts without naming the value.** An inductive rule can: a rule that retracts `probe/a` when `probe/clear` is true, its body reading the cell as one, removes the winner; reading it as many, removes every value.

Stored against deduced (*run*, `scratch_stored_deduced_tests.rs`, two branches of one repository): the value whose evidence is from the later commit wins; a deduced value's evidence is the newest fact its rule's body read. Neither has priority, so a stored value written over a deduced one holds only until the rule's inputs are written again. Retracting the stored fact leaves the deduced one; removing the rule leaves the stored one. An inductive rule and a subscription both react to a fact that holds only by deduction. An attribute read does not see a deduced value where a concept read does.

`_` in a retraction (*proposed, not settled*): through `claim/one` it takes the winner, through `claim/many` every match, which is what the rule above does today by reading the cell.

## The primitive forms, completely

The grammar below is derived from the types the engine stores a rule body as, on `main` at `9459be00`. Each production names the type it stands for; paths are under `rust/dialog-query/src/` unless they say otherwise. Where a production says *proposed* it is the supervising session's spelling, not settled; the rest follows the decided model. A production that says *none yet* stands for something the engine has and the model has no spelling for.

```clj
; Definitions
; DeductiveRuleDescriptor, rule/deductive/descriptor.rs:39
rule       ::= (deduce {:when set :unless set? :assert set})
; InductiveRuleDescriptor, rule/inductive/descriptor.rs:30
            |  (induce {:when set :unless set? :assert set? :retract set?})
; when: Vec<Proposition>, descriptor.rs:48; unless: :52
set        ::= #{ premise … }
; Proposition, proposition.rs:36
premise    ::= fact | formula | constraint | resolver
; the head: ConceptDescriptor, deductive/descriptor.rs:45;
; assert! and retract!, inductive/descriptor.rs:38, :44
write      ::= fact     ; claim/one or claim/many only (proposed)

; Refused in :unless, and they stay refused (decided):
;   a read with (option …)              rule/analyzer.rs:597-603
;   a deduce negating its own head       rule/analyzer.rs:616-629
;   a variable bound only in :unless     negation.rs:47-60

; Facts: the attribute premise, proposition/attribute.rs:33-73
fact       ::= (layer selector {:the relation :of term :is value
                                :cause term? :deduced boolean? :this term?})
; in, proposition/attribute.rs:67
layer      ::= entity | _ | ?name
; Arity, proposition/attribute.rs:54; Ranking, selective.rs:208
selector   ::= claim/one | claim/many | claim/max | claim/min
; The::Relation and The::Collection, attribute/descriptor.rs:61, :63
relation   ::= symbol
            |  {:domain symbol :name term}         ; proposed
            |  symbol/[symbol] | symbol/[position] ; proposed, with :key
; OptionalAttributeQuery, optional.rs:46 (option proposed)
value      ::= term | (option term) | record | list | aggregate
; A fact as a value, an event attribute's handler (proposed):
; Pattern, pattern.rs:56-62, and Value, value.rs:45, hold no fact
            |  fact

; Terms
; Term::Variable, term.rs:59; VarInfo type, term.rs:719;
; Term::Constant, term.rs:72
term       ::= ?name | _ | (type ?name) | (type _) | constant
; Pattern::Map and Pattern::List, pattern.rs:60, :62 (rest proposed)
record     ::= { key value … (... ?name)? }
list       ::= [ value … (... ?name)? ]
; Value, dialog-corpus/src/model/value.rs:45
constant   ::= bytes | entity | boolean | text | number | symbol
            |  map | list
; one band: dialog-corpus/src/model/value.rs:665
number     ::= natural | integer | float
; Primitive wire names, type_system/wire.rs:48-61.
; A type is a constant: there is no type variable (type_of.rs:47).
type       ::= bytes | entity | boolean | text | natural | integer
            |  float | record | map | list | symbol
; Aggregator, reduce.rs:122; only in the :is of a deduce's write
; (proposed)
aggregate  ::= (count term) | (count-distinct term) | (sum term)
            |  (min term) | (max term) | (avg term) | (last term)
            |  (distinct term)

; Formulas: (input name output), formula/query.rs:134-166.
; N is one number type.
formula    ::= ({:of N :with N} math/sum N)              ; math.rs:14
            |  ({:of N :subtract N} math/difference signed-N)
                                                          ; math.rs:49
            |  ({:of N :times N} math/product N)          ; math.rs:146
            |  ({:of N :by N} math/quotient N)            ; math.rs:174
            |  ({:of N :by N} math/modulo N)              ; math.rs:202
            |  (N math/floor integer)               ; math.rs:79
            |  (N math/round integer)               ; math.rs:102
            |  (N math/truncate integer)            ; math.rs:125
            |  ({:first text :second text} text/concatenate text)
                                                          ; string.rs:11
            |  (text text/length natural)           ; string.rs:34
            |  (text text/upper-case text)          ; string.rs:54
            |  (text text/lower-case text)          ; string.rs:74
            |  ({:text text :pattern text} text/like text)
                                                          ; string.rs:100
            |  ({:left boolean :right boolean} boolean/and boolean)
                                                          ; logic.rs:11
            |  ({:left boolean :right boolean} boolean/or boolean)
                                                          ; logic.rs:34
            |  (boolean boolean/not boolean)     ; logic.rs:57
            |  (any text/from text)              ; conversions.rs:10
            |  (text unsigned-integer/parse natural)
                                                          ; conversions.rs:43
            |  (text signed-integer/parse integer)
                                                          ; conversions.rs:66
            |  (text float/parse float)           ; conversions.rs:89
            |  (record dialog/revision
                {:this entity :branch entity :issuer entity
                 :authority entity :edition natural})     ; revision.rs:58
            |  (record dialog/revision-parent
                {:this entity :parent entity})            ; revision.rs:108
            |  (entity dialog/revision-slot entity) ; revision.rs:154
            |  (bytes dialog/key-part
                {:part entity :at natural :kind text
                 :text text :bytes bytes})                ; key.rs:43
            |  (bytes dialog/separator-part
                {:part entity :at natural :kind text
                 :text text :bytes bytes})                ; key.rs:87
            |  ({:member entity :after text :before text}
                dialog/position text)                     ; position.rs:51
            |  (symbol dialog/position-parts
                {:namespace text :position text})         ; position.rs:99
            |  (symbol dialog/attribute-parts
                {:domain text :name text})                ; attribute.rs:21
; Query only, refused in a rule (rule/analyzer.rs:436):
;   (text syntax/read
;    {:at natural :form any :start-line natural :start-column natural
;     :end-line natural :end-column natural})      formula/query.rs:62

; Constraints: (term name term), Constraint, constraint.rs:35
constraint ::= (pattern = pattern)           ; Equality, equality.rs:58
            |  (term < term) | (term <= term) ; constraint.rs:54, :58
            |  (term > term) | (term >= term) ; constraint.rs:62, :66
            |  (term starts-with text)        ; starts_with.rs:57
            |  (type term)                    ; TypeOf, type_of.rs:43
            |  ({:source term :fallback term} coalesce term)
                                              ; coalesce.rs:68

; Resolvers: content-addressed reads, resolver.rs:290 (proposed)
resolver   ::= (entity tree/node {:kind text :size natural …})
                                              ; resolver.rs:201-221
            |  (entity tree/span {:span entity :at natural …})
                                              ; resolver.rs:223-236
            |  (entity tree/entry {:entry entity :key bytes …})
                                              ; resolver.rs:238-261
            |  (entity tree/block {:bytes bytes})
                                              ; resolver.rs:263-267
            |  (entity tree/value {:size natural :bytes bytes})
                                              ; resolver.rs:269-276
; Query only, refused in a rule (rule/analyzer.rs:437):
;   (list syntax/analyze
;    {:at natural :severity text :code text :message text :path any})

; The phases of the way down, asked in a query (proposed, none in
; the engine). A formula computes from its input; a resolver reads
; the store at a revision.
phase      ::= ({:form any :revision entity} syntax/expand
                {:form any})                              ; resolver
            |  ({:form any :revision entity} syntax/expand-once
                {:form any :macro entity :path list})     ; resolver
            |  ({:form any :revision entity} definition/resolve
                {:primitive any :uses list})              ; resolver
            |  ({:primitive any :uses list :written any}
                definition/canonical
                {:canonical any :this entity :source-map any}) ; formula
            |  ({:this entity :depth symbol :source-map entity
                 :revision entity}
                definition/shown {:form any :unfolded list})   ; resolver
```

Five things the grammar says that the prose has not:

- **A type annotation is a constant.** `(text ?name)` narrows a variable; nothing can bind a type to a variable, because the engine's `type` constraint holds a constant type (`constraint/type_of.rs:47`).
- **A formula's input is a record and its output a term or a record**, by the engine's own part names. A formula with several outputs (`dialog/revision`) has a record in output position.
- **`:unless` has refusals.** The engine refuses an optional read under negation (`rule/analyzer.rs:597-603`) and a deductive rule negating its own conclusion (`rule/analyzer.rs:616-629`), and a negation binds nothing. Both refusals stay (decided), so the grammar states them.
- **Every phase of the way down is a relation** a query can ask, proposed under `syntax/` and `definition/`; none is in the engine.
- **A value can be a fact.** The view's `:onchange` holds a fact to assert, which no stored value or pattern can hold today (*proposed*).

### Coverage

Every variant the engine has for a stored rule body, its primitive spelling, and its standing: *agreed* (the decided model gives it), *proposed* (not settled), or *none yet*. Paths are under `rust/dialog-query/src/` unless they say otherwise.

| engine | where | primitive spelling | standing |
|---|---|---|---|
| `Rule::Deductive`, `DeductiveRuleDescriptor` | `rule.rs:76`; `rule/deductive/descriptor.rs:39` | `(deduce {…})` | agreed |
| `Rule::Inductive`, `InductiveRuleDescriptor` | `rule.rs:78`; `rule/inductive/descriptor.rs:30` | `(induce {…})` | agreed |
| `when` | `rule/deductive/descriptor.rs:48`; `rule/inductive/descriptor.rs:48` | `:when #{…}` | agreed |
| `unless` | `rule/deductive/descriptor.rs:52`; `rule/inductive/descriptor.rs:53` | `:unless #{…}`; the engine already has it as a key | agreed |
| `deduce`: one `ConceptDescriptor` | `rule/deductive/descriptor.rs:45` | `:assert #{fact …}`. Today: one concept, one entity `this`, split into one rule per attribute over one body (`rule/deductive/head.rs:1-11`, `heads` :70) | agreed; several entities: decided for 0.7, none today |
| `assert!` | `rule/inductive/descriptor.rs:38` | `:assert` of `induce`. Today: one concept, one entity | agreed; several entities: decided for 0.7, none today |
| `retract!` | `rule/inductive/descriptor.rs:44` | `:retract`. Today a rule has `assert!` or `retract!`, not both (`ConflictingHead`, :72-77) | agreed; both in one rule: decided for 0.7, none today |
| `description` | `rule/deductive/descriptor.rs:42` | not in the primitive form; the source map holds the `:description` | proposed |
| `reduce`, `ReduceSpec` | `rule/deductive/descriptor.rs:57`; `reduce.rs:302` | an aggregator on a write's `:is`, `(count ?x)`. Today refused in a stored rule (`ReduceInOpenRule`, `rule.rs:199-202`) | to be addressed (decided); spelling proposed |
| `Aggregator::Count`, `CountDistinct`, `Sum`, `Min`, `Max`, `Avg`, `Last` | `reduce.rs:124-140` | `(count ?x)`, `(count-distinct ?x)`, `(sum ?x)`, `(min ?x)`, `(max ?x)`, `(avg ?x)`, `(last ?x)` | proposed |
| `Aggregator::Top` | `reduce.rs:147`, not deserializable | none; deprecated | none yet |
| `Aggregator::Distinct` | `reduce.rs:155`, not deserializable, "only a folding query gives it" | `(distinct ?x)` (core.md rule 3) | proposed |
| `Premise::Assert` | `premise.rs:34` | a member of `:when` | agreed |
| `Premise::Unless`, `Negation` | `premise.rs:36`; `negation.rs:22` | a member of `:unless`, which must not hold on its own | agreed; "on its own" proposed |
| refused: negated optional read | `rule/analyzer.rs:597-603` | stated as a refusal in the grammar | agreed: stays refused |
| refused: deductive self-negation | `rule/analyzer.rs:616-629` | as above | agreed: stays refused |
| `Proposition::Attribute` | `proposition.rs:43`; `proposition/attribute.rs:33-73` | the fact pattern, one for stored and deduced facts | agreed; one pattern for both decided, not true today |
| its `the`, a constant | `proposition/attribute.rs:43` | `:the :a.b/c` | agreed |
| its `the`, a variable (every relation of an entity) | `proposition/attribute.rs:43` | `:the ?a`; such a rule is not stored today (`evidence-2026-12-05.md` §4) | none yet |
| its `cardinality` `one`, `many` | `proposition/attribute.rs:54` | `claim/one`, `claim/many` | agreed |
| its `pick`, `Ranking` (`max`, `min`, `top`) | `proposition/attribute.rs:46`; `selective.rs:46`, :208 | `claim/max`, `claim/min`, for reads; refused in `:assert` (proposed); `top` deprecated | agreed; `top` none yet |
| its `optional` | `proposition/attribute.rs:48` | `(option ?x)` as `:is` | proposed |
| its `of`, `is` | `proposition/attribute.rs:63-64` | `:of`, `:is` | agreed |
| its `cause` | `proposition/attribute.rs:66` | `:cause` | proposed |
| its `in` (layer) | `proposition/attribute.rs:67-72` | the first position | agreed |
| `Proposition::OptionalAttribute` | `proposition.rs:47`; `optional.rs:46` | `(option ?x)` as `:is`; cannot be negated; its entity must be bound | proposed |
| `Proposition::Concept`, `ConceptQuery` | `proposition.rs:38`; `concept/query.rs:220` | a fact pattern for each member the use reads, on the concept's relation | agreed |
| concept `this` | `concept/descriptor.rs:229` | `:of` | agreed |
| concept field `optional` | `concept/descriptor/named_attributes.rs:52` | `(option ?x)` | proposed |
| concept field `conforms` (a field whose entity must be of another concept) | `concept/descriptor/named_attributes.rs:63` | a read of the other concept's relation on the field's value | none yet |
| concept field `pick` (`aggregate: Selective`) | `concept/descriptor/named_attributes.rs:68` | the selector, `claim/max` | agreed |
| concept field `in` | `attribute/descriptor.rs:318` | the first position | agreed |
| concept collection field, `{the, is}` entry, `<field>/key` | `concept/query.rs:227-240`; `attribute/descriptor.rs:63`, :115 | `:the {:domain :d :name ?k}`, or `:the :d/[symbol]` with `:key ?k` | proposed, two options |
| concept binding to a map or list pattern | `concept/query.rs:227-345`; `pattern.rs:56` | a record or list as `:is` | agreed for a record; list proposed |
| `Proposition::Formula` | `proposition.rs:40`; `formula/query.rs:53` | `(input name output)` | agreed |
| `math/sum` | `formula/math.rs:14` | `({:of N :with N} math/sum N)` | agreed shape; parts from the engine |
| `math/difference` | `formula/math.rs:49` | `({:of N :subtract N} math/difference signed-N)` | as above |
| `math/product` | `formula/math.rs:146` | `({:of N :times N} math/product N)` | as above |
| `math/quotient` | `formula/math.rs:174` | `({:of N :by N} math/quotient N)` | as above |
| `math/modulo` | `formula/math.rs:202` | `({:of N :by N} math/modulo N)` | as above |
| `math/floor` | `formula/math.rs:79` | `(N math/floor integer)` | as above |
| `math/round` | `formula/math.rs:102` | `(N math/round integer)` | as above |
| `math/truncate` | `formula/math.rs:125` | `(N math/truncate integer)` | as above |
| `text/concatenate` | `formula/string.rs:11` | `({:first text :second text} text/concatenate text)` | as above |
| `text/length` | `formula/string.rs:34` | `(text text/length natural)` | as above |
| `text/upper-case` | `formula/string.rs:54` | `(text text/upper-case text)` | as above |
| `text/lower-case` | `formula/string.rs:74` | `(text text/lower-case text)` | as above |
| `text/like` | `formula/string.rs:100` | `({:text text :pattern text} text/like text)` | as above |
| `boolean/and` | `formula/logic.rs:11` | `({:left boolean :right boolean} boolean/and boolean)` | as above |
| `boolean/or` | `formula/logic.rs:34` | `({:left boolean :right boolean} boolean/or boolean)` | as above |
| `boolean/not` | `formula/logic.rs:57` | `(boolean boolean/not boolean)` | as above |
| `text/from` | `formula/conversions.rs:10` | `(any text/from text)` | as above |
| `unsigned-integer/parse` | `formula/conversions.rs:43` | `(text unsigned-integer/parse natural)` | as above |
| `signed-integer/parse` | `formula/conversions.rs:66` | `(text signed-integer/parse integer)` | as above |
| `float/parse` | `formula/conversions.rs:89` | `(text float/parse float)` | as above |
| `dialog/revision` | `formula/revision.rs:58` | `(record dialog/revision {:this :branch :issuer :authority :edition})` | as above |
| `dialog/revision-parent` | `formula/revision.rs:108` | `(record dialog/revision-parent {:this :parent})` | as above |
| `dialog/revision-slot` | `formula/revision.rs:154` | `(entity dialog/revision-slot entity)` | as above |
| `dialog/key-part` | `formula/key.rs:43` | `(bytes dialog/key-part {:part :at :kind :text :bytes})` | as above |
| `dialog/separator-part` | `formula/key.rs:87` | `(bytes dialog/separator-part {:part :at :kind :text :bytes})` | as above |
| `dialog/position` | `formula/position.rs:51` | `({:member entity :after text :before text} dialog/position text)` | as above |
| `dialog/position-parts` | `formula/position.rs:99` | `(symbol dialog/position-parts {:namespace :position})` | as above |
| `dialog/attribute-parts` | `formula/attribute.rs:21` | `(symbol dialog/attribute-parts {:domain :name})` | as above |
| `notation/read`, `syntax/read` in the design, with `form`, `start-column`, `end-column` for `tree`, `start-character`, `end-character` (decided, not in the engine); today `tree` holds a typed syntax record, the design a quoted form | `formula/query.rs:62`; `supplied.rs:185-218` | query only: refused in a rule (`rule/analyzer.rs:436`) | none (not storable) |
| `Proposition::Constraint` | `proposition.rs:49`; `constraint.rs:35` | `(term name term)` | agreed |
| `Equality` `==` | `constraint.rs:38`; `constraint/equality.rs:58` | `(?a = ?b)`; either side a record or list | agreed |
| `LessThan` `<` | `constraint.rs:54` | `(?a < ?b)` | agreed |
| `AtMost` `<=` | `constraint.rs:58` | `(?a <= ?b)` | agreed |
| `GreaterThan` `>` | `constraint.rs:62` | `(?a > ?b)` | agreed |
| `AtLeast` `>=` | `constraint.rs:66` | `(?a >= ?b)` | agreed |
| `StartsWith` | `constraint.rs:50`; `constraint/starts_with.rs:57` | `(?a starts-with "p")` | agreed shape; spelling proposed |
| `TypeOf` `type` | `constraint.rs:46`; `constraint/type_of.rs:43` | `(text ?a)`, a type standing alone as a premise | proposed |
| `Coalesce` | `constraint.rs:42`; `constraint/coalesce.rs:68` | `({:source ?a :fallback ?b} coalesce ?c)` | proposed: it has three parts, so it takes the formula shape |
| `!=` | none in the engine | `(?a = ?b)` in `:unless` | agreed |
| `Proposition::Resolver` | `proposition.rs:55`; `resolver.rs:290` | `({:of entity} name {fields})` | proposed |
| `tree/node` | `resolver.rs:201-221` | `(?n tree/node {:kind :size :count :scale :novelty :version :fanout-exponent :max-separator :inline-n :spill-prefix :max-segment :frame-ceiling-factor :anchor-selector :entry-overhead :key-overhead :link-overhead})` | proposed |
| `tree/span` | `resolver.rs:223-236` | `(?n tree/span {:span :at :node :separator :until :scale :rank :novelty})` | proposed |
| `tree/entry` | `resolver.rs:238-261` | `(?n tree/entry {:entry :at :span :key :rank :state :retraction :origin :edition :cause :collapsed :supersedes :spill :blob :blob-size :blob-version})` | proposed |
| `tree/block` | `resolver.rs:263-267` | `(?n tree/block {:bytes})` | proposed |
| `tree/value` | `resolver.rs:269-276` | `(?v tree/value {:size :bytes})` | proposed |
| `notation/analyze`, named `syntax/analyze` in the design (decided, not in the engine) | `resolver.rs:309`; `supplied.rs:11` | query only: refused in a rule (`rule/analyzer.rs:437`) | none (not storable) |
| `Term::Variable`, named | `term.rs:59` | `?name` | agreed |
| `Term::Variable`, blank | `term.rs:59` | `_` | agreed |
| a typed variable or blank, `VarInfo.type` | `term.rs:719` | `(text ?x)`, `(text _)`. Stored as raw bit masks through derived serde, not the wire names | agreed |
| `Term::Constant` | `term.rs:72` | a literal, which carries its own type | agreed |
| `Pattern::Map`, its rest | `pattern.rs:60`, :70 | `{:k v … ... ?rest}`; forces body format 5 (`rule/body.rs:80`) | agreed for a record; rest proposed |
| `Pattern::List`, its run | `pattern.rs:62`, :82 | `[v … ... ?rest]` | proposed |
| `Value::Bytes`, `Entity`, `Boolean`, `String`, `Symbol` | `dialog-corpus/src/model/value.rs:45` | literals: bytes, `item:1`, `true`, `"x"`, `:a/b` | agreed (a constant carries its type) |
| `Value::UnsignedInt`, `SignedInt`, `Float` | `dialog-corpus/src/model/value.rs:45`; band `:665` | numbers, one band | agreed |
| `Value::Record` (bytes) | `dialog-corpus/src/model/value.rs:45` | none | none yet |
| `Value::Composite` (map, list) | `dialog-corpus/src/model/value.rs:45` | `{…}`, `[…]` | agreed for a record; list proposed |
| `ValueDataType`, its sized views (`natural:8` …) | `dialog-corpus/src/model/value.rs:1490` | a type annotation; the sized views have no name in the grammar | proposed; sized views none yet |
| `Refinement` (prefix, conforms, interval, name shape) | `type_system.rs:388` | none as an annotation; arises from `starts-with`, comparisons and `conforms` | none yet |
| `AttributeDescriptor.the` | `attribute/descriptor.rs:294` | `:the` | agreed |
| its `content_type` (`as`) | `attribute/descriptor.rs:296` | a type on the `:is` variable | agreed |
| its `cardinality` | `attribute/descriptor.rs:299` | the selector | agreed |
| its `among` (a listed domain) | `attribute/descriptor.rs:312` | none | none yet |
| its `layer` (`in`) on a head field | `attribute/descriptor.rs:318` | the first position of a write | agreed |
| layers `memory:`, `session:`, `control:`, `memory:<name>`, channels | `dialog-repository/src/placement.rs:20-31`, :102-104 | `:memory`, `:session`, `:control`, `memory:notes` | agreed |
| `dialog.concept/transient`, a command marker outside the rule | `dialog-repository/src/rules.rs:96-111` | none; a claim `:in :control` | proposed |
| `:deduced` | none in the engine | a boolean field of the claim record, left out of a read unless asked for | agreed |
| a fact as a value, an event attribute's handler | none: `Pattern`, `pattern.rs:56-62`; `Value`, `dialog-corpus/src/model/value.rs:45` | `:onchange (:control claim/many {…})` inside markup | none yet; proposed |
| `:this` (a fact's hash) | none in the engine | a reserved field | proposed |
| `(:id …)`, entity derivation (`entity/derive`) | not on `main`; notation branch only | none | none yet |
| a stored `select` or report head | not on `main`; `query/fold.rs:4`: "It is not a rule" | none | none yet |
| `syntax`, `expand` (rules about syntax) | not on `main`; notation branch only | written forms, not primitive | none yet |
| the layer of a read, in a rule's identity | not in it: `identity.rs:8-11`, `attribute/descriptor.rs:316-317` | the first position, part of the identity | none today: two rules differing only in a read's layer share an entity (*run*, below) |
| expanding, as a relation | none | `({:form :revision} syntax/expand {:form})` | proposed |
| one expansion step | none | `({:form :revision} syntax/expand-once {:form :macro :path})` | proposed |
| resolving, as a relation | none | `({:form :revision} definition/resolve {:primitive :uses})` | proposed |
| canonicalizing, as a relation | none; done in `rule/canonical.rs` | `({:primitive :uses :written} definition/canonical {:canonical :this :source-map})` | proposed |
| showing back, as a relation | none | `({:this :depth :source-map :revision} definition/shown {:form :unfolded})` | proposed |

### Selecting and collecting many values

What the engine and the notes have for selecting or collecting many values:

- **Selection within a cell.** A cell of cardinality one may hold several claims; a read picks. The attribute premise's `cardinality` with its `pick` (`Ranking`, `selective.rs:208`) and a concept field's `aggregate` (`Selective { Last, Max, Min, Top }`, `selective.rs:46`) say which: the newest (`last`, which is cardinality one), all (`many`), the greatest, the least, or the first listed (`top`, deprecated).
- **Keyed collections.** `The::Collection { domain, keyed }` (`attribute/descriptor.rs:63`) reads every entry of a domain whose name half is the key: a dictionary (`Keyed::Dictionary`, symbol keys) or a sequence (`Keyed::Sequence`, position keys) (:75). A collection field binds `<field>/key` beside its value (`concept/query.rs:227-240`).
- **Collecting across matches.** `reduce` folds a head field over every match of the body, grouping by the other head fields (`rule/deductive/descriptor.rs:57`; `reduce.rs:122`). It cannot be stored: compiling an author's rule with it fails with `ReduceInOpenRule` (`rule.rs:199-202`). `distinct` is query-only and orders its list by the values' identities (`reduce.rs:148-155`). So collecting many values in a stored rule is engine work, not only a spelling.
- **`claim/many`.** Every claim of one cell, as rows: a set, with no order and no count.
- **`... ?x`.** A rest in a record or list pattern (`pattern.rs:60-82`): it takes apart one value; it does not gather values from several matches.
- **The notes.** `design/relations/core.md`, "does not yet give" item 3: "A premise binds the many with `(distinct ?todo)` and the markup places them with `... ?todo`", and rule 3: "A variable `:when` binds with `(option ?x)` or `(distinct ?x)` is written the same way in an effect".

**Picking within a cell** is settled: the relation's name, `claim/one`, `claim/many`, `claim/max`, `claim/min` (decided). That the last two are refused in a write's selector is *proposed, not settled*: a write has no claims to pick among.

**A keyed collection**, two spellings, both *proposed, not settled*. Inside the engine a collection is a variable relation refined by its domain and the kind of its key (`attribute/descriptor.rs:115-131`), which the first spelling says directly; the second keeps `:the` a symbol and adds a field:

```clj
(_ claim/one {:the {:domain :demo.prices :name ?name} :of ?shop :is ?price})
(_ claim/one {:the :demo.prices/[symbol] :key ?name :of ?shop :is ?price})
```

**Collecting across matches** is to be addressed in a stored rule (decided). The engine refuses it today and says why (*read*, `rule.rs:185-189`): "A computed value (a count, a sum) is none of the claims it was computed from, so concluded into an attribute it would compete with the claims stored there, and nothing could be written through it. Where such a value belongs is not settled". With no `:deduced` on a bare read, a read does not tell the computed value from the claims, so the only answer left is to conclude a computed value into a relation of its own, which no one writes by hand, here `demo.grocery.list/pending-count`. Whether that is enough is open. The spelling, *proposed*: an aggregator wrapping the value of a write, the write's other fields being the group, as the engine's `reduce` groups by the head fields it does not fold. How many items each list still has to pick up:

```clj
(deduce
  {:when   #{(_ claim/one
               {:the :demo.grocery/list :of ?item :is (entity ?list)})
             (_ claim/one
               {:the :demo.grocery.item/done :of ?item :is false})}
   :assert #{(_ claim/one
               {:the :demo.grocery.list/pending-count :of ?list
                :is (count ?item)})}})
```

One row per `?list`, its value the count of the `?item`s that matched with it. `(distinct ?item)` in the same place gives the list of them; its order is the engine's, by identity, and an order for display is not proposed.

Rejected:

- **An aggregator in the body, `(?item collect/count ?n)` in `:when`.** A member of `:when` holds of one match; an aggregate holds of all of them, so it would read as one and mean the other, and what it groups by would be left unsaid.
- **A `:reduce` key on `deduce`, as the engine stores it.** It adds a third set whose members name head fields, and a fact pattern has no head fields to name.
- **A `:pick` field in the fact pattern.** A field can be a variable and a pick cannot, the argument that put cardinality in the relation's name.
- **`claim/many` as the collection.** It gives a set of rows, with no order and no single value for markup to place.
- **`... ?x` as the collector.** It takes one value apart; it never gathers.

## Showing it back

Showing a definition is the way down run backwards, over the stored facts. A resolver, because it reads the definition, its source map and the names of the moment at a revision (*proposed, not settled*). What it does:

1. Read the definition's body by its hash and decode it.
2. Take the source map given, or one the name being shown leads to. With none, print the canonical form as it is, with `?$N` names.
3. For each use, open its target by hash. If the target still produces the recorded part, fold the part into the use; otherwise show the part unfolded and list the use.
4. Put the parts in the source map's order, and print each variable by its name.
5. Print each reference with the name its target has now. A use whose target is no longer named shows as `<name>#<hash segment>`, with the name it had (decided); it opens by hash, then from history, then from its inlined form (decided).

**Input.** `rule:‹toggle›` and its source map S1, stored above.

**Query**, every input a constant:

```clj
({:this       rule:‹toggle›
  :depth      :folded
  :source-map source:‹S1›
  :revision   revision:‹bob›}
 definition/shown {:form ?form :unfolded ?unfolded})
```

**What comes out**, in the design (*proposed*):

| form | unfolded |
|---|---|
| listing V1 | `[]` |

Listing V1, F2 again, the form reading gave:

```clj
'(assert (?item :grocery/done ?flipped)
   :description "Toggling an item flips whether it is done."
   :name :grocery/flip
   (:invoke! :grocery/toggle {:item ?item})
   (?item :grocery/item {:done ?done})
   (?done boolean/not ?flipped))
```

Printed as text, its `:description` goes back above it as a comment, and it reads as Bob typed it, save his blank line.

- `this`: the definition, by hash. `source-map`: which one, or left out. `revision`: whose names to print.
- `depth`: `:folded`, every use folded; `:primitive`, none, giving C1 with the names of S1; or a set of uses to unfold.
- `form`: what to print. `unfolded`: each use that could not be folded, and each reference with no name.

Had `:grocery/item` been redefined since, as a new concept the name was moved to, the use would not fold: the row would give the `induce` below, with `unfolded` `[{:use 1 :name :grocery/item :refers concept:‹item›}]`, and the old concept would print as `grocery/item#‹segment›`.

```clj
'(induce
   {:when   #{(:invoke! :grocery/toggle {:item ?item})
              (_ claim/one
                {:the :demo.grocery.item/done :of ?item
                 :is (boolean ?done)})
              (?done boolean/not ?flipped)}
    :assert #{(?item :grocery/done ?flipped)}})
```

An editor, a search box and an inspector ask this one relation, so they show the same thing.

## Renames

What renaming each thing does ("today" *run* on the notation branch, each on a fresh branch, with the older spelling and an earlier rule):

- **A variable**, `?item` to `?thing`. Today: the rule entities are unchanged. Design: a new source map; the definition does not change.
- **The rule**, `:grocery/flip` to `:grocery/invert`. Today: the entities are unchanged and the name, which the branch keeps as a fact on the rule, is overwritten for everyone who wrote the same rule. Design: the name moves; the definition does not change.
- **The command**, `:grocery/toggle` to `:grocery/switch`, with `:the` unchanged. Design: the name moves; the rule and the view each have a use that refers to the command's hash, so both show `:grocery/switch`, the view's handler included, and neither definition changes. Today nothing stored names the command in a view: a view is compiled in memory.
- **The concept**, `:grocery/item` to `:grocery/entry`. Today, with `concept` a macro, nothing stored said `item`; with `item` written by hand as a derived attribute, renaming the attribute gave its reader new entities. Design: the name moves to the same hash; the declared attribute stays (proposed), so no reader changes.
- **The view** `:grocery/row`. As the concept.

<figure class="dg">
<svg class="dg" viewBox="0 0 680 230" width="680" height="230" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Renaming item to entry moves a name; the concept's hash, its declared attribute and Bob's toggle are the same before and after">
<defs><marker id="ren-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<text class="title" x="20" y="20">before</text>
<text class="title" x="360" y="20">after</text>
<rect class="attribute" x="20" y="34" width="300" height="40" rx="4"/>
<text class="small" x="30" y="50">name :grocery/item</text>
<text class="small muted" x="30" y="66">points at concept:&lt;hash&gt;</text>
<rect class="critical" x="360" y="34" width="300" height="40" rx="4"/>
<text class="small critical" x="370" y="50">name :grocery/entry</text>
<text class="small muted" x="370" y="66">points at the same concept:&lt;hash&gt;</text>
<rect x="20" y="86" width="300" height="34" rx="4"/>
<text class="small" x="30" y="102">declared attribute</text>
<text class="small muted" x="30" y="115">demo.grocery.item/done</text>
<rect x="360" y="86" width="300" height="34" rx="4"/>
<text class="small" x="370" y="102">the same declaration</text>
<text class="small muted" x="370" y="115">demo.grocery.item/done</text>
<rect class="hash" x="20" y="132" width="300" height="28" rx="4"/>
<text class="small" x="30" y="150">rule:&lt;Toggle&gt;, reads item/done</text>
<rect class="hash" x="360" y="132" width="300" height="28" rx="4"/>
<text class="small" x="370" y="150">rule:&lt;Toggle&gt;, unchanged</text>
<text class="small" x="20" y="186">shown: (?item :grocery/item {:done ?done})</text>
<text class="small" x="360" y="186">shown: (?item :grocery/entry {:done ?done})</text>
<line x1="330" y1="54" x2="356" y2="54" marker-end="url(#ren-arrow)"/>
<text class="small muted" x="340" y="218" text-anchor="middle">The declaration surviving a rename is proposed, not settled.</text>
</svg>
</figure>

**The attribute of a stored relation** is not like the others. `demo.grocery/done` is in the key of every fact of it (see [Keys](./keys.md)), and in the body of every rule that reads it. Renaming the short name, `:grocery/done` to `:grocery/picked` with `:the` unchanged, moves a name and touches nothing stored. Renaming `:the` has no answer in the design: rewrite every fact and rule as a migration, make the new attribute a second name for the old, or say `:the` is chosen once.

## Finding things

**Go to definition.** A click on `:grocery/item` in Bob's toggle lands on use 1, which holds the concept's hash, and opens it. A click on `:grocery/toggle`, in the rule or in the view's handler, lands on the command's claim the same way. The definitions of a relation are the deductive rules that derive it, and the engine already indexes those: `dialog.rule/derives` by value `on:demo.grocery.item/done` gives every alternative, whoever wrote it (*run*, notation branch, with `item` written by hand).

**Find uses.** Every source map that refers to a hash has a fact with that value, and every fact is indexed by its value, so finding the uses of the command is one range read, and gives the rule and the view (*proposed, not settled*). Every rule that reads a relation is also found today by `dialog.rule/on`: the toggle by `on:demo.grocery.toggle/item` (*run*).

**A quarantined rule.** When a loop of rules has to be broken, the engine sets one rule aside and names it in `dialog.rule/quarantined` and `dialog.rule/error`, with the concept whose loop it closed. If `item` were later defined to depend on something the toggle writes, the mark goes on the premise that reads `item`, P0, and the source map gives the use that produced it, `(?item :grocery/item {:done ?done})`. Today the error names a concept, not a premise, and a rule may read a relation in more than one premise, so which one to mark is a choice the projection makes.

## Alternatives

Two definitions of one relation are **alternatives**: each adds what it derives, and nothing chooses between them. Alternatives are by head (decided). A definition of the same name and the same canonical head as one already there displaces it; under another name it is an alternative (*proposed, not settled*; the maintainer's inclination). A name keeps a definition active, moving a name writes no retraction, a definition with another name stays active, and uses are not roots (*proposed, not settled*).

Alternatives combine a fact at a time, not a row at a time (*run*, notation branch): with a second alternative of `item` that names an item by its tag and calls it done, a read of both members of an item named `"Eggs"`, tagged `"breakfast"`, not done, answered four rows, two of which no alternative stated. The toggle reads one member and does not meet this; the view, which reads two, does. Reading one member still needs the whole of a definition's body to match: an item with a done flag and no name has no `item/done` (*run*).

Two rules concluding different values for one fact of cardinality one are both kept, and a read elects the winner as it does for stored facts (*run*, `evidence-load-cost.md` on `11a13275`): in one commit the hash of the value decided, in separate commits the newer won, and retracting the winning rule brought the other value back.

## What does not work yet, and what might not work

Each item gives a verdict: works, works with a cost, does not work, or unknown.

**How the grammar is held to the engine once built.** The stored body's types are the grammar: each production above stands for one engine type. The notation's primitive printer and reader are written as exhaustive matches over those types, so a new variant does not compile until it has a spelling, and a test reads and prints one body of every variant and fails when a variant has none. Verdict: **works**, once the printer is written that way; today's `restore.rs` on the notation branch refuses optional reads, keyed collections and every formula but `==`.

**The layer of a read is not in a rule's identity.** The toggle reading its command in `control:`, in any layer, or in `memory:` stored three bodies of 388, 367 and 387 bytes under one entity, `rule:4ZJR3ppeERC74yJuvChp6qahS15qxgpeDrj3ymZdJMBx`; the `memory:` one never fires, since no command lies there (*run*, `scratch_toggle_tests.rs`, `t1` to `t3`). Installing the `control:` reader and then the `memory:` one on one branch left two `dialog.rule/source` facts under that entity, and a command then flipped nothing: the working rule had stopped (*run*, `t4_two_layers_one_branch`). An attribute's identity holds its relation, cardinality, type and listed values, and not its layer (*read*, `rust/dialog-query/src/identity.rs:8-11`; `attribute/descriptor.rs:316-317`: "No part of the attribute's identity"). Verdict: **does not work**; the decided layer in every pattern has to be in the identity.

**Deduced rows carry no layer.** The decided rule for where a deduction lands is unmet today: a deduced row has no layer, and a read narrowed to one ignores the restriction (*run*). Verdict: **does not work**; new work in the rule read path.

**One pattern for stored and deduced facts** is to be made true (decided). Today an attribute read does not see a deduced value where a concept read does (*run*), and a rule that reads an attribute directly gets no trigger entry and does not fire (`evidence-2026-12-05.md` §4). Verdict: **does not work** until one read path serves both.

**A write into a deduced relation competes with the deduction.** A bare read sees written and deduced facts alike, so a fact Bob stores into `demo.grocery.item/done` is read by every reader of `item` and competes with what the rule concludes, by recency (*run*, `scratch_stored_deduced_tests.rs`). The maintainer called this a pitfall to avoid; with the inlined `:deduced` withdrawn, it is open again. An author's means are the two-rule pattern, a `deduce` with `:unless` over the stored fact, and an explicit `:deduced` on the read. Verdict: **open**.

**The toggle flips once.** On `main` at `9459be00`, volatile provider (*run*, `scratch_toggle_tests.rs`, uncommitted), three commands in three commits gave `true`, `false`, `true`, one claim of `done` each time. The rule does not fire on its own write, because the command is a row of `control:` in the round it was dispatched only, and no `:retract` was needed. That run put each command on an entity of its own with cardinality one; a second, `t5_invoke_subject_many`, put the command on one shared entity standing for `:invoke!` with cardinality many, and toggled two items in one commit and the first again in the next, as the design writes it: both read `true`, then the first `false` and the second still `true`. Verdict: **works**.

**A handler is a fact inside a value.** The view's `:onchange` holds `(:invoke! :grocery/toggle {:item ?item})`, a fact to assert when the event fires, and the stored body has nothing that holds one: a pattern holds terms, maps and lists of patterns (`pattern.rs:56-62`), and a value holds no fact (`value.rs:45`). Stored as data, the handler would name `:grocery/toggle` as a keyword that no resolution reaches and no rename updates. Verdict: **does not work**; a value or pattern kind for a fact, resolved and hashed like a premise, would settle it.

**An older value resurfaces in a cardinality-one cell.** Retracting the winner brings back a value written before it, possibly of another type, and a write replaces only the newest claim of its own type group (*run*). The toggle never meets it, since it only asserts. Whether it is wanted is open. Verdict: **unknown**.

**A read cannot bind a value's type.** A variable can carry a type, and `type` checks one, but the type is always a constant (*read*: `is: Kind`, `rust/dialog-query/src/constraint/type_of.rs:47`). Verdict: **does not work**.

**Types in a stored body are bit masks.** The toggle's stored body types `?done` and `?flipped` as `{"primitive": {"bits": 2}}` (*run*, `scratch_toggle_tests.rs`), the derived serde of the query's type lattice and not the type's wire name (*read*, `rust/dialog-query/src/term.rs:719`, `type_system.rs:341`). A change to the bit layout changes every typed rule's identity. Verdict: **works with a cost**; a type stored by its wire name is the proposal.

**A head of several entities, or of both polarities.** Today a head is one concept, of one entity `this`, and an inductive rule has `assert!` or `retract!`, never both (*read*, `rule/inductive/descriptor.rs:38-44`, `:72-77`). Both are to be storable in 0.7 (decided). The toggle needs neither. Verdict: **works with a cost**: a new body format, one breaking change.

**Collecting in a stored rule.** No author's stored rule can hold `reduce` (`ReduceInOpenRule`, `rule.rs:199-202`), and `distinct` is query-only. To be addressed (decided); with no `:deduced` on a bare read, the engine's stated reason is answered only by concluding a computed value into a relation of its own (open). Verdict: **does not work** today; engine work before any spelling.

**No API retracts without naming a value.** Only an inductive rule that reads the cell can (*run*). `_` in a retraction is the proposal for it. Verdict: **works with a cost**.

**A view's later definition.** A view is a `deduce` like any other, so when one is defined again both rules stay and both deduce. With "same name and canonical head displaces" (*proposed*) the later replaces the earlier only if their heads canonicalize alike. Verdict: **unknown** until that proposal is settled.

**A view with repeats.** A view of one row works: the engine builds composite values from patterns (`Pattern::build`, `pattern.rs`). A view of a list needs a stored rule that collects, in an order it states. Verdict: one row **works**; repeats **block** on collecting.

**Identity is not checked on pull.** Today only a commit refuses a bad body, and only one written as a plain fact (*read*, `rust/dialog-repository/src/rules/error.rs:187`: "A body that arrives from elsewhere is not written through a commit, and is not refused: it is inert where it is read"). The check at load is what makes a bad body inert and keeps a stored body canonical. Dropping it needs a check on every way in: install, a commit of a `dialog.rule/source` fact, an inductive head that writes a body, pull and merge, layers read in place, lazily fetched blocks, `upgrade_rules`, a deduced `dialog.rule/source`. Verdict: **does not work** until each has a check and a test.

**Retracting a definition two authors share.** A definition is addressed by its content, so two authors who write one rule share it, and today retracting one author's rules stops the other's (*run*, `evidence-2026-12-05.md` §1). With names as the only roots, a definition stays active while any name reaches it, and one author moving theirs stops nothing of the other's (*proposed, not settled*). Verdict: **works**, if that proposal is settled.

**The phases are relations only on paper.** `syntax/read` and `syntax/analyze` exist and answer queries; `syntax/expand`, `definition/resolve`, `definition/canonical` and `definition/shown` do not. Resolving and showing read names, which move, and the engine admits a resolver only over content-addressed storage (`resolver.rs:25-28`); reading them at a given revision keeps within that rule, at the cost of the caller naming the revision. Verdict: **unknown** until one is built.

**A source map points at canonical positions.** `:when` and `:produced` name parts as P0, A0, which are canonical positions. A change to how variables are labelled or parts are sorted changes every identity (`Branch::upgrade_rules` is the path) and rewrites every source map. The labelling also searches at most 1024 leaves (`canonical.rs`), beyond which two spellings of one large symmetric rule can store two rules. Verdict: **works with a cost**.

**A fold needs its macro later.** Folding a macro call checks it by expanding it again, and macros are not stored today. Storing macros was decided on 2026-12-03 and is not designed. Verdict: **works with a cost**.

| wart | severity | what would settle it |
|---|---|---|
| the layer of a read is not in a rule's identity: rules differing only in it share an entity, and installing both stopped the working one | blocks the layer in the pattern | the layer in the identity, with a new body format |
| deduced rows carry no layer; a narrowed read ignores the restriction | blocks deducing into a layer | a layer on a deduced row, in the rule read path |
| an attribute read and a concept read disagree on deduced values; a direct attribute read wakes no rule | blocks one pattern for both (decided) | one read path for stored and deduced |
| no stored rule can collect (`reduce` refused, `distinct` query-only) | blocks collections and views of lists (to be addressed, decided) | engine support, a relation of its own for a computed value (open), the proposed spelling |
| identity is not checked on pull; the load check keeps a body canonical | blocks dropping the load check | a check and a test on each way in |
| a read cannot bind a value's type | does not work | a binding form of `type_of` |
| a head of several entities or both polarities has no stored counterpart | costs (storable in 0.7, decided) | the 0.7 body format |
| types in a stored body are raw bit masks | costs | store a type by its wire name |
| the phases are relations on paper only; names move under a resolver | unknown | build them, reading at a revision |
| a write into a deduced relation competes with the deduction | open | the two-rule pattern or an explicit `:deduced`, or a rule the maintainer agrees |
| a handler, a fact inside a value, has no stored counterpart | blocks the view's handler | a value or pattern kind for a fact, resolved and hashed |
| no API retracts without naming a value | costs | `_` in a retraction (proposed) |
| an older value resurfaces in a cardinality-one cell | unknown | a decision on whether it is wanted |
| retracting a definition two authors share | answered by names as roots (proposed) | settling that proposal |
| a view's later definition stays beside the earlier | unknown | settling "same name and canonical head displaces" |
| a source map points at canonical positions | costs | parts named by the hash of their encoding |
| a fold needs its macro | costs | the macro storage design |
| alternatives combine a fact at a time | costs | a decision on records with identity |
| the attribute of a stored relation cannot be renamed | unknown | the naming design's answer |
| canonical labelling is spelling-dependent past 1024 leaves | cosmetic | a test with a large symmetric rule |

Dissolved by the model: what identifies a derived relation (the declaration, proposed); `:control` left out of a stored body (the layer is in the pattern, once it is in the identity); the vacuous check of a concept use's shape (the declaration gives it a shape). Settled by decision: the two refused negations stay refused, and the grammar states them.

## Spellings and choices not yet decided

1. The written forms `claim`, `concept`, `view` and the short `assert`, and Bob's source in them.
2. A member of `:unless` must not hold on its own; "not both" is said by deducing the pair as a concept and negating that one read.
3. What keeps a stored fact out of a relation a rule deduces, now that a bare read sees both: the two-rule pattern, an explicit `:deduced`, or something else.
4. `_` in a retraction: the winner through `claim/one`, every match through `claim/many`.
5. Reserved read-only fields `:cause` and `:this`.
6. Every relation has a declaration, written by `concept` and `view` when none exists; a later definition must fit it.
7. A name keeps a definition active; moving it writes no retraction; uses are not roots; same name and canonical head displaces, another name is an alternative.
8. A deduction from facts of several layers takes the layer of the newest fact cited.
9. `claim/max` and `claim/min` refused in a write.
10. A keyed collection as `:the {:domain … :name ?k}` or as `:the :domain/[symbol]` with `:key ?k`.
11. Collecting as an aggregator on a write's value, the write's other fields the group; a relation of its own for a computed value as the answer to why `reduce` is refused.
12. The phase relations and their cells: `syntax/expand`, `syntax/expand-once`, `definition/resolve`, `definition/canonical`, `definition/shown`; and where the line between `syntax/` and `definition/` falls (here: whether a relation needs what a name refers to, or a hash).
13. Whether a structured description of a form belongs to `syntax/analyze`, beside what reading gives as the quoted form.
14. Whether comments can be forms of their own, and not only a form's `:description`.
15. A fact as a value, for an event attribute's handler, and how it is stored.
16. The lowering of a command's record payload, a member an attribute (`demo.grocery.toggle/item` on `:invoke!`), against one attribute holding the record.
17. The canonical order of the keys of `deduce` and `induce`, and of the parts in each set.
18. The source map's fields.
19. The spelling of each formula and constraint as a relation, in the grammar above.
20. A type stored by its wire name.

<div class="aside">

**Implementations.** The notation is [`dialog-notation`](https://github.com/dialog-db/dialog-db/tree/main/rust/dialog-notation) on the branch `feat/notation-stored-do`: reading in `src/parse.rs` and `src/written.rs`, expansion in `src/expand.rs`, and reading stored rules back in `src/restore.rs`. On `main`: the canonical spelling and identity of a rule in `rust/dialog-query/src/rule/canonical.rs`, the stored body in `rule/body.rs`, the index facts in `rule/statement.rs`, layers in `rust/dialog-repository/src/placement.rs`, and commit-time firing in `dialog-repository/src/repository/branch/transaction/induce.rs`. The design is in `design/stored-definitions/` on the branch `design/stored-definitions`.

</div>
