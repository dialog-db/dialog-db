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

Bob's list has names, done flags and tags. He wants a button that toggles an item: the button sends a command, and a rule reads the command and flips whether the item is done. Here is everything, in the written forms (*proposed, not settled*: only `deduce` and `induce` are decided; `claim`, `concept`, `view` and the short `assert` are written forms that expand to them):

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
(claim (entity :toggle/item entity)
  {:the :demo.grocery.toggle/item :cardinality :one :in :control})

; Something on the list.
(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))

; What is still to pick up.
(concept (?item :grocery/pending {:name ?name})
  (?item :grocery/item {:name ?name :done false}))

; Toggling an item flips whether it is done.
(assert (?item :grocery/done ?flipped)
  (?command :toggle/item ?item)
  (?item :grocery/item {:done ?done})
  ({:value ?done} boolean/not ?flipped))

; An item as a line of the list.
(view (?item :grocery/row {:html ?view})
  (?item :grocery/item {:name ?name :done ?done})
  (?view = [:li [:input {:type "checkbox" :checked ?done}] ?name]))
```

A **claim** declares a stored relation: its short name, its value type, its cardinality and the attribute its facts are kept under (`:the`). A **concept** declares a derived relation and the rule that derives it; a **view** derives markup. Both expand to a `deduce`. The short **`assert`** (`design/relations/core.md`, `(assert ?h ... ?ps)`) is a head and its premises, and expands to an `induce`. Bob's toggle flips the value with the engine's `boolean/not` (`rust/dialog-query/src/formula/logic.rs:57`).

The toggle has no `:retract`. `:grocery/done` is of cardinality one, and an assertion through `claim/one` replaces the value the cell holds (*run*, `scratch_toggle_tests.rs`, below).

A rule's name, `:grocery/toggle`, is not in any of these forms. It is given when the definition is bound to a name (`design/stored-definitions/design-binding.md`), and a name keeps the definition active (*proposed, not settled*).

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
<text class="small muted" x="170" y="96" text-anchor="middle">a tree</text>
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

Two such relations exist on `main`: `notation/read` and `notation/analyze`. The others below are *proposed, not settled*, in two families: `notation/…` for the phases of text, `definition/…` for the phases of a definition.

## Reading

Reading turns text into a **tree**: applications, sets, maps, variables and constants. The layout, line breaks and indentation are gone after this step; the comment above a form is kept as its description.

The relation exists on `main`, with these cells (*read*, `formula/query.rs:62`, `supplied.rs:206-218`): `notation/read` takes `text` and gives a row for each form read, with `at` (its place among the forms), `tree` (the form as data) and its range, `start-line`, `start-character`, `end-line`, `end-character`. Asked of Bob's toggle:

```clj
({:text ?source} notation/read
 {:at ?at :tree ?tree :start-line ?line})
```

gives one row whose `tree` is the `(assert …)` form above as data. `notation/analyze` takes the `forms` and gives what is said of each: `at`, `severity`, `code`, `message`, `path` (*read*, `resolver.rs:309`, `supplied.rs:229-262`). Both are supplied by the notation crate to the environment, and both are refused inside a stored rule (`rule/analyzer.rs:430-448`): they answer queries only.

## Expanding

Expanding rewrites the tree with **rules about syntax**, macros written in the notation itself, until only `deduce` and `induce` remain. Before, Bob's toggle as written (above). The relation, *proposed, not settled*, a resolver because stored macros are read from the store:

```clj
({:tree ?tree :revision ?revision} notation/expand {:form ?form})
```

After, an `induce` still in short names:

```clj
(induce
  {:when   #{(?command :toggle/item ?item)
             (?item :grocery/item {:done ?done})
             ({:value ?done} boolean/not ?flipped)}
   :assert #{(?item :grocery/done ?flipped)}})
```

One step at a time is its own relation, *proposed*: `({:tree ?tree :revision ?revision} notation/expand-step {:form ?next :macro ?macro :path ?path})`, which gives the form after one rewrite, the macro that made it, and where. The first draft of this chapter had no such thing, and wrapped a macro's template in `(stop …)` to see each step.

`concept` and `view` expand the same way. `item`:

```clj
(deduce
  {:when   #{(?item :grocery/name ?name)
             (?item :grocery/done ?done)}
   :assert #{(?item :grocery/item {:name ?name :done ?done})}})
```

Written with a variable in its head and the markup bound in its body, a `view` expands to a `deduce` exactly as a `concept` does, the markup an ordinary `=` constraint in `:when`. What still sets a view apart is only how a later definition succeeds an earlier one (see the warts).

The notation branch, which reads an older spelling, showed why a concept is not a macro (*run*, notation branch): there a use of `item` is replaced by `item`'s body, and after `item` was given a third member and the reader written again, the branch held old and new readers side by side, both firing. In the design a use of `item` is a read of `item`'s relation, and a new definition of `item` leaves its readers untouched.

The source map records each macro call, with its arguments in terms of the canonical parts it produced, so a shown definition can fold the parts back into the call.

## Resolving and inlining

A **reference** is the entity a name names. Resolving replaces each name with its entity, and inlining replaces each use with the fact pattern it stands for, so the stored form holds no name and no call. After this step nothing in the form needs resolving (decided).

- **A use of a claim** becomes a pattern on its attribute: the attribute resolved, the cardinality in the relation's name, the layer the claim's, the claim's type on the variable.
- **A use of a concept** becomes a pattern on the members the use names, of the concept's relation, with `:deduced true`.

Before, the `induce` in short names. The relation, *proposed, not settled*, a resolver because it reads names and declarations:

```clj
({:form ?form :revision ?revision} definition/resolve
 {:primitive ?primitive :uses ?uses})
```

After, the toggle fully primitive (the forms, the pattern and the resolved attributes decided; the layers and `:deduced` as below):

```clj
(induce
  {:when   #{(:control claim/one
               {:the :demo.grocery.toggle/item :of ?command
                :is (entity ?item)})
             (_ claim/one
               {:the :demo.grocery.item/done :of ?item
                :is (boolean ?done) :deduced true})
             ({:value ?done} boolean/not ?flipped)}
   :assert #{(:memory claim/one
               {:the :demo.grocery/done :of ?item :is ?flipped})}})
```

and `uses`, one for each short name: what it referred to, by hash, the name it had, and the part it produced. `item`, `pending` and the view, fully primitive:

```clj
(deduce
  {:when   #{(_ claim/one
               {:the :demo.grocery/name :of ?item
                :is (text ?name) :deduced false})
             (_ claim/one
               {:the :demo.grocery/done :of ?item
                :is (boolean ?done) :deduced false})}
   :assert #{(_ claim/one {:the :demo.grocery.item/name :of ?item :is ?name})
             (_ claim/one {:the :demo.grocery.item/done :of ?item :is ?done})}})

(deduce
  {:when   #{(_ claim/one
               {:the :demo.grocery.item/done :of ?item
                :is false :deduced true})
             (_ claim/one
               {:the :demo.grocery.item/name :of ?item
                :is (text ?name) :deduced true})}
   :assert #{(_ claim/one {:the :demo.grocery.pending/name :of ?item :is ?name})}})

(deduce
  {:when   #{(_ claim/one
               {:the :demo.grocery.item/name :of ?item
                :is (text ?name) :deduced true})
             (_ claim/one
               {:the :demo.grocery.item/done :of ?item
                :is (boolean ?done) :deduced true})
             (?view = [:li [:input {:type "checkbox" :checked ?done}] ?name])}
   :assert #{(_ claim/one {:the :demo.grocery.row/html :of ?item :is ?view})}})
```

A concept's or view's relation needs an attribute, a type and a cardinality for each member. Where they come from is *proposed, not settled*: every relation has a **declaration**, and `concept` and `view` write one when none exists, the attribute from the name (`demo.grocery.item/done` above) and the types from the body; a later definition must fit it. A declared attribute survives a rename of the concept, alternatives share it, and every replica compiling one reader stores the same read.

What each part of a fact pattern is (decided unless marked):

- **The layer**, first: an entity (`:memory`, `:control`, a session layer such as `session:state`), `_` for any layer, or a variable, which tells which layer the fact was found in. In a write, the layer is the one its claim spells; `:grocery/done` spells none, so the toggle's write lands in the primary, `:memory` (`placement.rs:16-20`). A deduction whose claim spells no layer, as a concept's and a view's do not, takes it from what it was deduced from (decided), written `_`; from several layers, the layer of the newest fact cited (*proposed, not settled*).
- **The relation**, by reference: `claim/one`, `claim/many`, and for picking within a cell `claim/max` and `claim/min` (decided); never a keyword. Cardinality is in the relation's name because a field can be a variable and cardinality cannot.
- **`:the`**, the resolved attribute; **`:of`**, the entity; **`:is`**, the value.
- **A type** is written only on a variable or a hole, `(text ?name)`, `(text _)`. A constant carries its own: `false` is a boolean. All numbers are one band, so `7` and `7.0` meet. A value may be a record whose members follow the same rule.
- **Whether the fact was deduced** is a field of the claim record (decided); its name `:deduced` and its default (a use of a stored claim reads `:deduced false`, of a concept `:deduced true`) are *proposed, not settled*. **`:cause`**, the fact this one follows, and **`:this`**, the fact's own hash, are reserved read-only fields (*proposed, not settled*).

Every variable in `:assert` or `:retract` is bound by `:when`. The fact pattern is the engine's attribute premise spelled again: `{assert: {the, cardinality, pick?, optional?}, where: {of, is, cause?, in?}}` (*read*, `rust/dialog-query/src/proposition/attribute.rs:33-73`), the only premise today that can bind a fact's cause or the layer it came from. One pattern for stored and deduced facts is to be made true (decided); today it is not (see the warts).

<figure class="dg">
<svg class="dg" viewBox="0 0 720 220" width="720" height="220" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Bob's toggle as written on the left; on the right the three fact patterns and the formula it becomes, each with the use that produced it">
<text class="title" x="10" y="18">as written</text>
<text class="title" x="440" y="18">what each part became</text>
<text class="small" x="10" y="44">(assert (?item :grocery/done ?flipped)</text>
<text class="small" x="24" y="64">(?command :toggle/item ?item)</text>
<text class="small" x="24" y="84">(?item :grocery/item {:done ?done})</text>
<text class="small" x="24" y="104">({:value ?done} boolean/not ?flipped))</text>
<rect class="value" x="440" y="26" width="270" height="30" rx="3"/>
<text class="small value" x="448" y="39">A0 :memory claim/one done ?$2</text>
<text class="small muted" x="448" y="51">via the claim grocery/done</text>
<rect class="entity" x="440" y="62" width="270" height="30" rx="3"/>
<text class="small entity" x="448" y="75">P1 :control claim/one toggle/item</text>
<text class="small muted" x="448" y="87">via the claim toggle/item</text>
<rect class="entity" x="440" y="98" width="270" height="30" rx="3"/>
<text class="small entity" x="448" y="111">P0 _ claim/one item/done ?$1</text>
<text class="small muted" x="448" y="123">via the concept grocery/item</text>
<rect x="440" y="134" width="270" height="30" rx="3"/>
<text class="small" x="448" y="147">P2 boolean/not ?$1 ?$2</text>
<text class="small muted" x="448" y="159">a formula: no use, kept as written</text>
<line class="value" x1="268" y1="40" x2="438" y2="41"/>
<line class="entity" x1="222" y1="60" x2="438" y2="77"/>
<line class="entity" x1="262" y1="80" x2="438" y2="113"/>
<line x1="290" y1="100" x2="438" y2="149"/>
<text class="small muted" x="10" y="160">One use, one fact pattern. P: a read; A: an assertion.</text>
<text class="small muted" x="10" y="178">Numbers are canonical positions.</text>
<text class="small muted" x="10" y="208">Each use is kept in the source map with the hash and name it had.</text>
</svg>
</figure>

## Canonicalizing and the source map

Two authors who write the same rule with other variable names, or in another order, should store one rule. Canonicalizing makes that so, and the engine does it today (*read*, `rust/dialog-query/src/rule/canonical.rs`): it renames every variable by a labelling that depends only on the rule's structure, sorts the premises by their encoding under that labelling, and rewrites a variable used once as a blank. The rule's **identity** is `rule:` and the base58 of the merkle reference of its canonical spelling.

Before, the primitive `induce`. The relation, *proposed, not settled*, a formula because it needs nothing but its input:

```clj
({:primitive ?primitive} definition/canonical
 {:canonical ?canonical :this ?rule :source-map ?map})
```

After: the canonical form, with `?command` a blank and the other variables `?$0` and on, its identity, and the source map. No code encodes the two forms yet, so the design's identity has no hash to show. What `main` stores for the same toggle today, written as an inductive rule through the Rust API (*run*, `scratch_toggle_tests.rs`, `t1_toggle_command_in_control`), is this canonical body, 388 bytes in its envelope:

```json
{"assert!": {"with": {"~0": {"the": "demo.grocery/done", "as": "boolean:"}}},
 "when": [
   {"assert": {"with": {"#0": {"the": "demo.grocery/done", "as": "boolean:"}}},
    "where": {"#0": {"?": {"name": "~1"}}, "this": {"?": {"name": "this"}}}},
   {"assert": {"with": {"#0": {"the": "demo.grocery.toggle/item",
                               "as": "entity:", "in": "control:"}}},
    "where": {"#0": {"?": {"name": "this"}}, "this": {"?": {}}}},
   {"assert": "boolean/not",
    "where": {"value": {"?": {"name": "~1", "type": {"primitive": {"bits": 2}}}},
              "is": {"?": {"name": "~0", "type": {"primitive": {"bits": 2}}}}}}]}
```

under `rule:4ZJR3ppeERC74yJuvChp6qahS15qxgpeDrj3ymZdJMBx`. The command's sender became a blank; the types of the formula's variables are bit masks (see the warts).

A concept is addressed by its hash. It is not changed: a new one is defined and its name moved (decided). The **source map** of Bob's toggle (field names *proposed, not settled*):

```clj
{:of      rule:<Toggle>
 :word    :assert
 :comment "Toggling an item flips whether it is done."
 :names   {?$0 "?item" ?$1 "?done" ?$2 "?flipped"}
 :blanks  {[P1 :of] "?command"}      ; a variable the canonical form left blank
 :when    [(use U0 P1) (use U1 P0) P2]   ; written order of the premises
 :uses    {U0 {:refers <hash of toggle/item> :name :toggle/item :produced [P1]}
           U1 {:refers <hash of item> :name :grocery/item
               :args {:of ?$0 :done ?$1 :open true} :produced [P0]}
           U2 {:refers <hash of done> :name :grocery/done :produced [A0]}}}
```

The orders are permutations of the canonical parts, in terms of uses. A canonical part no use produced appears bare, as the formula, P2, does.

<figure class="dg">
<svg class="dg" viewBox="0 0 700 230" width="700" height="230" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="The written order on the left and the canonical order on the right, joined by lines that cross where the orders differ">
<text class="title" x="20" y="20">as written (from the source map)</text>
<text class="title" x="440" y="20">canonical (in the definition)</text>
<rect class="attribute" x="20" y="36" width="300" height="22" rx="3"/>
<text class="small" x="28" y="51">head (?item :grocery/done ?flipped)</text>
<rect class="attribute" x="20" y="64" width="300" height="22" rx="3"/>
<text class="small" x="28" y="79">(?command :toggle/item ?item)</text>
<rect class="attribute" x="20" y="92" width="300" height="22" rx="3"/>
<text class="small" x="28" y="107">(?item :grocery/item {:done ?done})</text>
<rect class="attribute" x="20" y="120" width="300" height="22" rx="3"/>
<text class="small" x="28" y="135">({:value ?done} boolean/not ?flipped)</text>
<rect class="hash" x="440" y="36" width="250" height="22" rx="3"/>
<text class="small" x="448" y="51">:assert A0 done ?$0 ?$2</text>
<rect class="hash" x="440" y="64" width="250" height="22" rx="3"/>
<text class="small" x="448" y="79">:when P0 item/done ?$0 ?$1</text>
<rect class="hash" x="440" y="92" width="250" height="22" rx="3"/>
<text class="small" x="448" y="107">:when P1 toggle/item _ ?$0</text>
<rect class="hash" x="440" y="120" width="250" height="22" rx="3"/>
<text class="small" x="448" y="135">:when P2 boolean/not ?$1 ?$2</text>
<line x1="320" y1="47" x2="440" y2="47"/>
<line x1="320" y1="75" x2="440" y2="103"/>
<line x1="320" y1="103" x2="440" y2="75"/>
<line x1="320" y1="131" x2="440" y2="131"/>
<text class="small muted" x="350" y="172" text-anchor="middle">?$0 ?$1 ?$2 are shown as ?item ?done ?flipped; the blank as ?command</text>
<text class="small muted" x="350" y="192" text-anchor="middle">The premises in the order main's canonical spelling gave them (run).</text>
<text class="small muted" x="350" y="212" text-anchor="middle">Only the right side is hashed. The left is rebuilt from it and the source map.</text>
</svg>
</figure>

## Storing

Storing writes the canonical body and its index facts. It needs no new relation: what was stored is read back with ordinary fact patterns. Before, the canonical form and its identity. Asked:

```clj
(_ claim/many {:the :dialog.rule/source :of ?rule :is ?body})
(_ claim/many {:the :dialog.rule/on :of ?rule :is ?watched})
```

After, for the toggle on `main` today (*run*, `t1_toggle_command_in_control`):

| entity | attribute | value |
|---|---|---|
| `rule:4ZJR3p…` | `dialog.rule/source` | the body above, 388 bytes |
| `rule:4ZJR3p…` | `dialog.rule/on` | `on:demo.grocery.toggle/item`, `on:demo.grocery/done` |
| `rule:4ZJR3p…` | `dialog.rule/induces` | `concept:HVm9qVo9…`, the engine's name for a head writing `demo.grocery/done` |

`dialog.rule/on` is the index a commit probes to find the inductive rules its writes wake; a deductive rule gets `dialog.rule/derives` and `dialog.rule/reads` in its place. In the design the toggle's `on` names `demo.grocery.item/done`, the relation it reads, and its source map is stored beside it with a fact for the hash of each use's target (*proposed, not settled*).

**The toggle, run.** On `main` at `9459be00`, volatile provider, an item's `done` asserted `false` and the rule installed in one commit, then a command dispatched into `control:` in each of three commits (*run*, `scratch_toggle_tests.rs`, uncommitted, `t1_toggle_command_in_control`): `done` read `true`, `false`, `true`, one claim each time. One command flips the value once: the rule's own write does not wake it again in the same commit, because the command is a row of `control:` in the round it was dispatched only. No `:retract` was needed. The same rule reading the command in any layer (`t2`) behaves alike.

## Formulas and constraints are relations

A **formula** computes: given some fields, it binds others. A **constraint** checks, or binds one side from the other. Both are relations, and both may stand in `:when` and in `:unless` (decided). Their name is a reference, as `claim/one` is.

The shape is the one in `design/relations/core.md` (well-formedness rule 5): a formula is `(input name output)`, its input a record of its named parts, its name a reference, its output a term or a record. A constraint is `(term name term)`. The first position of a fact pattern is its layer; the first position of a formula is its input, so a formula has no layer. The shape is decided; each formula's part names below are the engine's own (*read*, `rust/dialog-query/src/formula/query.rs:134-166`).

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

**A constraint in `:unless`.** `pending`, but leaving out the milks. `starts-with` holds when `of`, a text, begins with `prefix` (*read*, `constraint/starts_with.rs:57`):

```clj
(deduce
  {:when   #{(_ claim/one
               {:the :demo.grocery.pending/name :of ?item
                :is (text ?name) :deduced true})}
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
            |  ({:of N} math/floor integer)               ; math.rs:79
            |  ({:of N} math/round integer)               ; math.rs:102
            |  ({:of N} math/truncate integer)            ; math.rs:125
            |  ({:first text :second text} text/concatenate text)
                                                          ; string.rs:11
            |  ({:of text} text/length natural)           ; string.rs:34
            |  ({:of text} text/upper-case text)          ; string.rs:54
            |  ({:of text} text/lower-case text)          ; string.rs:74
            |  ({:text text :pattern text} text/like text)
                                                          ; string.rs:100
            |  ({:left boolean :right boolean} boolean/and boolean)
                                                          ; logic.rs:11
            |  ({:left boolean :right boolean} boolean/or boolean)
                                                          ; logic.rs:34
            |  ({:value boolean} boolean/not boolean)     ; logic.rs:57
            |  ({:value any} text/from text)              ; conversions.rs:10
            |  ({:text text} unsigned-integer/parse natural)
                                                          ; conversions.rs:43
            |  ({:text text} signed-integer/parse integer)
                                                          ; conversions.rs:66
            |  ({:text text} float/parse float)           ; conversions.rs:89
            |  ({:of record} dialog/revision
                {:this entity :branch entity :issuer entity
                 :authority entity :edition natural})     ; revision.rs:58
            |  ({:of record} dialog/revision-parent
                {:this entity :parent entity})            ; revision.rs:108
            |  ({:of entity} dialog/revision-slot entity) ; revision.rs:154
            |  ({:of bytes} dialog/key-part
                {:part entity :at natural :kind text
                 :text text :bytes bytes})                ; key.rs:43
            |  ({:of bytes} dialog/separator-part
                {:part entity :at natural :kind text
                 :text text :bytes bytes})                ; key.rs:87
            |  ({:member entity :after text :before text}
                dialog/position text)                     ; position.rs:51
            |  ({:of symbol} dialog/position-parts
                {:namespace text :position text})         ; position.rs:99
            |  ({:of symbol} dialog/attribute-parts
                {:domain text :name text})                ; attribute.rs:21
; Query only, refused in a rule (rule/analyzer.rs:436):
;   ({:text text} notation/read
;    {:at natural :tree any :start-line natural :start-character natural
;     :end-line natural :end-character natural})   formula/query.rs:62

; Constraints: (term name term), Constraint, constraint.rs:35
constraint ::= (pattern = pattern)           ; Equality, equality.rs:58
            |  (term < term) | (term <= term) ; constraint.rs:54, :58
            |  (term > term) | (term >= term) ; constraint.rs:62, :66
            |  (term starts-with text)        ; starts_with.rs:57
            |  (type term)                    ; TypeOf, type_of.rs:43
            |  ({:source term :fallback term} coalesce term)
                                              ; coalesce.rs:68

; Resolvers: content-addressed reads, resolver.rs:290 (proposed)
resolver   ::= ({:of entity} tree/node {:kind text :size natural …})
                                              ; resolver.rs:201-221
            |  ({:of entity} tree/span {:span entity :at natural …})
                                              ; resolver.rs:223-236
            |  ({:of entity} tree/entry {:entry entity :key bytes …})
                                              ; resolver.rs:238-261
            |  ({:of entity} tree/block {:bytes bytes})
                                              ; resolver.rs:263-267
            |  ({:of entity} tree/value {:size natural :bytes bytes})
                                              ; resolver.rs:269-276
; Query only, refused in a rule (rule/analyzer.rs:437):
;   ({:forms list} notation/analyze
;    {:at natural :severity text :code text :message text :path any})

; The phases of the way down, asked in a query (proposed, none in
; the engine). A formula computes from its input; a resolver reads
; the store at a revision.
phase      ::= ({:tree any :revision entity} notation/expand
                {:form any})                              ; resolver
            |  ({:tree any :revision entity} notation/expand-step
                {:form any :macro entity :path list})     ; resolver
            |  ({:form any :revision entity} definition/resolve
                {:primitive any :uses list})              ; resolver
            |  ({:primitive any} definition/canonical
                {:canonical any :this entity :source-map any}) ; formula
            |  ({:this entity :depth symbol :source-map entity
                 :revision entity}
                definition/shown {:form any :unfolded list})   ; resolver
```

Three things the grammar says that the prose has not:

- **A type annotation is a constant.** `(text ?name)` narrows a variable; nothing can bind a type to a variable, because the engine's `type` constraint holds a constant type (`constraint/type_of.rs:47`).
- **A formula's input is a record and its output a term or a record**, by the engine's own part names. A formula with several outputs (`dialog/revision`) has a record in output position.
- **`:unless` has refusals.** The engine refuses an optional read under negation (`rule/analyzer.rs:597-603`) and a deductive rule negating its own conclusion (`rule/analyzer.rs:616-629`), and a negation binds nothing. Both refusals stay (decided), so the grammar states them.
- **Every phase of the way down is a relation** a query can ask, proposed under `notation/` and `definition/`; none is in the engine.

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
| `description` | `rule/deductive/descriptor.rs:42` | not in the primitive form; the source map holds the comment | proposed |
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
| `math/floor` | `formula/math.rs:79` | `({:of N} math/floor integer)` | as above |
| `math/round` | `formula/math.rs:102` | `({:of N} math/round integer)` | as above |
| `math/truncate` | `formula/math.rs:125` | `({:of N} math/truncate integer)` | as above |
| `text/concatenate` | `formula/string.rs:11` | `({:first text :second text} text/concatenate text)` | as above |
| `text/length` | `formula/string.rs:34` | `({:of text} text/length natural)` | as above |
| `text/upper-case` | `formula/string.rs:54` | `({:of text} text/upper-case text)` | as above |
| `text/lower-case` | `formula/string.rs:74` | `({:of text} text/lower-case text)` | as above |
| `text/like` | `formula/string.rs:100` | `({:text text :pattern text} text/like text)` | as above |
| `boolean/and` | `formula/logic.rs:11` | `({:left boolean :right boolean} boolean/and boolean)` | as above |
| `boolean/or` | `formula/logic.rs:34` | `({:left boolean :right boolean} boolean/or boolean)` | as above |
| `boolean/not` | `formula/logic.rs:57` | `({:value boolean} boolean/not boolean)` | as above |
| `text/from` | `formula/conversions.rs:10` | `({:value any} text/from text)` | as above |
| `unsigned-integer/parse` | `formula/conversions.rs:43` | `({:text text} unsigned-integer/parse natural)` | as above |
| `signed-integer/parse` | `formula/conversions.rs:66` | `({:text text} signed-integer/parse integer)` | as above |
| `float/parse` | `formula/conversions.rs:89` | `({:text text} float/parse float)` | as above |
| `dialog/revision` | `formula/revision.rs:58` | `({:of record} dialog/revision {:this :branch :issuer :authority :edition})` | as above |
| `dialog/revision-parent` | `formula/revision.rs:108` | `({:of record} dialog/revision-parent {:this :parent})` | as above |
| `dialog/revision-slot` | `formula/revision.rs:154` | `({:of entity} dialog/revision-slot entity)` | as above |
| `dialog/key-part` | `formula/key.rs:43` | `({:of bytes} dialog/key-part {:part :at :kind :text :bytes})` | as above |
| `dialog/separator-part` | `formula/key.rs:87` | `({:of bytes} dialog/separator-part {:part :at :kind :text :bytes})` | as above |
| `dialog/position` | `formula/position.rs:51` | `({:member entity :after text :before text} dialog/position text)` | as above |
| `dialog/position-parts` | `formula/position.rs:99` | `({:of symbol} dialog/position-parts {:namespace :position})` | as above |
| `dialog/attribute-parts` | `formula/attribute.rs:21` | `({:of symbol} dialog/attribute-parts {:domain :name})` | as above |
| `notation/read` | `formula/query.rs:62`; `supplied.rs:207` | query only: refused in a rule (`rule/analyzer.rs:436`) | none (not storable) |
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
| `tree/node` | `resolver.rs:201-221` | `({:of ?n} tree/node {:kind :size :count :scale :novelty :version :fanout-exponent :max-separator :inline-n :spill-prefix :max-segment :frame-ceiling-factor :anchor-selector :entry-overhead :key-overhead :link-overhead})` | proposed |
| `tree/span` | `resolver.rs:223-236` | `({:of ?n} tree/span {:span :at :node :separator :until :scale :rank :novelty})` | proposed |
| `tree/entry` | `resolver.rs:238-261` | `({:of ?n} tree/entry {:entry :at :span :key :rank :state :retraction :origin :edition :cause :collapsed :supersedes :spill :blob :blob-size :blob-version})` | proposed |
| `tree/block` | `resolver.rs:263-267` | `({:of ?n} tree/block {:bytes})` | proposed |
| `tree/value` | `resolver.rs:269-276` | `({:of ?v} tree/value {:size :bytes})` | proposed |
| `notation/analyze` | `resolver.rs:309`; `supplied.rs:11` | query only: refused in a rule (`rule/analyzer.rs:437`) | none (not storable) |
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
| `:deduced` | none in the engine | a boolean field of the claim record | agreed; name and default proposed |
| `:this` (a fact's hash) | none in the engine | a reserved field | proposed |
| `(:id …)`, entity derivation (`entity/derive`) | not on `main`; notation branch only | none | none yet |
| a stored `select` or report head | not on `main`; `query/fold.rs:4`: "It is not a rule" | none | none yet |
| `syntax`, `expand` (rules about syntax) | not on `main`; notation branch only | written forms, not primitive | none yet |
| the layer of a read, in a rule's identity | not in it: `identity.rs:8-11`, `attribute/descriptor.rs:316-317` | the first position, part of the identity | none today: two rules differing only in a read's layer share an entity (*run*, below) |
| expanding, as a relation | none | `({:tree :revision} notation/expand {:form})` | proposed |
| one expansion step | none | `({:tree :revision} notation/expand-step {:form :macro :path})` | proposed |
| resolving, as a relation | none | `({:form :revision} definition/resolve {:primitive :uses})` | proposed |
| canonicalizing, as a relation | none; done in `rule/canonical.rs` | `({:primitive} definition/canonical {:canonical :this :source-map})` | proposed |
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

**Collecting across matches** is to be addressed in a stored rule (decided). The engine refuses it today and says why (*read*, `rule.rs:185-189`): "A computed value (a count, a sum) is none of the claims it was computed from, so concluded into an attribute it would compete with the claims stored there, and nothing could be written through it. Where such a value belongs is not settled". The deduced flag answers that: a computed value is a deduced fact, and a read of a stored claim, `:deduced false`, never meets it (*proposed, not settled*). The spelling, *proposed*: an aggregator wrapping the value of a write, the write's other fields being the group, as the engine's `reduce` groups by the head fields it does not fold. How many items each list still has to pick up:

```clj
(deduce
  {:when   #{(_ claim/one
               {:the :demo.grocery/list :of ?item
                :is (entity ?list) :deduced false})
             (_ claim/one
               {:the :demo.grocery.pending/name :of ?item
                :is _ :deduced true})}
   :assert #{(_ claim/one
               {:the :demo.grocery.list/pending-count :of ?list
                :is (count ?item)})}})
```

One row per `?list`, its value the count of the `?item`s that matched with it. `(distinct ?item)` in the same place gives the list of them; its order is the engine's, by identity, and an order for display is not proposed.

Rejected:

- **An aggregator in the body, `({:of ?item} collect/count ?n)` in `:when`.** A member of `:when` holds of one match; an aggregate holds of all of them, so it would read as one and mean the other, and what it groups by would be left unsaid.
- **A `:reduce` key on `deduce`, as the engine stores it.** It adds a third set whose members name head fields, and a fact pattern has no head fields to name.
- **A `:pick` field in the fact pattern.** A field can be a variable and a pick cannot, the argument that put cardinality in the relation's name.
- **`claim/many` as the collection.** It gives a set of rows, with no order and no single value for markup to place.
- **`... ?x` as the collector.** It takes one value apart; it never gathers.

## Showing it back

Showing a definition is the way down run backwards, over the stored facts (*proposed, not settled*):

1. Read the definition's body by its hash and decode it.
2. Choose a source map: the one the name being shown leads to, or any of the definition's. With none, go to step 6.
3. For each use, open its target by hash. If the target still produces the recorded part, fold the part into the use; otherwise show the part unfolded and list the use.
4. Put the parts and folds in the source map's orders, and print each variable by its name in `:names` or `:blanks`.
5. Print each reference with the name its target has now. A use whose target is no longer named shows as `<name>#<hash segment>`, with the name it had (decided); it opens by hash, then from history, then from its inlined form (decided).
6. With no source map, print the canonical form as it is, every part unfolded, with `?$N` names.

Before, the stored toggle: `rule:<Toggle>` and its source map. The relation, *proposed, not settled*, a resolver because it reads the definition, its source map and the names of the moment at a revision:

```clj
({:this ?rule :depth :folded :source-map ?map :revision ?revision}
 definition/shown {:form ?form :unfolded ?unfolded})
```

`:source-map` may be left out. After, at depth `:folded`, what Bob wrote, with `?unfolded` empty. At depth `:primitive`, the fully primitive `induce` above with `?item` for `?$0`. With the use of `item` unfolded and the rest folded:

```clj
(induce
  {:when   #{(?command :toggle/item ?item)
             (_ claim/one
               {:the :demo.grocery.item/done :of ?item
                :is (boolean ?done) :deduced true})
             ({:value ?done} boolean/not ?flipped)}
   :assert #{(?item :grocery/done ?flipped)}})
```

This is an `induce` and not the short `assert`: a fold back into a macro call needs every part the call produced to be folded. What `item` itself reads is not in Bob's rule; it is in `item`'s definitions, which a reader reaches by going to them. An editor, a search box and an inspector ask this one relation, so they show the same thing.

## Renames

What renaming each thing does ("today" *run* on the notation branch, each on a fresh branch, with the older spelling and the earlier check-off rule):

- **A variable**, `?item` to `?thing`. Today: the rule entities are unchanged. Design: a new source map; the definition does not change.
- **The rule**, `:grocery/toggle` to `:grocery/flip`. Today: the entities are unchanged and the name, which the branch keeps as a fact on the rule, is overwritten for everyone who wrote the same rule. Design: the name moves; the definition does not change.
- **The concept**, `:grocery/item` to `:grocery/entry`. Today, with `concept` a macro, nothing stored said `item`; with `item` written by hand as a derived attribute, renaming the attribute gave its reader new entities. Design: the name moves to the same hash; the declared attribute stays (proposed), so no reader changes.
- **The view** `:grocery/row`. Today a view is compiled in memory and nothing is stored. Design: as the concept.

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

**Go to definition.** A click on `:grocery/item` in Bob's toggle lands on use U1, which holds the concept's hash, and opens it. The definitions of a relation are the deductive rules that derive it, and the engine already indexes those: `dialog.rule/derives` by value `on:demo.grocery.item/done` gives every alternative, whoever wrote it (*run*, notation branch, with `item` written by hand).

**Find uses.** Every source map that refers to a hash has a fact with that value, and every fact is indexed by its value, so finding the uses of `item` is one range read (*proposed, not settled*). Every rule that reads a relation is also found today by `dialog.rule/on` and `dialog.rule/reads`: the toggle by `on:demo.grocery/done` (*run*).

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

**A write into a deduced relation is silently unread.** If a use of a concept reads `:deduced true`, a fact Bob stores into `demo.grocery.item/done` is read by no reader of `item`, on any replica (*proposed, not settled*, with a warning at install). Today it is read, and competes with the deduction by recency (*run*), which the maintainer called a pitfall to avoid. Verdict: **works with a cost**: the warning.

**An older value resurfaces in a cardinality-one cell.** Retracting the winner brings back a value written before it, possibly of another type, and a write replaces only the newest claim of its own type group (*run*). The toggle never meets it, since it only asserts. Whether it is wanted is open. Verdict: **unknown**.

**A read cannot bind a value's type.** A variable can carry a type, and `type` checks one, but the type is always a constant (*read*: `is: Kind`, `rust/dialog-query/src/constraint/type_of.rs:47`). Verdict: **does not work**.

**Types in a stored body are bit masks.** The toggle's stored body types `?done` and `?flipped` as `{"primitive": {"bits": 2}}` (*run*, above), the derived serde of the query's type lattice and not the type's wire name (*read*, `rust/dialog-query/src/term.rs:719`, `type_system.rs:341`). A change to the bit layout changes every typed rule's identity. Verdict: **works with a cost**; a type stored by its wire name is the proposal.

**A head of several entities, or of both polarities.** Today a head is one concept, of one entity `this`, and an inductive rule has `assert!` or `retract!`, never both (*read*, `rule/inductive/descriptor.rs:38-44`, `:72-77`). Both are to be storable in 0.7 (decided). The toggle needs neither. Verdict: **works with a cost**: a new body format, one breaking change.

**Collecting in a stored rule.** No author's stored rule can hold `reduce` (`ReduceInOpenRule`, `rule.rs:199-202`), and `distinct` is query-only. To be addressed (decided); the answer to the engine's stated reason is the deduced flag (*proposed*). Verdict: **does not work** today; engine work before any spelling.

**No API retracts without naming a value.** Only an inductive rule that reads the cell can (*run*). `_` in a retraction is the proposal for it. Verdict: **works with a cost**.

**A view's later definition.** A view is a `deduce` like any other, so when one is defined again both rules stay and both deduce. With "same name and canonical head displaces" (*proposed*) the later replaces the earlier only if their heads canonicalize alike. Verdict: **unknown** until that proposal is settled.

**A view with repeats.** A view of one row works: the engine builds composite values from patterns (`Pattern::build`, `pattern.rs`). A view of a list needs a stored rule that collects, in an order it states. Verdict: one row **works**; repeats **block** on collecting.

**Identity is not checked on pull.** Today only a commit refuses a bad body, and only one written as a plain fact (*read*, `rust/dialog-repository/src/rules/error.rs:187`: "A body that arrives from elsewhere is not written through a commit, and is not refused: it is inert where it is read"). The check at load is what makes a bad body inert and keeps a stored body canonical. Dropping it needs a check on every way in: install, a commit of a `dialog.rule/source` fact, an inductive head that writes a body, pull and merge, layers read in place, lazily fetched blocks, `upgrade_rules`, a deduced `dialog.rule/source`. Verdict: **does not work** until each has a check and a test.

**Retracting a definition two authors share.** A definition is addressed by its content, so two authors who write one rule share it, and today retracting one author's rules stops the other's (*run*, `evidence-2026-12-05.md` §1). With names as the only roots, a definition stays active while any name reaches it, and one author moving theirs stops nothing of the other's (*proposed, not settled*). Verdict: **works**, if that proposal is settled.

**The phases are relations only on paper.** `notation/read` and `notation/analyze` exist and answer queries; `notation/expand`, `definition/resolve`, `definition/canonical` and `definition/shown` do not. Resolving and showing read names, which move, and the engine admits a resolver only over content-addressed storage (`resolver.rs:25-28`); reading them at a given revision keeps within that rule, at the cost of the caller naming the revision. Verdict: **unknown** until one is built.

**A source map points at canonical positions.** `:when` and `:produced` name parts as P0, A0, which are canonical positions. A change to how variables are labelled or parts are sorted changes every identity (`Branch::upgrade_rules` is the path) and rewrites every source map. The labelling also searches at most 1024 leaves (`canonical.rs`), beyond which two spellings of one large symmetric rule can store two rules. Verdict: **works with a cost**.

**A fold needs its macro later.** Folding a macro call checks it by expanding it again, and macros are not stored today. Storing macros was decided on 2026-12-03 and is not designed. Verdict: **works with a cost**.

| wart | severity | what would settle it |
|---|---|---|
| the layer of a read is not in a rule's identity: rules differing only in it share an entity, and installing both stopped the working one | blocks the layer in the pattern | the layer in the identity, with a new body format |
| deduced rows carry no layer; a narrowed read ignores the restriction | blocks deducing into a layer | a layer on a deduced row, in the rule read path |
| an attribute read and a concept read disagree on deduced values; a direct attribute read wakes no rule | blocks one pattern for both (decided) | one read path for stored and deduced |
| no stored rule can collect (`reduce` refused, `distinct` query-only) | blocks collections and views of lists (to be addressed, decided) | engine support, the deduced flag as the answer to the stated reason, the proposed spelling |
| identity is not checked on pull; the load check keeps a body canonical | blocks dropping the load check | a check and a test on each way in |
| a read cannot bind a value's type | does not work | a binding form of `type_of` |
| a head of several entities or both polarities has no stored counterpart | costs (storable in 0.7, decided) | the 0.7 body format |
| types in a stored body are raw bit masks | costs | store a type by its wire name |
| the phases are relations on paper only; names move under a resolver | unknown | build them, reading at a revision |
| a write into a deduced relation is silently unread | costs | the warning at install (proposed) |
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
3. The deduced field's name `:deduced`, its default from the claim, and a warning at install for a write into a deduced relation.
4. `_` in a retraction: the winner through `claim/one`, every match through `claim/many`.
5. Reserved read-only fields `:cause` and `:this`.
6. Every relation has a declaration, written by `concept` and `view` when none exists; a later definition must fit it.
7. A name keeps a definition active; moving it writes no retraction; uses are not roots; same name and canonical head displaces, another name is an alternative.
8. A deduction from facts of several layers takes the layer of the newest fact cited.
9. `claim/max` and `claim/min` refused in a write.
10. A keyed collection as `:the {:domain … :name ?k}` or as `:the :domain/[symbol]` with `:key ?k`.
11. Collecting as an aggregator on a write's value, the write's other fields the group; the deduced flag as the answer to why `reduce` is refused.
12. The phase relations and their cells: `notation/expand`, `notation/expand-step`, `definition/resolve`, `definition/canonical`, `definition/shown`, the last three under `definition/`, the first two beside `notation/read`.
13. The canonical order of the keys of `deduce` and `induce`, and of the parts in each set.
14. The source map's fields.
15. The spelling of each formula and constraint as a relation, in the grammar above.
16. A type stored by its wire name.

<div class="aside">

**Implementations.** The notation is [`dialog-notation`](https://github.com/dialog-db/dialog-db/tree/main/rust/dialog-notation) on the branch `feat/notation-stored-do`: reading in `src/parse.rs` and `src/written.rs`, expansion in `src/expand.rs`, and reading stored rules back in `src/restore.rs`. On `main`: the canonical spelling and identity of a rule in `rust/dialog-query/src/rule/canonical.rs`, the stored body in `rule/body.rs`, the index facts in `rule/statement.rs`, layers in `rust/dialog-repository/src/placement.rs`, and commit-time firing in `dialog-repository/src/repository/branch/transaction/induce.rs`. The design is in `design/stored-definitions/` on the branch `design/stored-definitions`.

</div>
