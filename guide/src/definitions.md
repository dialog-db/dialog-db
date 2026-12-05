# Definitions

The [Queries](./queries.md) chapter ended with rules: Bob's phone pulls a rule Alice wrote and starts using it. This chapter follows one rule from the text Bob types to the facts his replica stores, and back to text when someone asks to see it. It is a specification of the design planned for release 0.7, written before that design is built, so it marks every listing with where it came from:

- **as written**: what an author types;
- **as the expander prints it**: produced by running the notation branch `feat/notation-stored-do` (commit `61181712`) in a scratch test, `rust/dialog-notation/tests/scratch_guide_definitions.rs`, which is not committed;
- **as the engine stores it today**: decoded from a rule that test installed on a branch;
- **proposed**: the 0.7 design, which nothing builds yet.

Where the branch cannot do a step, the chapter says so at that step.

The design rests on a handful of decisions the maintainer has made. A definition is stored as one **canonical form**, from which its identity is taken and which evaluation is built from. Names are not in it. Everything a definition uses is inlined down to typed reads and writes of facts, so a stored definition refers to no other definition. Beside it, never hashed, is a **presentation**: what the author called things, the order the author wrote them in, the comment, and a record of every macro call and every inlined use. Showing a definition puts the two back together, printing each reference with the name its target has now. This is how [Unison](https://www.unison-lang.org/docs/the-big-idea/) stores code, with the presentation added.

## What Bob wrote

Bob's list has names, done flags and tags. He also wants a button that checks an item off. The button asserts a command, and a rule reads the command, retracts the item's `false` and asserts `true`. Here is everything, in the spelling the design has agreed on (*as written*):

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

; Checking an item off. A command: it wakes rules and is not kept.
(claim (entity :check-off/item entity)
  {:the :demo.grocery.check-off/item :cardinality :one :in :control})

; Something on the list.
(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))

; What is still to pick up.
(concept (?item :grocery/pending {:name ?name})
  (?item :grocery/item {:name ?name :done false}))

; Checking an item off marks it done.
(do {:effect #{(retract (?item :grocery/done false))
               (assert  (?item :grocery/done true))}
     :when   #{(?command :check-off/item ?item)
               (?item :grocery/item {:done false})}
     :name   :grocery/check-off})

; An item as a line of the list.
(view (?item :grocery/row {:html [:li [:input {:type "checkbox" :checked ?done}] ?name]})
  (?item :grocery/item {:name ?name :done ?done}))
```

A **claim** declares a stored relation: its short name, its value type, and the attribute its facts are kept under (`:the`). A **concept** names a group of reads. `do` is the rule. A **view** derives markup.

<div class="aside caveat">

**What the branch does not parse yet.** None of the forms above runs on any branch. `claim`, facts written `(?item :grocery/done true)`, a `concept` with a relation in its head, and `view` are the relation notation of the design notes (`design/relations/core.md`), which no code reads. The design's standard library has commands go through `:invoke!` and `:perform!`; neither exists on the branch, so the command here is a plain claim on the control layer. `do` itself is parsed on the branch only when a document also loads the rules about syntax in `rust/dialog-notation/tests/fixtures/core-form.clj`.

</div>

Everything run in this chapter was run on the same list in the spelling the branch does read (*as written*, and run):

```clj
; A grocery item's name.
(concept (grocery/name ?i name: ?n)
  (demo.grocery/name of: ?i is: ?n as: :text cardinality: :one))

; Whether it has been picked up.
(concept (grocery/done ?i done: ?d)
  (demo.grocery/done of: ?i is: ?d as: :boolean cardinality: :one))

; Labels. An item can have several.
(concept (grocery/tag ?i tag: ?t)
  (demo.grocery/tag of: ?i is: ?t as: :text cardinality: :many))

; Checking an item off. A command: it wakes rules and is not kept.
(concept (check-off item: ?i)
  (demo.grocery.check-off/item of: ?c is: ?i as: :entity in: :control cardinality: :one))

; Something on the list.
(concept (item ?i name: ?n done: ?d)
  (grocery/name ?i name: ?n)
  (grocery/done ?i done: ?d))

; What is still to pick up.
(concept (pending ?i name: ?n)
  (item ?i name: ?n done: false))

; Checking an item off marks it done.
(do {:effect #{(retract (grocery/done ?item done: false))
               (assert (grocery/done ?item done: true))}
     :when #{(check-off item: ?item)
             (item ?item done: false ...)}
     :name :grocery/check-off})

; An item as a line of the list.
(query (grocery/row ?i is: ?row)
  (item ?i name: ?n done: ?d)
  (view ?row [:li [:input {:type "checkbox" :checked ?d}] ?n]))
```

The branch has no claim. A relation's type and cardinality are written in each line that reads it, and a short name for it is a one-line concept. `(item ?item done: false ...)` names some of `item`'s fields and leaves the rest out, which the relation notation says with an open record, `{:done false}`.

The rule runs. With two items asserted and `(assert (check-off item: item:1))` submitted, the list reads back (*as the expander prints it*):

```clj
(demo.grocery item:1 done: true)   (demo.grocery item:1 name: "Oat milk")
(demo.grocery item:2 done: false)  (demo.grocery item:2 name: "Eggs")
```

and `pending` answers only `item:2`. Checking `item:1` off a second time changes nothing, because the rule asks for `done: false`.

## The way down

A definition goes through five steps on its way into the store. Each step throws something away, and the presentation catches what can be given back:

<figure class="dg">
<svg class="dg" viewBox="0 0 680 250" width="680" height="250" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Text is read, expanded, inlined, canonicalized and stored; each step but the last sends what it lost to the presentation, which is stored beside the rule and never hashed">
<defs><marker id="def-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<rect x="10" y="40" width="90" height="40" rx="4"/>
<text class="label" x="55" y="64" text-anchor="middle">text</text>
<rect x="120" y="40" width="100" height="40" rx="4"/>
<text class="label" x="170" y="64" text-anchor="middle">read</text>
<rect x="230" y="40" width="100" height="40" rx="4"/>
<text class="label" x="280" y="64" text-anchor="middle">expand</text>
<rect x="340" y="40" width="100" height="40" rx="4"/>
<text class="label" x="390" y="64" text-anchor="middle">inline</text>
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
<text class="small muted" x="280" y="96" text-anchor="middle">the core form</text>
<text class="small muted" x="390" y="96" text-anchor="middle">reads, writes</text>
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
<text class="small" x="386" y="142" text-anchor="end">reads, target</text>
<text class="small" x="496" y="128" text-anchor="end">names,</text>
<text class="small" x="496" y="142" text-anchor="end">two orders</text>
<rect class="attribute" x="120" y="170" width="430" height="36" rx="4"/>
<text class="label" x="335" y="193" text-anchor="middle">presentation: never part of the identity</text>
<polyline points="550,188 620,188 620,108" marker-end="url(#def-arrow)"/>
<text class="small muted" x="614" y="150" text-anchor="end">beside it</text>
<text class="small muted" x="340" y="236" text-anchor="middle">Each step loses something. What can be given back is kept in the presentation.</text>
</svg>
</figure>

## Reading

Reading turns text into a **tree**: applications, sets, maps, variables and constants. The reader keeps nothing of how the text was laid out. Bob's rule reads as this tree (*as the expander prints it*):

```clj
(do effect: #{(retract (grocery/done ?item done: false)) (assert (grocery/done ?item done: true))}
    name: :grocery/check-off
    when: #{(check-off item: ?item) (item ?item ... done: false)})
```

The map Bob wrote, `{:effect … :when … :name …}`, is the same tree as the named parts `effect: … when: … name: …`. Unnamed parts print before named ones, so `...` moves in front of `done:`.

Beside the tree the reader produces a **layout map** (`Written`, in `src/written.rs`): for each node, its span in the text, the order its parts were written in, a token spelled another way than a printer would spell it (`007`, `1.50`), and the comments above it. For Bob's rule it has 29 entries. The comment above the rule, *Checking an item off marks it done.*, becomes the rule's description.

The layout map is in memory only and nothing stores it. Even with it, the branch's own printer does not give back what Bob typed, because a map written where named parts are read is marked as restated and laid out anew. Printed from the tree and its full layout map (*as the expander prints it*):

```clj
; Checking an item off marks it done.
(do effect: #{(retract (grocery/done ?item done: false)) (assert (grocery/done ?item done: true))} name: :grocery/check-off when: #{(check-off item: ?item) (item ?item done: false ...)})
```

So the line breaks, the indentation, and the braces Bob wrote are already gone after the first step, and this chapter does not propose keeping them.

## Expanding

Expanding rewrites the tree with **rules about syntax**, macros written in the notation itself, until only primitive forms remain. A rule about syntax pairs a pattern, `(expand …)`, with a template, `(syntax …)`. On the branch these live in two places: the prelude compiled into the crate (`src/prelude.clj`, which defines `concept`) and whatever rules a document loads (here `core-form.clj`, which defines `do`).

The branch keeps no record of the steps it takes. To print each step, the scratch test wraps one rule's template in `(stop …)`, a form no rule knows. The expander then refuses the document and prints the form it could not go on with. Each listing below is that print.

**Step 1: the `do` rule.** `core-form.clj` rewrites a `do` into a primitive `rule` whose head is the effect set and whose premises are the `:when` set. Keys other than `:effect` and `:when` travel along under `about:`. Printed:

```clj
(rule (effects #{(assert (grocery/done ?item done: true)) (retract (grocery/done ?item done: false))})
      (check-off item: ?item)
      (item ?item ... done: false)
      about: {:name :grocery/check-off})
```

The set is now in the order its members are kept in, `assert` before `retract`. Bob wrote them the other way.

**Step 2: the effects rule.** `(effects #{…})` becomes `(all …)`, which is how a primitive rule spells several heads. Printed (the head only; the error names the part that stopped):

```clj
(all (assert (grocery/done ?item done: true)) (retract (grocery/done ?item done: false)))
```

**Step 3: split by subject and polarity.** This step is Rust (`src/expand/effects.rs`), not a rule about syntax, so it cannot be stopped. A stored rule today has one head of one entity and one polarity, so the expander makes one rule that asserts and one that retracts, each with the same premises. Its result appears in step 6.

**Step 4: the use of `item`.** `concept` is itself a rule about syntax: `(concept (item ?i name: ?n done: ?d) …)` becomes

```clj
(rule (syntax (all (grocery/name ?i name: ?n) (grocery/done ?i done: ?d)))
  (expand (item ?i name: ?n done: ?d)))
```

The scratch test checks that writing `item` this way by hand gives the same rules as writing the `concept`, and then stops it. Printed:

```clj
(all (grocery/name ?item name: ?n) (grocery/done ?item done: false))
```

Bob's `...` did not drop the name: `item` reads it, so an item without a name cannot be checked off. That is what `item` means, and inlining keeps it.

**Step 5: the one-line concepts.** `grocery/done` in each head becomes its line. Printed, for the head that asserts:

```clj
(demo.grocery/done ?item as: :boolean cardinality: :one is: true)
```

**Step 6: the primitive rules.** With nothing left to rewrite, the expander gives two rules (*as the expander prints it*):

```clj
(rule (assert (demo.grocery ?item done: (:one (:boolean true))))
      (demo.grocery.check-off _ item: (:control (:one (:entity ?item))))
      (demo.grocery ?item name: (:one (:text _)))
      (demo.grocery ?item done: (:one (:boolean false)))
      description: "Checking an item off marks it done." name: :grocery/check-off)

(rule (retract (demo.grocery ?item done: (:one (:boolean false))))
      (demo.grocery.check-off _ item: (:control (:one (:entity ?item))))
      (demo.grocery ?item name: (:one (:text _)))
      (demo.grocery ?item done: (:one (:boolean false)))
      description: "Checking an item off marks it done." name: :grocery/check-off)
```

Every read now says its relation, its cardinality, its type and, for the command, its layer. The command's own entity is `_`: nothing needs it.

**What the presentation records for these steps** (*proposed*). Steps 1 to 3 produce the core form itself, so the core form folds back into a `do` without any record. What Bob wrote that it does not say is the written order of `:effect`, `:when` and `:name`, which goes with the layout. Steps 4 and 5 record a **use** each: which definition was applied, its arguments in terms of the canonical parts, and which reads or writes it produced. The next sections give them in full.

<figure class="dg">
<svg class="dg" viewBox="0 0 700 230" width="700" height="230" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Bob's rule as written on the left; on the right the five reads and writes it becomes, each with the use that produced it">
<text class="title" x="10" y="18">as written (the branch's spelling)</text>
<text class="title" x="470" y="18">what each part became</text>
<text class="small" x="10" y="44">(do {:effect #{(retract (grocery/done ?item done: false))</text>
<text class="small" x="109" y="64">(assert (grocery/done ?item done: true))}</text>
<text class="small" x="43" y="84">:when #{(check-off item: ?item)</text>
<text class="small" x="109" y="104">(item ?item done: false ...)}</text>
<text class="small" x="43" y="124">:name :grocery/check-off})</text>
<rect class="value" x="470" y="26" width="220" height="30" rx="3"/>
<text class="small value" x="478" y="39">W1 retract done = false</text>
<text class="small muted" x="478" y="51">via grocery/done</text>
<rect class="value" x="470" y="62" width="220" height="30" rx="3"/>
<text class="small value" x="478" y="75">W0 assert done = true</text>
<text class="small muted" x="478" y="87">via grocery/done</text>
<rect class="entity" x="470" y="98" width="220" height="30" rx="3"/>
<text class="small entity" x="478" y="111">P1 check-off/item = ?$0</text>
<text class="small muted" x="478" y="123">via check-off</text>
<rect class="entity" x="470" y="134" width="220" height="30" rx="3"/>
<text class="small entity" x="478" y="147">P0 name = _</text>
<text class="small muted" x="478" y="159">via item, then grocery/name</text>
<rect class="entity" x="470" y="170" width="220" height="30" rx="3"/>
<text class="small entity" x="478" y="183">P2 done = false</text>
<text class="small muted" x="478" y="195">via item, then grocery/done</text>
<line class="value" x1="400" y1="40" x2="468" y2="41"/>
<line class="value" x1="390" y1="60" x2="468" y2="77"/>
<line class="entity" x1="260" y1="80" x2="468" y2="113"/>
<line class="entity" x1="305" y1="100" x2="468" y2="149"/>
<line class="entity" x1="305" y1="100" x2="468" y2="185"/>
<text class="small muted" x="10" y="160">The do and effects rules only shape the form.</text>
<text class="small muted" x="10" y="176">The uses of check-off, item and grocery/done</text>
<text class="small muted" x="10" y="192">produce every read and write.</text>
<text class="small muted" x="10" y="220">W: a write. P: a read. Numbers are canonical positions.</text>
</svg>
</figure>

## Resolving and inlining

A **reference** is the entity a name names. When Bob writes `item`, he means a particular stored definition, and the reference is that definition's entity, not the word. Resolving replaces each name with its entity. Inlining then replaces each use of a definition with what that definition stands for, so the stored form holds no reference at all.

Two kinds of thing are inlined:

- **A use of a concept** becomes the reads the concept stands for, with Bob's arguments put in for its parameters. `(item ?item done: false ...)` becomes a read of `demo.grocery/name` and a read of `demo.grocery/done`.
- **A claim's relation** becomes its attribute with its type and cardinality. `:grocery/done` becomes `demo.grocery/done`, `boolean`, cardinality one.

Before and after, for the `:when` of the rule (*proposed spelling*, in the agreed notation):

```clj
; before
#{(?command :check-off/item ?item)
  (?item :grocery/item {:done false})}

; after
#{(demo.grocery.check-off/item _ as: :entity cardinality: :one in: :control is: ?item)
  (demo.grocery/name ?item as: :text cardinality: :one is: _)
  (demo.grocery/done ?item as: :boolean cardinality: :one is: false)}
```

For each inlining the presentation gets one **use** entry. Here are the four for Bob's rule, with `C`, `I`, `N` and `D` standing for the entities of the claim `:check-off/item`, the concept `:grocery/item`, and the claims `:grocery/name` and `:grocery/done` (*proposed*):

| use | refers to | arguments | produced |
|---|---|---|---|
| U0 | `C`, the command's claim | entity `_`, value `?$0` | P1 |
| U1 | `I`, the concept `item` | `this` = `?$0`, `:done` = `false`, other members left out | P0, P2, through U3 and U4 |
| U2 | `D` | entity `?$0`, value `true` | W0 |
| U2′ | `D` | entity `?$0`, value `false` | W1 |
| U3 | `N`, inside U1 | entity `?$0`, value `_` | P0 |
| U4 | `D`, inside U1 | entity `?$0`, value `false` | P2 |

What entity `I` is, and how the name `item` comes to point at it, is the naming design's to say; the design notes ask only that a concept of several definitions be referred to as one thing, not as one of its rules. A use inside another use (U3 and U4 inside U1) records its parent, so the chain can be shown at any depth, in the way a debugger shows an inlined function inside the function it was inlined into.

On the branch none of this exists. The concept `item` has no entity to refer to: concepts, like views and queries, are kept in the memory of the analyzer that read them, and a branch with only Bob's concepts on it stores no fact at all (*run*: the scratch test installs them alone and reads every rule and `syntax.meta` attribute back empty).

## The primitive forms

The canonical form has to be writable, so a definition can be shown fully expanded, and so a form copied from the screen can be applied again. The vocabulary is small. Every spelling below is **proposed**; each is taken from what the branch already prints where it can be.

**A typed read.** One fact, with its relation and how that relation is declared:

```clj
(demo.grocery/done ?$0 as: :boolean cardinality: :one is: false)
```

Fields: the attribute; the entity term; `is:`, the value term; `as:`, the value type; `cardinality:`, `:one` or `:many`; `in:`, the layer, when it is not the default. Optional: `(option ?x)` as the value term, for a read that also matches when the fact is absent. A term is a variable, `_`, or a typed constant. This is what `restore.rs` prints today, with `in:` and `option` added.

**A write.** A typed read in a word that says what happens to it:

```clj
(deduce  (demo.grocery/pending ?$0 as: :text cardinality: :one is: ?$1))
(assert  (demo.grocery/done ?$0 as: :boolean cardinality: :one is: true))
(retract (demo.grocery/done ?$0 as: :boolean cardinality: :one is: false))
```

`deduce` holds while its match holds and is never stored. `assert` and `retract` happen once, when a match comes to hold. Every variable in a write is bound by the definition's reads.

**A formula.** An application of a built-in function or check, by its name, with its parts named:

```clj
(== ?$2 is: true)
(+ ?$1 ?$2 is: ?$3)
(< ?$1 ?$2)
```

The engine's formulas are a fixed set (`src/formula/query.rs`). A formula is not a definition and is not inlined.

**A negation.** Reads and formulas that must not all hold for a match:

```clj
(unless (demo.grocery/tag ?$0 as: :text cardinality: :many is: _))
```

**The two definition forms.** One for each kind of rule the engine runs. The kind comes first so that a reader decodes nothing twice:

```clj
(rule {:deduce #{write …} :when #{premise …}})              ; deductive: every write a deduce
(do   {:effect #{write …} :when #{premise …}})              ; inductive: every write an assert or retract
```

The engine's stored body today already looks like this, apart from having one head. Bob's assert rule, decoded (*as the engine stores it today*, format 4, 395 bytes; laid out by hand, with the keys of each map in another order than dag-cbor keeps them):

```json
{ "format": 4,
  "rule": {
    "assert!": { "with": { "~0": { "the": "demo.grocery/done", "as": "boolean:" } } },
    "when": [
      { "assert": { "with": { "#0": { "the": "demo.grocery/name", "as": "text:" } } },
        "where": { "this": { "?": { "name": "this" } }, "#0": { "?": {} } } },
      { "assert": { "with": { "#0": { "the": "demo.grocery.check-off/item", "as": "entity:" } } },
        "where": { "this": { "?": {} }, "#0": { "?": { "name": "this" } } } },
      { "assert": { "with": { "#0": { "the": "demo.grocery/done", "as": "boolean:" } } },
        "where": { "this": { "?": { "name": "this" } }, "#0": { "boolean:": false } } },
      { "assert": "==",
        "where": { "this": { "?": { "name": "~0" } }, "is": { "boolean:": true } } } ] } }
```

Three things in it differ from the proposal. The head names its value by a variable, `~0`, and a last premise sets that variable to `true`; the proposed write holds `true` itself. Cardinality one is the default and so is not written. And the command's read has no layer, although the primitive rule of step 6 had one; the engine does not keep a read's layer in the body.

**What is not a primitive.** A concept, a claim's short name, a macro, a `view`, a `query`, `...` and an open record, `distinct`, a comment, `:name` and `:description`. Each of these is something a definition is written with, and each is inlined, expanded or set beside the definition in the presentation.

## Canonicalizing

Two authors who write the same rule with other variable names, or in another order, should store one rule. Canonicalizing makes that so. The engine does it today (`rust/dialog-query/src/rule/canonical.rs`): it renames every variable by a labelling that depends only on the rule's structure, and sorts the premises by their encoding under that labelling. `restore.rs` prints the result with `?$0`, `?$1` and on, in the order the labelling names them.

Before, the primitive rule that asserts, in the order Bob wrote it (*as the expander prints it*, step 6). After, the same rule in canonical order (*as the engine stores it today*, printed by `restore.rs`, premises numbered in the stored order):

```clj
; before (description: and name: left out)
(rule (assert (demo.grocery ?item done: (:one (:boolean true))))
      (demo.grocery.check-off _ item: (:control (:one (:entity ?item))))
      (demo.grocery ?item name: (:one (:text _)))
      (demo.grocery ?item done: (:one (:boolean false))))

; after
(do {:effect #{(assert (demo.grocery/done ?$0 as: :boolean cardinality: :one is: true))}
     :when   #{(demo.grocery/name ?$0 as: :text cardinality: :one is: _)                ; P0
               (demo.grocery.check-off/item _ as: :entity cardinality: :one is: ?$0)    ; P1
               (demo.grocery/done ?$0 as: :boolean cardinality: :one is: false)}})      ; P2
```

The rule's **identity** is `rule:` followed by the base58 of the merkle reference of its canonical spelling. The head is keyed `assert!` or `retract!`, so the two rules of Bob's `do` have two identities (*as the engine stores it today*):

```
assert:  rule:2tfuQfnWmX4BrNCx6989BKpd2FdPb1UnAEd8KykKDAyc
retract: rule:BKPs6ShGVy5RtV4FDSgdaTh3vocwuDC4TwPH7pEqhPRB
```

The scratch test decodes each body, compiles it again, and checks that it hashes to the entity it is stored under. Both do. Writing `?thing` in place of `?item` installs the same two entities.

The proposed form is one definition for the whole `do`: kind first, one body, then the writes (*proposed*):

```clj
(do {:effect #{(assert  (demo.grocery/done ?$0 as: :boolean cardinality: :one is: true))     ; W0
               (retract (demo.grocery/done ?$0 as: :boolean cardinality: :one is: false))}   ; W1
     :when   #{(demo.grocery/name ?$0 as: :text cardinality: :one is: _)                     ; P0
               (demo.grocery.check-off/item _ as: :entity cardinality: :one in: :control is: ?$0) ; P1
               (demo.grocery/done ?$0 as: :boolean cardinality: :one is: false)}})           ; P2
```

Its identity would be `rule:` and the hash of this form's encoding. No code encodes it, so it has no hash to show here. The writes are ordered by their encoding as the reads are, which puts `assert` before `retract` here.

The **presentation** for it, in full (*proposed*):

```clj
{:of          rule:<the definition above>
 :word        :do                                   ; the head Bob wrote
 :comment     "Checking an item off marks it done."
 :names       {?$0 "?item"}
 :blanks      {[U0 :this] "?command"}                ; a variable the canonical form left blank
 :effect      [(use U2′ W1) (use U2 W0)]              ; written order of the writes
 :when        [(use U0 P1) (use U1 P0 P2)]           ; written order of the premises
 :keys        [:effect :when :name]                  ; written order of the do's keys
 :uses        {U0  {:refers C :args {:this _ :is ?$0}            :produced [P1]}
               U1  {:refers I :args {:this ?$0 :done false :open true} :produced [P0 P2]
                    :inside [U3 U4]}
               U3  {:refers N :args {:this ?$0 :is _}            :produced [P0] :parent U1}
               U4  {:refers D :args {:this ?$0 :is false}        :produced [P2] :parent U1}
               U2  {:refers D :args {:this ?$0 :is true}         :produced [W0]}
               U2′ {:refers D :args {:this ?$0 :is false}        :produced [W1]}}
 :macros      []}
```

The two orders are permutations of the canonical parts, written in terms of uses, since a written part can stand for several canonical ones. A canonical part no use produced appears in the order lists bare: `P3` rather than `(use … P3)`. Bob's rule has none, and it calls no macro other than the core form's own, so `:macros` is empty.

You can check by hand that this gives back Bob's rule. `:when` is the use of `C`, then the use of `I`. `C` is the claim `:check-off/item`; its entity argument is `_`, which `:blanks` calls `?command`, and its value is `?$0`, which `:names` calls `?item`. That gives `(?command :check-off/item ?item)`. `I` is the concept `:grocery/item`; its argument `:done false` and `:open true` print `(?item :grocery/item {:done false})`. Expanding that use against `I` today gives a read of `N` with value `_` and a read of `D` with value `false`, which are P0 and P2, so the fold holds. The effects, retract first, are W1 and then W0, each a use of `D`. `:name` comes from the name of the rule, below, not from the presentation.

<figure class="dg">
<svg class="dg" viewBox="0 0 680 268" width="680" height="268" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="The written order on the left and the canonical order on the right, joined by lines that cross where the orders differ">
<text class="title" x="20" y="20">as written (from the presentation)</text>
<text class="title" x="420" y="20">canonical (in the definition)</text>
<text class="small muted" x="20" y="44">:effect</text>
<text class="small muted" x="420" y="44">:effect</text>
<rect class="attribute" x="20" y="52" width="240" height="22" rx="3"/>
<text class="small" x="28" y="67">retract (?item :grocery/done false)</text>
<rect class="attribute" x="20" y="80" width="240" height="22" rx="3"/>
<text class="small" x="28" y="95">assert (?item :grocery/done true)</text>
<rect class="hash" x="420" y="52" width="240" height="22" rx="3"/>
<text class="small" x="428" y="67">W0 assert demo.grocery/done true</text>
<rect class="hash" x="420" y="80" width="240" height="22" rx="3"/>
<text class="small" x="428" y="95">W1 retract demo.grocery/done false</text>
<line x1="260" y1="63" x2="420" y2="91"/>
<line x1="260" y1="91" x2="420" y2="63"/>
<text class="small muted" x="20" y="128">:when</text>
<text class="small muted" x="420" y="128">:when</text>
<rect class="attribute" x="20" y="136" width="240" height="22" rx="3"/>
<text class="small" x="28" y="151">(?command :check-off/item ?item)</text>
<rect class="attribute" x="20" y="164" width="240" height="22" rx="3"/>
<text class="small" x="28" y="179">(?item :grocery/item {:done false})</text>
<rect class="hash" x="420" y="136" width="240" height="22" rx="3"/>
<text class="small" x="428" y="151">P0 demo.grocery/name ?$0 _</text>
<rect class="hash" x="420" y="164" width="240" height="22" rx="3"/>
<text class="small" x="428" y="179">P1 check-off/item _ ?$0</text>
<rect class="hash" x="420" y="192" width="240" height="22" rx="3"/>
<text class="small" x="428" y="207">P2 demo.grocery/done ?$0 false</text>
<line x1="260" y1="147" x2="420" y2="175"/>
<line x1="260" y1="175" x2="420" y2="147"/>
<line x1="260" y1="175" x2="420" y2="203"/>
<text class="small muted" x="340" y="232" text-anchor="middle">?$0 is shown as ?item</text>
<text class="small muted" x="340" y="252" text-anchor="middle">Only the right side is hashed. The left side is rebuilt from it and the presentation.</text>
</svg>
</figure>

## What is stored

Every fact the branch writes for Bob's rule today, read back by the scratch test, and what 0.7 would write instead. The entity `concept:HVm9…` is the engine's own name for a head that writes `demo.grocery/done` alone, made from its attributes.

| entity | attribute | value | |
|---|---|---|---|
| `rule:2tfuQf…` | `dialog.rule/source` | the body above, 395 bytes | today |
| `rule:2tfuQf…` | `dialog.rule/induces` | `concept:HVm9qVo9oHf1w88W5obPVmSgW4BhJRcDgcT45rtzjkBC` | today |
| `rule:2tfuQf…` | `dialog.rule/on` | `on:demo.grocery.check-off/item` | today |
| `rule:2tfuQf…` | `dialog.rule/on` | `on:demo.grocery/done` | today |
| `rule:2tfuQf…` | `dialog.rule/on` | `on:demo.grocery/name` | today |
| `rule:2tfuQf…` | `syntax.meta/name` | `grocery/check-off:` | today |
| `rule:2tfuQf…` | `syntax.meta/description` | `"Checking an item off marks it done."` | today |
| `rule:BKPs6S…` | the same seven, its body 396 bytes | | today |
| `rule:<P>` | `dialog.rule/source` | the one definition, kind first | proposed |
| `rule:<P>` | `dialog.rule/on` | the three `on:` entities above | proposed |
| `rule:<P>` | `dialog.rule/induces` | each relation it writes | proposed |
| `presentation:<Q>` | `dialog.presentation/of` | `rule:<P>` | proposed |
| `presentation:<Q>` | `dialog.presentation/is` | the record above | proposed |
| `presentation:<Q>` | `dialog.presentation/refers` | `C`, `I`, `N`, `D`, one fact each | proposed |
| `binding:<S>` | `dialog.binding/source` | `presentation:<Q>` | proposed by the naming design |

`dialog.rule/on` is the index a commit probes to find the inductive rules its writes wake. A deductive rule gets `dialog.rule/derives`, one for each attribute it concludes, `dialog.rule/reads`, one for each attribute its body reads, and `dialog.rule/conclusion`, in place of `on` and `induces`. The `syntax.meta` facts are the branch's: the engine keeps `dialog.` for itself and refuses a document's write under it.

The last row is where naming plugs in. The naming design (`design/stored-definitions/design-binding.md`) keys a **binding** by the hash of a signature (the name, the kind, the parameter names, the head's constants) and has it point at one source. Read with this chapter's design, the source is a presentation, and the presentation points at the definition. That a binding points at a presentation and not at a definition is that design's opinion, not a decision. This chapter does not reopen it.

## Showing it back

Showing a definition is a procedure over the stored facts (*proposed*):

1. Read the definition's body and decode it.
2. Choose a presentation: the one the binding being shown points at, or, with no binding, any presentation of the definition. With none, go to step 7.
3. For each use in the presentation, newest-nested first, expand the use against the definition its reference points at, as that definition is now, with the recorded arguments. If what comes out is exactly the parts the use says it produced, fold those parts into one call. Otherwise leave them unfolded and mark the use as changed.
4. Put the parts and folds in the presentation's two orders. Any canonical part neither order names goes at the end, in canonical order.
5. Print each variable by its name in `:names`, and any variable not there as `?$N`.
6. Print each reference with the name its entity has now: the name of a binding that points at it. With several, the one in the reader's scope; with none, the entity itself.
7. With no presentation, print the canonical form as it is, every part unfolded, with `?$N` names.
8. Put the comment above it, and the definition's word (`do`, `concept`, `view`) at its head.

Run by hand on Bob's rule, step 3 folds U3 and U4 into U1, and U0, U2, U2′ stand alone. Step 4 orders the writes W1, W0 and the premises U0, U1. Step 5 names `?$0` `?item`. Step 6 prints `C` as `:check-off/item`, `I` as `:grocery/item`, `D` as `:grocery/done`. `:blanks` names the command's entity `?command`, and the binding gives `:name :grocery/check-off`. The result is what Bob wrote, laid out by the printer.

The same definition can be shown at three depths. Fully folded, as above:

```clj
(do {:effect #{(retract (?item :grocery/done false))
               (assert  (?item :grocery/done true))}
     :when   #{(?command :check-off/item ?item)
               (?item :grocery/item {:done false})}
     :name   :grocery/check-off})
```

With the use of `item` unfolded, which a reader asks for to see what `item` stood for when the rule was written:

```clj
(do {:effect #{(retract (?item :grocery/done false))
               (assert  (?item :grocery/done true))}
     :when   #{(?command :check-off/item ?item)
               (?item :grocery/name _)
               (?item :grocery/done false)}})
```

Fully primitive, every claim unfolded to its attribute, with names kept:

```clj
(do {:effect #{(retract (demo.grocery/done ?item as: :boolean cardinality: :one is: false))
               (assert  (demo.grocery/done ?item as: :boolean cardinality: :one is: true))}
     :when   #{(demo.grocery.check-off/item _ as: :entity cardinality: :one in: :control is: ?item)
               (demo.grocery/name ?item as: :text cardinality: :one is: _)
               (demo.grocery/done ?item as: :boolean cardinality: :one is: false)}})
```

The maintainer wants this projection to live in the engine, so that an editor, a search box and an inspector all show the same thing. A proposed shape for it, as a formula a query can call and as a method:

```clj
(definition/shown ?rule presentation: ?presentation depth: :folded is: ?form)
```

It takes a definition's entity, a presentation's entity or nothing, and a depth (`:folded`, `:primitive`, or a set of uses to unfold). It reads the names of the moment from the branch it runs on. It gives a form, as a tree a client prints, and beside it a list of what it could not do: each use whose fold did not verify, each reference with no name, and whether a presentation was used at all. A missing presentation gives the canonical form; a fold that does not verify gives that use unfolded and listed. It never gives text that the definition does not mean.

## Renames

Five renames, each with what the branch does today (run in the scratch test, each on a fresh branch) and what the design would do.

**(a) A variable of the rule**, `?item` to `?thing`. Today: the two rule entities and every fact on them are unchanged, since a variable's name is in no stored fact. Proposed: a new presentation whose `:names` says `{?$0 "?thing"}`, and the binding moves to it. The definition does not change.

**(b) The concept `item`**, to `entry` (`:grocery/item` to `:grocery/entry` in the agreed notation), and the rule written against the new name. Today: the same two entities, nothing changed; and nothing on the branch ever said `item`. Proposed: the concept's binding is written under the new signature, and the old binding retracted. No presentation and no definition changes, since they hold `I`, not the word. Every rule that uses `:grocery/item` shows `:grocery/entry` from then on, as the figure shows.

**(c) The rule**, `:grocery/check-off` to `:grocery/tick`. Today: the entities are unchanged, and `syntax.meta/name` on each now says `grocery/tick:`. Installed on the branch that already held the rule, the new name replaces the old on both entities, because the name is one fact on the rule, and a rule is shared by everything that spells it the same way. Proposed: a new binding under the new name, pointing at the same presentation; the old one retracted. The name is no longer on the definition.

**(d) The view** `:grocery/row`. Today: there is nothing to rename. The branch stores no fact for a view or a query; the scratch test installs the view alone and reads nothing back. Proposed: the same as (b). A view's binding is keyed by its name and display, and a later definition under the same key replaces the earlier, so a rename is a rebinding under a new key.

<figure class="dg">
<svg class="dg" viewBox="0 0 680 250" width="680" height="250" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Renaming item to entry retracts one binding and asserts another; the presentation and the rule are the same before and after">
<defs><marker id="ren-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<text class="title" x="20" y="20">before</text>
<text class="title" x="360" y="20">after</text>
<rect class="attribute" x="20" y="34" width="300" height="40" rx="4"/>
<text class="small" x="30" y="50">binding:&lt;item …&gt;</text>
<text class="small muted" x="30" y="66">name item, points at concept I</text>
<rect class="ghost" x="360" y="34" width="300" height="40" rx="4"/>
<text class="small muted" x="370" y="50">binding:&lt;item …&gt; retracted</text>
<rect class="critical" x="360" y="80" width="300" height="34" rx="4"/>
<text class="small critical" x="370" y="96">binding:&lt;grocery/entry …&gt; asserted</text>
<text class="small muted" x="370" y="109">name grocery/entry, points at concept I</text>
<rect x="20" y="130" width="300" height="34" rx="4"/>
<text class="small" x="30" y="146">presentation of the rule</text>
<text class="small muted" x="30" y="159">use U1 refers to I, not to a name</text>
<rect x="360" y="130" width="300" height="34" rx="4"/>
<text class="small" x="370" y="146">the same presentation</text>
<text class="small muted" x="370" y="159">use U1 refers to I</text>
<rect class="hash" x="20" y="176" width="300" height="28" rx="4"/>
<text class="small" x="30" y="194">rule:&lt;P&gt;, body unchanged</text>
<rect class="hash" x="360" y="176" width="300" height="28" rx="4"/>
<text class="small" x="370" y="194">rule:&lt;P&gt;, body unchanged</text>
<text class="small" x="20" y="226">shown: (?item :grocery/item {:done false})</text>
<text class="small" x="360" y="226">shown: (?item :grocery/entry {:done false})</text>
<line class="dashed" x1="330" y1="54" x2="356" y2="54"/>
<line x1="330" y1="97" x2="356" y2="97" marker-end="url(#ren-arrow)"/>
<text class="small muted" x="340" y="244" text-anchor="middle">One fact goes, one fact comes. The rule and its presentation stay.</text>
</svg>
</figure>

**(e) The relation `demo.grocery/done`.** This one is not like the others. Today, writing the same rule over `demo.grocery/picked` stores two other entities, `rule:2v3CrT…` and `rule:8Pre2y…`, and its head concept is another, `concept:He1ZAU…`. The attribute is in the body, so it is in the identity, and the rule is a different rule. That is right: a rule that reads another relation means something else.

The attribute is also in the key of every fact of it (see [Keys](./keys.md)). Renaming it does not touch a name beside the data; it touches the data. Two different things are both called renaming here:

- **The short name**, `:grocery/done` to `:grocery/picked`, with `:the` still `:demo.grocery/done`. This is a rename like (b). The claim's binding moves, every presentation shows the new short name, and no rule and no fact changes.
- **The attribute**, `:the :demo.grocery/done` to `:the :demo.grocery/picked`. This has no answer in the design. The naming design leaves it open, and the options are: write every fact again under the new attribute, and every rule that reads it again with a new identity, as a migration; or let the new attribute be a second name for the old one, which makes the attribute in a key something other than the relation's identity and touches every index and every replica that reads one; or refuse it, and say that `:the` is chosen once. Nothing is decided.

## Finding things

Both questions an editor asks are fact reads, read from the other end.

**Go to definition.** A click on `item` in Bob's rule lands on a use, U1, in the presentation the rule is being shown from. U1 refers to `I`. From `I` the naming design's facts lead to the presentations and definitions of `item`, and the click opens them, shown by the same projection. On the branch the click has nothing to land on: the stored rule holds `demo.grocery/name` and `demo.grocery/done`, and nothing says they came from `item`.

**Find uses.** Every presentation that uses `I` has a `dialog.presentation/refers` fact with value `I`, and every fact is indexed by its value, so finding the uses of `item` is one range read. For a relation there is an index today: `dialog.rule/on` and `dialog.rule/reads` by value `on:demo.grocery/done` give every rule that reads `demo.grocery/done`, inlined or not.

**A quarantined rule.** When a loop of rules has to be broken, the engine sets one rule aside and names it in `dialog.rule/quarantined` and `dialog.rule/error`, with the relation whose loop it closed. To show the rule with the offending part marked, the projection needs a canonical position: the premise that reads that relation. With it, the presentation gives the use that produced the premise, its parent use, and the place in the written order. Say `I` were later defined to read something derived from `demo.grocery/done` and closed a loop: P2 reads the relation, U4 produced P2, U4 is inside U1, so the mark goes on `{:done false}` inside `(?item :grocery/item …)`. Today the error names the concept whose loop the rule closed, not a premise, and a rule may read a relation in more than one premise. Which premise to mark is then a choice the projection makes, not something it is told.

## Alternatives and conflicts

Two definitions of one concept are **alternatives**: each adds what it derives, and nothing chooses between them. They combine a fact at a time, not a row at a time. Measured on main at `11a13275` (`design/stored-definitions/evidence-load-cost.md`, on a two-field `card` rather than on this list): two rules deriving both fields of one entity, one giving `"A"` and `1` and the other `"B"` and `2`, read back as 4 rows when the fields are many-valued. For Bob that means two alternatives of `item`, each giving a name and a tag for one entity, would show the name of one beside the tag of the other.

Two rules concluding different values for one fact of cardinality one are both kept, and a read elects the winner by the same rule that settles two replicas writing at once. In the same measurement, when both rule facts came in one commit, the hash of the value decided, so `"A"` won whichever rule was installed first. When they came in separate commits, the newer fact's value won. Retracting the winning rule brought the other value back, and a subscription reported it as a change. Deleting the only rule that derives a relation leaves every reader of the relation valid, with no rows.

## What does not work yet, and what might not work

This section is the reason the chapter was written before the code. Each item gives a verdict: works, works with a cost, does not work, or unknown.

**A concept that is inlined is bound early.** Uses of `item` become reads when the rule is compiled. Redefine `item` and those rules keep the reads it had. The scratch test ran this: Bob's rule installed, then `item` given a third member, `tag`, and the rule written again. The branch then held four rules, all named `:grocery/check-off`: the two old ones, which check off any item with a name, and two new ones, which also need a tag. Both pairs fire. The old rule is not wrong; it is a different rule that still means what Bob meant when he wrote it. The projection would lie if it showed the old rule as `(?item :grocery/item {:done false})` under the new `item`. Step 3 of the procedure stops that: expanding U1 against the new `item` gives three reads, not P0 and P2, so the fold fails and the rule is shown with `item` unfolded and marked as changed. That only works because the presentation records what each use produced, which is why it must. Nothing recompiles the old rule, and the design says nothing should (decided 2026-12-02: "a stored rule is never recompiled"). An "update" that rewrites readers, as Unison has, would be a new act; two replicas that both run it produce the same new entity, since it is content-addressed, but each has to retract the old one, and a replica that does not keeps firing it. The redefinition also refused a reader outright: `pending`, written `(item ?i name: ?n done: false)` with every field named, was refused once `item` had a third field, and `...` cannot be used inside a concept's body to avoid that. Verdict: **works with a cost**; the projection is honest only with the produced reads recorded and checked.

**"Concept" names two different things.** In this chapter `item` is a named group of reads, inlined into its readers. In the agreed notation a `concept` expands to `deduce` (`design/relations/core.md`): a derived relation, read by its attribute, with its rules found when it is read. A concept with several definitions has to be the second kind. Its alternatives may arrive later, and from another replica, and a reader that inlined the ones it saw would never see a new one; n alternatives read in k premises would inline to n<sup>k</sup> bodies; a recursive concept has no finite inlining. The maintainer's two decisions, that a use of a concept becomes its fact reads and that a concept's definitions are alternatives, cannot both hold for one concept with two definitions. Bob's list forces the question as soon as Alice adds a second definition of `item`. One answer: a named group of reads (one definition, inlined, a later one replacing it, like a macro) and a derived relation (any number of definitions, read by attribute) are two words. Verdict: **does not work as one word**; it needs a decision.

**A fold needs its macro later.** Folding a macro call checks the call by expanding it again. On the branch macros are not stored: they live in the prelude compiled into the crate, or in a document. When the prelude changes between releases, or a stored macro is deleted, old folds no longer verify and are shown unfolded. That is safe, and it means a library's own sugar disappears from every rule written with it after an upgrade that touched it. Storing macros was decided on 2026-12-03 and is not designed. Verdict: **works with a cost**.

**Some parts of a body are hashes.** The domain and labels of an `(:id …)`, the derivation of an entity from a record, are hashed into the body. They are part of what the rule means, since another label derives another entity, so they cannot move to the presentation. The presentation can hold them as written, and the projection can check them by hashing them again. The names of derived relations are worse on the branch: a query's relation is named `dialog.n.report.q…` from a hash, and `syntax.meta/derived` keeps the written name as text beside it. Under this design that name is a reference, printed by the name its entity has. `restore.rs` refuses a body with an `(:id …)`. Verdict: **does not work today**; the fix is known.

**Alternatives combine a fact at a time.** That is decided and measured, and it produces rows no alternative stated, such as the 4 rows above. For a concept read as a record of several many-valued members, a reader who wants each alternative's rows has to give the record an identity of its own. The evidence of 2026-12-05 found no lowering of a record that serves both an index of its members and a binding of the whole. Verdict: **works with a cost**; the cost lands on anyone reading records with alternatives.

**One body with many writes.** The proposed form says it: Bob's `do` would be one definition with two writes, and a `do` of several subjects one definition with a write each. The engine cannot run it. An inductive rule has one head concept of one entity and one polarity (`rust/dialog-query/src/rule/inductive.rs`), and the commit-time loop emits each rule's head by that polarity (`transaction/induce.rs`). So the branch splits Bob's rule into two rules, run above. Both land in one commit. Two smaller things showed up on the way. On a cardinality-one attribute an asserted head is emitted as a replacement, so Bob's `retract` does nothing the `assert` did not. And had the rule retracted and asserted the same fact in one match, nothing says which wins. Verdict: **works with a cost**: a new body format, an engine change to read writes of several entities and both polarities, and a breaking change to every stored rule.

**The election can be explained only by its rule.** When two rules derive Bob's done flag differently in one commit, the winner is decided by the hash of the value. That is deterministic, and every replica agrees, but no user will guess it. The loser is not stored, since deduced facts never are, so seeing it means evaluating each deriving rule on its own; `dialog.rule/derives` finds those rules. Verdict: **works with a cost**: an "explain this value" view is needed, and nobody has designed it.

**Presentations are synced data.** If Alice renames `?item` to `?it` and Bob renames it to `?thing`, offline, there are two presentations, and two bindings under one signature: one wins by election, deterministically, and the other presentation stays, referred to by nothing. Several authors who write one canonical rule share the definition and keep a presentation each, which is right, and the question "how is this rule written" has no single answer without a binding to ask through. A presentation whose definition was retracted points at nothing and costs space. Today, on the branch, two `do`s that canonicalize to one rule share its `syntax.meta/name`, and the later write replaces the earlier (run in (c)). Verdict: **works with a cost**: a presentation has to be reached through a binding, and garbage needs a sweep that does not exist.

**Canonical order is part of the identity.** Any change to how variables are labelled or premises sorted changes every rule's hash. A format change already does that, and `Branch::upgrade_rules` is the path. Something sharper is in `canonical.rs`: the labelling searches at most 1024 leaves, and beyond that it is deterministic for a given spelling but not the same for every spelling. Two people who write one large, symmetric rule differently can store two rules. Verdict: **works with a cost**, rarely.

**Identity checked at commit and pull, not at load.** The proposal stops recomputing a body's hash at load (66 µs against about 195 µs a body). Today every load checks, and a mismatch is reported as `forged` in `dialog.rule/error`. A body that reaches a replica by commit or by pull can be checked there. The paths not yet ruled out: reading another branch or space in place, without pulling it (layers); a file changed on disk; a block fetched on demand for a partly loaded tree. Verdict: **unknown** until each path is listed and tested.

**What the primitive forms can say.** `unless`: yes; the engine has it and the expander compiles `(unless (demo.grocery ?i tag: (:many (:text _))))` (run), though `restore.rs` refuses to print it back. Optional reads: the engine has them; the proposed `(option ?x)` value is not checked against the engine's body, and `restore.rs` refuses them. Layers: the engine does not keep a read's layer in the body (run: the command's `:control` is in the primitive rule and not in the stored body), and whether it matters to what the rule means is unknown. Keyed collections and formulas other than `==`: the engine holds them; `restore.rs` refuses them; spellings are not proposed here. **Views do not fit.** A view's value is markup holding variables, and a view that shows a list collects the rows of another view. A typed write of one fact can hold neither: markup is not a scalar, and collecting is an aggregate, which the notation allows only in a query's answer and never in a rule. On the branch a view is not stored at all (run). Verdict: reads, writes, negation and formulas **work**; optional reads, layers and collections are **unknown**; views **do not work** as typed fact writes, and need either a record-valued relation with a whole-record write or a definition form of their own.

**What does not come back.** Compared by hand with Bob's text, the fully folded projection, as this chapter's procedure would print it with a printer that puts each key of a map on its own line (*proposed*; nothing prints it yet), differs in these ways, and no presentation under this design fixes them:

```diff
 ; Checking an item off marks it done.
-(do {:effect #{(retract (?item :grocery/done false))
-               (assert  (?item :grocery/done true))}
-     :when   #{(?command :check-off/item ?item)
-               (?item :grocery/item {:done false})}
-     :name   :grocery/check-off})
+(do {:effect #{(retract (?item :grocery/done false)) (assert (?item :grocery/done true))}
+     :when #{(?command :check-off/item ?item) (?item :grocery/item {:done false})}
+     :name :grocery/check-off})
```

Line breaks, alignment and the two spaces after `assert` are layout. `?command` comes back only because the presentation records the names of variables the canonical form left blank (`:blanks`); without that entry it would print `_`, as `restore.rs` does today. A comment inside the form is lost. And `:name` is printed from the binding, so a rule shown without one has no `:name` line. Verdict: **works**, for what it promises.

**Smaller things met on the way.** Inlining `item` made the check-off rule read `demo.grocery/name`, so an item without a name cannot be checked off. That is correct, but it is a consequence a reader of `(?item :grocery/item {:done false})` will not see without unfolding it. The branch stores no concept, query or view, so (b), (d), go-to-definition and find-uses have nothing to work on there today.

| wart | severity | what would settle it |
|---|---|---|
| "concept" is both an inlined group of reads and a derived relation with alternatives | blocks | a decision: two words, or no inlining of concepts |
| views cannot be written as typed fact writes | blocks | a decision on record-valued relations and on collecting in a view |
| one body with many writes is not something the engine can run | costs | the new body format and an engine change, planned as one breaking change |
| an inlined concept, once redefined, leaves old rules firing under the same name | costs | presentations that record produced reads; an "update" act and who runs it |
| folds need stored macros | costs | the macro storage design |
| `(:id …)` labels and derived names are hashes in the body | costs | labels in the presentation, checked by hashing; derived names as references |
| identity not checked at load | unknown | a list of every path a body arrives by, each with a test |
| the election picks by hash of the value | costs | an "explain this value" view |
| several presentations, concurrent renames, orphans | costs | presentations reached through bindings; a sweep |
| per-fact combination of alternatives | costs | a decision on records with identity |
| optional reads, layers, collections in the primitive forms | unknown | a test of each through the engine's body |
| the relation's attribute cannot be renamed | unknown | the naming design's answer |
| canonical labelling is spelling-dependent past 1024 leaves | cosmetic | a test with a large symmetric rule |
| layout and inner comments are not recovered | cosmetic | none needed; it is the stated cost |

## Spellings and choices made in this chapter that the maintainer has not decided

1. Bob's source in the relation notation: `claim`, `(?s :relation value)`, `concept` with a record head, `view (… {:html …})`, and a plain control-layer claim for the command in place of `:invoke!`.
2. The typed read `(attribute entity as: type cardinality: c in: layer is: value)`, taken from `restore.rs`, with `in:` and `(option ?x)` added.
3. The write words `deduce`, `assert`, `retract` wrapping a typed read.
4. Formulas spelled by their operator with named parts, `(== ?x is: v)`.
5. `(unless …)` as the negation.
6. The two definition forms: `(rule {:deduce #{…} :when #{…}})` for deductive and `(do {:effect #{…} :when #{…}})` for inductive. `rule` replaces the branch's primitive of the same name.
7. Writes ordered by their encoding, like premises.
8. The presentation's fields: `:of`, `:word`, `:comment`, `:names`, `:blanks`, `:effect`, `:when`, `:keys`, `:uses` (`:refers`, `:args`, `:produced`, `:inside`, `:parent`), `:macros`, and orders written in terms of uses.
9. Entities and attributes: `presentation:<hash>`, `dialog.presentation/of`, `dialog.presentation/is`, `dialog.presentation/refers`.
10. A binding pointing at a presentation, reading the naming design's "source" as this chapter's presentation.
11. The projection's eight steps, and the choice to print a reference with no name as its entity.
12. The formula `(definition/shown ?rule presentation: ?p depth: … is: ?form)` and what it reports beside the form.
13. Rename of a variable as a new presentation, not an edit of one.
14. A mark on a quarantined rule chosen by the projection when the relation is read in more than one premise.

<div class="aside">

**Implementations.** The notation is [`dialog-notation`](https://github.com/dialog-db/dialog-db/tree/main/rust/dialog-notation): reading in `src/parse.rs` and `src/written.rs`, the printer in `src/print.rs`, expansion in `src/expand.rs` with the prelude in `src/prelude.clj`, the split of a `do` in `src/expand/effects.rs`, and reading stored rules back in `src/restore.rs`, all on the branch `feat/notation-stored-do`. The canonical spelling and identity of a rule are `rust/dialog-query/src/rule/canonical.rs` and `rule/reference.rs`, the stored body `rule/body.rs`, the index facts `rule/statement.rs`, and commit-time firing `dialog-repository/src/repository/branch/transaction/induce.rs`. The design is in `design/stored-definitions/` on the branch `design/stored-definitions`.

</div>
