# Definitions

The [Queries](./queries.md) chapter ended with rules: Bob's phone pulls a rule Alice wrote and starts using it. This chapter follows one rule from the text Bob types to the facts his replica stores, and back to text when someone asks to see it. It is a specification of the design planned for release 0.7, written before that design is built, so it marks every listing with where it came from:

- **as written**: what an author types;
- **as the expander prints it**: produced by running the notation branch `feat/notation-stored-do` (commit `61181712`) in a scratch test, `rust/dialog-notation/tests/scratch_guide_definitions.rs`, which is not committed;
- **as the engine stores it today**: decoded from a rule that test installed on a branch;
- **proposed**: the 0.7 design, which nothing builds yet.

Where the branch cannot do a step, or does it differently from the design, the chapter says so at that step.

The design rests on a handful of decisions the maintainer has made. A definition is stored as one **canonical form**, from which its identity is taken and which evaluation is built from. Names are not in it. Everything a definition is written with is decomposed down to typed reads and writes of facts, and the definition remembers, beside it, which concept each read came from. A concept is itself a definition: it derives a relation, and a use of it is a read of that relation. Beside each definition, never hashed, is a **presentation**: what the author called things, the order the author wrote them in, the comment, and a record of every macro call and every use. Showing a definition puts the two back together, printing each reference with the name its target has now. This is how [Unison](https://www.unison-lang.org/docs/the-big-idea/) stores code, with the presentation added.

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

A **claim** declares a stored relation: its short name, its value type, and the attribute its facts are kept under (`:the`). A **concept** declares a derived relation: `(concept ?h …)` expands to `(deduce ?h …)` (`design/relations/core.md`), and "`deduce` is of a relation no `claim` declares. A relation is stored or derived, never both." Its record head is one derived attribute for each member. `do` is the rule. A **view** derives markup.

<div class="aside caveat">

**What the branch does not parse yet, and what it does differently.** None of the forms above runs on any branch. `claim`, facts written `(?item :grocery/done true)`, a `concept` with a relation in its head, and `view` are the relation notation of the design notes, which no code reads. The design's standard library has commands go through `:invoke!` and `:perform!`; neither exists on the branch, so the command here is a plain claim on the control layer. `do` is parsed on the branch only when a document also loads the rules about syntax in `rust/dialog-notation/tests/fixtures/core-form.clj`. And on the branch a `concept` is not a derived relation: it is a macro that pastes its body wherever it is used.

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
<text class="small" x="386" y="142" text-anchor="end">read, target</text>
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

**Step 4: the use of `item`. Here the branch and the design part.** On the branch, `concept` is a rule about syntax: `(concept (item ?i name: ?n done: ?d) …)` becomes

```clj
(rule (syntax (all (grocery/name ?i name: ?n) (grocery/done ?i done: ?d)))
  (expand (item ?i name: ?n done: ?d)))
```

so a use of `item` is replaced by `item`'s body. The scratch test checks that writing `item` this way by hand gives the same rules as writing the `concept`, and then stops it. Printed:

```clj
(all (grocery/name ?item name: ?n) (grocery/done ?item done: false))
```

The design does not paste the body. A use of `item` becomes a read of the derived relation `item`, of the members the use names, and nothing else. Step 4 in the design (*proposed*), with `I` standing for the derived relation's identity, which is not decided (see the warts):

```clj
(?item :grocery/item {:done false})   =>   (I/done ?item as: :boolean cardinality: :one is: false)
```

The rules that derive `I/done` are found when it is read, as for any derived relation. So alternatives of `item`, added later or on another replica, are seen by every reader; nothing is multiplied out; a recursive concept is no harder than any other rule.

**Step 5: the one-line concepts.** On the branch, `grocery/done` in each head becomes its line. Printed, for the head that asserts:

```clj
(demo.grocery/done ?item as: :boolean cardinality: :one is: true)
```

In the design this step is the claim's: `(?item :grocery/done true)` resolves to the attribute `demo.grocery/done`, `boolean`, cardinality one.

**Step 6: the primitive rules.** With nothing left to rewrite, the branch gives two rules (*as the expander prints it*):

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

The branch can also be made to do what the design does, by hand: `item` written as a plain rule that derives two attributes of one entity, and Bob's rule reading one of them. With `demo.grocery.item` standing in for `I`, the expander prints (*as the expander prints it*):

```clj
(rule (demo.grocery.item ?i done: ?d name: ?n)
      (demo.grocery ?i name: (:one (:text ?n)))
      (demo.grocery ?i done: (:one (:boolean ?d))))

(rule (assert (demo.grocery ?item done: (:one (:boolean true))))
      (demo.grocery.check-off _ item: (:control (:one (:entity ?item))))
      (demo.grocery.item ?item done: false)
      description: "Checking an item off marks it done." name: :grocery/check-off)
```

and the retracting twin. Installed, the rule fires: after `(assert (check-off item: item:1))`, `item:1` reads `done: true`. The stored body of the reader holds a read of `demo.grocery.item/done` and nothing of `demo.grocery/name`.

**What the presentation records for these steps** (*proposed*). Steps 1 to 3 produce the core form itself, so the core form folds back into a `do` without any record. What Bob wrote that it does not say is the written order of `:effect`, `:when` and `:name`, which goes with the layout. Steps 4 and 5 record a **use** each: which definition was referred to, its arguments in terms of the canonical parts, and which read or write it produced.

<figure class="dg">
<svg class="dg" viewBox="0 0 700 200" width="700" height="200" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Bob's rule as written on the left; on the right the four reads and writes it becomes in the design, each with the use that produced it">
<text class="title" x="10" y="18">as written</text>
<text class="title" x="470" y="18">what each part became</text>
<text class="small" x="10" y="44">(do {:effect #{(retract (?item :grocery/done false))</text>
<text class="small" x="109" y="64">(assert (?item :grocery/done true))}</text>
<text class="small" x="43" y="84">:when #{(?command :check-off/item ?item)</text>
<text class="small" x="109" y="104">(?item :grocery/item {:done false})}</text>
<text class="small" x="43" y="124">:name :grocery/check-off})</text>
<rect class="value" x="470" y="26" width="220" height="30" rx="3"/>
<text class="small value" x="478" y="39">W1 retract done = false</text>
<text class="small muted" x="478" y="51">via the claim grocery/done</text>
<rect class="value" x="470" y="62" width="220" height="30" rx="3"/>
<text class="small value" x="478" y="75">W0 assert done = true</text>
<text class="small muted" x="478" y="87">via the claim grocery/done</text>
<rect class="entity" x="470" y="98" width="220" height="30" rx="3"/>
<text class="small entity" x="478" y="111">P0 check-off/item = ?$0</text>
<text class="small muted" x="478" y="123">via the claim check-off/item</text>
<rect class="entity" x="470" y="134" width="220" height="30" rx="3"/>
<text class="small entity" x="478" y="147">P1 I/done = false</text>
<text class="small muted" x="478" y="159">via the concept grocery/item</text>
<line class="value" x1="366" y1="40" x2="468" y2="41"/>
<line class="value" x1="354" y1="60" x2="468" y2="77"/>
<line class="entity" x1="320" y1="80" x2="468" y2="113"/>
<line class="entity" x1="345" y1="100" x2="468" y2="149"/>
<text class="small muted" x="10" y="160">One use, one read or write. The do and effects rules</text>
<text class="small muted" x="10" y="176">only shape the form. I is the derived relation item.</text>
<text class="small muted" x="10" y="194">W: a write. P: a read. Numbers are canonical positions.</text>
</svg>
</figure>

## Resolving and inlining

A **reference** is the entity a name names. When Bob writes `:grocery/item`, he means a particular relation, and the reference is that relation's identity, not the word. Resolving replaces each name with its entity. Inlining then replaces each use with the typed read or write it stands for, so the stored form holds no name and no call:

- **A use of a claim** becomes its attribute with its type and cardinality. `:grocery/done` becomes `demo.grocery/done`, `boolean`, cardinality one.
- **A use of a concept** becomes a typed read of each member the use names, of the derived relation. `(?item :grocery/item {:done false})` becomes one read of `I/done`. What is fixed at the use is only the concept's **shape** there: which members it has, and their types and cardinalities, which follow from the claims its definition reads.

Before and after, for the `:when` of the rule (*proposed spelling*):

```clj
; before
#{(?command :check-off/item ?item)
  (?item :grocery/item {:done false})}

; after
#{(demo.grocery.check-off/item _ as: :entity cardinality: :one in: :control is: ?item)
  (I/done ?item as: :boolean cardinality: :one is: false)}
```

Each use gets one entry in the presentation. With `C`, `I` and `D` for the claim `:check-off/item`, the concept `:grocery/item` and the claim `:grocery/done` (*proposed*):

| use | refers to | arguments | produced |
|---|---|---|---|
| U0 | `C` | entity `_`, value `?$0` | P0 |
| U1 | `I` | `this` = `?$0`, `:done` = `false`, other members left out | P1 |
| U2 | `D` | entity `?$0`, value `true` | W0 |
| U2′ | `D` | entity `?$0`, value `false` | W1 |

Reading one member still needs the whole of `item`'s body to match. A derived relation's members are deduced together from each match of its body, so an item with a done flag and no name has no `I/done`. Run with the hand-written `item` above: `item:1` has a name and a done flag, `item:2` only a done flag, and a read of `demo.grocery.item/done` alone answers `item:1` only, while the stored `demo.grocery/done` answers both. So Bob's rule cannot check off an unnamed item, in the design as on the branch.

A reader that names two members of `item` meets the per-fact combination of alternatives. Run with a second, hand-written alternative that names an item by its tag and calls it done: for `item:3`, named `"Eggs"`, tagged `"breakfast"`, not done, a read of both members answers four rows, `("Eggs" false)`, `("Eggs" true)`, `("breakfast" false)` and `("breakfast" true)`. Two of them no alternative stated. Bob's rule names one member, so it does not meet this; the view, which names two, does.

On the branch the uses table has nothing to refer to. Concepts, like views and queries, are kept in the memory of the analyzer that read them, and a branch with only Bob's concepts on it stores no fact at all (*run*).

## The primitive forms

The canonical form has to be writable, so a definition can be shown fully expanded, and so a form copied from the screen can be applied again. The vocabulary is small. Every spelling below is **proposed**; each is taken from what the branch already prints where it can be.

**A typed read.** One fact, with its relation and how that relation is declared:

```clj
(demo.grocery/done ?$0 as: :boolean cardinality: :one is: false)
```

Fields: the attribute; the entity term; `is:`, the value term; `as:`, the value type; `cardinality:`, `:one` or `:many`; `in:`, the layer, when it is not the default. Optional: `(option ?x)` as the value term, for a read that also matches when the fact is absent. A term is a variable, `_`, or a typed constant. A read of a derived relation has the same fields. This is what `restore.rs` prints today, with `in:` and `option` added.

**A write.** A typed read in a word that says what happens to it:

```clj
(deduce  (I/done ?$0 as: :boolean cardinality: :one is: ?$1))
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

The engine's formulas are a fixed set (`src/formula/query.rs`).

**A negation.** One read that must not hold for a match:

```clj
(unless (demo.grocery/tag ?$0 as: :text cardinality: :many is: _))
```

The engine's negation holds one proposition (`Negation(pub Proposition)`, `negation.rs`), not a conjunction. A read of several members of one entity is one proposition, so `(unless (?i :grocery/item {:done false}))` is a negation of one read of two members, never two typed reads. Run with the hand-written `item`: `(unless (demo.grocery.item ?i name: _ done: false))` is stored as one negated premise with two attributes (339 bytes), and answers the item that is done and not the one that is not. So the vocabulary needs a read of several members of one entity, at least under `unless`.

**The two definition forms.** One for each kind of rule the engine runs. The kind comes first so that a reader decodes nothing twice:

```clj
(rule {:deduce #{write …} :when #{premise …}})              ; deductive: every write a deduce
(do   {:effect #{write …} :when #{premise …}})              ; inductive: every write an assert or retract
```

A `concept` and a `view` are the first; Bob's `do` is the second. The engine's stored body today already looks like this, apart from having one head. Bob's assert rule, decoded (*as the engine stores it today*, format 4, 395 bytes; laid out by hand, with the keys of each map in another order than dag-cbor keeps them):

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

Three things in it differ from the proposal. The head names its value by a variable, `~0`, and a last premise sets that variable to `true`; the proposed write holds `true` itself. Cardinality one is the default and so is not written. And the command's read has no layer, although the primitive rule of step 6 had one. The engine's wire form does carry a layer (`in`, `attribute/descriptor.rs`), and the notation writes it for a named layer; it leaves `:control` out on purpose (`compile.rs`: "A command's claims are the control layer's by the concept they are of, which is transient, not by `in:`"). A read with no layer reads every layer, so a rule reading `check-off/item` on the control layer and the same rule reading it with no layer are one rule, with one identity.

The hand-written `item` is stored as a deductive body of the same shape, `"deduce": {"with": {"~0": {"the": "demo.grocery.item/name", "cardinality": "many"}, "~1": {"the": "demo.grocery.item/done", "cardinality": "many"}}}`, over the two reads. A derived attribute carries no type, and is cardinality many, both in its definition and in a reader's read of it (*as the engine stores it today*).

**What is not a primitive.** A concept use, a claim's short name, a macro, a `query`, `...` and an open record, `distinct`, a comment, `:name` and `:description`. Each is inlined, expanded or set beside the definition in the presentation.

## Canonicalizing

Two authors who write the same rule with other variable names, or in another order, should store one rule. Canonicalizing makes that so. The engine does it today (`rust/dialog-query/src/rule/canonical.rs`): it renames every variable by a labelling that depends only on the rule's structure, and sorts the premises by their encoding under that labelling. `restore.rs` prints the result with `?$0`, `?$1` and on, in the order the labelling names them.

Before, the branch's primitive rule that asserts, in the order Bob wrote it (*as the expander prints it*, step 6). After, the same rule in canonical order (*as the engine stores it today*, printed by `restore.rs`, premises numbered in the stored order):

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

The scratch test decodes each body, compiles it again, and checks that it hashes to the entity it is stored under. Both do. Writing `?thing` in place of `?item` installs the same two entities. The hand-written reader of `demo.grocery.item/done` is `rule:HqTw5R…` and `rule:HfWW4c…`, with the read of the command first and the read of `done` second in its body.

In the design Bob's list is three definitions (*proposed*). `item`:

```clj
(rule {:deduce #{(deduce (I/name ?$0 as: :text cardinality: :one is: ?$1))
                 (deduce (I/done ?$0 as: :boolean cardinality: :one is: ?$2))}
       :when   #{(demo.grocery/name ?$0 as: :text cardinality: :one is: ?$1)
                 (demo.grocery/done ?$0 as: :boolean cardinality: :one is: ?$2)}})
```

`pending`, with `P` for its own relation:

```clj
(rule {:deduce #{(deduce (P/name ?$0 as: :text cardinality: :one is: ?$1))}
       :when   #{(I/done ?$0 as: :boolean cardinality: :one is: false)
                 (I/name ?$0 as: :text cardinality: :one is: ?$1)}})
```

And Bob's rule, one definition for the whole `do`: kind first, one body, then the writes:

```clj
(do {:effect #{(assert  (demo.grocery/done ?$0 as: :boolean cardinality: :one is: true))     ; W0
               (retract (demo.grocery/done ?$0 as: :boolean cardinality: :one is: false))}   ; W1
     :when   #{(demo.grocery.check-off/item _ as: :entity cardinality: :one in: :control is: ?$0) ; P0
               (I/done ?$0 as: :boolean cardinality: :one is: false)}})                      ; P1
```

Each identity would be `rule:` and the hash of the form's encoding. No code encodes these forms, so they have no hash to show. The writes are ordered by their encoding as the reads are, which puts `assert` before `retract` here; the reads are in the order the engine put the hand-written reader's.

The **presentation** for Bob's rule, in full (*proposed*):

```clj
{:of          rule:<the definition above>
 :word        :do                                   ; the head Bob wrote
 :comment     "Checking an item off marks it done."
 :names       {?$0 "?item"}
 :blanks      {[U0 :this] "?command"}                ; a variable the canonical form left blank
 :effect      [(use U2′ W1) (use U2 W0)]              ; written order of the writes
 :when        [(use U0 P0) (use U1 P1)]              ; written order of the premises
 :keys        [:effect :when :name]                  ; written order of the do's keys
 :uses        {U0  {:refers C :args {:this _ :is ?$0}                  :produced [P0]}
               U1  {:refers I :args {:this ?$0 :done false :open true} :produced [P1]
                    :shape {:done [:boolean :one]}}
               U2  {:refers D :args {:this ?$0 :is true}               :produced [W0]}
               U2′ {:refers D :args {:this ?$0 :is false}              :produced [W1]}}
 :macros      []}
```

The two orders are permutations of the canonical parts, written in terms of uses. A canonical part no use produced appears bare: `P3` rather than `(use … P3)`. Bob's rule calls no macro other than the core form's own, so `:macros` is empty. `:shape` keeps what the use took from `I`, so a later change to `I` can be told apart from no change.

You can check by hand that this gives back Bob's rule. `:when` is the use of `C`, then the use of `I`. `C` is the claim `:check-off/item`; its entity argument is `_`, which `:blanks` calls `?command`, and its value is `?$0`, which `:names` calls `?item`: `(?command :check-off/item ?item)`. `I` is the concept `:grocery/item`; the arguments `:done false` and `:open true` print `(?item :grocery/item {:done false})`. `I`'s shape today still has `done` as a boolean of cardinality one, so the read that use makes is P1, and the fold holds. The effects, retract first, are W1 and then W0, each a use of `D`. `:name` comes from the name of the rule, below, not from the presentation.

<figure class="dg">
<svg class="dg" viewBox="0 0 680 240" width="680" height="240" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="The written order on the left and the canonical order on the right, joined by lines that cross where the orders differ">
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
<text class="small" x="428" y="151">P0 check-off/item _ ?$0</text>
<rect class="hash" x="420" y="164" width="240" height="22" rx="3"/>
<text class="small" x="428" y="179">P1 I/done ?$0 false</text>
<line x1="260" y1="147" x2="420" y2="147"/>
<line x1="260" y1="175" x2="420" y2="175"/>
<text class="small muted" x="340" y="208" text-anchor="middle">?$0 is shown as ?item; the command's blank as ?command</text>
<text class="small muted" x="340" y="228" text-anchor="middle">Only the right side is hashed. The left side is rebuilt from it and the presentation.</text>
</svg>
</figure>

## What is stored

Every fact the branch writes for Bob's rule today, read back by the scratch test, and what 0.7 would write instead. `concept:HVm9…` is the engine's own name for a head that writes `demo.grocery/done` alone, made from its attributes.

| entity | attribute | value | |
|---|---|---|---|
| `rule:2tfuQf…` | `dialog.rule/source` | the body above, 395 bytes | today |
| `rule:2tfuQf…` | `dialog.rule/induces` | `concept:HVm9qVo9oHf1w88W5obPVmSgW4BhJRcDgcT45rtzjkBC` | today |
| `rule:2tfuQf…` | `dialog.rule/on` | `on:demo.grocery.check-off/item`, `on:demo.grocery/done`, `on:demo.grocery/name`, one fact each | today |
| `rule:2tfuQf…` | `syntax.meta/name` | `grocery/check-off:` | today |
| `rule:2tfuQf…` | `syntax.meta/description` | `"Checking an item off marks it done."` | today |
| `rule:BKPs6S…` | the same seven, its body 396 bytes | | today |
| `rule:GgDW6a…` (`item` by hand) | `dialog.rule/source` | a deductive body, 316 bytes | today |
| `rule:GgDW6a…` | `dialog.rule/derives` | `on:demo.grocery.item/name`, `on:demo.grocery.item/done` | today |
| `rule:GgDW6a…` | `dialog.rule/reads` | `on:demo.grocery/name`, `on:demo.grocery/done` | today |
| `rule:<Item>` | `dialog.rule/source`, `derives`, `reads` | as the hand-written one, with `I/name`, `I/done` | proposed |
| `rule:<Pending>` | `dialog.rule/source`, `derives`, `reads` | derives `P/name`; reads `I/name`, `I/done` | proposed |
| `rule:<Check>` | `dialog.rule/source` | the one definition, kind first | proposed |
| `rule:<Check>` | `dialog.rule/on` | `on:demo.grocery.check-off/item`, `on:I/done` | proposed |
| `rule:<Check>` | `dialog.rule/induces` | each relation it writes | proposed |
| `presentation:<Q>` | `dialog.presentation/of` | `rule:<Check>` | proposed |
| `presentation:<Q>` | `dialog.presentation/is` | the record above | proposed |
| `presentation:<Q>` | `dialog.presentation/refers` | `C`, `I`, `D`, one fact each | proposed |
| `binding:<S>` | `dialog.binding/source` | `presentation:<Q>` | proposed by the naming design |

`item` and `pending` each have a presentation and a binding of the same shape. `dialog.rule/on` is the index a commit probes to find the inductive rules its writes wake; with the hand-written `item`, Bob's reader gets `on:demo.grocery.item/done` and fires (*run*). A deductive rule gets `derives` and `reads` in place of `on` and `induces`. The `syntax.meta` facts are the branch's: the engine keeps `dialog.` for itself and refuses a document's write under it.

The last row is where naming plugs in. The naming design (`design/stored-definitions/design-binding.md`) keys a **binding** by the hash of a signature (the name, the kind, the parameter names, the head's constants) and has it point at one source. Read with this chapter's design, the source is a presentation, and the presentation points at the definition. That a binding points at a presentation is that design's opinion, not a decision. A concept's binding has to lead to `I` as well, and that is where the naming design has a gap, below.

## Showing it back

Showing a definition is a procedure over the stored facts (*proposed*):

1. Read the definition's body and decode it.
2. Choose a presentation: the one the binding being shown points at, or, with no binding, any presentation of the definition. With none, go to step 7.
3. For each use, check it against what it refers to now: for a claim, its attribute, type and cardinality; for a concept, that the members the use named still have the shape recorded. If so, fold the part it produced into the use. Otherwise leave the part unfolded and mark the use as changed.
4. Put the parts and folds in the presentation's two orders. Any canonical part neither order names goes at the end, in canonical order.
5. Print each variable by its name in `:names` or `:blanks`, and any other as `?$N`.
6. Print each reference with the name its entity has now: the name of a binding that points at it, in the reader's scope. Then resolve the printed name again in that scope; if it gives another entity (Bob's `:grocery/item` was renamed, and someone else's took the name), print a qualified name, or the entity itself.
7. With no presentation, print the canonical form as it is, every part unfolded, with `?$N` names.
8. Put the comment above it, and the definition's word (`do`, `concept`, `view`) at its head.

Run by hand on Bob's rule, step 3 folds P0 into U0, P1 into U1, W0 and W1 into U2 and U2′. Step 4 orders the writes W1, W0 and the premises U0, U1. Step 5 names `?$0` `?item` and the blank `?command`. Step 6 prints `C` as `:check-off/item`, `I` as `:grocery/item`, `D` as `:grocery/done`, and the binding gives `:name :grocery/check-off`. The result is what Bob wrote, laid out by the printer.

The same definition can be shown at three depths. Fully folded, as above:

```clj
(do {:effect #{(retract (?item :grocery/done false))
               (assert  (?item :grocery/done true))}
     :when   #{(?command :check-off/item ?item)
               (?item :grocery/item {:done false})}
     :name   :grocery/check-off})
```

With the use of `item` unfolded to the read it made. What `item` itself reads is not in Bob's rule; it is in `item`'s definitions, which a reader reaches by going to them:

```clj
(do {:effect #{(retract (?item :grocery/done false))
               (assert  (?item :grocery/done true))}
     :when   #{(?command :check-off/item ?item)
               (I/done ?item as: :boolean cardinality: :one is: false)}})
```

Fully primitive, every use unfolded, with names kept:

```clj
(do {:effect #{(retract (demo.grocery/done ?item as: :boolean cardinality: :one is: false))
               (assert  (demo.grocery/done ?item as: :boolean cardinality: :one is: true))}
     :when   #{(demo.grocery.check-off/item _ as: :entity cardinality: :one in: :control is: ?item)
               (I/done ?item as: :boolean cardinality: :one is: false)}})
```

The maintainer wants this projection to live in the engine, so that an editor, a search box and an inspector all show the same thing. A proposed shape for it, as a formula a query can call and as a method:

```clj
(definition/shown ?rule presentation: ?presentation depth: :folded is: ?form)
```

It takes a definition's entity, a presentation's entity or nothing, and a depth (`:folded`, `:primitive`, or a set of uses to unfold). It reads the names of the moment from the branch it runs on. It gives a form, as a tree a client prints, and beside it a list of what it could not do: each use whose check failed, each reference with no name, and whether a presentation was used at all. A missing presentation gives the canonical form; a failed check gives that use unfolded and listed. It never gives text that the definition does not mean.

## Renames

Five renames, each with what the branch does today (run in the scratch test, each on a fresh branch) and what the design would do.

**(a) A variable of the rule**, `?item` to `?thing`. Today: the two rule entities and every fact on them are unchanged, since a variable's name is in no stored fact. Proposed: a new presentation whose `:names` says `{?$0 "?thing"}`, and the binding moves to it. The definition does not change.

**(b) The concept** `:grocery/item` to `:grocery/entry`. Today, with `concept` as a macro, the rule entities are unchanged, since nothing on the branch ever said `item`. With `item` written by hand as a derived relation, renaming `demo.grocery.item` to `demo.grocery.entry` stores three new entities, `rule:2npcYK…` for `item` and `rule:AYDzv1…` and `rule:GNdJVi…` for Bob's rule: the reader's body holds the attribute. Proposed: the concept's binding is written under the new signature and the old one retracted; no presentation changes, since they hold `I`. Whether any definition changes depends on what `I` is made of. If it is made from the name, every reader of `item` gets a new identity, as in the run. The figure assumes it is not.

**(c) The rule**, `:grocery/check-off` to `:grocery/tick`. Today: the entities are unchanged, and `syntax.meta/name` on each now says `grocery/tick:`. Installed on the branch that already held the rule, the new name replaces the old on both entities, because the name is one fact on the rule, and a rule is shared by everything that spells it the same way. Proposed: a new binding under the new name, pointing at the same presentation; the old one retracted. The name is no longer on the definition.

**(d) The view** `:grocery/row`. Today: there is nothing to rename. The branch stores no fact for a view or a query; the scratch test installs the view alone and reads nothing back. Proposed: the same as (b), with the same dependence on what a derived relation's identity is made of.

<figure class="dg">
<svg class="dg" viewBox="0 0 680 250" width="680" height="250" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Renaming item to entry retracts one binding and asserts another; the presentation and the rule are the same before and after, if the derived relation's identity is not made from its name">
<defs><marker id="ren-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<text class="title" x="20" y="20">before</text>
<text class="title" x="360" y="20">after</text>
<rect class="attribute" x="20" y="34" width="300" height="40" rx="4"/>
<text class="small" x="30" y="50">binding:&lt;grocery/item …&gt;</text>
<text class="small muted" x="30" y="66">points at the relation I</text>
<rect class="ghost" x="360" y="34" width="300" height="40" rx="4"/>
<text class="small muted" x="370" y="50">binding:&lt;grocery/item …&gt; retracted</text>
<rect class="critical" x="360" y="80" width="300" height="34" rx="4"/>
<text class="small critical" x="370" y="96">binding:&lt;grocery/entry …&gt; asserted</text>
<text class="small muted" x="370" y="109">points at the relation I</text>
<rect x="20" y="130" width="300" height="34" rx="4"/>
<text class="small" x="30" y="146">presentation of Bob's rule</text>
<text class="small muted" x="30" y="159">use U1 refers to I, not to a name</text>
<rect x="360" y="130" width="300" height="34" rx="4"/>
<text class="small" x="370" y="146">the same presentation</text>
<text class="small muted" x="370" y="159">use U1 refers to I</text>
<rect class="hash" x="20" y="176" width="300" height="28" rx="4"/>
<text class="small" x="30" y="194">rule:&lt;Check&gt;, reads I/done</text>
<rect class="hash" x="360" y="176" width="300" height="28" rx="4"/>
<text class="small" x="370" y="194">rule:&lt;Check&gt;, unchanged</text>
<text class="small" x="20" y="226">shown: (?item :grocery/item {:done false})</text>
<text class="small" x="360" y="226">shown: (?item :grocery/entry {:done false})</text>
<line class="dashed" x1="330" y1="54" x2="356" y2="54"/>
<line x1="330" y1="97" x2="356" y2="97" marker-end="url(#ren-arrow)"/>
<text class="small muted" x="340" y="244" text-anchor="middle">Holds only if I is not made from the name. That is not decided.</text>
</svg>
</figure>

**(e) The relation `demo.grocery/done`.** This one is not like the others. Today, writing the same rule over `demo.grocery/picked` stores two other entities, `rule:2v3CrT…` and `rule:8Pre2y…`, and its head concept is another, `concept:He1ZAU…`. The attribute is in the body, so it is in the identity, and the rule is a different rule. That is right: a rule that reads another relation means something else.

The attribute is also in the key of every fact of it (see [Keys](./keys.md)). Renaming it does not touch a name beside the data; it touches the data. Two different things are both called renaming here:

- **The short name**, `:grocery/done` to `:grocery/picked`, with `:the` still `:demo.grocery/done`. This is a rename like (b). The claim's binding moves, every presentation shows the new short name, and no rule and no fact changes.
- **The attribute**, `:the :demo.grocery/done` to `:the :demo.grocery/picked`. This has no answer in the design. The options are: write every fact again under the new attribute, and every rule that reads it again with a new identity, as a migration; or let the new attribute be a second name for the old one, which makes the attribute in a key something other than the relation's identity and touches every index and every replica that reads one; or refuse it, and say that `:the` is chosen once. Nothing is decided.

## Finding things

Both questions an editor asks are fact reads, read from the other end.

**Go to definition.** A click on `:grocery/item` in Bob's rule lands on a use, U1, which refers to `I`. The definitions of `I` are the deductive rules that derive its members, and the engine already indexes those: `dialog.rule/derives` by value `on:I/done` gives every alternative of `item`, whoever wrote it. Run with the hand-written `item`, `on:demo.grocery.item/done` gives `rule:GgDW6a…`. Each is shown by the same projection, through its own presentation.

**Find uses.** Every presentation that uses `I` has a `dialog.presentation/refers` fact with value `I`, and every fact is indexed by its value, so finding the uses of `item` is one range read. Every rule that reads a relation, stored or derived, is also found today by `dialog.rule/on` and `dialog.rule/reads` with the relation's `on:` entity.

**A quarantined rule.** When a loop of rules has to be broken, the engine sets one rule aside and names it in `dialog.rule/quarantined` and `dialog.rule/error`, with the concept whose loop it closed. To show the rule with the offending part marked, the projection needs a canonical position: the premise that reads that relation. With it, the presentation gives the use that produced the premise and its place in the written order. If `item` were later defined to depend on something Bob's rule derives, P1 reads `I/done`, U1 produced P1, so the mark goes on `(?item :grocery/item {:done false})`. Today the error names a concept, not a premise, and a rule may read a relation in more than one premise. Which premise to mark is then a choice the projection makes, not something it is told.

## Alternatives and conflicts

Two definitions of one concept are **alternatives**: each adds what it derives, and nothing chooses between them. They combine a fact at a time, not a row at a time. Run on Bob's list above: two alternatives of `item` that disagree on both members of `item:3` read back as four rows. The same was measured earlier on main at `11a13275` (`design/stored-definitions/evidence-load-cost.md`), on a two-field `card`.

Two rules concluding different values for one fact of cardinality one are both kept, and a read elects the winner by the same rule that settles two replicas writing at once. In that measurement, when both rule facts came in one commit, the hash of the value decided, so `"A"` won whichever rule was installed first. When they came in separate commits, the newer fact's value won. Retracting the winning rule brought the other value back, and a subscription reported it as a change. Deleting the only rule that derives a relation leaves every reader of the relation valid, with no rows.

## What does not work yet, and what might not work

This section is the reason the chapter was written before the code. Each item gives a verdict: works, works with a cost, does not work, or unknown.

**What identifies a derived relation.** Bob's rule reads `I/done`, so `I` is in the rule's body and in its identity, and in the identity of every reader of `item`. Three properties are wanted of `I`: alternatives, written apart and on other replicas, must share it; it must not change when `item` is renamed, or "names are not in the canonical form" is false for every reader of a concept; and two unrelated concepts must not share it by accident. The design notes do not say what `I` is:

- The naming design identifies a concept by its body, without its labels. `design-binding.md`, lines 5–8: "Labels are not in the definition (maintainer, 2026-12-02: labels are naming). `(todo ?t title: ?x done: ?d)` and `(task ?e name: ?n finished: ?f)` are one definition whose head is `(@ ?v2 #0: ?v0 #1: ?v1)`". That was written before alternatives were decided (2026-12-04), and a body cannot identify a relation whose definitions have different bodies.
- `stored-definitions.md`, decision wanted 5: "Whether a concept's `definition:` should be the engine's `concept:` entity. The engine already names a concept by its attributes". For a derived relation the attributes are what has to be named, so that does not answer it.
- `journal.md`, 2026-12-05: "**Open after C.** Where a derived relation's attribute comes from. A `claim` says `:the`; a `concept` has no place for it yet." `phases.md`: "a derived relation needs its `:the` said somewhere, by a `claim` of its own or by `concept` making one".

The branch today makes the attribute from names. A relation derived under a concept is `dialog.n.c.<hash>/<field>`, the hash taken of the concept's name and the field's name (`syntax.rs`, `derived`); run, `item/named` and `item/titled` derive into two different attributes. A query's relation is `dialog.n.report.q<hash of its site>`. A rule written with a domain, as the hand-written `item` is, derives the attribute as written, and renaming it gave every reader a new identity (run, rename (b)). The options, with an independent reviewer's case against each (checked against the notes and code where cited, otherwise argued, not run):

| `I` is | alternatives share it | survives a rename | what it breaks |
|---|---|---|---|
| made from the concept's name and labels (the branch) | yes, if written under one name | no | the name is in every reader's identity, against "labels are naming"; every rename of a concept is (e) for all its readers |
| members by position, no labels | yes | yes | canonical sort orders the members of each alternative by its own body, so two alternatives can put `done` and `name` in other positions and a reader gets them crossed |
| the hash of a body | no | yes | alternatives |
| an entity minted when first defined, found by name | only if the second author resolved the name to it | yes | two replicas defining it at once mint two relations that never meet; the binding's election hides one |
| a `:the` per member, with its type and cardinality, stated as a claim states them | yes | yes, for the short name | Bob's source has to say `:the`; two authors choosing one `:the` by accident become alternatives of each other |

Only the last survives the three properties. It also settles a second problem. A concept states no type, so the `as:` and `cardinality:` of a reader's read of `I/done` come from whichever definitions of `I` the replica compiling the reader holds. Two replicas compiling one reader's text with different alternatives in hand would store two readers with two identities. A member declared like a claim gives every replica one shape. Verdict: **does not work until decided**; the reviewer's case and this chapter's point to a declared `:the` per member.

**The branch implements `concept` as a macro; the design does not.** On the branch a use of `item` is replaced by `item`'s body. The run shows why the design does not do this: after `item` was given a third member and Bob's rule written again, the branch held four rules, all named `:grocery/check-off`. The two old ones check off any item with a name; the two new ones also need a tag; both pairs fire. The redefinition also refused `pending`, written `(item ?i name: ?n done: false)` with every field named. Under the design a redefinition is a new alternative or a replaced definition of `I`, and readers are untouched. Verdict: **works in the design**; the cost is that the branch's `concept`, and everything written against it, changes.

**What an old reader does when a concept's shape changes.** What is early-bound at a use is only the shape it read. Bob's rule reads `I/done` as a boolean of cardinality one.

- *A member added*: Bob's rule is untouched and still reads `I/done`.
- *A member removed* (no definition derives `I/done` any more): the rule matches nothing and never fires. No error is raised; the run of a deleted deriving rule gave no rows and no error. A silent rule needs a warning somewhere; none is designed.
- *A member's type or cardinality changes*: unknown. Today a derived attribute carries no type at all, in its definition or in a reader (run: `"cardinality": "many"` and no `as`), so the engine would compare `false` with whatever is derived, and no reader elects among derived values. The journal notes both as not checked.

The projection's check of a concept use (step 3 of showing it back) is only as good as a shape to compare with. While the shape is inferred from whatever alternatives a replica holds, and the stored read holds no type, the check compares nothing with nothing: it is vacuous, and drift of type or cardinality goes unseen on screen. A declared member makes it a real check. Verdict: **works with a cost** for added and removed members; **unknown** for type and cardinality.

**A view's later definition does not replace the earlier.** The source-map design says "a view has one definition for a name and display, the later replacing". A stored deductive rule is never recompiled, so when a view is defined again both the old and the new rule stay and both deduce the row's markup. On a member of cardinality one the read then elects between the two by the hash of the value, as measured for two rules in `evidence-load-cost.md`; for views it was not run. "Later replaces" needs either the old rule retracted when the name is bound again, or an attribute per definition, with the binding saying which one a reader reads. Verdict: **does not work as written**.

**Retracting a shared definition stops every author's.** A definition is addressed by its content, so two authors who write one rule share it. `evidence-2026-12-05.md` §1: "Retracting one `do`'s rules stops the other's effect. Run." With presentations, each author has their own presentation of one definition, and nothing says who may retract the definition, or whether retracting a presentation should retract it once the last one goes. Verdict: **does not work**; it needs a rule of ownership the presentation design does not have.

**A fold needs its macro later.** Folding a macro call checks the call by expanding it again. On the branch macros are not stored: they live in the prelude compiled into the crate, or in a document. When the prelude changes between releases, old folds no longer verify and are shown unfolded. That is safe, and a library's own sugar disappears from every rule written with it after an upgrade that touched it. Storing macros was decided on 2026-12-03 and is not designed. Verdict: **works with a cost**.

**Some parts of a body are hashes.** The domain and labels of an `(:id …)` are hashed into the body. They are part of what the rule means, so they cannot move to the presentation; the presentation can hold them as written and the projection check them by hashing again. `restore.rs` refuses a body with an `(:id …)`. Verdict: **does not work today**; the fix is known.

**Alternatives combine a fact at a time.** Decided, and run above: four rows for `item:3`, two of which no alternative stated. Bob's rule reads one member and does not meet it; the view reads two and does. Verdict: **works with a cost**, on every reader of two or more members.

**One body with many writes.** For a deductive definition of one subject, the engine already has it: `heads()` (`rule/deductive/head.rs`) splits a rule into one head per attribute, each keeps its source rule as `Origin` (`rule/deductive.rs`), and `Memo` (`recall.rs`) keeps the body's rows per rule, under a free or a bound `this`, so the heads share one evaluation. The hand-written `item` is stored as one body with two `deduce` writes (run). Several subjects are not given: `this` is special in `canonical.rs` ("`this` is the entity slot of every head triple and stays `this`"), and `Memo` is keyed by it. An inductive rule has one head of one entity and one polarity (`rule/inductive.rs`), and commit-time induction emits each rule's head by that polarity (`transaction/induce.rs`), so Bob's `do` would need a subject and a polarity per write. A separate gap: a rule reading an attribute directly, not through a concept, gets no trigger entry and does not fire (`evidence-2026-12-05.md` §4, run there); the coordinator cites it as issue #965, fixed in pull request #968, still open (not checked here, the network was refused). Verdict: **works** for deductive one-subject; **works with a cost** for inductive and several subjects: a new body format and a breaking change to every stored rule.

**Views.** With `concept` as `deduce`, a view is a `deduce` of one member whose value is markup (`core.md`). A view of one row works: the engine builds composite values from a pattern of maps and lists (`Pattern::build`, `pattern.rs`), and an attribute may hold a record. A view of a list does not: `core.md` item 3 has the list collected with `(distinct ?todo)` and placed with `... ?todo`, and "What `=` does with markup, and the order `...` places things in, are the engine's and not a macro's". The engine's `Aggregator::Distinct` is `#[serde(skip_deserializing)]` (`reduce.rs`: "Never spelled in a rule's `reduce`: only a folding query gives it"), so no stored rule can hold it; its list is in the order of the values' identities, not an order for display; and a reducing rule groups by the entity alone. On the branch views are compiled in memory and never stored (run). Verdict: one row **works**; repeats **block** until a stored rule can collect, in an order it states.

**The election can be explained only by its rule.** When two rules derive a value of cardinality one, the winner is decided by the hash of the value. Every replica agrees, but no user will guess it, and the loser is never stored. `dialog.rule/derives` finds the rules to evaluate one by one. Verdict: **works with a cost**: an "explain this value" view, not designed.

**Presentations are synced data.** Alice and Bob rename `?item` offline, to `?it` and `?thing`: two presentations, two bindings under one signature, one elected, the other presentation referred to by nothing. A presentation whose definition was retracted points at nothing. Today two `do`s that canonicalize to one rule share its `syntax.meta/name`, and the later write replaces the earlier (run in (c)). Verdict: **works with a cost**: presentations reached through a binding, and a sweep that does not exist.

**Presentations point at canonical positions.** `:effect`, `:when` and `:produced` name parts as P0, W1, and those numbers are the canonical order. Any change to how variables are labelled or parts are sorted changes every definition's identity (`Branch::upgrade_rules` is the path) and also rewrites every presentation and moves every binding. Naming each part by the hash of its own encoding in place of its position would survive a change of order, though not of encoding. Separately, the labelling in `canonical.rs` searches at most 1024 leaves, and beyond that two spellings of one large symmetric rule can store two rules. Verdict: **works with a cost**.

**Identity is not checked on pull.** The proposal stops recomputing a body's hash at load (66 µs against about 195 µs a body) and checks it on the way in. Today only a commit refuses a bad body, and only one written as a plain fact: `rules/error.rs`, line 187, "A body that arrives from elsewhere is not written through a commit, and is not refused: it is inert where it is read." Load is where a mismatch is caught today (`forged`), and that check is also what holds a stored body to being canonical. Dropping it needs a check built on every other way in: install through the API; a commit of a `dialog.rule/source` fact; an inductive head that writes a body; pull and merge; layers read in place; blocks fetched lazily; `upgrade_rules`; a `dialog.rule/source` that is itself deduced. Verdict: **does not work** until each has a check and a test.

**What the primitive forms can say.** Negation: the engine's holds one proposition, and a read of several members of one entity is one (run, under the primitive forms); a negated conjunction of separate reads is not expressible, so "everything is decomposed down to typed reads" stops at `unless`. `restore.rs` refuses to print any `unless` back. Layers: the notation leaves `:control` out of the body on purpose, so a control read and a read of every layer share an identity; a named layer is kept. Optional reads, keyed collections and formulas other than `==`: the engine holds them; `restore.rs` refuses them. Verdict: reads, writes, formulas and negation of one read **work**; optional reads and collections **unknown**.

**What does not come back.** Compared by hand with Bob's text, the fully folded projection (*proposed*; nothing prints it yet) loses the line breaks, the alignment and the two spaces after `assert`, which are layout. `?command` comes back only because `:blanks` records it; `restore.rs` prints `_` today. A comment inside the form is lost. `:name` is printed from the binding, so a rule shown without one has no `:name` line. Verdict: **works**, for what it promises.

| wart | severity | what would settle it |
|---|---|---|
| what identifies a derived relation (`I`) | blocks | a decision; the options point to a declared `:the` per member, with type and cardinality |
| a view with repeats: `Distinct` cannot be stored in a rule, has no display order, groups by entity only | blocks | an engine design for collecting in a stored rule, in a stated order |
| a view's later definition does not replace the earlier | blocks views | retraction at rebind, or an attribute per definition |
| identity is not checked on pull, and the load check is what keeps a body canonical | blocks dropping the load check | a check and a test on each path a body arrives by |
| retracting a shared definition stops every author's | does not work | a rule of who may retract a definition |
| inductive bodies and several subjects need a write each with its subject and polarity | costs | the new body format, one breaking change |
| the branch's `concept` is a macro and must become a derived relation | costs | rewriting `concept` over `deduce` |
| a reader's type and cardinality come from the alternatives one replica holds; the fold check is vacuous | costs / unknown | declared members; a warning for reads nobody derives |
| negation holds one read, not a conjunction | costs | a multi-member read in the primitive forms |
| presentations point at canonical positions | costs | parts named by the hash of their encoding |
| per-fact combination of alternatives gives rows no alternative stated | costs | a decision on records with identity |
| folds need stored macros | costs | the macro storage design |
| `(:id …)` labels are hashes in the body | costs | labels in the presentation, checked by hashing |
| the election picks by hash of the value | costs | an "explain this value" view |
| several presentations, concurrent renames, orphans | costs | presentations reached through bindings; a sweep |
| a printed name may resolve to another entity | costs | resolve each printed name again; qualify when it differs |
| `:control` is not in the body, so a control read shares an identity with a read of every layer | unknown | a decision on whether the layer of a command's read is part of its meaning |
| optional reads and collections in the primitive forms | unknown | a test of each through the engine's body |
| the attribute of a stored relation, or a member's name, cannot be renamed | unknown | the naming design's answer |
| canonical labelling is spelling-dependent past 1024 leaves | cosmetic | a test with a large symmetric rule |
| layout and inner comments are not recovered | cosmetic | none needed; it is the stated cost |

## An option set aside: storing the written tree

The maintainer set aside one approach on 2026-12-05 (`design-source-map.md`, approach C: "The written form as its own entity, and a map from it to the rules"), in favour of the canonical form and a presentation. The reviewer's points above give a reason to weigh a version of it again, so it is stated here for him to decide, not as the design.

Store, beside the canonical form, the tree as resolved and before expansion: Bob's `do` as he wrote it, every name replaced by the entity it resolved to, variables by name. Show it only if compiling it again, against the definitions of the moment, gives the same identity; otherwise show the canonical form, marked as stale.

What it buys: one check in place of a check per use, and the check is exact, so the vacuous concept check and the printed-name problem go with it; nothing depends on canonical positions, so a change of canonical order leaves it valid as long as compiling it again still agrees; macro calls, `:blanks`, written order and the open record come back as written, with no `:uses`, `:effect` or `:when`. What it costs: storage about the size of the written form (the presentation is smaller); stored macros, as folds need too; compiling the tree on every show, where the presentation folds without expanding; and when anything it refers to changes shape, the whole form is shown as stale, where the presentation unfolds one use and keeps the rest. Two authors who write one rule keep two trees, as they keep two presentations. The maintainer's words leave room for it: "If I had to compromise I'd probably compromise on closeness to written form."

## Spellings and choices made in this chapter that the maintainer has not decided

1. Bob's source in the relation notation: `claim`, `(?s :relation value)`, `concept` with a record head and no `:the`, `view (… {:html …})`, and a plain control-layer claim for the command in place of `:invoke!`.
2. `I/member` as the spelling of a derived relation's member attribute, with `I` left open, and the leaning toward a declared `:the` per member with type and cardinality.
3. The typed read `(attribute entity as: type cardinality: c in: layer is: value)`, taken from `restore.rs`, with `in:` and `(option ?x)` added, and the same fields for a derived read.
4. The write words `deduce`, `assert`, `retract` wrapping a typed read.
5. Formulas spelled by their operator with named parts, `(== ?x is: v)`, and `(unless …)` of one read, which may name several members of one entity.
6. The two definition forms: `(rule {:deduce #{…} :when #{…}})` for deductive and `(do {:effect #{…} :when #{…}})` for inductive. `rule` replaces the branch's primitive of the same name.
7. Writes ordered by their encoding, like premises.
8. The presentation's fields: `:of`, `:word`, `:comment`, `:names`, `:blanks`, `:effect`, `:when`, `:keys`, `:uses` (`:refers`, `:args`, `:produced`, `:shape`), `:macros`, and orders written in terms of uses.
9. Entities and attributes: `presentation:<hash>`, `dialog.presentation/of`, `dialog.presentation/is`, `dialog.presentation/refers`.
10. A binding pointing at a presentation, reading the naming design's "source" as this chapter's presentation.
11. The projection's eight steps, its check of a concept use by shape, resolving each printed name again, and printing a reference with no name as its entity.
12. The formula `(definition/shown ?rule presentation: ?p depth: … is: ?form)` and what it reports beside the form.
13. Rename of a variable as a new presentation, not an edit of one.
14. A mark on a quarantined rule chosen by the projection when the relation is read in more than one premise.
15. A presentation over the canonical form, against the written tree stored beside it and checked by compiling it again (the option set aside above).
16. How a view's new definition retires the old: a retraction at rebind, or an attribute per definition.

<div class="aside">

**Implementations.** The notation is [`dialog-notation`](https://github.com/dialog-db/dialog-db/tree/main/rust/dialog-notation): reading in `src/parse.rs` and `src/written.rs`, the printer in `src/print.rs`, expansion in `src/expand.rs` with the prelude in `src/prelude.clj`, the split of a `do` in `src/expand/effects.rs`, derived attribute names in `src/syntax.rs`, and reading stored rules back in `src/restore.rs`, all on the branch `feat/notation-stored-do`. The canonical spelling and identity of a rule are `rust/dialog-query/src/rule/canonical.rs` and `rule/reference.rs`, the stored body `rule/body.rs`, the index facts `rule/statement.rs`, and commit-time firing `dialog-repository/src/repository/branch/transaction/induce.rs`. The design is in `design/stored-definitions/` and `design/relations/` on the branch `design/stored-definitions`.

</div>
