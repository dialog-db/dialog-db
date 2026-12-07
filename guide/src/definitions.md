# Definitions

The [Queries](./queries.md) chapter ended with rules: Bob's phone pulls a rule Alice wrote, and his queries start using it. A rule there was a Rust value. This chapter is about rules, and the other things an app defines, written as text in Dialog's notation.

A **definition** is a claim, a concept, a rule or a view. An author writes it in a short form that reads well. Dialog stores something much plainer, which says exactly what is read and what is written. Between the two lie a few steps, and each step takes one form in and gives one form out. This chapter follows one definition down through all of them, and back up.

## Bob's list

Here is everything Bob writes for his grocery list:

```clj
(claim (entity :grocery/name text)
  {:the :demo.grocery/name :cardinality :one})
(claim (entity :grocery/done boolean)
  {:the :demo.grocery/done :cardinality :one})
(command (:grocery/toggle {:item entity})
  {:the :demo.grocery/toggle})
(claim (entity :grocery/item {:name text :done boolean})
  {:the :demo.grocery/item :cardinality :many})
(claim (entity :grocery/row {:html any})
  {:the :demo.grocery/row :cardinality :many})

; Something on the list.
(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))

; Toggling an item flips whether it is done.
(assert (?item :grocery/done ?flipped)
  :name :grocery/flip

  (?invocation :grocery/toggle {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped))

; An item as a line of the list.
(view (?item :grocery/row {:html ?view})
  (?item :grocery/item {:name ?name :done ?done})
  (?view = [:li
             [:input {:type "checkbox" :checked ?done
                      :onchange (:grocery/toggle {:item ?item})}]
             ?name]))
```

A **claim** gives a relation a short name. `:grocery/done` is a short name for the relation `demo.grocery/done`, whose subject is an entity and whose value is a boolean, with cardinality one. The rest of the document says `:grocery/done` and never spells the relation again.

The third form declares a **command**: something an app sends to make a change, which wakes rules and is not kept. `command` names the command and the record it carries, its **payload**. It is a claim like the others, whose facts live in the `:control` layer, and the subject of each is derived from what it says.

The last two claims declare relations that rules derive. The **concept** `item` reads an item's name and done flag and derives one record holding both. The **view** `row` reads that record and derives a line of markup, a checkbox whose `:onchange` sends the toggle command for its item.

The **rule** in the middle does the work. When a toggle arrives for an item, it reads whether the item is done, and asserts the opposite.

## The way down

The toggle rule goes through four steps on its way into the store, and one more on its way back out:

<figure class="dg">
<svg class="dg" viewBox="0 0 730 150" width="730" height="150" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Text is read into a written form, expanded to an induce in short names, resolved to fact patterns, and compiled to a stored rule; showing it back gives the text again">
<defs><marker id="def-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<rect x="10" y="40" width="110" height="36" rx="4"/>
<text x="65" y="63" text-anchor="middle">text</text>
<rect class="attribute" x="160" y="40" width="110" height="36" rx="4"/>
<text x="215" y="63" text-anchor="middle">(assert …)</text>
<rect class="attribute" x="310" y="40" width="110" height="36" rx="4"/>
<text x="365" y="63" text-anchor="middle">(induce …)</text>
<rect class="value" x="460" y="40" width="110" height="36" rx="4"/>
<text x="515" y="63" text-anchor="middle">(induce …)</text>
<rect class="hash" x="610" y="40" width="110" height="36" rx="4"/>
<text x="665" y="63" text-anchor="middle">rule:‹hash›</text>
<line x1="120" y1="58" x2="158" y2="58" marker-end="url(#def-arrow)"/>
<line x1="270" y1="58" x2="308" y2="58" marker-end="url(#def-arrow)"/>
<line x1="420" y1="58" x2="458" y2="58" marker-end="url(#def-arrow)"/>
<line x1="570" y1="58" x2="608" y2="58" marker-end="url(#def-arrow)"/>
<text class="label small" x="140" y="30" text-anchor="middle">read</text>
<text class="label small" x="290" y="30" text-anchor="middle">expand</text>
<text class="label small" x="440" y="30" text-anchor="middle">resolve</text>
<text class="label small" x="590" y="30" text-anchor="middle">compile</text>
<text class="small muted" x="65" y="92" text-anchor="middle">what Bob typed</text>
<text class="small muted" x="215" y="92" text-anchor="middle">a written form</text>
<text class="small muted" x="365" y="92" text-anchor="middle">in short names</text>
<text class="small muted" x="515" y="92" text-anchor="middle">in fact patterns</text>
<text class="small muted" x="665" y="92" text-anchor="middle">+ source map</text>
<polyline points="714,76 714,122 16,122 16,78" marker-end="url(#def-arrow)"/>
<text class="label small" x="365" y="140" text-anchor="middle">show back</text>
</svg>
</figure>

**Reading** turns text into a form. **Expanding** rewrites the written form into one of the two forms Dialog stores rules as, still in short names. **Resolving** replaces each short name with what its claim says. **Compiling** gives the rule its canonical spelling and its identity, and keeps aside what that spelling lost. **Showing back** puts it all together again.

Each step below states what it does, then shows the form going **in** and the form coming **out**. The Out of each step is the In of the next.

## Reading

Reading parses the text into forms. A comment directly above a form is that form's description, so reading moves it into the form, as `:description`, right after the head.

**In:**

```clj
; Toggling an item flips whether it is done.
(assert (?item :grocery/done ?flipped)
  :name :grocery/flip

  (?invocation :grocery/toggle {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped))
```

**Out:**

```clj
(assert (?item :grocery/done ?flipped)
  :description "Toggling an item flips whether it is done."
  :name :grocery/flip
  (?invocation :grocery/toggle {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped))
```

The layout is gone. What is left is data: lists, keywords and variables that later steps can take apart.

## Expanding

Dialog stores two kinds of rule. A **deductive** rule, `deduce`, concludes facts that hold for as long as its premises hold, and are never written down. An **inductive** rule, `induce`, writes: when its premises come to hold, it asserts and retracts facts in a commit. Each has a set `:when` of premises that must hold, and a set `:assert` of facts it concludes or writes.

`assert`, `concept` and `view` are written forms. Each is rewritten into `deduce` or `induce` by a **rule about syntax**, which is written in the notation too. Here is the one for `assert`:

```clj
(deduce {:when   #{(expand (assert ?head ... {?key ?value} ... ?premise))
                   (:fact ?head)}
         :assert #{(syntax (induce {:when   #{... ?premise}
                                    :assert #{?head}
                                    ... {?key ?value}}))}
         :name   :assert})
```

It matches an `assert` whose head is a fact. `... {?key ?value}` takes the keyword pairs after the head, and `... ?premise` takes everything after them. The conclusion is the `induce` that puts the premises in `:when`, the head in `:assert`, and the pairs beside them.

**In:**

```clj
(assert (?item :grocery/done ?flipped)
  :description "Toggling an item flips whether it is done."
  :name :grocery/flip
  (?invocation :grocery/toggle {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped))
```

**Out:**

```clj
(induce
  {:when        #{(?invocation :grocery/toggle {:item ?item})
                  (?item :grocery/item {:done ?done})
                  (?done boolean/not ?flipped)}
   :assert      #{(?item :grocery/done ?flipped)}
   :name        :grocery/flip
   :description "Toggling an item flips whether it is done."})
```

Expanding repeats until no rule about syntax applies. For the toggle, one step is enough.

## Resolving

The `induce` still says `:grocery/item` and `:grocery/done`, which mean something only in Bob's document. Resolving looks each short name up, finds its claim, and writes out what the claim says.

<figure class="dg">
<svg class="dg" viewBox="0 0 640 200" width="640" height="200" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="The short name grocery/item is looked up, finds the claim of that name, and the claim gives the fact pattern its relation, its cardinality and the type of the member read">
<defs><marker id="res-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<text x="20" y="34">(?item <tspan class="attribute">:grocery/item</tspan> {:done ?done})</text>
<line x1="125" y1="42" x2="125" y2="72" marker-end="url(#res-arrow)"/>
<text class="small muted" x="138" y="62">looked up: the claim of that name whose types fit</text>
<rect class="attribute" x="10" y="76" width="400" height="44" rx="4"/>
<text class="small" x="20" y="94">(claim (entity :grocery/item {:name text :done boolean})</text>
<text class="small" x="20" y="111">  {:the :demo.grocery/item :cardinality :many})</text>
<line x1="125" y1="120" x2="125" y2="146" marker-end="url(#res-arrow)"/>
<text class="small muted" x="138" y="138">gives its relation, its cardinality, the member's type</text>
<rect class="value" x="10" y="150" width="400" height="44" rx="4"/>
<text class="small" x="20" y="168">(_ claim/many {:the :demo.grocery/item :of ?item</text>
<text class="small" x="20" y="185">   :is {:done (boolean ?done) ... _}})</text>
</svg>
</figure>

What comes out is a **fact pattern**, the one shape every read and every write takes once names are gone. It has four parts. First the layer the fact lies in, or `_` for any layer. Then the relation it is read through: `claim/one` or `claim/many`, after the claim's cardinality. Then a record of `:the`, the relation; `:of`, the entity; and `:is`, the value. A variable that the claim types gets its type, `(boolean ?done)`.

**In:**

```clj
(induce
  {:when        #{(?invocation :grocery/toggle {:item ?item})
                  (?item :grocery/item {:done ?done})
                  (?done boolean/not ?flipped)}
   :assert      #{(?item :grocery/done ?flipped)}
   :name        :grocery/flip
   :description "Toggling an item flips whether it is done."})
```

**Out:**

```clj
(induce
  {:when        #{(:control claim/many
                    {:the :demo.grocery/toggle :of ?invocation
                     :is {:item (entity ?item) ... _}})
                  (_ claim/many
                    {:the :demo.grocery/item :of ?item
                     :is {:done (boolean ?done) ... _}})
                  (?done boolean/not ?flipped)}
   :assert      #{(:memory claim/one
                    {:the :demo.grocery/done :of ?item :is ?flipped})}
   :name        :grocery/flip
   :description "Toggling an item flips whether it is done."})

; the uses it was resolved through
[{:name :grocery/toggle :refers claim:‹toggle› :produced [:when 0]}
 {:name :grocery/item   :refers claim:‹item›   :produced [:when 1]}
 {:name :grocery/done   :refers claim:‹done›   :produced [:assert 0]}]
```

Three things happened to the premises. The command is read in `:control`, the layer its claim names, and the invocation the rule binds is its `:of`. The item's record is one value under one relation, and the rule names only the member it wants, `:done`, leaving the rest open with `... _`. The write lands in `:memory`, the branch, because the claim of `:grocery/done` names no layer.

The formula `boolean/not` is not a name to look up. It stays as written.

Beside the form, resolving gives a list of **uses**: for each short name, the claim it referred to, by hash, and the part of the form it produced.

## Compiling

Two people can write the same rule with different variable names, or with the premises in another order. They should store one rule. Compiling makes that so. It renames each variable by where it stands in the rule's structure, sorts the premises, and drops the `:name` and `:description`, which say something about the rule but are not the rule. What is left is the rule's canonical spelling, and its hash is the rule's identity.

What the canonical spelling lost is kept beside it in a **source map**: the written names of the variables, the order the premises were written in, the name, the description, and the uses. It is never part of the hash.

**In:**

```clj
(induce
  {:when        #{(:control claim/many
                    {:the :demo.grocery/toggle :of ?invocation
                     :is {:item (entity ?item) ... _}})
                  (_ claim/many
                    {:the :demo.grocery/item :of ?item
                     :is {:done (boolean ?done) ... _}})
                  (?done boolean/not ?flipped)}
   :assert      #{(:memory claim/one
                    {:the :demo.grocery/done :of ?item :is ?flipped})}
   :name        :grocery/flip
   :description "Toggling an item flips whether it is done."})

; the uses it was resolved through
[{:name :grocery/toggle :refers claim:‹toggle› :produced [:when 0]}
 {:name :grocery/item   :refers claim:‹item›   :produced [:when 1]}
 {:name :grocery/done   :refers claim:‹done›   :produced [:assert 0]}]
```

**Out:**

```clj
; rule:‹toggle›, the hash of this body
(induce
  {:when   #{(_ claim/many
               {:the :demo.grocery/item :of ?$0
                :is {:done (boolean ?$1) ... _}})
             (:control claim/many
               {:the :demo.grocery/toggle :of ?$2
                :is {:item (entity ?$0) ... _}})
             (?$1 boolean/not ?$3)}
   :assert #{(:memory claim/one
               {:the :demo.grocery/done :of ?$0 :is ?$3})}})

; its source map, stored beside it
{:of          rule:‹toggle›
 :written     :assert
 :name        :grocery/flip
 :description "Toggling an item flips whether it is done."
 :names       {?$0 ?item ?$1 ?done ?$2 ?invocation ?$3 ?flipped}
 :order       [[:when 1] [:when 0] [:when 2]]
 :uses
 [{:name :grocery/toggle :refers claim:‹toggle› :produced [:when 1]}
  {:name :grocery/item   :refers claim:‹item›   :produced [:when 0]}
  {:name :grocery/done   :refers claim:‹done›   :produced [:assert 0]}]}
```

In the source map, positions count in the canonical body, where the read of the item now comes first. `:order` says the toggle was written first, then the item, then the formula.

The body is stored as a fact of the rule, under `dialog.rule/source`, in the same tree as Bob's data, so it syncs like everything else. Beside it the commit writes a fact for each relation the rule reads. A commit that writes a toggle looks those up, finds the rule, and runs it.

## Showing it back

Showing a rule runs the way down backwards. It reads the body by its hash and the source map beside it. It renames each variable back, puts the premises in their written order, and folds each use back into its short name, printing the name the claim has now. Then it folds the `induce` back into the `assert` it was written as, and puts the description back above it as a comment.

**In:**

```clj
; rule:‹toggle›, the hash of this body
(induce
  {:when   #{(_ claim/many
               {:the :demo.grocery/item :of ?$0
                :is {:done (boolean ?$1) ... _}})
             (:control claim/many
               {:the :demo.grocery/toggle :of ?$2
                :is {:item (entity ?$0) ... _}})
             (?$1 boolean/not ?$3)}
   :assert #{(:memory claim/one
               {:the :demo.grocery/done :of ?$0 :is ?$3})}})

; its source map, stored beside it
{:of          rule:‹toggle›
 :written     :assert
 :name        :grocery/flip
 :description "Toggling an item flips whether it is done."
 :names       {?$0 ?item ?$1 ?done ?$2 ?invocation ?$3 ?flipped}
 :order       [[:when 1] [:when 0] [:when 2]]
 :uses
 [{:name :grocery/toggle :refers claim:‹toggle› :produced [:when 1]}
  {:name :grocery/item   :refers claim:‹item›   :produced [:when 0]}
  {:name :grocery/done   :refers claim:‹done›   :produced [:assert 0]}]}
```

**Out:**

```clj
; Toggling an item flips whether it is done.
(assert (?item :grocery/done ?flipped)
  :name :grocery/flip

  (?invocation :grocery/toggle {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped))
```

It is what Bob typed. Because each use points at a claim by hash, renaming `:grocery/item` to `:grocery/entry` changes nothing stored. The next time the rule is shown, it says `:grocery/entry`.

## The concept and the view

The concept and the view take the same steps. They expand to `deduce`, since what they derive holds only while their premises do.

The concept, expanded. A fact written with two relations is two facts about one subject.

**In:**

```clj
(concept (?item :grocery/item {:name ?name :done ?done})
  :description "Something on the list."
  (?item :grocery/name ?name :grocery/done ?done))
```

**Out:**

```clj
(deduce
  {:when        #{(?item :grocery/name ?name)
                  (?item :grocery/done ?done)}
   :assert      #{(?item :grocery/item {:name ?name :done ?done})}
   :name        :grocery/item
   :description "Something on the list."})
```

Resolved. The record is concluded as one value, under the relation of the claim declared for `item`.

**In:** the `deduce` above.

**Out:**

```clj
(deduce
  {:when        #{(_ claim/one
                    {:the :demo.grocery/name :of ?item :is (text ?name)})
                  (_ claim/one
                    {:the :demo.grocery/done :of ?item :is (boolean ?done)})}
   :assert      #{(_ claim/many
                    {:the :demo.grocery/item :of ?item
                     :is {:name ?name :done ?done}})}
   :name        :grocery/item
   :description "Something on the list."})
```

The view, expanded. Its markup becomes an ordinary `=` premise.

**In:**

```clj
(view (?item :grocery/row {:html ?view})
  :description "An item as a line of the list."
  (?item :grocery/item {:name ?name :done ?done})
  (?view = [:li
             [:input {:type "checkbox" :checked ?done
                      :onchange (:grocery/toggle {:item ?item})}]
             ?name]))
```

**Out:**

```clj
(deduce
  {:when        #{(?item :grocery/item {:name ?name :done ?done})
                  (?view = [:li
                            [:input
                             {:type "checkbox" :checked ?done
                              :onchange
                              (:grocery/toggle {:item ?item})}]
                            ?name])}
   :assert      #{(?item :grocery/row {:html ?view})}
   :name        :grocery/row
   :description "An item as a line of the list."})
```

Resolved. The handler is a send, and resolves as every send does, to the write of the command and the premise that derives its invocation.

**In:** the `deduce` above.

**Out:**

```clj
(deduce
  {:when        #{(_ claim/many
                    {:the :demo.grocery/item :of ?item
                     :is {:name (text ?name) :done (boolean ?done) ... _}})
                  (?view = [:li
                            [:input
                             {:type "checkbox" :checked ?done
                              :onchange (:control claim/many
                                          {:the :demo.grocery/toggle
                                           :of ?invocation
                                           :is {:item ?item}})}]
                            ?name])
                  ({:relation :demo.grocery/toggle :payload {:item ?item}}
                   entity/from ?invocation)}
   :assert      #{(_ claim/many
                    {:the :demo.grocery/row :of ?item :is {:html ?view}})}
   :name        :grocery/row
   :description "An item as a line of the list."})
```

The checkbox holds the write it will send, not a function. When Bob ticks it, the page hands that write back, and the app commits it.

## Sending and receiving a command

`command` is a written form, and a rule about syntax expands it to an ordinary claim. The claim's subject is any entity, and the claim fills in what makes it a command: many facts, kept in `:control`.

**In:**

```clj
(command (:grocery/toggle {:item entity})
  {:the :demo.grocery/toggle})
```

**Out:**

```clj
(claim (entity :grocery/toggle {:item entity})
  {:the :demo.grocery/toggle :cardinality :many :in :control})
```

A command has two ends. Sending writes its name and its payload, with no subject: in a view's handler, in a rule's conclusion, or as data. The subject is the **invocation**, an entity derived from the relation and the payload by the formula `entity/from`. The payload is stored as one value, so the same command with the same payload is one invocation however often it is sent.

A send expands to the fact of its invocation, and to the premise that derives it.

**In:**

```clj
(:grocery/toggle {:item item:1})
```

**Out:**

```clj
(induce
  {:when   #{({:relation :grocery/toggle :payload {:item item:1}}
              entity/from ?invocation)}
   :assert #{(?invocation :grocery/toggle {:item item:1})}})
```

Resolved, the derivation names the relation in full and the fact lands in `:control`.

**In:** the `induce` above.

**Out:**

```clj
(induce
  {:when   #{({:relation :demo.grocery/toggle :payload {:item item:1}}
              entity/from ?invocation)}
   :assert #{(:control claim/many
               {:the :demo.grocery/toggle :of ?invocation
                :is {:item item:1}})}})
```

Receiving is a premise of a rule, an ordinary fact whose subject is the invocation: `(?invocation :grocery/toggle {:item ?item})`, as the flip writes it. It resolves with `:of ?invocation`. A rule that has no use for the invocation writes `_` in its place, but it always writes the subject. A send is not a premise: written in a rule's `:when` or `:unless`, `(:grocery/toggle {:item ?item})` is refused, and the error shows the spelling that receives it.

The toggle lands in `:control`, wakes the flip, and is gone after that commit. What stays is the flip's write: `item:1` is done.

## The primitive forms

Every definition ends as one of two forms, built from fact patterns, formulas and constraints:

```clj
rule       ::= (deduce {:when set :unless set? :assert set})
            |  (induce {:when set :unless set?
                        :assert set? :retract set?})
set        ::= #{ premise … }
premise    ::= fact | formula | constraint

fact       ::= (layer relation {:the attribute :of term :is value
                                :deduced term?})
layer      ::= entity | _ | ?name          ; :memory, :control, …
relation   ::= claim/one | claim/many | claim/max | claim/min
attribute  ::= domain/name                 ; :demo.grocery/done

value      ::= term | record | list
record     ::= { key value … } | { key value … ... term }
list       ::= [ value … ] | [ value … ... term ]
term       ::= ?name | _ | (type ?name) | (type _) | constant
type       ::= bytes | entity | boolean | text | natural | integer
            |  float | record | map | list | symbol

formula    ::= (input name output)         ; (?done boolean/not ?flipped)
            |  ({:of ?a :with ?b} math/sum ?c)
            |  (record entity/from ?name)  ; a command's invocation
constraint ::= (term name term)            ; =, <, <=, >, >=,
                                           ; starts-with
```

A `deduce` has no `:retract`: what it concludes holds while its premises do, so there is nothing to take back. An `induce` writes its retractions and assertions for one match in one commit, retractions first. Every variable in `:assert` or `:retract` is bound by `:when`, and a premise in `:unless` binds nothing. A formula takes one input bare and several as a record, and gives its output the same way. A read leaves `:deduced` out to see written and deduced facts alike, or fixes it to see one kind.

A command adds nothing to these forms. Its declaration is a claim, a send is a write to `:control` beside an `entity/from` premise, and a receive is a fact pattern like any other.

<div class="aside">

**Implementations.** The notation is [`dialog-notation`](https://github.com/dialog-db/dialog-db/tree/feat/notation-engine/rust/dialog-notation) on the branch `feat/notation-engine`. Its steps are in `src/phase/`: `read.rs`, `expand.rs` with the rules about syntax in `prelude.clj`, `resolve.rs`, `compile.rs`, and `handler.rs` for a send inside markup. The canonical spelling and identity of a rule are in [`dialog-query/src/rule/canonical.rs`](https://github.com/dialog-db/dialog-db/blob/main/rust/dialog-query/src/rule/canonical.rs), and the stored body in `rule/body.rs`.

</div>
