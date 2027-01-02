# Definitions

The chapters before this one built an app out of concepts, rules and views, and said of each only what it means. This chapter says what Dialog does with one when it is written.

A **definition** is a concept, a rule or a view. An author writes it in a short form that reads well. Dialog stores something much plainer, which says exactly what is read and what is written. A fact a rule reads is a **premise** of it, which the app chapters called a condition, and the fact it deduces is its **head**. Between the two forms lie a few steps, and each step takes one form in and gives one form out. This chapter follows one definition down through all of them, and back up.

Most of the design described here is settled. [The end of the chapter](#what-is-not-built-yet) lists what is not built yet and what is still open.

## Bob's list

Here is the list cut down to one of each, so that each can be followed all the way down. Its first rule has no shops, and both rules read the done flag itself, so an item with no `:grocery/done` is in neither:

```clj
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
(concept :grocery/item :the demo.grocery/item :as {:name text :done boolean})

; Something on the list.
(rule (deduce (?item :grocery/item {:name ?name :done ?done}))
  (?item :grocery/name ?name)
  (?item :grocery/done ?done))

; Toggling an item flips whether it is done.
(rule (_ :grocery/toggle! {:item ?item}) @name :demo.grocery/flip
  (?item :grocery/done ?done)
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

; An item as a line of the list.
(view/html (?item :grocery/row [:li
                                [:input {:type "checkbox" :checked ?done
                                         :onchange (:grocery/toggle! {:item ?item})}]
                                ?name])
  (?item :grocery/item {:name ?name :done ?done}))
```

A **concept** gives a relation a short name and says what it holds. `:the` names the relation and `:as` the type of its value: `:grocery/done` is a short name for the relation `demo.grocery/done`, whose value is a boolean. The rest of the text says `:grocery/done` and never spells the relation again. A concept says nothing of a layer, and nothing of how many values an entity has. Its name is short, one part before the `/` and one after, and never the relation in full. Each part is lowercase words of letters and digits joined by `-`. The members of a record are spelled the same way.

A concept is stored when its text is applied, under the name it gives, and it syncs. A later text that uses `:grocery/done` and does not declare it is read by the stored concept, on this device or on one that pulled it. A text's own concept of a name comes first.

How many is said where the relation is used. `:grocery/tag` is the last value written, and `:grocery/tag*`, with a star, is every value. Both come with the one concept `(concept :grocery/tag :the demo.grocery/tag :as text)`:

```clojure
(?item :grocery/tag ?tag)                 ; the last tag
(?item :grocery/tag* ?tag)                ; every tag, one row each
(assert (item:1 :grocery/tag "dairy"))    ; dairy takes the place of the last tag
(assert (item:1 :grocery/tag* "dairy"))   ; dairy is added beside the others
```

A definition whose head holds one value refuses a premise that may give several: `(rule (deduce (?item :grocery/label {:tag ?tag})) (?item :grocery/tag* ?tag))` is an error. Drop the star to read the last tag, pick one with `(max ?tag)`, gather them with `(distinct ?tag)`, or star the head to give one record a tag.

A rule that writes is held to the same. The values one rule writes are written at once, so none of them is the last, and a name with no star would show one of them and leave the others stored behind it. What is read with a star is written with a star:

```clojure
(rule (_ :grocery/copy! {:from ?from :to ?to})
  (?from :grocery/tag* ?tag)
  (assert (?to :grocery/tag* ?tag)))       ; :grocery/tag here is an error
```

Several entities that meet the conditions give several values as well, star or not. Each item of a shop has a name, so this rule is an error until it says `:shop/stock*`, or writes what another rule picks of them:

```clojure
(rule (_ :shop/list! {:shop ?shop})
  (?item :grocery/shop ?shop)
  (?item :grocery/name ?name)
  (assert (?shop :shop/stock ?name)))
```

What the command brings is one value each time, and so is what is read without a star of what it names. What is read of any entity, `(_ :grocery/user ?who :in :session)`, or of a `?device` that nothing else in the rule settles, may be one value of each of several, so writing it on under a plain name is an error. Name the entity, `(app:grocery :grocery/user ?who :in :session)`. Two constants under one plain name, `(assert (?item :grocery/label "new" :grocery/label "sale"))`, are an error too, and in a `deduce` as well. A rule that asserts both `:grocery/tag` and `:grocery/tag*` of one item gets a warning.

The third concept is of a **command**, which nothing in the concept shows. A command is any relation written into the channel, with a `!` after its name (see [Channels](./channels.md)).

The **first rule** deduces. It reads an item's name and done flag and derives one record holding both. The fourth concept is that rule's: a concept has to say what the relation it deduces is, before the rule or after it. Without one the rule is refused, and the message gives the concept to write. So `:grocery/item` is a relation like any other. A document may assert one as well, and a read of an item then gives the newest, stored or derived. What is derived is as new as the newest fact it was derived from.

A rule may deduce several facts. When every condition holds, each of them is deduced, and otherwise none. Each has a `deduce` of its own, or one `deduce` names several relations of an entity, as any fact may. These two are the same rule:

```clojure
(rule (deduce (?item :grocery/urgent true)) (deduce (?item :grocery/label "party"))
  (?item :grocery/tag* "party"))

(rule (deduce (?item :grocery/urgent true :grocery/label "party"))
  (?item :grocery/tag* "party"))
```

Dialog stores either as one rule. Uninstalling it takes both facts away. To take one away, [uninstall the rule and write it again](./adapting.md) with the other.

The **second rule** writes, and does the work. While there is a toggle for an item, it reads whether the item is done, and asserts the opposite.

The **view** reads the item's record and derives a line of markup, a checkbox that invokes the toggle for its item. A view is a rule whose value is markup, and `view/html` checks that markup while it compiles. It needs no concept.

Four more forms are not definitions. `(assert FACT)` and `(retract FACT)` write one fact, once, and take no conditions. A fact by itself asks, and `(query (deduce FACT) condition…)` asks as a rule that is not kept. To find something and then write to it, define a rule that writes and invoke the command it reads.

All the forms in one source text are applied together. If one is refused, none is.

## Names, types and order

Three rules hold for every definition, and the steps below exist to keep them.

- **A definition is named by what it means.** Its name is a hash of its canonical form. Variable names, the order of premises, a comment and an `@name` are no part of that. Two people who write the same rule have one rule.
- **Order never matters.** Not the order of premises, not the order of forms in a text, and not the order in which definitions reached a replica. A definition has an age, as a fact has: the commit that first stored it. Storing it again does not make it younger, and every replica that holds it reads the same age.
- **A type comes from the rule itself.** A variable has the type that the concepts it is read through give it, and no type at all if none does. What other rules a replica happens to hold does not change it. If two uses in one rule cannot agree, the rule is refused before anything is stored.

A relation can have several definitions, written by different people. Each adds what it concludes. Where the relation holds one value, a read elects one of them whole, as it elects between two stored facts. The newest fact wins, whichever definition answers from it. Where two definitions answer from facts of the same age, the definition stored later gives the value, so a rule written to replace another is the one that is read, and of two stored in one commit the one whose name sorts later. A stored value wins over a concluded one of the same age. A pick, `(last ?v)`, `(max ?v)` or `(min ?v)`, does not ask which definition a value came from: between two of the same age and rank it goes by a hash of the value.

## The way down

The toggle's rule goes through four steps on its way into the store, and one more on its way back out:

<figure class="dg">
<svg class="dg" viewBox="0 0 730 150" width="730" height="150" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Text is read into a written form, expanded to an induce in short names, resolved to primitive facts, and compiled to a stored rule; showing it back gives the text again">
<defs><marker id="def-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<rect x="10" y="40" width="110" height="36" rx="4"/>
<text x="65" y="63" text-anchor="middle">text</text>
<rect class="attribute" x="160" y="40" width="110" height="36" rx="4"/>
<text x="215" y="63" text-anchor="middle">(rule …)</text>
<rect class="attribute" x="310" y="40" width="110" height="36" rx="4"/>
<text x="365" y="63" text-anchor="middle">(induce …)</text>
<rect class="value" x="460" y="40" width="110" height="36" rx="4"/>
<text x="515" y="63" text-anchor="middle">(induce …)</text>
<rect class="hash" x="610" y="40" width="110" height="36" rx="4"/>
<text x="665" y="63" text-anchor="middle">induce:1:…</text>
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
<text class="small muted" x="515" y="92" text-anchor="middle">in primitive facts</text>
<text class="small muted" x="665" y="92" text-anchor="middle">+ source map</text>
<polyline points="714,76 714,122 16,122 16,78" marker-end="url(#def-arrow)"/>
<text class="label small" x="365" y="140" text-anchor="middle">show back</text>
</svg>
</figure>

**Reading** turns text into a form. **Expanding** rewrites the written form into one of the two forms Dialog stores rules as, still in short names. **Resolving** replaces each short name with what its concept says. **Compiling** gives the rule its canonical form and its identity, and keeps aside what that form lost. **Showing back** puts it all together again.

The Out of each step below is the In of the next.

## Reading

Reading parses the text into forms. The layout is gone. What is left is data: lists, keywords and variables that later steps can take apart. A comma is a blank inside `[ ]`, `{ }` and `#{ }`.

A comment directly above a form is that form's description. An `@key value` among a form's parts, such as `@name :demo.grocery/flip`, says something about the definition. Neither is a part of what the definition means. Each becomes a fact about it, beside it in the store. A name with no domain, such as `@name`, is Dialog's own. An app declares its own with a concept, `(concept :docs/tag :the demo.docs/tag :as keyword)`, and writes `@docs/tag* :list, :toggle`.

**Out:**

```clj
(rule (_ :grocery/toggle! {:item ?item}) @name :demo.grocery/flip
  (?item :grocery/done ?done)
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))
```

## Expanding

Dialog stores two kinds of rule. A **deductive** rule, `deduce`, concludes facts that hold for as long as its premises hold, and are never written down. An **inductive** rule, `induce`, writes: when its premises come to hold, it asserts and retracts facts in a commit. Each is written as a map: a set `:when` of premises, a set `:assert` of the facts it concludes or writes, and for an `induce` a set `:retract` too. In this stored form the key is `:assert` for both kinds, and the word in front, `deduce` or `induce`, says which the rule is.

A rule that writes expands to an `induce`. A rule that deduces and a `view/html` expand to a `deduce`.

**Out:**

```clj
(induce
  {:when   #{(_ :grocery/toggle! {:item ?item})
             (?item :grocery/done ?done)
             (?done boolean-not ?flipped)}
   :assert #{(?item :grocery/done ?flipped)}
   :on     _})
```

`:on` is a set of relations: of those the premises read, the ones whose new facts have Dialog check the premises again. The parts of a rule stand in any order, so their order does not say which these are, and `_` leaves it to the next step.

The premises are the ones Bob wrote. A premise in `(unless …)`, which holds when nothing matches it, stays among them. A set there, `(unless #{fact fact …})`, holds when nothing matches all of its facts together. They are facts of one entity.

Expanding is itself done by rules, and an app can write its own. [Metaprogramming](./metaprogramming.md) follows one.

## Resolving

The `induce` still says `:grocery/toggle!` and `:grocery/done`, which mean something only beside Bob's concepts. Resolving looks each short name up, finds its concept, and writes out what the concept says.

What comes out is a **primitive fact**, the one shape every read and every write takes once names are gone. It has four parts:

```clj
(:memory claim-one {:the :demo.grocery/done :of ?item :is (boolean ?done)})
```

First the layer the fact is in. Then how its values are picked: `claim-one` where the relation is written with no star, `claim-many` where it is written with one. Then a record of `:the`, the relation; `:of`, the entity; and `:is`, the value. A type stands around the variable it types.

**Out:**

```clj
(induce
  {:when   #{(:channel claim-one
               {:the :demo.grocery/toggle :of _ :is {:item (entity ?item) ... _}})
             (:memory claim-one
               {:the :demo.grocery/done :of ?item :is (boolean ?done)})
             (?done boolean-not ?flipped)}
   :assert #{(:memory claim-one
               {:the :demo.grocery/done :of ?item :is ?flipped})}
   :on     :demo.grocery/toggle})
```

The `!` became the layer `:channel`, and a fact with no layer is in `:memory`. `:on` is the relation of the command the rule reads. Where a rule that writes reads no command, `:on` is the relation it reads, or the set of them where it reads several: `:on #{:demo.grocery/done :demo.grocery/shop}`. The formula `boolean-not` is no name of Bob's to look up. A name with no `/` is Dialog's, and is short for the same name under `dialog/`. An author may write either, and `math` with a slash before `sum` would be a name of the author's own.

A name is looked up in the text's own concepts first, and then among the concepts the repository stores. Two people may have declared one name. Where their concepts differ in type, a use that fits one of them is read by that one, and the author can say which by writing the type: `(?item :grocery/size (text ?size))`. A use that fits two concepts is refused, and the error lists them, with the concept to write in the text. Once resolved, the choice is part of the rule. A concept that arrives later cannot change it.

Two concepts of one name must differ in more than their attribute. `1` is a `natural` and an `integer`, so with a concept of each nothing could say which of them a written `1` is of. The second is refused where it is written, and the error says how to take the first one back.

Beside the form, resolving keeps a list of **uses**: for each short name, the concept it referred to and the part of the form it produced.

## Compiling

Two people can write the same rule with different variable names, or with the premises in another order. They should store one rule. Compiling makes that so. It sorts the premises and renames the variables to `?0`, `?1` and so on, in a way that depends on the rule's structure alone. A variable used only once becomes `_`, except in the place of the layer a plain premise reads in: `:in _` and `:in ?layer` are both written with a variable there. A record that a fact is read through takes one that holds more, and the form says so: `{:item ?i}` is `{:item ?i ... _}` there. A number written in a rule is seen through its relation's type, so `1` and `1.0` are the same where the concept says `integer`. The form says the type beside the number, `(integer 1)`, since a rule holds its relations and not the concepts. Under `float` it is the nearest float, and a number its type does not have, `(natural 4.3)`, is refused. A number that `=` ties to a variable is put in the variable's place. A formula, a check and a pick are written by their full names, `dialog/boolean-not` for `boolean-not` and `dialog/=` for `=`. What is left is the rule's **canonical form**.

**Out:**

```clj
; induce:1:‹hash of this form›
(induce
  {:when   #{(:channel dialog/claim-one
               {:the :demo.grocery/toggle :of _ :is {:item (entity ?0) ... _}})
             (:memory dialog/claim-one
               {:the :demo.grocery/done :of ?0 :is (boolean ?1)})
             (?1 dialog/boolean-not ?2)}
   :assert #{(:memory dialog/claim-one
               {:the :demo.grocery/done :of ?0 :is ?2})}
   :on     :demo.grocery/toggle})
```

The rule's identity has three parts: its kind, `deduce` or `induce`; the version of the canonical form, `1`; and the hash of the form. The version is inside what is hashed too, so a later way of writing the form cannot be mistaken for this one.

What the canonical form lost is kept in a **source map** beside it: the variables' names, the order the premises were written in, the forms it was expanded from, the uses, and where each part stood in the text. If Alice writes the same rule in her own words, there is one rule and two source maps. A source map is never part of the hash.

Rules are data, stored as facts in the same tree as Bob's groceries, so they sync like everything else. Beside each rule, facts say which relations it reads and concludes. A replica uses them to find the rules a query or a commit concerns. It fetches those rules and no others, since a space can hold many that this device never runs.

## Showing it back

Showing a rule runs the way down backwards. It reads the canonical form and a source map, renames each variable back, puts the premises in their written order, and folds each use back into its short name, printing the name the concept has now. Then it folds the `induce` back into the `rule` it was written as.

What comes out is what Bob typed. Because each use points at its concept and not at the concept's name, renaming `:grocery/done` changes nothing in the rule. The next time the rule is shown, it has the new name.

## The rule and the view

The first rule, the one that deduces, takes the same steps. It expands to a `deduce`, since what it derives holds only while its premises do:

```clj
(deduce
  {:when   #{(?item :grocery/name ?name)
             (?item :grocery/done ?done)}
   :assert #{(?item :grocery/item {:name ?name :done ?done})}})
```

The record is one value of one relation. A reader that wants only the name takes that member, `(?item :grocery/item {:name ?name})`. What a rule derives is in `:memory` unless its conclusion names [another layer](./layers.md), and the canonical form writes `_` there for `:memory`.

`(max ?x)` in a head gives the greatest and `(min ?x)` the least, and says that of its own place alone, as `(count ?x)` does: `{:oldest (max ?age) :size (count ?person)}` is the greatest age and the number of people. What stands beside it has to hold one value for the thing in front. `{:at (max ?at) :item ?item}` is refused, since a shop has many items and nothing says which of them is meant.

To have the item that was added last, pick the record whole. `(max RECORD :by ?x)` is the one record with the greatest `?x`: `(rule (deduce (?shop :grocery/newest (max {:at ?at :item ?item} :by ?at))) …)` gives each shop its newest item and when it was added. It picks among what that rule finds. If a second rule concludes `:grocery/newest` too, each has its own pick, and a plain read shows the latest of them, as for any relation. To pick among what several rules find, let them conclude one starred relation and have one rule pick from it. The cases of a choice are in the order they are written, so over `#[:open :done]` `(max ?state)` is `:done` (see [The order of a choice](./facts.md#the-order-of-a-choice)). A rule picks first, and its concept's type is asked of the one it picked: where the concept lists `#[:open :done]` and what ranks greatest is `:gone`, the rule concludes nothing, not the best of those listed. To leave such a value out of the pick, read it by a concept of that type.

A rule can gather what it finds into one value. `(count ?item)` in a head is how many there are, `(distinct ?item)` the set of them, and `(list ?name :by ?at)` a tuple of the names, in the order of `?at`:

```clj
; The things to get at a shop, the oldest first.
(rule (deduce (?shop :grocery/names (list ?name :by ?at)))
  (?shop :shop/name _)
  (?item :grocery/shop ?shop)
  (?item :grocery/name ?name)
  (?item :grocery/added ?at))
```

The gathering is done for each `?shop`, as the head has no other variable. What leads only to the thing counted may be missing, and everything else has to hold. So a shop with nothing left has a `count` of `0`, a `distinct` of `#{}` and an empty tuple, and another condition has to say which shops are meant, `(?shop :shop/name _)`. A rule without one is refused, with the condition to add. With two gathered beside each other, what leads only to the one asks nothing of the other. `(max ?x)` and `(min ?x)` find no greatest or least of nothing, and conclude nothing then. A condition that needs the result names it, `(?n = (count ?item))`, and `?n` is then a variable like any other: `(?n > 3)`. `(?last = (max ?at))` works the same way. The time orders the names and is not in the tuple. Two names added at one time are both there, and a name added at two times is there twice. The rule is kept as one, whatever it gathers: you list it, change it and uninstall it by its one name.

`...` puts the items of one collection among others: `["Get:" ... (list ?name :by ?at)]`, or `["Get:" ... ?names]` where `?names` holds a tuple or a set, whose items come in the order the set keeps them. In a set, `#{"Milk" ... (distinct ?name)}` is the set of both. In a condition `...` takes the other items: `(?list = ["Get:" ... ?names])` and `(?shop :grocery/list ["Get:" ... ?names])` give the tuple of them, or the set where another condition reads a set as `?names`. What `...` takes of a set is a set. A `?name` that takes several values is not one collection, so `[... ?name]` is refused, and the message shows the set and the list to write.

What is gathered is read with a star, or of many things. `(rule (deduce (?item :grocery/tags (count ?tag))) (?item :grocery/name _) (?item :grocery/tag ?tag))` is refused: `:grocery/tag` has no star, so each item has one tag there and the count could only say 1 or 0. The error shows the line to write, `(?item :grocery/tag* ?tag)`. The same goes for `distinct`, `list`, `max` and `min`, in a rule, a view and a `select`.

A rule that writes gathers only where it reads a command, when the command comes. To keep a fact up with a count, conclude the count by a rule and have the one that writes read it, [under a guard](./commands.md).

The view becomes a rule first. Its markup is a value like any other: a tuple that starts with the element's name. `view/html` puts it under the key `:html`, checks the elements, their attributes and the handlers, and leaves the rest to the rule, with the concept of `:grocery/row` that a view brings with it:

```clj
(rule (deduce (?item :grocery/row {:html [:li
                                           [:input {:type "checkbox" :checked ?done
                                                    :onchange (:grocery/toggle! {:item ?item})}]
                                           ?name]}))
  (?item :grocery/item {:name ?name :done ?done}))
```

You write the `view/html`, and Dialog shows the rule it stands for. A rule of your own with a handler in it is refused, because no display has checked that a page can bind it.

The handler is a fact, not a function. When Bob ticks the checkbox, the page says which element changed, and the view layer builds the fact from the row and commits it to the channel. That is the invocation the toggle's rule receives.

## What may be missing

Bob does not always say how many he needs. A `concept` can say that a relation may have no value, by putting `(option …)` around its type:

```clj
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/quantity :the demo.grocery/quantity :as (option natural))
```

Nothing is stored for an item without a quantity (see [Facts](./facts.md#nothing-is-ever-null)). The concept tells whoever reads and writes the relation that this one may not be there, so say what you mean about that.

A premise says it with the same mark:

```clj
(?item :grocery/name _ :grocery/quantity (option ?n))
```

```clj
(item:1 :grocery/name "Oat milk" :grocery/quantity 2)
(item:2 :grocery/name "Eggs")
```

An optional premise never leaves an item out. It gives a row with the quantity or a row with none. Two things follow.

- **A plain `?n` is refused.** `(?item :grocery/quantity ?n)` would drop the eggs, and nothing on the page would say so. The message says what to write.
- **It cannot stand alone.** If it holds whether or not there is a fact, it holds of every entity there is. Some other premise has to say which are meant. Here that is the name. `(?item :grocery/quantity (option ?n))` is refused.

To ask only for items that have a quantity, say so with a premise that a missing value does not meet. The type is one:

```clj
(query
  (deduce (?item :my/quantity ?n))
  (?item :grocery/name _ :grocery/quantity (option ?n))
  (natural ?n))
```

A rule needs the same premise before it can conclude `?n`, since it cannot conclude a value that is not there. When the value itself does not matter, `_` asks that there is one, and `unless` asks that there is none:

```clj
(query
  (deduce (?item :my/counted true))
  (?item :grocery/name _)
  (?item :grocery/quantity _))
(query
  (deduce (?item :my/uncounted true))
  (?item :grocery/name _)
  (unless (?item :grocery/quantity _)))
```

Neither needs the mark, and nor does a value written out, `(?item :grocery/quantity 2)`. They bind no variable, so there is none that could turn out to be empty.

Writing follows the same rule. A rule or a macro that may have nothing to write says `(option ?n)`, and where there is nothing the fact is left out. That is refused when the concept is not optional, because what may be missing cannot be passed for what is always there. A read of every value, `:grocery/tag*`, takes it as it is, since an item may have no tags.

A record may have members that are missing, and the same rule holds for them. Declared `(concept :grocery/order :the demo.grocery/order :as {:item entity :note (option text)})`, an order is read `(?o :grocery/order {:item ?item :note (option ?note)})`, and a plain `?note` there is refused.

A record that a rule writes says it too. The same goes for a command that a rule sends:

```clj
(concept :grocery/print :the demo.grocery/print :as {:name text :quantity (option natural)})

(rule (_ :grocery/order! {:item ?item})
  (?item :grocery/name ?name :grocery/quantity (option ?n))
  (assert (:grocery/print! {:name ?name :quantity (option ?n)})))
```

The eggs are printed without a quantity. A plain `?n` in the command is refused, because the premise says that there may be none. If `:grocery/print` needed a quantity, there would be nothing to send for the eggs. The rule would then ask for the items that have one, with the premise `(natural ?n)`, and write `?n` plainly.

A list says it of its last part, and ends before it where there is nothing:

```clj
(concept :grocery/line :the demo.grocery/line :as any)

(rule (deduce (?item :grocery/line [?name (option ?n)]))
  (?item :grocery/name ?name :grocery/quantity (option ?n)))
```

The oat milk gives `["Oat milk" 2]` and the eggs give `["Eggs"]`. Only the last part can be left out, since anything behind it would move into its place. `[(option ?n) ?name]` is refused, and a record says it instead: `{:quantity (option ?n) :name ?name}`.

A variable is only missing where `(option …)` is the one thing that reads it. The `?name` above is always there, since an item without a name does not match.

A constant is never missing, so `(option 2)` is refused wherever you write it, and the refusal says to write `2`. `(option _)` is taken: it asks for some value or none.

The mark also works on a concept that is not optional: `(option ?name)` keeps the items with no name. A plain `?name` there skips them, as it always has. A rule that was stored before a concept became optional keeps running and answers as it did. It has to say `(option …)` only when it is written again.

## The primitive forms

Every rule ends as one of two forms, built from facts, formulas and constraints. This is how they are stored, with Dialog's names in full. An author who writes one by hand may leave `dialog/` out:

```clj
rule       ::= (deduce {:when set :assert set})
            |  (induce {:when set :assert set? :retract set?
                        :on attribute?})
set        ::= #{ member … }
member     ::= premise | (unless premise) | (unless #{fact fact …})
premise    ::= fact | formula | constraint

fact       ::= (layer pick {:the attribute :of term :is value
                            :deduced term?})
layer      ::= entity | _ | ?0             ; :memory, :channel, …
pick       ::= dialog/claim-one | dialog/claim-many
            |  dialog/claim-max | dialog/claim-min
attribute  ::= domain/name                 ; :demo.grocery/done

value      ::= term | record | list | tuple
record     ::= { key value … } | { key value … ... term }
list       ::= ( value … ) | ( value … ... term )
tuple      ::= [ value … ] | [ value … ... term ]
term       ::= ?0 | _ | (type ?0) | (type _) | constant
            |  (type number)               ; (integer 4)
constant   ::= "text" | number | true | false
            |  todo:1 | :open              ; an entity
            |  'demo.grocery/done          ; a symbol
type       ::= bytes | entity | boolean | text | symbol
            |  natural | integer | float | …
            |  #[ keyword … ]              ; one of these, the least first

formula    ::= (input name output)         ; (?done dialog/boolean-not ?flipped)
            |  ([?a ?b] dialog/math-sum ?c)
constraint ::= (term name term)            ; dialog/=, dialog/<, dialog/<=,
                                           ; dialog/>, dialog/>=,
                                           ; dialog/starts-with
```

An `induce` writes its retractions and assertions for one match in one commit, retractions first. Every variable in `:assert` or `:retract` is bound by a premise, and `(unless …)` binds nothing. A formula takes one input bare and several as a record. It has this one spelling: there is no `(?a + ?b)`. A formula Dialog does not have is refused where the rule is written, and the error lists those there are. A read leaves `:deduced` out to see written and deduced facts alike, or fixes it to see one kind.

A command adds nothing to these forms. Its declaration is a concept, invoking it is a write to `:channel`, and receiving it is a fact read from there.

## What is not built yet

This is the state of 0.6:

| The chapter says | The code today | Task |
|---|---|---|
| A source map keeps the uses, the forms a rule was expanded from and the places in the text, and an author who writes a stored rule in other words adds a second one | It keeps the names of the variables, the order of the parts and the variables an `=` named, of the first writing. What a macro expands to has none | [#1512](https://github.com/dialog-db/dialog-db/issues/1512) |
| Dialog's own words, such as `rule`, are rules about syntax too | They are written in Rust. An app's own rules run as described, stored and synced | [#1234](https://github.com/dialog-db/dialog-db/issues/1234) |
| A replica fetches only the rules it uses | It fetches something of every rule on its first read or commit | [#1305](https://github.com/dialog-db/dialog-db/issues/1305) |

<div class="aside">

**Implementations.** The notation is [`dialog-notation`](https://github.com/dialog-db/dialog-db/tree/main/rust/dialog-notation). Its steps are in `src/phase/`: `read.rs`, `expand.rs` with Dialog's own words, `resolve.rs`, `primitive.rs` with the primitive forms, and `compile.rs`. An app's rules about syntax are run in `src/syntax_rules/`. The identity of a rule is in [`dialog-query/src/rule/canonical.rs`](https://github.com/dialog-db/dialog-db/blob/main/rust/dialog-query/src/rule/canonical.rs).

</div>
