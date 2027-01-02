# The Data Model

The chapters so far followed one fact down to bytes and across to another device. This chapter and the ones after it go the other way. They build the grocery list as an app, one idea at a time, and each idea is there because the app needs it: the data and the questions asked of it first, then commands that change it, a view that shows it, Alice on her laptop, and what a second writer asks of the data.

Everything is written in Dialog's notation, which is text an app hands to Dialog. Each example on this page is run by a test, and each answer shown is what the test sees.

Bob builds it, on his phone. The repository is the grocery list's, which Alice's laptop made in [Identity](./identity.md#capabilities) and Bob's persona holds a permission for. To keep every step in view, it starts here with no facts in it.

## One fact

Bob wants oat milk on the list. A fact is written as a list of its entity, its relation and its value, and `(assert …)` around a fact writes it:

```clj
(assert (item:1 :grocery/name "Oat milk"))
```

Dialog refuses it:

```
:grocery/name is a relation no concept declares: declare it,
`(concept :grocery/name :the domain.name/name :as text)`
```

Nothing is written. `:grocery/name` is a short name, and so far nothing says which relation it is short for, or what kind of value that relation holds.

## A concept

A **concept** says both:

```clj
(concept :grocery/name :the demo.grocery/name :as text)
```

`:the` names the relation, `demo.grocery/name`, which is the attribute of the [Facts](./facts.md) chapter. `:as` names the type of its value. From here on Bob's text says `:grocery/name` and never spells the relation again.

Now the same line is accepted, and so is a second:

```clj
(assert (item:1 :grocery/name "Oat milk"))
(assert (item:2 :grocery/name "Eggs"))
```

The repository holds two facts:

| the | of | is |
|---|---|---|
| `demo.grocery/name` | `item:1` | `"Oat milk"` |
| `demo.grocery/name` | `item:2` | `"Eggs"` |

The concept itself wrote nothing about the groceries. It is how this text reads and writes a relation. A fact knows its relation and not the short name, so another text can name `demo.grocery/name` by a concept `:list/title` and read the same two facts.

A concept also says what the value is, and Dialog holds a writer to it. `(assert (item:2 :grocery/name 12))` is refused, because `12` is no text.

## Asking

A fact by itself asks for the facts like it. A name that starts with `?` is a blank to fill:

```clj
(?item :grocery/name ?name)
```

```clj
(item:1 :grocery/name "Oat milk")
(item:2 :grocery/name "Eggs")
```

The answer is every fact that fits, with its blanks filled. Writing a part out narrows the question. `(item:1 :grocery/name ?name)` asks what item 1 is called, and `(?item :grocery/name "Eggs")` asks which item is the eggs.

A fact with no blank in it asks whether it holds. Where it does not, Dialog says that there is no such fact and that nothing was stored. To store it, write it in an `(assert …)`.

## A second relation

A list has to say what is already in the basket. That is a new relation, so it gets a concept, and oat milk is in the basket:

```clj
(concept :grocery/done :the demo.grocery/done :as boolean)

(assert (item:1 :grocery/done true))
```

Nothing about the names had to change. An item is whatever facts share its entity, and item 1 now has two.

A fact can name several relations of one entity, one after another. Bob asks for each item with its name and whether it is done:

```clj
(?item :grocery/name ?name :grocery/done ?done)
```

```clj
(item:1 :grocery/name "Oat milk" :grocery/done true)
```

The eggs are not in the answer. Both relations have to hold of the same `?item`, and the eggs have a name and no fact about being done. Dialog stores no "unknown" for them (see [Facts](./facts.md#nothing-is-ever-null)). There is simply no such fact, and a question that asks for one finds nothing.

So the question has to say what it means about a value that may be missing. `(option …)` around the blank keeps the item either way:

```clj
(?item :grocery/name ?name :grocery/done (option ?done))
```

```clj
(item:1 :grocery/name "Oat milk" :grocery/done true)
(item:2 :grocery/name "Eggs")
```

A question can also ask for something *not* to be there. That takes more than one condition, and a `query` holds them: first the fact to answer with, in `(deduce …)`, and then the conditions. `(unless …)` around a condition holds when nothing matches it. This asks for what is not in the basket yet:

```clj
(query
  (deduce (?item :my/missing ?name))
  (?item :grocery/name ?name)
  (unless (?item :grocery/done true)))
```

```clj
(item:2 :my/missing "Eggs")
```

The name `:my/missing` is made up on the spot. It belongs to this question alone, so it needs no concept and nothing is stored under it.

## Changing a fact, and taking one back

The oat milk should be the one litre carton. Bob asserts the name again:

```clj
(assert (item:1 :grocery/name "Oat milk, 1 L"))
```

`(item:1 :grocery/name ?name)` now answers `"Oat milk, 1 L"`. A relation named plainly means its last value: the assert wrote over the name, and a read gives the newest. The older fact is still in the history (see [Commits and History](./history.md)).

Of some things an item has several at once. Eggs are for breakfast and for baking. The concept says nothing about how many. That is said at each use, with a star after the name: a starred assert adds a value beside the others, and a starred read gives every value.

```clj
(concept :grocery/tag :the demo.grocery/tag :as text)

(assert (item:2 :grocery/tag* "breakfast"))
(assert (item:2 :grocery/tag* "baking"))
```

```clj
(item:2 :grocery/tag* ?tag)
```

```clj
(item:2 :grocery/tag* "baking")
(item:2 :grocery/tag* "breakfast")
```

Here the second assert added a value and replaced none. Without the star the same relation is read and written as one value: `(item:2 :grocery/tag ?tag)` gives one tag, the last, and a plain `(assert (item:2 :grocery/tag "dinner"))` would write dinner over that one and leave the others. To take one of several away, retract it:

```clj
(retract (item:2 :grocery/tag* "baking"))
```

The eggs are for breakfast only again. A retraction without the star takes a value back only where it is the last one. `(retract (item:2 :grocery/tag "breakfast"))` would have taken nothing while baking was the last tag, and the report of what the text did would have said so.

The forms of one text have no order, like the conditions of a rule. What a text retracts goes first, and what it asserts stands after it, wherever each is written. Two names for one item in one text are refused, since neither is the later. Texts sent one after another do have an order: each finds what the one before it left.

## An entity as a value

Bob shops in two places, and a list that says where each thing is bought saves him a second trip. He could write the shop's name on every item. Then renaming the shop would mean rewriting every item, and two spellings of one shop would be two shops.

A shop is a thing of its own, so it gets an entity of its own, and an item points at it:

```clj
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)

(assert (shop:market :shop/name "Market"))
(assert (shop:bakery :shop/name "Bakery"))
(assert (item:1 :grocery/shop shop:market))
(assert (item:2 :grocery/shop shop:market))
(assert (item:3 :grocery/name "Bread" :grocery/shop shop:bakery))
```

The value of `:grocery/shop` is an entity. A question follows it by using one blank in two places, once as a value and once as an entity:

```clj
(query
  (deduce (?item :my/bought {:name ?name :shop ?where}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where))
```

```clj
(item:1 :my/bought {:name "Oat milk, 1 L" :shop "Market"})
(item:2 :my/bought {:name "Eggs" :shop "Market"})
(item:3 :my/bought {:name "Bread" :shop "Bakery"})
```

The fact says what each answer shows, so the shop is there by its name, and its entity, which only ties the two conditions together, is not.

## A rule

That last answer is nearly a line of the list, and not quite. A line should say the item's name, the shop's name, and whether it is done, with a plain `false` where nothing was said. Every part of the app that shows a line would have to ask the same three things and make the same decision about what a missing `done` means.

A **rule** says it once. `(deduce …)` holds a fact, and after it come the conditions under which that fact holds.

```clj
(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})

; A line of the list.
(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:value ?ticked :default false} coalesce ?done))
```

Read it as: *an item has this line while it has a name and a shop, and the shop has a name*. The value is a **record**, several named values held as one, and the concept says what each member is. The third condition reads `done` with `(option …)`. A plain `?ticked` there would leave out every item nobody has ticked, as it left out the eggs. The last condition is a **formula**, which computes a value from others. It is written as its input, its name and a blank for its output, and an input of several parts is a record. `coalesce` gives `?ticked` where there is one and `false` where there is none. A formula Dialog does not have is refused, and the message lists the ones there are.

The rule's relation is asked for like any other:

```clj
(?item :grocery/item ?line)
```

```clj
(item:1 :grocery/item {:done true :name "Oat milk, 1 L" :shop "Market"})
(item:2 :grocery/item {:done false :name "Eggs" :shop "Market"})
(item:3 :grocery/item {:done false :name "Bread" :shop "Bakery"})
```

A question can name the members it cares about and leave the rest. This asks what is not in the basket yet at the market, and the answer holds the members the question named:

```clj
(?item :grocery/item {:shop "Market" :done false :name ?name})
```

```clj
(item:2 :grocery/item {:done false :name "Eggs" :shop "Market"})
```

With `{:name ?name}` alone it is `{:name "Eggs"}`, and so on for each item. A blank for the value, `?line`, asks for the whole record. Only a read is open like this. `(retract …)` takes the record it writes out, member for member, and `(?line = {…})` holds for that record alone.

An asserted fact is stored, and holds until it is retracted. A deduced fact holds *while its conditions are met*, and is stored nowhere. It is worked out from the stored facts when someone asks. Bob puts the eggs in the basket:

```clj
(assert (item:2 :grocery/done true))
```

He wrote one fact, about `done`. The line follows, because its conditions now find something else:

```clj
(item:2 :grocery/item {:done true :name "Eggs" :shop "Market"})
```

<figure class="dg">
<svg class="dg" viewBox="0 0 640 196" width="640" height="196" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Three stored facts about the eggs and one about the market, and the line the rule derives from them">
<defs><marker id="model-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<text class="title" x="10" y="20">stored</text>
<text class="title" x="372" y="20">derived while they hold</text>
<rect class="entity" x="10" y="34" width="90" height="24"/>
<text class="entity" x="55" y="50" text-anchor="middle">item:2</text>
<rect class="attribute" x="104" y="34" width="110" height="24"/>
<text class="attribute" x="159" y="50" text-anchor="middle">:grocery/name</text>
<rect class="value" x="218" y="34" width="100" height="24"/>
<text class="value" x="268" y="50" text-anchor="middle">"Eggs"</text>
<rect class="entity" x="10" y="64" width="90" height="24"/>
<text class="entity" x="55" y="80" text-anchor="middle">item:2</text>
<rect class="attribute" x="104" y="64" width="110" height="24"/>
<text class="attribute" x="159" y="80" text-anchor="middle">:grocery/shop</text>
<rect class="entity" x="218" y="64" width="100" height="24"/>
<text class="entity" x="268" y="80" text-anchor="middle">shop:market</text>
<rect class="entity" x="10" y="94" width="90" height="24"/>
<text class="entity" x="55" y="110" text-anchor="middle">shop:market</text>
<rect class="attribute" x="104" y="94" width="110" height="24"/>
<text class="attribute" x="159" y="110" text-anchor="middle">:shop/name</text>
<rect class="value" x="218" y="94" width="100" height="24"/>
<text class="value" x="268" y="110" text-anchor="middle">"Market"</text>
<rect class="entity" x="10" y="124" width="90" height="24"/>
<text class="entity" x="55" y="140" text-anchor="middle">item:2</text>
<rect class="attribute" x="104" y="124" width="110" height="24"/>
<text class="attribute" x="159" y="140" text-anchor="middle">:grocery/done</text>
<rect class="value" x="218" y="124" width="100" height="24"/>
<text class="value" x="268" y="140" text-anchor="middle">true</text>
<line x1="322" y1="91" x2="366" y2="91" marker-end="url(#model-arrow)"/>
<text class="label small" x="344" y="82" text-anchor="middle">rule</text>
<rect class="entity dashed" x="372" y="64" width="70" height="54"/>
<text class="entity" x="407" y="95" text-anchor="middle">item:2</text>
<rect class="attribute dashed" x="446" y="64" width="184" height="24"/>
<text class="attribute" x="538" y="80" text-anchor="middle">:grocery/item</text>
<rect class="value dashed" x="446" y="94" width="184" height="24"/>
<text class="value small" x="538" y="110" text-anchor="middle">{:name "Eggs" :shop "Market" :done true}</text>
<text class="small muted" x="10" y="172">Bob writes the facts on the left. Nobody writes the line.</text>
<text class="small muted" x="10" y="188">A change to any of the four changes it the next time it is asked for.</text>
</svg>
</figure>

The relation a rule deduces needs its concept like any other. Without the concept above, the rule is refused, and the message gives the concept to write.

## Rules that read rules

A derived fact can be a condition of another rule. Bob wants to know which shops he still has to visit, and how much is left in each. First, what is left:

```clj
(concept :grocery/left :the demo.grocery/left :as boolean)

; An item still to buy.
(rule (deduce (?item :grocery/left true))
  (?item :grocery/item {:done false}))
```

Then a count of those, shop by shop. `(count ?item)` in the fact a rule deduces gathers the `?item`s that meet the conditions into one number. The rest of that fact says what is counted together: here its entity is `?shop`, so there is one count for each shop. The condition `(?shop :shop/name _)` says which shops there are, those with a name, whether or not an item is left at one.

```clj
(concept :shop/left :the demo.shop/left :as natural)

; How many items a shop still has for us.
(rule (deduce (?shop :shop/left (count ?item)))
  (?shop :shop/name _)
  (?item :grocery/shop ?shop :grocery/left true))
```

```clj
(?shop :shop/name ?name :shop/left ?left)
```

```clj
(shop:bakery :shop/name "Bakery" :shop/left 1)
(shop:market :shop/name "Market" :shop/left 0)
```

Both of the market's items are done, so no item meets the conditions for it and its count is 0: a shop Bob can skip. Leave out `(?shop :shop/name _)` and dialog refuses the rule. An item that is left would then be all that says there is a shop, so a shop with none could never have its 0.

When he remembers flour, one stored fact moves three derived ones: the flour's line, that it is left, and the bakery's count.

```clj
(assert (item:4 :grocery/name "Flour" :grocery/shop shop:bakery))
```

```clj
(shop:bakery :shop/name "Bakery" :shop/left 2)
(shop:market :shop/name "Market" :shop/left 0)
```

A number can also be typed where a rule counts. Dialog stores it, with a warning that the two compete:

```clj
(assert (shop:bakery :shop/left 9))
```

A read gives the newest of the two, so the bakery has 9 left until its count changes. With one more item on the list it has 3. Take that item off, and it has 9 again, not 2: the count's newer fact is gone, and the typed one is still there. The warning shows how to take it back:

```clj
(retract (shop:bakery :shop/left 9))
```

Sometimes the typed number is the right one. For a list Bob kept on paper last year he may know only how many items it had. That list is no shop with a name, so the rule counts nothing for it and nothing competes.

## What Bob has

The whole data model is eight concepts and three rules:

```clj
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/tag :the demo.grocery/tag :as text)
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)

(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})
(concept :grocery/left :the demo.grocery/left :as boolean)
(concept :shop/left :the demo.shop/left :as natural)

; A line of the list.
(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:value ?ticked :default false} coalesce ?done))

; An item still to buy.
(rule (deduce (?item :grocery/left true))
  (?item :grocery/item {:done false}))

; How many items a shop still has for us.
(rule (deduce (?shop :shop/left (count ?item)))
  (?shop :shop/name _)
  (?item :grocery/shop ?shop :grocery/left true))
```

Five relations are written and three are derived, and a reader cannot tell which is which from a question. That is the point of the split. What is stored is only what somebody decided: a name, a shop, that something is in the basket. Everything that follows from those decisions is a rule, so it cannot fall out of step with them.

The concepts and the rules are data as well. Each is stored as facts in the same tree as the groceries (see [Queries](./queries.md#rules) and [Definitions](./definitions.md#bobs-list)), and travels with them when the repository syncs. A text Bob writes tomorrow can say `:grocery/name` without declaring it again, since the name is looked up among the stored concepts.

The next chapter stays with the questions: what one can say, and what Dialog does to answer it. After that the list gets what it still lacks. So far every change was a line Bob typed, and an app does not type. [Commands](./commands.md) gives it a way to ask for a change.

## The forms so far

| Form | What it does |
|---|---|
| `(concept :short/name :the domain/name :as type)` | Gives a relation a short name and says what its value is |
| `:short/name*` in a fact or a pattern | Every value of the relation, where the plain name means the last |
| `(assert FACT)` | Writes a fact, which holds until it is retracted |
| `(rule (deduce FACT) condition…)` | A rule: the fact holds while the conditions are met |
| `(retract FACT)` | Takes a written fact back |
| `FACT`, with blanks | Asks for the facts that fit |
| `(query (deduce FACT) condition…)` | Asks for what a rule written so would hold, and keeps nothing |

| In a fact or a condition | Means |
|---|---|
| `?name` | A blank. The same name in two places is the same value |
| `_` | A blank nobody needs the value of |
| `(?e :a ?x :b ?y)` | Two relations of one entity |
| `{:name ?name}` | A record with at least this member |
| `(option ?x)` | The value, or nothing where there is none |
| `(unless condition)` | Holds when nothing matches the condition |
| `(?in name ?out)`, `({:a ?x :b ?y} name ?out)` | A formula: `?out` is computed from the input. Several inputs are a record |
| `(count ?x)` | In the fact a rule deduces: how many `?x` there are, 0 for none. The condition `(?n = (count ?x))` names it for others to read, `(?n > 3)` |

<div class="aside">

**Implementations.** The examples of this chapter are run by [`dialog-notation/tests/guide_model.rs`](https://github.com/dialog-db/dialog-db/blob/main/rust/dialog-notation/tests/guide_model.rs), in the chapter's order. What a concept means is in `dialog-notation/src/phase/resolve.rs`, and the rules are run by [`dialog-query`](https://github.com/dialog-db/dialog-db/tree/main/rust/dialog-query).

</div>
