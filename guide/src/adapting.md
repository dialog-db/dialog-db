# Joining Two Apps

Alice plans dinners in another app. It knows recipes and what each one needs, and every Saturday she copies the ingredients of that night's dinner onto the grocery list by hand. The two apps were written by different people who never spoke, and neither knows the other exists.

Both apps keep their facts in the repository, and a fact does not belong to the app that wrote it. So joining them takes no export, no API and no plugin. It takes rules.

## Another app's facts

The recipe app has a vocabulary of its own, in a domain of its own:

```clj
(concept :recipe/title :the app.recipe/title :as text)
(concept :recipe/needs :the app.recipe/needs :as entity)
(concept :food/name :the app.food/name :as text)
(concept :dinner/cook :the app.dinner/cook :as entity)

(assert (recipe:pancakes :recipe/title "Pancakes"))
(assert (recipe:pancakes :recipe/needs* food:flour))
(assert (recipe:pancakes :recipe/needs* food:eggs))
(assert (recipe:pancakes :recipe/needs* food:milk))
(assert (food:flour :food/name "Flour"))
(assert (food:eggs :food/name "Eggs"))
(assert (food:milk :food/name "Milk"))

(assert (dinner:1 :dinner/cook recipe:pancakes))
```

A recipe needs foods, a food has a name, and a dinner cooks a recipe. Nothing here says `grocery`. The grocery list, for its part, shows whatever has a `:grocery/name` and a `:grocery/shop`: that is all its [line](./model.md#a-rule) asks for.

## The rules between them

Bob says what one vocabulary means in the other:

```clj
; What a planned dinner needs is on the grocery list.
(rule (deduce (?food :grocery/name ?name))
  (_ :dinner/cook ?recipe)
  (?recipe :recipe/needs* ?food)
  (?food :food/name ?name))

; It is bought at the market.
(rule (deduce (?food :grocery/shop shop:market))
  (_ :dinner/cook ?recipe)
  (?recipe :recipe/needs* ?food))
```

Each is a fact of its own, so these are two rules. The first says a food that some planned dinner needs has a grocery name, the food's own. The second says where to get it.

The list was asked for nothing, and answers:

```clj
(select (?item :grocery/item ?line))
```

```clj
(food:eggs :grocery/item {:done false :name "Eggs" :shop "Market"})
(food:flour :grocery/item {:done false :name "Flour" :shop "Market"})
(food:milk :grocery/item {:done false :name "Milk" :shop "Market"})
(item:3 :grocery/item {:done false :name "Rye bread" :shop "Bakery"})
```

The rye bread is what this week's list had on it already.

<figure class="dg">
<svg class="dg" viewBox="0 0 640 190" width="640" height="190" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="The recipe app's facts on the left, the grocery list's rules and view on the right, and the rules between them that derive grocery names and shops from dinners and recipes">
<defs><marker id="adapt-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<rect class="alice" x="10" y="16" width="210" height="130" rx="6"/>
<text class="title alice" x="115" y="38" text-anchor="middle">the recipe app</text>
<rect class="value" x="26" y="50" width="178" height="24"/>
<text class="small" x="115" y="66" text-anchor="middle">dinner:1 cooks pancakes</text>
<rect class="value" x="26" y="80" width="178" height="24"/>
<text class="small" x="115" y="96" text-anchor="middle">pancakes need flour, eggs, milk</text>
<rect class="value" x="26" y="110" width="178" height="24"/>
<text class="small" x="115" y="126" text-anchor="middle">food:flour is named "Flour"</text>
<rect class="bob" x="420" y="16" width="210" height="130" rx="6"/>
<text class="title bob" x="525" y="38" text-anchor="middle">the grocery list</text>
<rect class="entity dashed" x="436" y="50" width="178" height="24"/>
<text class="small" x="525" y="66" text-anchor="middle">the line of an item</text>
<rect class="entity dashed" x="436" y="80" width="178" height="24"/>
<text class="small" x="525" y="96" text-anchor="middle">what is left, shop by shop</text>
<rect class="entity dashed" x="436" y="110" width="178" height="24"/>
<text class="small" x="525" y="126" text-anchor="middle">the row, the page</text>
<rect class="attribute" x="260" y="62" width="120" height="44" rx="4"/>
<text class="small" x="320" y="80" text-anchor="middle">a food a dinner needs</text>
<text class="small" x="320" y="96" text-anchor="middle">is a grocery item</text>
<line x1="222" y1="84" x2="258" y2="84" marker-end="url(#adapt-arrow)"/>
<line x1="380" y1="84" x2="418" y2="84" marker-end="url(#adapt-arrow)"/>
<text class="small muted" x="320" y="170" text-anchor="middle">Neither app changed. The rules read one vocabulary and deduce in the other.</text>
</svg>
</figure>

Flour, eggs and milk are on the list beside the bread. Nobody copied them, and nothing was stored for them. They are in the count of what is left at the market, and they have rows on the [page](./view.md), with checkboxes, because the row is a view of a line and these are lines. Every rule and view the list has applies to them, since those were written against relations and not against where the facts came from. So does the toggle, which reads a line and writes a tick.

When Alice plans another dinner, the list follows. When the dinner is cooked and its fact retracted, its ingredients leave the list by themselves.

The recipe app did nothing for this, and its author need never hear of it. That is what facts in the open buy. An app does not have to foresee who will want its data, and whoever wants it does not need permission from the app, only from the people whose repository it is.

## The tick that outlived its dinner

Bob ticks the flour in the shop. The [toggle](./commands.md#a-rule-that-writes) reads the flour's line and writes a fact, as for any item:

```clj
(food:flour :grocery/done true)
```

On Saturday the pancakes are eaten, the dinner is retracted, and its ingredients leave the list. The next week Alice plans pancakes again, as `dinner:2`. The list shows:

```clj
(food:eggs :grocery/item {:done false :name "Eggs" :shop "Market"})
(food:flour :grocery/item {:done true :name "Flour" :shop "Market"})
(food:milk :grocery/item {:done false :name "Milk" :shop "Market"})
```

The flour arrives already in the basket, and nobody buys any.

The rule made *the food* the item, so the tick was stored as a fact about flour, and flour is the same entity this week as last. The derived facts left with the dinner. The stored one had no reason to. This is the question of the [last chapter](./converging.md) in a new form: what is the thing this fact is about?

A tick is not about flour. It is about *this dinner's* flour.

## An item that is the right thing

So the item should be an entity that stands for one dinner's need of one food. [Adding an item](./commands.md#adding-an-item) had the same need, and got its entity from the command. A rule can make one the same way, with the formula `entity-from`:

```clj
(concept :grocery/need :the demo.grocery/need :as {:dinner entity :food entity})

; One dinner's need of one food, as a thing of its own.
(rule (deduce (?item :grocery/need {:dinner ?dinner :food ?food}))
  (?dinner :dinner/cook ?recipe)
  (?recipe :recipe/needs* ?food)
  ({:relation :demo.grocery/need :payload {:dinner ?dinner :food ?food}}
   entity-from ?item))

; A need is on the grocery list, under the food's name.
(rule (deduce (?item :grocery/name ?name))
  (?item :grocery/need {:food ?food})
  (?food :food/name ?name))

; It is bought at the market.
(rule (deduce (?item :grocery/shop shop:market))
  (?item :grocery/need _))
```

The same record always gives the same entity, so the need of `dinner:1` for flour is one item however often it is asked for, on any device. The need of `dinner:2` for flour is another.

Written beside the first two rules, these would give the list a second line for each food, because a rule written again in other words is another rule, and the first two are still in force. Dialog says so of the two that give a name when the second is applied, and shows the line that takes the first back. A rule is changed by taking the old one back. Every definition has a name, a hash of what it means, which Dialog gives when the text is applied, and `uninstall` takes a rule out by it:

```clj
(uninstall deduce:1:7U3mRX3PAhhhxHHcT4g5QGiQgGW5CCAs27U9shic7BNv)
(uninstall deduce:1:82YqQiEFAfvT6v8vEwY1HNYsuTyuGVfGWU6nXYhYGptG)
```

`retract` is for facts, and `uninstall` is for definitions. An `uninstall` that finds nothing to take out is refused, with everything applied beside it. A rule taken out answers nothing from then on. What it said stays in the space to be read, and writing the rule again puts it back in force. A rule that writes starts over when it is written again: one that reads what is stored writes for all of it that meets its conditions, as a new rule does. A concept is a single fact, so nothing of it is left once it is uninstalled.

The list shows the same three lines for Saturday's pancakes. Bob ticks the flour, and the fact is about the need. Next week's pancakes put flour on the list not done, because that is a need nobody has ticked.

The fix was not in the grocery list and not in the recipe app. It was in the rules between them, which are the only place that knows what a dinner's ingredient has to do with a line on a list.

## Clearing the basket

One rule of the list does not carry over. [Clear](./commands.md#one-command-many-writes) takes an item off the list by retracting its name and its shop. A need's name and shop are derived, and there is nothing stored to retract. So clear takes back the only stored fact the need has, its tick, and the flour Bob just bought is on the list again, not done.

What it means to clear a need is for the join to say, like everything else about a need. A command may have [more than one rule](./channels.md#a-rule-that-asks-for-more), so Bob adds one to the clear. He also replaces the first of his rules with one that has a condition more, uninstalling the old one by its name:

```clj
(concept :grocery/got :the demo.grocery/got :as boolean)

; Clearing the basket marks a dinner's need as got.
(rule (_ :grocery/clear! {:shop ?shop})
  (?item :grocery/need _)
  (?item :grocery/shop ?shop :grocery/done true)
  (assert (?item :grocery/got true)))

(uninstall deduce:1:C4SVRGNbCDE4wDjndBQuqLPeW7VyAQSkejbaVxQmH25N)

; One dinner's need of one food, until it is got.
(rule (deduce (?item :grocery/need {:dinner ?dinner :food ?food}))
  (?dinner :dinner/cook ?recipe)
  (?recipe :recipe/needs* ?food)
  ({:relation :demo.grocery/need :payload {:dinner ?dinner :food ?food}}
   entity-from ?item)
  (unless (?item :grocery/got true)))
```

Bob ticks the flour and clears the market's basket. Both rules receive the command. The list's own finds the flour and takes back its tick. Bob's writes `:grocery/got true` on the need, the need is no longer one, and its name and shop go with it. The eggs and the milk stay on the list, since they were not in the basket.

## What is left to want

The list began as one fact about oat milk. It now has a model, commands, a page, a second person, a place for what is one device's own, a way to ask the world for a price, an answer for two people writing at once, and a second app joined to it. Each of those was a few lines in the same notation, kept as data beside the groceries.

One thing has been written out by hand again and again. Every flag on the list would want a rule like the toggle's, and the notation has no word for "a flag with a toggle". [Metaprogramming](./metaprogramming.md) gives it one, with a rule. Before that, [Definitions](./definitions.md) follows one of Bob's rules from the text he typed down to what Dialog stores, since a rule about the notation works on exactly that.

<div class="aside">

**Implementations.** The examples of this chapter, the stale tick among them, are run by [`dialog-notation/tests/guide_adapting.rs`](https://github.com/dialog-db/dialog-db/blob/main/rust/dialog-notation/tests/guide_adapting.rs).

</div>
