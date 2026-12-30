# Layers

With Alice in the list, Bob's phone knows something that is no business of her laptop: which shop he is standing in. The page should put that shop's items in front of him. Written like every other fact, "Bob is at the bakery" would be stored, synced, and true on Alice's laptop too.

So far a fact had one place to be. This chapter gives it three, and uses the second.

It is a new week, and nothing on the list is bought yet: butter from the market, rye bread and flour from the bakery.

## Where a fact is kept

Every fact is in a **layer**, and the layer's name says what becomes of the fact:

| Layer | Its facts | In the grocery list |
|---|---|---|
| `:memory` | are stored in the repository, kept in its history, and synced | the items, the shops, what is done |
| `:session` | stay on this device while the app is open | the shop this device is in |
| `:channel` | last for one turn, and are never stored or synced | a tap on a checkbox |

Everything in the chapters before this one was in `:memory`, except the commands. They were in `:channel`, and the [next chapter](./channels.md) is about them.

A layer is a property of a fact, not of its relation. The same relation can hold facts in any layer, and a concept says nothing of one.

## A fact that stays here

A fact names its layer with `:in`, at the end:

```clj
(concept :grocery/here :the demo.grocery/here :as entity)

(assert (app:grocery :grocery/here shop:bakery :in :session))
```

This is a fact like the others, about the entity the [page](./view.md#a-list-is-rows-spread) is about. It is written and it can be asked for. What `:in :session` changes is where. A question that names no layer does not find it:

```clj
(select (app:grocery :grocery/here ?shop))
```

answers nothing, and a question that names the session does:

```clj
(select (app:grocery :grocery/here ?shop :in :session))
```

```clj
(app:grocery :grocery/here shop:bakery)
```

A fact or a pattern that names no layer means `:memory`. That is why nothing before this chapter had to say `:in`, and why an app that never mentions a layer works with the shared list alone. Nothing from a session turns up in its answers by accident.

The same holds in the other direction. `(select (item:3 :grocery/name ?name :in :session))` answers nothing, because the bread's name is in `:memory`.

## A rule names the layer it writes

The page should not assert facts by hand any more than it did for the list. Walking into a shop is a command, and the rule that receives it says where its write goes:

```clj
(concept :grocery/enter :the demo.grocery/enter :as {:shop entity})

; Walking into a shop says where this device is.
(rule (_ :grocery/enter! {:shop ?shop})
  (assert (app:grocery :grocery/here ?shop :in :session)))
```

```clj
(:grocery/enter! {:shop shop:bakery})
```

`:grocery/here` is written plainly, as one value, so entering the market later replaces the bakery, as a second name replaced the first in the [data model](./model.md#changing-a-fact-and-taking-one-back). The difference from a rule of the list is one `:in`. This write is in no commit, and no history remembers which shops Bob walked through.

## A rule reads across layers

What Bob wants in front of him is what is still to get in the shop he is in. That takes one fact from his session and the rest from the shared list, and a rule may read both:

```clj
(concept :grocery/nearby :the demo.grocery/nearby :as boolean)

; What is still to get in the shop this device is in.
(rule (deduce (?item :grocery/nearby true))
  (app:grocery :grocery/here ?shop :in :session)
  (?item :grocery/shop ?shop :grocery/left true))
```

Each condition says where it reads. The first names the session. The second names nothing, so it reads `:memory`, where it finds the items' shops and what the rule of the data model derives as left.

```clj
(select (?item :grocery/nearby true))
```

```clj
(item:3 :grocery/nearby true)
(item:4 :grocery/nearby true)
```

The rye bread and the flour, since Bob is at the bakery. What a rule deduces is stored nowhere, and is found in the layer its `deduce` names: `:memory` here, since it names none. The question above names none either, and finds it.

A view is a rule, so a view reads the session the same way:

```clj
; The shop this device is in, and what to get there.
(view/html (app:grocery :grocery/around [:aside
                                        [:h2 "You are at " ?where]
                                        [:ul ... (distinct ?row)]])
  (app:grocery :grocery/here ?shop :in :session)
  (?shop :shop/name ?where)
  (?item :grocery/nearby true)
  (?item :grocery/row {:html ?row}))
```

```html
<aside>
  <h2>You are at Bakery</h2>
  <ul>
    <li><input type="checkbox">Rye bread</li>
    <li><input type="checkbox">Flour</li>
  </ul>
</aside>
```

Its rows are the rows of the list, with the same checkbox and the same command behind it. Bob ticks the flour, and the flour leaves this view, because it is no longer left. He walks on to the market and the app invokes `(:grocery/enter! {:shop shop:market})`. Nothing in the repository changed, and the view is drawn again all the same:

```html
<aside>
  <h2>You are at Market</h2>
  <ul>
    <li><input type="checkbox">Butter</li>
  </ul>
</aside>
```

A [subscription](./view.md#drawing-it) watches the session as it watches the repository. To the view layer, a fact that changed is a fact that changed.

## What reaches Alice

Bob entered the bakery and ticked the flour. Alice's laptop pulls.

<figure class="dg">
<svg class="dg" viewBox="0 0 640 212" width="640" height="212" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="The memory layer is the same on Bob's phone and Alice's laptop after a sync; each device has a session of its own that the other never sees">
<defs><marker id="layer-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="8" markerHeight="8" orient="auto-start-reverse"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<rect class="bob" x="20" y="16" width="250" height="150" rx="6"/>
<text class="title bob" x="145" y="38" text-anchor="middle">Bob's phone</text>
<rect class="alice" x="370" y="16" width="250" height="150" rx="6"/>
<text class="title alice" x="495" y="38" text-anchor="middle">Alice's laptop</text>
<rect class="value dashed" x="36" y="50" width="218" height="42"/>
<text class="label" x="145" y="67" text-anchor="middle">:session</text>
<text class="small muted" x="145" y="83" text-anchor="middle">here: the bakery</text>
<rect class="value dashed" x="386" y="50" width="218" height="42"/>
<text class="label" x="495" y="67" text-anchor="middle">:session</text>
<text class="small muted" x="495" y="83" text-anchor="middle">here: nothing yet</text>
<rect class="hash" x="36" y="104" width="218" height="48"/>
<text class="label" x="145" y="123" text-anchor="middle">:memory</text>
<text class="small muted" x="145" y="140" text-anchor="middle">the list, the flour done</text>
<rect class="hash" x="386" y="104" width="218" height="48"/>
<text class="label" x="495" y="123" text-anchor="middle">:memory</text>
<text class="small muted" x="495" y="140" text-anchor="middle">the list, the flour done</text>
<line x1="258" y1="128" x2="382" y2="128" marker-start="url(#layer-arrow)" marker-end="url(#layer-arrow)"/>
<text class="small muted" x="320" y="120" text-anchor="middle">sync</text>
<text class="small muted" x="320" y="190" text-anchor="middle">Only :memory travels. A session is one device's own.</text>
</svg>
</figure>

On her laptop the flour is done. Where Bob is, her laptop has never heard: `(select (app:grocery :grocery/here ?shop :in _))`, which reads every layer, answers nothing there. So nothing is nearby, and her page has no aisle.

The two rules did travel, as rules do. So when Alice stops at the market on her way home and her phone, which pulled that morning, invokes `(:grocery/enter! {:shop shop:market})`, the rule Bob wrote for entering writes into *her* session, and his other rule answers her with the butter. Bob's phone still says the bakery.

One definition, shared, gives each device an answer of its own. The definition is in `:memory`. What it reads is partly in whichever session it runs beside.

## Reading more than one layer

Two spellings read across layers, and both say so:

```clj
(select (app:grocery :grocery/here ?shop :in ?layer))   ; a value for each layer that holds one
(select (app:grocery :grocery/here ?shop :in _))        ; one value, out of all layers
```

With a variable, the answer has a row for each layer that holds a value; the rows show the fact and not the layer. With `_`, a plain read gives one value, picked between the layers as a read picks between two stored facts, and a starred read gives every layer's.

The value `_` picks is not always the one written last. Layers share no clock. Each counts its own commits, and the pick goes to the value whose layer had counted higher when it was written. Say `:memory` holds a shop too, written long ago, and Bob then enters the bakery in a session that has seen few commits. The answer is the old shop until the session has counted further, and what it counts may be about anything. A program that cares which layer wins names it, `:in :session`, or reads each with `:in ?layer` and chooses.

The same count decides where a rule concludes a value into a layer from what another layer holds: a value saved into `memory:notes` can stay under one that a rule concludes there from `:memory`, and a read of `memory:notes` then goes on giving the concluded one. A rule that reads its premise in the layer it concludes into does not do this.

For a relation that takes `any` type of value, one layer may hold a text and another a number. A value written in a question that says `:in _`, such as `"Eggs"`, is looked for among the texts alone, and is found. The same value in a variable that another premise gives is looked for among all of them, and is not found where the number is the one picked.

Both include the channel. A question with neither never sees a command.

## Which layer

| It is | So it goes in | Because |
|---|---|---|
| something a person decided about the list | `:memory` | everyone should see it, and it should still be there tomorrow |
| something true of this device, now | `:session` | another device has its own answer: where it is, what is selected, what is half typed |
| something that happened | `:channel` | it holds for one turn, for the rules that read it, and then is gone |

A fact in the wrong layer shows as one of two bugs. Selection that jumps when someone else taps is a session fact written to `:memory`. A setting that is lost when the app restarts is a memory fact written to `:session`.

<div class="aside">

**Implementations.** The examples of this chapter are run by [`dialog-notation/tests/guide_layers.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/guide_layers.rs). Layers are read and written together by a stack, [`dialog-repository/src/stack.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-repository/src/stack.rs).

</div>
