# Sharing the List

Bob has a list that draws itself on his phone. A grocery list for one person is a note. The reason to build it this way is the second person: Alice wants to add the things she is out of, from her laptop, and see what Bob has already picked up.

The app so far ran on one phone, and no part of the app ran anywhere else. That stays so. Alice's laptop gets its own copy of what Bob built and the two copies are brought into agreement through a remote peer that stores blocks and runs nothing. [Identity](./identity.md) and [Sync](./sync.md) say how that works underneath. This chapter says who is who, what reaches Alice, and what two people writing at once do to the app Bob built.

## Who is who

Dialog has no user accounts. It has keys, and an app with more than one person in it meets these.

<figure class="dg">
<svg class="dg" viewBox="0 0 640 262" width="640" height="262" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Alice is a persona with a profile on her laptop and one on her phone; Bob is a persona with a profile on his phone; each peer holds a replica of the grocery list's repository">
<rect class="alice" x="20" y="16" width="360" height="40" rx="20"/>
<text class="title alice" x="200" y="41" text-anchor="middle">Alice, a persona</text>
<rect class="bob" x="440" y="16" width="180" height="40" rx="20"/>
<text class="title bob" x="530" y="41" text-anchor="middle">Bob, a persona</text>
<line class="dashed" x1="110" y1="56" x2="110" y2="84"/>
<line class="dashed" x1="290" y1="56" x2="290" y2="84"/>
<line class="dashed" x1="530" y1="56" x2="530" y2="84"/>
<rect x="20" y="84" width="180" height="120" rx="6"/>
<text class="title" x="110" y="106" text-anchor="middle">laptop, a peer</text>
<rect class="alice" x="36" y="116" width="148" height="26"/>
<text class="alice" x="110" y="134" text-anchor="middle">Alice's profile</text>
<rect class="hash" x="36" y="152" width="148" height="40"/>
<text class="label" x="110" y="170" text-anchor="middle">replica</text>
<text class="small muted" x="110" y="184" text-anchor="middle">of the grocery list</text>
<rect x="200" y="84" width="180" height="120" rx="6" transform="translate(0 0)"/>
<text class="title" x="290" y="106" text-anchor="middle">phone, a peer</text>
<rect class="alice" x="216" y="116" width="148" height="26"/>
<text class="alice" x="290" y="134" text-anchor="middle">Alice's profile</text>
<rect class="hash" x="216" y="152" width="148" height="40"/>
<text class="label" x="290" y="170" text-anchor="middle">replica</text>
<text class="small muted" x="290" y="184" text-anchor="middle">of the grocery list</text>
<rect x="440" y="84" width="180" height="120" rx="6"/>
<text class="title" x="530" y="106" text-anchor="middle">phone, a peer</text>
<rect class="bob" x="456" y="116" width="148" height="26"/>
<text class="bob" x="530" y="134" text-anchor="middle">Bob's profile</text>
<rect class="hash" x="456" y="152" width="148" height="40"/>
<text class="label" x="530" y="170" text-anchor="middle">replica</text>
<text class="small muted" x="530" y="184" text-anchor="middle">of the grocery list</text>
<text class="small muted" x="320" y="230" text-anchor="middle">One repository, the grocery list. Three replicas of it, one on each peer.</text>
<text class="small muted" x="320" y="246" text-anchor="middle">Two personas. Each is on a peer through a profile there.</text>
</svg>
</figure>

- **A repository** is the list itself: its facts, its rules and its history, under a key of its own. Sharing the list is sharing this.
- **A persona** is a person, wherever they are. Alice is one persona on her laptop and on her phone. What she is allowed to do, she is allowed to do as Alice.
- **A peer** is a device. It holds a **replica** of each repository it uses: a whole working copy that the app reads and writes with nobody else in the way.
- **A profile** is a persona on one peer: Alice on her laptop. It has a key of its own, kept on that device, and acts for her through a permission her persona signed for it.
- **A session** is a key a profile hands to one app or one task, with a permission for only what that needs. The page that shows the list holds a session's key and never the profile's.

## Whose list it is

Alice's laptop made the repository, so the repository's first permission is to Alice, for everything. Bob is in it because Alice's persona signed a permission to his: *Bob may read and write the grocery list*. That was the whole invitation. The remote peer the two of them sync through was told nothing about it beforehand. When Bob's phone pushes what he built, a remote that checks permissions follows the chain of signatures, from the repository to Alice to Bob to the phone that is asking, before it stores a block (see [Capabilities](./identity.md#capabilities)).

The permission is to Bob's persona, so it holds for a laptop of his as well as his phone, without Alice doing anything twice.

Bob's phone has pushed. Alice's laptop **pulls**.

## What arrives

A pull brings the repository's facts. The groceries are facts, so they arrive. So does more than the groceries:

| | On Alice's laptop after the pull |
|---|---|
| The items and the shops | there: they are stored facts |
| The claims, which give the relations their short names | there: a claim is stored under each name it gives |
| The rule that derives a line of the list | there: a rule is stored as facts, in the same tree |
| The effects that receive toggle, add, rename and clear | there, for the same reason |
| The views that draw a row, a shop's list and the page | there: a view is stored as rules too |

Her laptop was never given the claims, the rule, the effects or the views as text. Each week's list starts over, and this week's has two things on it, both from the bakery. It asks for the lines, and gets them:

```clj
(select (?item :grocery/item ?line))
```

```clj
(item:3 :grocery/item {:done false :name "Rye bread" :shop "Bakery"})
(item:4 :grocery/item {:done false :name "Flour" :shop "Bakery"})
```

Alice has the rye bread at home after all, and ticks it:

```clj
(:grocery/toggle! {:item item:3})
```

The command was invoked on her laptop, and the effect that received it is the one Bob wrote on his phone. The bread is done.

Bob did not ship Alice a program and then some data for it to open. What the list *does* came with what the list *holds*. When Bob adds a rule tomorrow, Alice's next pull brings it, and her list answers as his does.

The page came the same way. A view is stored as rules, so the page on her laptop asks for the one question of [The View](./view.md#drawing-it) and draws the answer, and it holds the markup that arrived to the same checks as markup written there. It takes one thing more of Bob. A view needs no claim in the text that defines it, but a short name means something on another device only through a stored claim. So before he pushes, he claims the relations of his three views, and the claims travel with the rest:

```clj
(concept :grocery/row :the demo.grocery/row :as {:html any})
(concept :shop/list :the demo.shop/list :as {:html any})
(concept :grocery/page :the demo.grocery/page :as {:html any})
```

## Two people, one list

Now both write, and neither waits for the other. Alice is at her desk and Bob is on the tram with no signal.

Alice ticked the bread. She also remembers butter, and adds it:

```clj
(:grocery/add! {:name "Butter" :shop shop:market})
```

Bob, on the tram, remembers butter too, and adds it on his phone with the same command.

At this moment the two replicas disagree. Bob's says the bread is still to buy. Alice's says it is done. Each has a butter the other has never heard of.

<figure class="dg">
<svg class="dg" viewBox="0 0 640 214" width="640" height="214" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Alice's replica and Bob's replica differ after each wrote alone, and hold the same three lines after each has pulled the other's changes">
<defs><marker id="share-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<text class="title alice" x="20" y="20">Alice's laptop</text>
<text class="title bob" x="240" y="20">Bob's phone</text>
<text class="title" x="460" y="20">both, after syncing</text>
<rect class="alice" x="20" y="32" width="170" height="24"/>
<text class="small" x="28" y="48">☑ Rye bread</text>
<rect class="alice" x="20" y="60" width="170" height="24"/>
<text class="small" x="28" y="76">☐ Flour</text>
<rect class="alice" x="20" y="88" width="170" height="24"/>
<text class="small" x="28" y="104">☐ Butter</text>
<rect class="bob" x="240" y="32" width="170" height="24"/>
<text class="small" x="248" y="48">☐ Rye bread</text>
<rect class="bob" x="240" y="60" width="170" height="24"/>
<text class="small" x="248" y="76">☐ Flour</text>
<rect class="bob" x="240" y="88" width="170" height="24"/>
<text class="small" x="248" y="104">☐ Butter</text>
<rect x="460" y="32" width="170" height="24"/>
<text class="small" x="468" y="48">☑ Rye bread</text>
<rect x="460" y="60" width="170" height="24"/>
<text class="small" x="468" y="76">☐ Flour</text>
<rect x="460" y="88" width="170" height="24"/>
<text class="small" x="468" y="104">☐ Butter</text>
<line x1="414" y1="72" x2="456" y2="72" marker-end="url(#share-arrow)"/>
<text class="small muted" x="20" y="136">Alice ticked the bread</text>
<text class="small muted" x="20" y="152">and added butter.</text>
<text class="small muted" x="240" y="136">Bob added butter.</text>
<text class="small muted" x="460" y="136">One butter. The bread is done.</text>
<text class="small muted" x="20" y="186">Each butter is the entity made of the same command, so the two are one item.</text>
<text class="small muted" x="20" y="202">Nobody ticked the bread on Bob's phone, and nobody had to: the fact arrived.</text>
</svg>
</figure>

Bob's tram comes out of the tunnel. His phone pulls what Alice's laptop pushed, merges it with his own and pushes, and her laptop pulls the result. Both replicas now answer:

```clj
(id:2m1Z397bT2Ztft1fLQMocbw6VDzCRjc3Ar7m2RFdeMdq :grocery/item
  {:done false :name "Butter" :shop "Market"})
(item:3 :grocery/item {:done true :name "Rye bread" :shop "Bakery"})
(item:4 :grocery/item {:done false :name "Flour" :shop "Bakery"})
```

Two things went right.

**The bread is done on both.** Alice wrote one fact. The merge carried that fact to Bob's replica, and his rules derived the line from it. On his phone the page was showing the list, so its [subscription](./view.md#drawing-it) saw the fact arrive and the view layer got one edit: tick one checkbox. The page cannot tell an edit that came from Bob's thumb from one that came from Alice's laptop.

**There is one butter.** Two people added the same thing without knowing of each other, which with most lists means two lines to tidy up. Here each `add` made its item's entity from the command's relation and value (see [Adding an item](./commands.md#adding-an-item)). Same command, same entity, on any device. The two replicas each wrote the same three facts about the same item, and a merge of a fact with itself is that fact.

This was decided when the `add` effect was written, with nobody thinking about sync. An app whose replicas merge has no place to put a fix afterwards, since no server sees both writes and picks. Whether two people's changes come out as one sensible list is decided by what the facts are.

Butter was easy, because both said the same thing. Two people can also say different things about the same item, and [a later chapter](./converging.md) is about that.

## What does not belong to both

With Alice in the list, some of what an app keeps is plainly not hers to see. Bob is standing in the bakery, and his page should show the bakery's items first. If "the shop I am in" were written like every other fact, it would sync, and Alice's laptop would decide she is in a bakery.

Until now there was one place a fact could be: the repository, which is stored and shared. An app with two people needs a second place, for what is true on this device only. The next chapter gives it one.

<div class="aside">

**Implementations.** What a pull brings, and what the two replicas come to, are run by [`dialog-notation/tests/guide_sharing.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/guide_sharing.rs). Peers and sessions are in [`dialog-peer`](https://github.com/dialog-db/dialog-db/tree/feat/notation-integration/rust/dialog-peer), and a profile's own type in [`dialog-effects/src/authority.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-effects/src/authority.rs).

</div>
