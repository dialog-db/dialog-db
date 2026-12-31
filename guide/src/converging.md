# When Both Change Something

Alice and Bob [added the same butter](./sharing.md#two-people-one-list) and it came out as one item. That was the easy case, because both said the same thing. This chapter is about the other cases: two people, offline from each other, saying different things about one item. There is nobody to ask which of them is right, since no server sees both writes. So the list has to come out the same on both devices from the facts alone, and Bob, who wrote the data model, decides what "the same" should be.

[Sync](./sync.md#when-both-change-the-same-thing) says how a merge keeps the facts. This chapter is about choosing, for each relation, which answer two writers should come to.

## Two names for the bread

Alice has put "Bread" on next week's list. On the tram Bob makes it "Rye bread". At her desk Alice makes it "Sourdough". Each device shows its own name, and each is right about what its owner typed.

Then they sync. A merge never throws a fact away because another disagrees with it, so both replicas now store both names. But the list reads the name plainly, and a plain read gives one:

```clj
(select (item:3 :grocery/name ?name))
```

It answers with one name, and with the same one on Bob's phone and on Alice's laptop. Which of the two is decided by an **election** over the stored facts: the write whose commit had seen more history wins, and a hash breaks a tie. No clock is consulted, and no device has to hear from the other to agree with it.

One of them finds their name gone from the page. That is the right outcome for a name. A list can only show one, any rule for choosing is as good as another as long as both devices use it, and the person who lost can see it and type again. When Bob then writes "Rye sourdough", his write has seen both earlier names, so it replaces the winner on both devices.

This is what a relation named plainly means once there are two writers: *the last word*, where "last" is something every replica works out alike.

## Two ticks

Bob ticks the bread in the shop. Alice, who has not synced, ticks it at home because she found a loaf in the freezer.

A toggle flips. If Alice's tap were replayed on Bob's phone, the bread would flip twice and be back on the list. It is not, and the reason is in [Channels](./channels.md#one-turn): a command never travels. Each tap met the conditions of the toggle's rule for one turn, on the device where it happened. Each time the rule read `false` and wrote one fact, `(item:3 :grocery/done true)`. What syncs is two copies of that fact, which is one fact. The bread is done.

The rule turned a request that depends on when it runs, *flip*, into a fact that does not, *done is true*. A command is relative to the moment and stays on its device. A fact is a statement, and statements merge.

## How many

The list gets a quantity, and the first idea is a relation like the name:

```clj
(concept :grocery/quantity :the demo.grocery/quantity :as natural)
```

Bob wants two loaves, because his parents are coming. Alice wants three, because hers are. Each writes a quantity, they sync, and the election picks one of the two numbers. Both devices agree on it, and one family is a loaf short without anyone having been told.

For a name, the last word was fine. For an amount it is wrong, and no better election would fix it: the trouble is that a plain write says *this in place of that*, and a plain read shows one of two things that are both true. Bob asked for two, *and* Alice asked for three.

So both are kept. Each ask is written with a star, which adds a value beside the others, and what to make of them is said where they are read. The star would do that for `:grocery/quantity` too. Bob gives the asks a relation of their own, so that nobody reads or writes one plainly by habit:

```clj
(concept :grocery/want :the demo.grocery/want :as natural)

(assert (item:3 :grocery/want* 2))   ; on Bob's phone
(assert (item:3 :grocery/want* 3))   ; on Alice's laptop
```

After the sync both replicas hold both:

```clj
(select (item:3 :grocery/want* ?n))
```

```clj
(item:3 :grocery/want* 2)
(item:3 :grocery/want* 3)
```

A read can pick from them by rank. `(max ?n)` in the place of the value takes the greatest, and `(min ?n)` the least:

```clj
(select (item:3 :grocery/want* (max ?n)))
```

```clj
(item:3 :grocery/want* 3)
```

Bob gives the answer a name, so the rest of the list does not have to know how it is come by:

```clj
(concept :grocery/amount :the demo.grocery/amount :as natural)

; How many to buy: the most anyone asked for.
(rule (deduce (?item :grocery/amount ?most))
  (?item :grocery/want* (max ?most)))
```

Three loaves, on both devices. Nobody's ask was dropped to get there, and the answer does not depend on who synced first or whose commit was deeper. It depends on the two numbers.

<figure class="dg">
<svg class="dg" viewBox="0 0 640 190" width="640" height="190" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Two values written apart: read as one value an election picks one of them; kept as many, a pick takes the greatest">
<defs><marker id="conv-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<text class="title" x="10" y="20">written apart</text>
<text class="title" x="250" y="20">stored after the sync</text>
<text class="title" x="470" y="20">what a read answers</text>
<rect class="bob" x="10" y="36" width="150" height="26"/>
<text class="small" x="85" y="54" text-anchor="middle">Bob: 2</text>
<rect class="alice" x="10" y="68" width="150" height="26"/>
<text class="small" x="85" y="86" text-anchor="middle">Alice: 3</text>
<rect class="value" x="250" y="36" width="150" height="26"/>
<text class="small" x="325" y="54" text-anchor="middle">2</text>
<rect class="value" x="250" y="68" width="150" height="26"/>
<text class="small" x="325" y="86" text-anchor="middle">3</text>
<line x1="164" y1="65" x2="246" y2="65" marker-end="url(#conv-arrow)"/>
<line x1="404" y1="55" x2="466" y2="46" marker-end="url(#conv-arrow)"/>
<line x1="404" y1="75" x2="466" y2="118" marker-end="url(#conv-arrow)"/>
<rect class="hash" x="470" y="34" width="160" height="40"/>
<text class="label small" x="550" y="50" text-anchor="middle">:grocery/quantity</text>
<text class="small muted" x="550" y="66" text-anchor="middle">one of them, by election</text>
<rect class="hash" x="470" y="100" width="160" height="40"/>
<text class="label small" x="550" y="116" text-anchor="middle">:grocery/want* (max …)</text>
<text class="small muted" x="550" y="132" text-anchor="middle">3, the greatest</text>
<text class="small muted" x="10" y="168">The merge is the same in both cases: it keeps what each wrote.</text>
<text class="small muted" x="10" y="184">What differs is the question the model asks of it.</text>
</svg>
</figure>

## A rule that writes on both devices

Bob wants a new item to have a shelf from the start:

```clj
(concept :grocery/shelf :the demo.grocery/shelf :as text)

(rule (?item :grocery/name _)
  (unless (?item :grocery/shelf _))
  (assert (?item :grocery/shelf "unsorted")))
```

This rule has no command among its conditions. It reads a stored fact, and a stored fact syncs, so the rule reads it on every device the name reaches. Alice adds butter. Her laptop files it under "unsorted", and she moves it to "dairy". Then Bob syncs. The butter's name arrives on his phone, the rule reads it there too, and the butter is still under "dairy", on both devices.

It stays because of the `unless`. The butter's shelf arrives with its name, so on Bob's phone the butter has a shelf already and there is nothing to do. A new name later leaves it there too. If Alice takes the shelf away, the butter has none, and the rule files it under "unsorted" again.

Counting is the case to keep away from `assert`. A rule that reads a number, adds one and asserts it does so on each device. One item can be counted twice, and two devices that count at once each store a total of their own, of which a read finds one. Dialog warns of such a rule and shows the one to write. A rule that deduces the count reads what is there and stores nothing, so it counts each item once wherever it runs:

```clj
(concept :shop/size :the demo.shop/size :as natural)

(rule (deduce (?shop :shop/size (count ?item)))
  (?shop :shop/name _)
  (?item :grocery/shop ?shop))
```

## Choosing, relation by relation

Each of these has an answer to *what if two people write it at once*, and Bob chose each by asking what the fact means.

| Relation | Two writers come to | Because |
|---|---|---|
| `:grocery/name` | one name, by election | a line shows one name, and the loser can see it and retype |
| `:grocery/done` | done, when both ticked; one of the two, by election, when one ticked and one unticked | two ticks wrote the same fact, and a tick against an untick is two words about one thing |
| `:grocery/shop` | one shop, by election | an item is bought in one place |
| `:grocery/tag*` | every tag either gave | tags add up |
| `:grocery/want*`, read with `max` | the greater amount | both asks are true, and too much bread beats too little |
| the item itself | one item, when both added the same thing | its entity is made of what was asked for |
| `:grocery/price` | one price, by election | an item shows one price, and either answer of the service will do |

There are three tools in that table and no more. A plain write and a plain read take the last word. Starred, a relation keeps every word, to be read whole or through `max` or `min`. And an entity made of what a thing *is* makes two people's new things one thing.

None of them is a way to resolve a conflict after it happened. Each is a decision about what the facts are, made before anyone was offline. A model that needs a conflict resolved has usually stored what follows, such as a total, where it should have stored what each person said and derived the total with a rule.

<div class="aside">

**Implementations.** The examples of this chapter are run on two replicas by [`dialog-notation/tests/guide_converging.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/guide_converging.rs). The election is described in [Sync](./sync.md#when-both-change-the-same-thing).

</div>
