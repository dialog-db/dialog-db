# Channels

Four chapters have used commands without saying where a command is. [Layers](./layers.md) named the place: `:channel`. This chapter is about that layer: what a command is in full, how long it lasts, and how the same idea lets the list ask something of the world outside Dialog.

## The whole of a command

The `!` is a short way to name a layer. These two lines write the same fact:

```clj
(:grocery/toggle! {:item item:3})
(assert (:grocery/toggle {:item item:3} :in :channel))
```

A command is a fact in `:channel`, and there is nothing more to it. Its relation is claimed like any other, by its plain name. An effect receives either spelling, and a turn that holds both holds one fact.

That gives the full table of what a fact means when it does not spell its layer out, the same for reading and for writing:

| Written | Means |
|---|---|
| `(?item :grocery/done ?done)` | `(?item :grocery/done ?done :in :memory)` |
| `(_ :grocery/toggle! {:item ?item})` | `(_ :grocery/toggle {:item ?item} :in :channel)` |
| `(?item :grocery/done ?done :in :session)` | the layer it names |

A fact cannot have both a `!` and an `:in`. `(assert (:grocery/toggle! {:item item:3} :in :session))` is refused, because it names its layer twice.

## One turn

A fact in a channel lasts one **turn**. A turn begins when something arrives, a tap or a text that is applied, and it ends when everything that follows from it has been written.

<figure class="dg">
<svg class="dg" viewBox="0 0 640 176" width="640" height="176" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="During one turn a command is in the channel and an effect writes a fact to memory; after the turn the channel is empty and the fact remains">
<defs><marker id="chan-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<text class="title" x="110" y="20">before</text>
<text class="title" x="290" y="20">during the turn</text>
<text class="title" x="520" y="20">after</text>
<text class="label small" x="10" y="58">:channel</text>
<text class="label small" x="10" y="122">:memory</text>
<rect class="dashed" x="80" y="38" width="120" height="34"/>
<rect class="attribute" x="250" y="38" width="170" height="34"/>
<text class="small" x="335" y="59" text-anchor="middle">toggle {:item item:3}</text>
<rect class="dashed" x="470" y="38" width="160" height="34"/>
<rect class="value" x="80" y="102" width="120" height="34"/>
<text class="small" x="140" y="123" text-anchor="middle">item:3 done false</text>
<rect class="value" x="250" y="102" width="170" height="34"/>
<text class="small" x="335" y="123" text-anchor="middle">item:3 done true</text>
<rect class="value" x="470" y="102" width="160" height="34"/>
<text class="small" x="550" y="123" text-anchor="middle">item:3 done true</text>
<line x1="335" y1="72" x2="335" y2="100" marker-end="url(#chan-arrow)"/>
<text class="label small" x="345" y="90">effect</text>
<text class="small muted" x="320" y="162" text-anchor="middle">The command is gone when the turn ends. What an effect wrote is in one commit, and stays.</text>
</svg>
</figure>

Afterwards no question finds the command, whichever layer it asks in:

```clj
(select (?tap :grocery/toggle ?what :in :channel))
(select (?tap :grocery/toggle ?what :in _))
```

Both answer nothing. Three things follow from a command being this short-lived.

**A command is never synced.** Alice's laptop does not learn that Bob tapped. It learns that the bread is done, which is what the tap came to. An effect on a command therefore runs once, on the device where the command was invoked, and never again when the result reaches another device.

**Nothing has to clean up.** A request that was written to `:memory` would stay there as a fact, and something would have to retract it once it was handled, on every device it synced to.

**A rule cannot invoke one.** What a rule concludes holds for as long as its conditions do, and a fact in a channel lasts a turn. The two cannot both be true, so a rule that concludes a command is refused:

```clj
(rule (deduce (_ :grocery/toggle! {:item ?item}))
  (?item :grocery/done true))
```

```
(_ :grocery/toggle! {:item ?item}) concludes a channel fact: a deduction holds
while its premises hold, and a channel fact lasts one invocation
```

Only something that happens can put a fact in a channel: a person, the app, or an effect.

## An effect that asks for more

The list would be more use at the shop if it said what things cost. Dialog cannot know the price of butter. Something outside it can: a price service, which the app reaches over the network. The list needs a way to say "someone find out what this costs" without knowing who will.

That is a command again, with one difference. `:channel` is the channel an app's own effects listen on. A channel can also have a name of its own, and such a channel has an **outside end**, where the program that embeds Dialog reads what was written. An effect writes there by naming the layer, with no `!`:

```clj
(concept :shop/quote :the demo.shop/quote :as {:item entity :name text})

; Adding an item also asks what it costs.
(rule (?item :grocery/add! {:name ?name :shop ?shop})
  (assert (:shop/quote {:item ?item :name ?name} :in channel:prices)))
```

This is a second effect with the trigger the first `add` effect has. Several effects can receive one command, and all of them run: one puts the item on the list, and this one asks for its price. Neither knows of the other, so the price lookup was added to the app without touching what was there.

Bob adds butter. The item is on the list as before. On the outside end of `channel:prices` one fact has landed:

| the | of | is |
|---|---|---|
| `demo.shop/quote` | an entity made of the relation and the value | `{:item id:2m1Z… :name "Butter"}` |

No question finds it, in any layer. It was written for whoever is reading that channel from outside.

## The outside end, in Rust

The program that embeds Dialog holds a **stack**, which is the layers of one repository on this device. It asks the stack for a reader of the channel, and then waits for what lands there:

```rust
let prices: Entity = "channel:prices".parse()?;
let mut asked = stack.arrivals_rows(&prices).expect("a channel");

loop {
    // Every fact that landed on the channel since the last read, once.
    for fact in asked.next_rows().await {
        let Some((item, name)) = quote(&fact.is) else { continue };  // the record's two members
        let cents = price_service.lookup(&name).await?;
        apply(&format!("(:grocery/priced! {{:item {item} :cents {cents}}})")).await?;
    }
}
```

`quote` and `apply` are the host's own: one takes the two members out of the record, the other checks a text and applies it, as the host does for a tap on the page. A reader keeps its place. Each turn that wrote to the channel is kept until every reader has passed it, so a loop that was busy gets every quote it missed, once, oldest first. While nobody is reading, the channel keeps the facts of its latest turn alone, so a host that starts reading late finds the last quote and none before it. A channel is not stored, and what it held is gone when the app closes.

The host does its work, which here is a request to a price service, and then it does *not* write the price into the repository. It says what happened, the way a page says that a checkbox changed: it invokes a command.

```clj
(concept :grocery/priced :the demo.grocery/priced :as {:item entity :cents natural})
(concept :grocery/price :the demo.grocery/price :as natural)

; A price that comes back is kept with the item.
(rule (_ :grocery/priced! {:item ?item :cents ?cents})
  (?item :grocery/name _)
  (assert (?item :grocery/price ?cents)))
```

```clj
(:grocery/priced! {:item id:2m1Z397bT2Ztft1fLQMocbw6VDzCRjc3Ar7m2RFdeMdq :cents 249})
```

```clj
(select (?item :grocery/price ?cents))
```

```clj
(id:2m1Z397bT2Ztft1fLQMocbw6VDzCRjc3Ar7m2RFdeMdq :grocery/price 249)
```

What the price means for the list is in the list, as an effect, and not in Rust. The condition guards the write as it did for a [rename](./commands.md#a-condition-guards-a-write): a price that comes back for something cleared in the meantime is dropped. The price itself is a fact in `:memory`, so it syncs. Alice sees what the butter costs though her laptop never asked anyone.

<figure class="dg">
<svg class="dg" viewBox="0 0 640 150" width="640" height="150" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="An add command fires two effects; one writes a quote to channel:prices, the host reads it, asks a price service, and invokes a priced command whose effect stores the price">
<defs><marker id="out-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<rect class="attribute" x="10" y="20" width="96" height="34" rx="4"/>
<text class="small" x="58" y="41" text-anchor="middle">add!</text>
<rect class="attribute" x="150" y="20" width="110" height="34" rx="4"/>
<text class="small" x="205" y="41" text-anchor="middle">channel:prices</text>
<rect x="310" y="20" width="96" height="34" rx="4"/>
<text class="small" x="358" y="41" text-anchor="middle">host, in Rust</text>
<rect class="hash" x="456" y="20" width="110" height="34" rx="4"/>
<text class="small" x="511" y="41" text-anchor="middle">price service</text>
<rect class="attribute" x="310" y="96" width="96" height="34" rx="4"/>
<text class="small" x="358" y="117" text-anchor="middle">priced!</text>
<rect class="value" x="150" y="96" width="110" height="34" rx="4"/>
<text class="small" x="205" y="117" text-anchor="middle">price, in :memory</text>
<line x1="106" y1="37" x2="148" y2="37" marker-end="url(#out-arrow)"/>
<line x1="260" y1="37" x2="308" y2="37" marker-end="url(#out-arrow)"/>
<line x1="406" y1="31" x2="454" y2="31" marker-end="url(#out-arrow)"/>
<line x1="454" y1="45" x2="408" y2="45" marker-end="url(#out-arrow)"/>
<line x1="358" y1="54" x2="358" y2="94" marker-end="url(#out-arrow)"/>
<line x1="310" y1="113" x2="262" y2="113" marker-end="url(#out-arrow)"/>
<text class="label small" x="127" y="28" text-anchor="middle">effect</text>
<text class="label small" x="285" y="28" text-anchor="middle">reads</text>
<text class="label small" x="285" y="104" text-anchor="middle">effect</text>
<text class="label small" x="368" y="78">invokes</text>
</svg>
</figure>

Everything an app does to the world can take this shape: sending a mail, showing a notification, printing the list. An effect says that it should happen, into a channel. The host does it. If there is something to report, the host invokes a command, and an effect decides what the report means.

## The entity of a command

A command is written without an entity, and a fact always has one. Dialog derives it from the relation and the value, with the formula `entity-from`. In full, a toggle is:

```clj
({:relation :demo.grocery/toggle :payload {:item item:3}} entity-from ?invocation)
(?invocation :grocery/toggle {:item item:3} :in :channel)
```

The layer is no part of it. That is why [adding](./commands.md#adding-an-item) could use the command's entity for the new item, and why the same `add` on two devices gave [one butter](./sharing.md#two-people-one-list).

## The forms so far

| Form | What it does |
|---|---|
| `(:name! VALUE)` | A fact in `:channel`, for one turn |
| `(assert (:name VALUE :in :channel))` | The same fact, spelled out |
| `(assert (:name VALUE :in channel:NAME))` | A fact in a channel of that name, which the host reads from outside |

<div class="aside">

**Implementations.** The examples of this chapter are run by [`dialog-notation/tests/guide_channels.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/guide_channels.rs), the host's part with the same reader, read by `rows`, which does not wait. A channel and its two ends are [`dialog-repository/src/channel.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-repository/src/channel.rs), and the reader is [`stack/arrivals.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-repository/src/stack/arrivals.rs) beside it. The meaning of `!` is pinned by [`channel_shorthand.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/channel_shorthand.rs).

</div>
