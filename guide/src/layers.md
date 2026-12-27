# Layers and Commands

So far every fact went to one place, the branch, where it is stored and synced. Some facts should not be. Which item Bob has selected concerns only his phone. That he tapped a checkbox matters only until the list has changed. Dialog keeps such facts too, as ordinary facts, in a **layer** of their own.

This chapter and the next write facts in Dialog's notation. A fact is written as a list of its entity, its relation and its value:

```clj
(item:2 :grocery/done true)
```

`:grocery/done` is a short name for the relation `demo.grocery/done`. [Definitions](./definitions.md) shows how it gets that name. `(assert …)` around a fact writes it, `(select …)` around a pattern reads it, and a name that starts with `?` is a blank to fill.

## Where a fact is kept

A layer's name says what becomes of the facts in it:

| Layer | Its facts | Example |
|---|---|---|
| `:memory` | are stored in the branch, kept in its history, and synced | the grocery list |
| `:session` | stay on this device while the app is open | which item is selected |
| `:channel` | last for one turn, and are never stored or synced | a tap on a checkbox |

There can be more layers of each kind, each with a name after a colon. `session:draft` is another session layer, and `channel:outbox` another channel. Neither has to be declared. Reading one that does not exist reads an empty layer, and writing to one creates it. A named memory layer, such as `memory:holiday`, is stored and synced like the branch, so it does have to be declared.

A layer is a property of a fact, not of its relation. The same relation can hold facts in any layer.

## Naming the layer

A fact names its layer with `:in`, at the end:

```clj
(assert (item:2 :grocery/selected true :in :session))
(select (?item :grocery/selected true :in :session))
```

Most facts do not name one. Three rules say what they mean, and they are the same for reading and for writing:

| Written | Means |
|---|---|
| `(?item :grocery/done ?done)` | `(?item :grocery/done ?done :in :memory)` |
| `(_ :grocery/toggle! {:item ?item})` | `(_ :grocery/toggle {:item ?item} :in :channel)` |
| `(?item :grocery/done ?done :in :session)` | the layer it names |

So with no `:in`, a fact is in `:memory`. With a `!` at the end of the relation's name, it is in `:channel`. A fact cannot have both a `!` and an `:in`.

What a [rule](./queries.md#rules) derives is stored nowhere, and is in the layer its conclusion names: `:memory`, unless it says another. A read finds it as it finds a fact stored there. `(concept (?item :grocery/item {:name ?name} :in ?layer) (?item :grocery/name ?name :in ?layer))` concludes each item in the layer that holds its name. A `:memory` conclusion may read other layers, and the other way round.

A premise of a [concept](./definitions.md), a view or a rule follows the same table, whoever reads the definition. One that should see the session says `:in :session` itself. Where `:todo/open` is a concept that concludes in `:memory`, `(select (?t :todo/open {:title ?x} :in :session))` finds nothing. What a view derives is always in `:memory`, and a read of it in another layer is refused.

An app that never mentions a layer therefore works with the branch and its rules alone. A value that some other layer holds turns up in its reads only through a rule that reads other layers, with an `:in` that names one or with `:in _`.

## Reading more than one layer

Only two spellings read across layers. Both say so:

```clj
(select (?item :grocery/done ?done :in ?layer))   ; one value for each layer
(select (?item :grocery/done ?done :in _))        ; one value, out of all layers
```

With a variable, the answer has one row for each layer that holds a value, and `?layer` says which. With `_`, a relation that holds one value gives one: an election between the layers picks it. A relation that holds many gives them all.

The value `_` picks is not always the one written last. Layers share no clock. Each counts its own commits, and the election takes the value whose layer had counted higher when it was written. Say the quantity of the eggs, `:grocery/quantity`, is `2` in `:memory`, and Alice then writes `12` in `memory:holiday`:

```clj
(select (item:2 :grocery/quantity ?quantity :in _))
```

If `memory:holiday` has seen few commits, the answer is still `2`. If it has seen more, it is `12`, even where every one of them was about milk. A program that cares which layer wins names it, `:in memory:holiday`, or reads each with `:in ?layer` and chooses.

One more thing to know about `:in _`, for a relation that takes `any` type of value. Where one layer holds a text and another a number, a value written in the read, such as `"Eggs"`, is looked for among the texts alone, and is found. The same value in a variable that another premise binds is looked for among all of them, and is not found where the number is the one picked.

Both include the channel. A read with neither never sees a command.

## Commands

When Bob taps the checkbox next to the eggs, the app does not write that the eggs are done. The page may not know what done means for this list. It writes that he asked for it, and leaves the rest to a rule.

A request like this is a **command**. It is a fact in `:channel`, and there is nothing more to it. Its relation is declared like any other, by its plain name:

```clj
(claim (:grocery/toggle {:item entity}) :demo.grocery/toggle)
```

To **invoke** the command is to write the fact. On its own at the top level it needs no `assert`:

```clj
(:grocery/toggle! {:item item:2})
```

An **effect** receives it. Its first fact is its trigger. When a fact of the trigger comes to hold, the effect reads its other premises and does its writes:

```clj
(effect (_ :grocery/toggle! {:item ?item}) @name :demo.grocery/flip
  (?item :grocery/done ?done)
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))
```

The whole life of the command is one turn. It arrives, the effect fires, and its write goes to the branch in the same commit. Then the command is gone. Alice's laptop never sees it. What her laptop does see, after the next sync, is that the eggs are done.

If another device should react, use a fact that travels. Write a plain relation, without the `!`, into a layer both devices share. But an effect on such a fact runs on every device it reaches, the writer's own among them. A toggle written that way would run on Bob's phone and again on Alice's laptop, and the eggs would be not done after all.

So the fact has to say who should react. Name them in the value:

```clj
(assert (item:2 :grocery/ask {:to person:alice}))
```

Each device's effect then compares `:to` with its own user, kept in the session, and leaves the rest alone:

```clj
(effect (?item :grocery/ask {:to ?person}) @name :demo.grocery/asked
  (_ :grocery/user ?person :in :session)
  (assert (?item :grocery/done true)))
```

Or write the fact into a layer that only the one who should react listens to.

Several effects can have the same trigger, and all of them run. A command that nothing receives does nothing.

> ℹ️ The chapter on [identity](./identity.md) also speaks of commands and invocations. Those are UCAN's: signed requests from one key to another. A command here is a fact on one device, and nobody signs it.

### Who is the fact about?

The command above names no entity. A fact always has one, so Dialog derives it from the relation and the value, with the formula `entity-from`. In full, the invocation is:

```clj
({:relation :demo.grocery/toggle :payload {:item item:2}} entity-from ?invocation)
(?invocation :grocery/toggle {:item item:2} :in :channel)
```

The same relation with the same value always gives the same entity. Two things follow:

- If one turn holds the same command twice, it holds it once, and an effect runs once. Tapping twice in two turns runs it twice, so the eggs are done and then not done.
- An effect can use the entity to name what it creates. An `:grocery/add!` with the name `"Bread"` creates the same item each time, and not a second one. To get two, make the values differ, by a time for example.

Any fact can be written this way, not only a command. A premise that names no entity, `(:grocery/toggle! {:item ?item})`, matches any. A `select` writes a variable for it, `(select (?tap :grocery/toggle {:item ?item}))`, and a retraction writes the entity it means, or `_` for every one.

### Who may name a layer

A page invokes a command and does not say where it goes. An effect decides that: it can receive the command and write it on into `channel:outbox`, for a part of the app that talks to a server. Such a write has no `!`, since it names its layer:

```clj
(assert (:mail/invite {:to ?address} :in channel:outbox))
```

What a rule only derives, and does not write, is never in a channel, and a rule that names one in its conclusion is refused. So a rule that derives facts cannot invoke a command. Only an effect can.

## Rules and layers

Dialog runs the rules it finds in the session and memory layers. A rule written into a channel is data that passes through, and is not run.

<div class="aside">

**Implementations.** Layers are read and written together by a stack, [`dialog-repository/src/stack.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-repository/src/stack.rs). The meaning of `!` is pinned by the tests in [`dialog-notation/tests/channel_shorthand.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/channel_shorthand.rs), and invoking and receiving by [`commands.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/commands.rs) beside it.

</div>
