# Commands

Bob's list has data and no way to change it but a line he types. An app does not type. It has a checkbox, and when Bob taps the one next to the bread, something has to put the bread in the basket.

The page could write the fact itself. It would read the item's line, work out the opposite of `done`, and assert it. Then every page that shows a checkbox has to know what a tap means for this list, and so does every script and every other app that wants to tick something off. When the meaning changes, they all change.

Dialog splits the two. Whoever sees the tap says only that it happened. What it means is said once, beside the [data model](./model.md) it changes.

## A tap is a fact

That something happened is a fact like any other, in a relation with a concept:

```clj
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
```

Its value is a record that says which item was tapped. The page writes the fact with a `!` after the relation's name:

```clj
(:grocery/toggle! {:item item:3})
```

A fact written this way is a **command**, and writing it is **invoking** the command. Its relation is declared by a concept like any other, and the `!` is what makes the fact a command. The `!` says that this fact is not to be kept. It is there for one turn, long enough for whoever cares to see it, and then it is gone. It is never stored, so it is not among the facts a question finds:

```clj
(select (?tap :grocery/toggle ?what))
```

answers nothing. ([Channels](./channels.md) says where such a fact lives while it does.)

A command is written without an entity, and at the top level without an `assert`.

Bob's tap is accepted, with a warning:

```
no rule reads this command
```

The bread is as it was. A command changes nothing. It is a request, and so far no rule has it among its conditions.

## A rule that writes

This rule has the toggle among its conditions. The rules of the data model deduce a fact. This one asserts one:

```clj
; Toggling an item flips whether it is done.
(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))
```

The command is a condition like the two after it. It is met while the command is there, which is one turn. `(assert …)` says what to write, and it writes as it does on a line of its own: the fact is stored. Read it as: *while there is a toggle for an item, the opposite of what its line says for `done` is asserted*.

The parts may stand in any order. This is the same rule, and Dialog stores the two as one:

```clj
(rule (assert (?item :grocery/done ?flipped))
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (_ :grocery/toggle! {:item ?item}))
```

Bob writes the command first, since that is what he looks for when he reads one.

Bob taps again:

```clj
(:grocery/toggle! {:item item:3})
```

```clj
(select (item:3 :grocery/item ?line))
```

```clj
(item:3 :grocery/item {:done true :name "Bread" :shop "Bakery"})
```

Follow what happened. The command was there for a turn, and the rule read it, with `?item` as `item:3`. The next condition read the bread's line, which a rule of the [data model](./model.md#a-rule) deduces, and found `false` there, since nobody had said anything about the bread being done. The formula turned it into `true`. The rule wrote one fact, `(item:3 :grocery/done true)`, and the command was gone.

The write is an ordinary stored fact, so everything derived from it follows. The line says `:done true`, the bread is no longer left, and the bakery's count went from two to one.

The rule read the line and not the stored `:grocery/done`. That is why a first tap works on an item nobody has ticked before: the line always has a `done`, and the stored relation may have none.

A second tap takes the bread out again. But two taps in one turn are one:

```clj
(:grocery/toggle! {:item item:3})
(:grocery/toggle! {:item item:3})
```

The bread goes from done to not done, once. The two lines are the same fact, and a turn that holds a fact twice holds it once. A text that is applied as a whole is one turn.

A tap on an item that is not on the list, `(:grocery/toggle! {:item item:99})`, does nothing. The command is read, the next condition finds no line, and so there is nothing to write. A tap on something that is no item at all is refused where it is written, by the command's concept: `(:grocery/toggle! {:item "eggs"})` says `"eggs"` is no entity.

## Now, and next

Every rule is read the same way: what it says holds while its conditions are met. A command is a condition that is met for one turn, so the conditions of a rule that reads one are met for that turn, whichever verb it has. What differs is what the rule says.

`deduce` says what is so now. Its fact is part of what a select reads for as long as the conditions are met. Nothing is stored, so when a condition goes, the fact goes with it.

`assert` and `retract` change what comes next. The fact is written to the repository, or taken out of it. What is stored carries over from one turn to the next, so the fact stays after the conditions have gone, until something retracts it.

| | `deduce` | `assert`, `retract` |
|---|---|---|
| Says | what is so now | what is stored from here on |
| When the conditions end | the fact goes | the fact stays |
| In one rule | any number of `deduce` | any number of `assert` and `retract` |

A rule does one or the other. One with a `deduce` beside an `assert` or a `retract` is refused.

Which to write is one question: *should the fact go when its conditions go?* Then `deduce`. *Should it stay until someone changes it?* Then `assert`. An item counts as left whenever its line says it is not done. Tick it and it is no longer left, with nobody taking anything back, so the data model deduces `:grocery/left`:

```clj
(rule (deduce (?item :grocery/left true))
  (?item :grocery/item {:done false}))
```

Written with `assert`, the same rule would store that the eggs are left the first time they are not done, and the fact would still be there after Bob had ticked them. The toggle is the other case. The tap is gone after its turn, and the tick has to stay.

Whoever reads a name does not have to know which verb is behind it. `:grocery/name` is stored for the items Bob wrote, and in [Joining Two Apps](./adapting.md) a rule deduces it for what a dinner needs, a case the list never planned for. Every select and every rule that reads `:grocery/name` takes both alike. That is why the verb is said in the rule that says the fact, and no reader repeats it. Only a rule that retracts the name has to know, since there is nothing stored to take back where it is deduced.

The verb and the command are separate choices. A deduction may have a command among its conditions, and then its fact holds for the turn of the command and is gone with it. Bob uses one to say which taps count, those on something that is on the list:

```clj
(concept :grocery/tapped :the demo.grocery/tapped :as boolean)

; An item is tapped while there is a toggle for it, and it is on the list.
(rule (deduce (?item :grocery/tapped true))
  (_ :grocery/toggle! {:item ?item})
  (?item :grocery/name _))
```

During the turn of a tap on the bread, `(item:3 :grocery/tapped true)` holds, and another rule can have it as a condition and write. After the turn a select for it finds nothing, and what that other rule wrote is still there.

No rule is a procedure that some code has to call. Every rule is stored in the repository with the data, and Dialog runs it where the data is.

A rule may read two commands. Its conditions are met in a turn that holds both. A command is gone after its turn, so with one tap now and the other a moment later they are never met.

A rule that writes may also read stored relations and no command. It writes while all its conditions are met, whichever fact came last and whoever wrote it. That suits a note to keep about what is stored. Bob wants to keep where he last bought a thing, once it is in the basket and has a shop:

```clj
(concept :grocery/last-shop :the demo.grocery/last-shop :as entity)

(rule (?item :grocery/done true)
  (?item :grocery/shop ?shop)
  (unless (?item :grocery/last-shop ?shop))
  (assert (?item :grocery/last-shop ?shop)))
```

It makes no difference which came first, the tick or the shop. The `unless` says when there is nothing left to do: once the shop is written down, the conditions are no longer met.

A rule runs while its conditions are met, so one that writes has to end what it acted on, in one of three ways. It reads a command, which is gone after its turn. It retracts something it reads. Or it has an `unless` that its own write brings to an end. One that does none of them would have its conditions met for good, and write the same thing at every turn, so the commit fails. [What a rule wrote](#what-a-rule-wrote) shows each.

So "while there is a toggle, flip it" writes one flip for each tap, because the tap ends with its turn. "While `done` has a value, flip it" has no end, because its conditions are met again after each flip:

```clj
(rule (?item :grocery/done ?done)
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))
```

Dialog warns of it where it is defined. Applied to a list with an item to flip, the commit fails and nothing of it is stored. Where the items come later they are stored, and the rule is set aside for them and writes nothing for them.

## What a rule wrote

What a rule asserted is a stored fact like one a person wrote. It stays when the conditions end, and anybody can change it. What happens then is decided by how the rule ends its own conditions, and that is easiest to see by following one fact.

The market keeps a list of its products and the aisle each is in. An item can say which product it is, and Alice has put milk on the list:

```clj
(concept :product/aisle :the demo.product/aisle :as natural)
(concept :grocery/product :the demo.grocery/product :as entity)
(concept :grocery/aisle :the demo.grocery/aisle :as natural)

(assert (product:milk :product/aisle 4))
(assert (item:5 :grocery/name "Milk" :grocery/shop shop:market :grocery/product product:milk))
```

Bob wants each item to know its aisle:

```clj
; An item is in the aisle the market keeps its product in.
(rule (?item :grocery/product ?product)
  (?product :product/aisle ?aisle)
  (assert (?item :grocery/aisle ?aisle)))
```

Dialog refuses it, and nothing is stored:

```
this rule acted on `(product:milk :product/aisle 4)` and
`(item:5 :grocery/product product:milk)`, and everything it reads holds as
before: it would act again for good.
```

After the rule has written the aisle, the milk is still that product and the product is still in that aisle. Nothing says the rule is finished with the milk. Once a commit has settled, the conditions of a rule may not still be met by the facts it acted on.

Written before there is any milk, the same rule is accepted, since only a fact it acts on shows whether it ends. When Alice adds the milk later, her commit goes through and the milk is on the list. The rule writes nothing for it. What was set aside is noted on this device, in the layer `:session` that [Layers](./layers.md) explains, and can be asked for. The answer says which facts the rule would not have ended:

```clj
(concept :rule/set-aside :the dialog.rule/set-aside :as text)

(select (?rule :rule/set-aside* ?why :in :session))
```

A command is not set aside in part for what it asks itself. Where it gives a place its collection cannot have, or a rule answers it in a layer nobody declared, the command is refused and nothing of it is stored. The error says what could not be written, and the `(uninstall …)` that takes the rule out, which is not refused. So a move to a place that the command gives does not take the value out and leave it nowhere, though two rules make it. A place that a stored fact or a deduction gives is still set aside, since it may be another person's. Write a move to such a place as one rule: it does both or neither.

A rule can be finished by taking away what it read. One that moves a message from an inbox to a queue asserts it in the queue and retracts it from the inbox, and then there is no message left for it to move:

```clj
(concept :inbox/message :the demo.inbox/message :as text)
(concept :queue/message :the demo.queue/message :as text)

(rule (?box :inbox/message* ?message)
  (assert (?box :queue/message* ?message))
  (retract (?box :inbox/message* ?message)))
```

Bob's rule should leave the product on the milk. So its own write has to end its conditions, which takes a **guard**: an `unless` about the very fact the rule writes.

```clj
; An item with no aisle gets the one the market keeps its product in.
(rule (?item :grocery/product ?product)
  (?product :product/aisle ?aisle)
  (unless (?item :grocery/aisle _))
  (assert (?item :grocery/aisle ?aisle)))
```

The milk has no aisle, so the conditions are met and the rule writes aisle 4. Now the milk has one, the guard is no longer met, and the rule is finished with it.

The market has moved things about, and Bob, standing in it, corrects the list:

```clj
(assert (item:5 :grocery/aisle 7))
```

The milk stays in 7. It has an aisle, and that is all this guard asks. For the same reason it stays in 7 when the market changes its own list to aisle 5.

The guard could ask for more. With the rule's own variable in place of the `_`, it is met whenever the item's aisle is not the market's:

```clj
; An item is in the aisle the market keeps its product in, whatever anyone writes.
(rule (?item :grocery/product ?product)
  (?product :product/aisle ?aisle)
  (unless (?item :grocery/aisle ?aisle))
  (assert (?item :grocery/aisle ?aisle)))
```

This one writes Bob's 7 back to 4 in the commit that wrote it, and follows the market to 5.

| What happens | The milk's aisle with `(unless (… :grocery/aisle _))` | With `(unless (… :grocery/aisle ?aisle))` |
|---|---|---|
| The rule is written, with milk listed in aisle 4 | 4 | 4 |
| Bob moves the milk to 7 | 7 | 4 again |
| The market lists milk in aisle 5 | 7 | 5 |
| Bob takes the milk's aisle away | 5 | 5 |
| The market drops milk from its list | 5 | 5 |

So the guard says who may change what the rule wrote. The first lets anybody: the rule writes first and then stands aside. The second lets nobody: the rule puts its value back. Neither guard keeps the aisle empty. When Bob retracts the milk's aisle there is none, and either rule fills it in again.

The last row is the same for both, and it is the difference from `deduce`. A deduced aisle would be gone with the market's listing, and there would be no fact for Bob to change.

Neither rule gives Bob what he would like best: the market's aisle, wherever the market moves the milk, until he says otherwise. Two sources cannot share one fact. His own choice is a fact of its own, and then nothing has to be written, because what the list shows follows from the two:

```clj
(concept :grocery/moved :the demo.grocery/moved :as natural)
(concept :grocery/found :the demo.grocery/found :as natural)

; Where to find an item: where Bob put it, or else where the market lists it.
(rule (deduce (?item :grocery/found ?aisle))
  (?item :grocery/product ?product)
  (?product :product/aisle ?listed)
  (?item :grocery/moved (option ?moved))
  ({:source ?moved :fallback ?listed} coalesce ?aisle))
```

The milk is found in 4, in 7 once Bob has moved it, and in the market's aisle again when he takes his choice back.

When a fact should follow others, deduce it. When it should be written and then belong to whoever changes it, assert it under a guard. When it should be written for a request, assert it with the command among the conditions.

## Adding an item

Typing `item:4` for the flour was Bob choosing an entity by hand. The page has a text field and a shop picker, and no idea what the next free number is. It only knows what Bob typed:

```clj
(concept :grocery/add :the demo.grocery/add :as {:name text :shop entity})

; Adding puts an item on the list, not yet in the basket.
(rule (?item :grocery/add! {:name ?name :shop ?shop})
  (assert (?item :grocery/name ?name :grocery/shop ?shop :grocery/done false)))
```

The new part is the `?item` where the toggle had `_`. Every fact has an entity, a command too. Nobody wrote one, so Dialog makes it from the command's relation and its value. The rule uses that entity as the new item.

```clj
(:grocery/add! {:name "Butter" :shop shop:market})
```

```clj
(select (?item :grocery/item {:name "Butter"}))
```

```clj
(id:2m1Z397bT2Ztft1fLQMocbw6VDzCRjc3Ar7m2RFdeMdq :grocery/item
  {:done false :name "Butter" :shop "Market"})
```

The same relation with the same value always gives the same entity, and every member of the record is part of the value. So adding butter at the market a second time adds nothing: the rule writes the same three facts about the same item. That is what a shopping list wants. Two people who both remember the butter get one line of butter.

It is also why the rule writes `:grocery/done false`. Butter that was bought last week and is still ticked comes back as not done when someone adds it again. Without that fact the add would find the item already there and change nothing.

Butter at the bakery has another value, so it is another item.

## A condition guards a write

Bob wants to fix a name without typing an `assert`:

```clj
(concept :grocery/rename :the demo.grocery/rename :as {:item entity :name text})

; Renaming gives an item on the list another name.
(rule (_ :grocery/rename! {:item ?item :name ?name})
  (?item :grocery/name _)
  (assert (?item :grocery/name ?name)))
```

The condition asks only that the item has a name already, whatever it is. Without it, a rename of an entity that was never an item would give it a name, and a thing with a name is the beginning of an item.

```clj
(:grocery/rename! {:item item:3 :name "Rye bread"})
(:grocery/rename! {:item item:77 :name "Ghost"})
```

The bread is rye bread now, and there is no ghost.

## One command, many writes

Leaving the market, Bob wants everything he got there off the list in one go:

```clj
(concept :grocery/clear :the demo.grocery/clear :as {:shop entity})

; Clearing takes what is in the basket from a shop off the list.
(rule (_ :grocery/clear! {:shop ?shop})
  (?item :grocery/shop ?shop :grocery/done true)
  (retract (?item :grocery/name _))
  (retract (?item :grocery/shop _))
  (retract (?item :grocery/tag* _))
  (retract (?item :grocery/done _)))
```

The command names a shop and no item. The condition is met by every item of that shop that is done, and the rule does its writes once for each. A `_` in a retraction takes back whatever value is there, and with a star every value there is.

```clj
(:grocery/clear! {:shop shop:market})
```

```clj
(select (?item :grocery/item ?line))
```

```clj
(id:2m1Z397bT2Ztft1fLQMocbw6VDzCRjc3Ar7m2RFdeMdq :grocery/item
  {:done false :name "Butter" :shop "Market"})
(item:3 :grocery/item {:done false :name "Rye bread" :shop "Bakery"})
(item:4 :grocery/item {:done false :name "Flour" :shop "Bakery"})
```

The oat milk and the eggs are gone. The butter is the market's too, but it is not in the basket yet. The bakery was not asked about. There was no item to delete. An item is the facts that share its entity, so taking it off the list is taking those facts back. The shops are untouched, and so are their names.

All the writes of one turn land in one commit (see [Commits and History](./history.md)). Nobody ever sees a list with the eggs' name gone and their shop still there.

A retraction names a value whole. Where the value is a record, that is all of its members, although a condition may name only some: `{:shop ?shop}` finds a record with a shop and anything else beside it. So a rule that knows a part reads the record by that part, reads it again into one variable, and retracts the variable:

```clj
(concept :grocery/offer :the demo.grocery/offer :as {:shop entity :price text})
(concept :grocery/end-offer :the demo.grocery/end-offer :as {:shop entity})

; An offer ends for everything a shop had one on.
(rule (_ :grocery/end-offer! {:shop ?shop})
  (?item :grocery/offer {:shop ?shop})
  (?item :grocery/offer ?offer)
  (retract (?item :grocery/offer ?offer)))
```

## What Bob has

Four commands, each a concept and a rule, beside the data model:

```clj
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
(concept :grocery/add :the demo.grocery/add :as {:name text :shop entity})
(concept :grocery/rename :the demo.grocery/rename :as {:item entity :name text})
(concept :grocery/clear :the demo.grocery/clear :as {:shop entity})

; Toggling an item flips whether it is done.
(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

; Adding puts an item on the list, not yet in the basket.
(rule (?item :grocery/add! {:name ?name :shop ?shop})
  (assert (?item :grocery/name ?name :grocery/shop ?shop :grocery/done false)))

; Renaming gives an item on the list another name.
(rule (_ :grocery/rename! {:item ?item :name ?name})
  (?item :grocery/name _)
  (assert (?item :grocery/name ?name)))

; Clearing takes what is in the basket from a shop off the list.
(rule (_ :grocery/clear! {:shop ?shop})
  (?item :grocery/shop ?shop :grocery/done true)
  (retract (?item :grocery/name _))
  (retract (?item :grocery/shop _))
  (retract (?item :grocery/tag* _))
  (retract (?item :grocery/done _)))
```

The four commands are what a page will ask of the list, and the four rules are what those requests do. Whoever invokes a command needs to know its name and its record, and nothing about how the list is stored.

So far Bob still invokes them by typing. The next chapter draws the list, and puts each command behind something he can tap.

## The forms so far

| Form | What it does |
|---|---|
| `(:name! VALUE)` | Invokes a command: a fact that is there for one turn and is not stored |
| `(rule COMMAND condition… write…)` | While the command is there, which is one turn, does its writes for each way the conditions are met. Its parts stand in any order |
| `(rule FACT condition… write…)` | The same with no command, while every condition is met |
| `(assert FACT)` in a rule | Writes one fact |
| `(retract FACT)` in a rule | Takes a fact back. A `_` as its value takes back whatever is there |
| `(deduce FACT)` in a rule | The fact holds while the conditions are met, and is not stored. Never beside a write |

| The command in a rule | Means |
|---|---|
| `(_ :name! {…})` | The command, whatever its entity |
| `(?x :name! {…})` | The command, and `?x` is the entity made of its relation and its value |

<div class="aside">

**Implementations.** The examples of this chapter are run by [`dialog-notation/tests/guide_commands.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/guide_commands.rs), in the chapter's order. A rule is expanded in `dialog-notation/src/phase/expand/`, and what it becomes is in [Definitions](./definitions.md#expanding).

</div>
