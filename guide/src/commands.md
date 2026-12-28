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

The bread is as it was. A command changes nothing. It is a request, and so far nobody is listening.

## A rule that writes

A rule listens. The rules of the data model deduce a fact. This one asserts one:

```clj
; Toggling an item flips whether it is done.
(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))
```

The command is what it waits for, and a condition like the two after it. `(assert …)` says what to write, and it writes as it does on a line of its own: the fact is stored. Read it as: *when a toggle arrives for an item, find the item's line, take the opposite of its `done`, and assert that*.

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

Follow what happened. The command arrived, and the rule read it, with `?item` as `item:3`. The next condition read the bread's line, which a rule of the [data model](./model.md#a-rule) deduces, and found `false` there, since nobody had said anything about the bread being done. The formula turned it into `true`. The rule wrote one fact, `(item:3 :grocery/done true)`, and the command was gone.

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

Every rule runs while its conditions are met. What differs is what it says about them.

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

No rule is a procedure that some code has to call. Every rule is stored in the repository with the data, and Dialog runs it where the data is.

A rule may read two commands. It runs in the turn that holds both. A command is gone after its turn, so one tap now and the other a moment later run nothing.

A rule that writes may also read stored relations and no command. It runs when all its conditions are met, whichever fact came last and whoever wrote it. That suits what should be noted down whenever something is stored. Bob wants to keep where he last bought a thing, once it is in the basket and has a shop:

```clj
(concept :grocery/last-shop :the demo.grocery/last-shop :as entity)

(rule (?item :grocery/done true)
  (?item :grocery/shop ?shop)
  (unless (?item :grocery/last-shop ?shop))
  (assert (?item :grocery/last-shop ?shop)))
```

It makes no difference which came first, the tick or the shop. The `unless` says when there is nothing left to do: once the shop is written down, the conditions no longer match.

A rule runs while its conditions are met, so one that writes has to end each match in one of three ways. It reads a command, which is gone after its turn. It retracts something it reads. Or it has an `unless` for what it writes. One that does none of them would write for the same match again at every turn, so the commit fails and the error names the match.

So "When a toggle arrives, flip it" happens once for each tap. "Whenever `done` is written, flip it" has no end, because its conditions are met again after each flip:

```clj
(rule (?item :grocery/done ?done)
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))
```

Dialog warns of it where it is defined. Applied to a list with an item to flip, the commit fails and nothing of it is stored. Where the items come later they are stored, and the rule is left out and writes nothing.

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
| `(rule COMMAND condition… write…)` | When the command arrives, does its writes once for each way the conditions are met. Its parts stand in any order |
| `(rule FACT condition… write…)` | The same with no command, when every condition is met |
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
