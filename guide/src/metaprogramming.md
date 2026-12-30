# Metaprogramming

Everything Bob has written so far is about groceries. His concepts name relations of an item, and some of his rules deduce facts about items and others write them. This chapter points the same tools at his text. A form Bob writes is a value. While Dialog compiles it, it is a fact. A rule can read that fact and conclude what the form means, and that is how the notation gets a form it did not have.

The chapter follows one line:

```clj
(app/toggle :grocery/toggle-weekly! :grocery/weekly)
```

At the start, nothing can compile it. By the end it is a rule on Bob's phone, and Alice's laptop expands lines of her own by the rule that made it.

## One idea, written twice

Some things Alice and Bob buy every week. Bob wants a second checkbox on each item, to mark those. That takes a flag, and a command that asks for it to be flipped:

```clj
(concept :grocery/weekly :the demo.grocery/weekly :as boolean)
(concept :grocery/toggle-weekly :the demo.grocery/toggle-weekly :as {:item entity})
```

It also takes a rule that writes. The toggle of [Commands](./commands.md#a-rule-that-writes) reads whether an item is done from its line, and a line has no weekly flag in it. So Bob writes the toggle to read its flag directly, and takes the first one back by its name, as he took back a rule in [Joining Two Apps](./adapting.md#an-item-that-is-the-right-thing), so that one tap is not received twice. Then he copies the new one and changes two names:

```clj
(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/done ?done)
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(rule (_ :grocery/toggle-weekly! {:item ?item})
  (?item :grocery/weekly ?weekly)
  (?weekly boolean-not ?flipped)
  (assert (?item :grocery/weekly ?flipped)))
```

Bob marks the oat milk as bought weekly, `(assert (item:1 :grocery/weekly true))`, and taps its new checkbox. The flag flips, and flips back. But one idea is now written down twice: *while there is this command, flip that flag*. Only the command and the flag differ. The next checkbox will be a third copy, and a mistake in the idea will have to be found and mended in every one.

Bob would rather write only what differs:

```clj
(app/toggle :grocery/toggle-weekly! :grocery/weekly)
```

Dialog refuses this. *Nothing says what `(app/toggle :grocery/toggle-weekly! :grocery/weekly)` is.* So something has to say it. The word has a namespace, `app/`, as every word an app adds must: a word without one is [Dialog's](#whose-word-it-is).

## A form is a value

[Reading](./definitions.md#reading) turned Bob's text into **forms**. A form is data. The line above is a list: the word `app/toggle`, and two parts after it, both keywords.

Normally Dialog carries a form out. A backtick before it says to leave it alone and take it as the value it is. So a form can be the value of a fact, like a text or a number. Bob tries it with a relation made up for the purpose:

```clj
(concept :note/form :the demo.note/form :as any)

(assert (note:1 :note/form `(app/toggle :grocery/toggle-weekly! :grocery/weekly)))
```

A fact that holds a form is read like any other fact. In a pattern, a form after a backtick may have blanks, and a blank takes whatever part stands there:

```clj
(select (?note :note/form `(app/toggle ?command ?flag)))
```

```clj
(note:1 :note/form '(app/toggle :grocery/toggle-weekly! :grocery/weekly))
```

The answer is written with a quote, `'`. After a quote nothing is filled in or taken apart: the form is the value exactly as written.

Since a rule's premises are patterns, a rule can take a form apart. And since a rule's conclusion is a fact, it can put the parts into another form:

```clj
(concept :note/meaning :the demo.note/meaning :as any)

(rule (deduce (?note :note/meaning `(flip ?flag on ?command)))
  (?note :note/form `(app/toggle ?command ?flag)))

(select (?note :note/meaning ?meaning))
```

```clj
(note:1 :note/meaning '(flip :grocery/weekly on :grocery/toggle-weekly!))
```

This rule read one form and concluded another. It is a rule like the one behind `:grocery/item`: it holds while its premise does, nothing it concludes is stored, and the engine that runs it knows nothing of forms. Everything a macro needs is already here. What is missing is only that `note:1` is a note, and Bob wants this done to his text.

## What the compiler gives, and what it takes

When Dialog compiles a text, it gives the rules every form of it, each as a fact:

```clj
(form:0 :syntax-form `(app/toggle :grocery/toggle-weekly! :grocery/weekly))
```

The entity is one Dialog makes up for the form, numbered by its place in the text, and the same form written in two places is one entity. These facts last for that compile. A rule reads them like any fact in `:memory`.

Then the compiler asks the rules one question of each form: what is its `:syntax-expansion*`? A form that has one is compiled as that form instead.

Those two relations are all it takes to give a form a meaning. `:syntax-form` is what the compiler gives, and `:syntax-expansion*` is what it takes back. They are Dialog's own, so they need no concept.

## A rule about a form

Bob writes his rule again, with those two relations in place of his notes. For the form it concludes, he takes the rule he copied and puts a variable where each copy differed:

```clj
(rule (deduce (?form :syntax-expansion* `(rule (_ ?command {:item ?item})
                                           (?item ?flag ?value)
                                           (?value boolean-not ?flipped)
                                           (assert (?item ?flag ?flipped)))))
  (?form :syntax-form `(app/toggle ?command ?flag)))
```

Read it as any rule, premise first. Where a form is written `(app/toggle ?command ?flag)`, that form's expansion is the toggle's rule, with the command and the flag in their places.

One thing differs from the rule over notes. `?item`, `?value` and `?flipped` are filled by no premise. In an ordinary rule that is refused. In the form a rule about syntax concludes, such a variable belongs to that form: it is the `?item` of the rule in the form, not of the rule around it. It has to join something there, so one that the form names only once is refused, as a misspelling or a place for `_`.

A rule that reads `:syntax-form` is a **rule about syntax**. Other languages call it a macro.

## One line, step by step

Bob applies a text that holds the rule and his line. This is what happens to the line.

**1. It is read.** The text becomes forms, and the line is one of them.

**2. It is given to the rules,** as every form is:

```clj
(form:… :syntax-form `(app/toggle :grocery/toggle-weekly! :grocery/weekly))
```

**3. The premise is met.** Bob's rule lays its pattern over the value, part by part:

| The pattern | The form | |
|---|---|---|
| `app/toggle` | `app/toggle` | the same word, so the rule applies |
| `?command` | `:grocery/toggle-weekly!` | fills `?command` |
| `?flag` | `:grocery/weekly` | fills `?flag` |

A pattern has to account for every part. A line with one part after the word, or with three, does not meet this premise.

**4. The rule concludes.** With `?form`, `?command` and `?flag` filled, the conclusion is a fact about the same form:

```clj
(form:… :syntax-expansion* `(rule (_ :grocery/toggle-weekly! {:item ?item-73f9…})
                              (?item-73f9… :grocery/weekly ?value-73f9…)
                              (?value-73f9… boolean-not ?flipped-73f9…)
                              (assert (?item-73f9… :grocery/weekly ?flipped-73f9…))))
```

No premise filled `?item`, `?value` and `?flipped`. They are the expansion's own variables, so they stay variables. Each gets a tag that is new for this use of the rule, so that a variable of an expansion can never be taken for one in the text around it.

**5. The compiler takes the expansion.** The form has one, so Dialog goes on with the `rule` in place of Bob's line.

**6. Round again.** The `rule` is a form too. It is Dialog's own word, and Dialog [expands it to an `induce`](./definitions.md#expanding). Nothing expands an `induce`, so expanding is done. Resolving and compiling follow, as for the rule Bob wrote by hand.

<figure class="dg">
<svg class="dg" viewBox="0 0 730 170" width="730" height="170" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="A form of the text is given to the rules as a syntax-form fact; a rule concludes a syntax-expansion fact; the compiler takes the expansion as a form and gives it to the rules again, until a form has no expansion and is resolved and compiled">
<defs><marker id="meta-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker></defs>
<rect x="10" y="40" width="120" height="36" rx="4"/>
<text x="70" y="63" text-anchor="middle">a form</text>
<rect class="attribute" x="180" y="40" width="130" height="36" rx="4"/>
<text x="245" y="63" text-anchor="middle">:syntax-form</text>
<rect class="value" x="360" y="40" width="160" height="36" rx="4"/>
<text x="440" y="63" text-anchor="middle">:syntax-expansion*</text>
<rect class="hash" x="600" y="40" width="120" height="36" rx="4"/>
<text x="660" y="63" text-anchor="middle">resolve, compile</text>
<line x1="130" y1="58" x2="178" y2="58" marker-end="url(#meta-arrow)"/>
<line x1="310" y1="58" x2="358" y2="58" marker-end="url(#meta-arrow)"/>
<text class="label small" x="155" y="30" text-anchor="middle">given</text>
<text class="label small" x="335" y="30" text-anchor="middle">a rule</text>
<text class="small muted" x="70" y="92" text-anchor="middle">of the text</text>
<text class="small muted" x="245" y="92" text-anchor="middle">a fact, for this compile</text>
<text class="small muted" x="440" y="92" text-anchor="middle">a fact, concluded</text>
<polyline points="440,76 440,130 70,130 70,96" marker-end="url(#meta-arrow)"/>
<text class="label small" x="255" y="148" text-anchor="middle">has one: taken as a form, and given again</text>
<polyline points="70,40 70,14 660,14 660,38" marker-end="url(#meta-arrow)"/>
<text class="label small" x="560" y="30" text-anchor="middle">has none</text>
</svg>
</figure>

What comes out is the rule Bob copied by hand, and that can be taken literally. A definition is [named by what it means](./definitions.md#names-types-and-order), and the two mean the same, so they are one definition with one name. Bob deletes both rules from his text and writes two lines:

```clj
(app/toggle :grocery/toggle! :grocery/done)
(app/toggle :grocery/toggle-weekly! :grocery/weekly)
```

## On Alice's laptop

Bob's rule is a rule, so it is stored as one. This is what his branch holds:

```clj
; deduce:1:4Buw6M1X1gG9JpCTnvw7bskBB2G3B9m76Fc9jgtzbUFp
(deduce
  {:version "1"
   :when    #{(_ dialog/claim-one  {:the :dialog.syntax/form :of ?1
                                    :is `(app/toggle ?2 ?5)})}
   :assert  #{(_ dialog/claim-many {:the :dialog.syntax/expansion :of ?1
                                    :is `(rule (_ ?2 {:item ?4})
                                           (?4 ?5 ?0)
                                           (?0 boolean-not ?3)
                                           (assert (?4 ?5 ?3)))})}})
```

It is the [canonical form](./definitions.md#compiling) every rule ends as: the variables numbered, the relations spelled out, and the hash of it for a name. A form after a backtick is kept as it was written, but for its variables. Beside the rule, one more fact says which word it is for, `app/toggle`.

Alice pulls. She has had an idea of her own, a flag for what they are running low on:

```clj
(concept :grocery/low :the demo.grocery/low :as boolean)
(concept :grocery/toggle-low :the demo.grocery/toggle-low :as {:item entity})

(app/toggle :grocery/toggle-low! :grocery/low)
```

Her text has no rule in it. When her laptop meets `app/toggle`, it looks for the rules of that word in her replica, finds Bob's, and expands her line by it. A replica that holds only part of a space finds the rules of a word by that word, without reading the facts around them.

The two names in her line are hers. A name that a form passes to a rule means what the text that wrote the form says, so `:grocery/low` is resolved by Alice's concepts, and Bob's phone needs no concept of it.

A rule can reach a replica that cannot use it, because a newer Dialog wrote it or because it was damaged on the way. That rule is set aside, with a warning at each form it would have expanded. Every other rule keeps working.

## A use that does not fit

Alice's first try had a part missing:

```clj
(app/toggle :grocery/toggle-low!)
```

*Nothing says what `(app/toggle :grocery/toggle-low!)` is.* That is true, since Bob's pattern takes two parts after the word and here is one. But it does not help her. Bob knows what she should be told, and she is not beside him to ask.

Saying it is one more rule about the same form. It concludes an error where the first rule concluded an expansion:

```clj
(rule (deduce (?form :syntax-error* {:at ?form :reason "app/toggle takes a command and a flag"}))
  (?form :syntax-form `(app/toggle ... _))
  (unless (?form :syntax-form `(app/toggle _ _))))
```

`... _` takes whatever parts are left, so the first premise is met by every use of the word. The `unless` leaves out the uses that have exactly two parts. What remains is every use that is wrong. A line with one part is refused with Bob's words:

*`(app/toggle :grocery/toggle-low!)`: app/toggle takes a command and a flag*

`:at` says what the message points at. Here it is the whole form. It can be one part, and a premise beside the pattern can say what is wrong with that part:

```clj
(rule (deduce (?form :syntax-error* {:at ?flag :reason "a flag is a relation's name, such as :grocery/weekly"}))
  (?form :syntax-form `(app/toggle _ ?flag))
  (text ?flag))
```

The message then names the part after the form: *`(app/toggle :grocery/toggle-weekly! "weekly")`: "weekly": a flag is a relation's name, such as :grocery/weekly*.

A form with an error is refused, and with it the whole text, as with any refusal. `:syntax-warning*` takes the same record and refuses nothing.

A premise like `(text ?flag)` tests what kind of thing a part is. Neither of Bob's rules looks at how a name is spelled, so one mistake passes them: `(app/toggle :grocery/toggle-weekly :grocery/weekly)`, with the `!` left off the command. That names a relation in `:memory`, so the rule the line comes to reads two stored relations and no command, and writes one of the two. Dialog warns of it, in its own words: its conditions are met again by its own write.

## The tap that does nothing

Alice adds the weekly checkbox to her view and taps it for the eggs. Nothing happens.

The eggs were on the list before there was a weekly flag. They have no `:grocery/weekly`, so the premise `(?item ?flag ?value)` finds nothing, and a rule whose premises find nothing writes nothing. It is the mistake the line kept Bob's first toggle from. His copies read the flag itself and had it, and he never met it, because every item he tapped had been given the flag. Now the mistake is in one place.

Alice mends it there. A flag that is missing should count as false. `(option ?value)` reads the flag whether or not there is one, and `coalesce` gives its `:source` where that has a value and its `:fallback` where it has none:

```clj
(rule (deduce (?form :syntax-expansion* `(rule (_ ?command {:item ?item})
                                           (?item ?flag (option ?value))
                                           ({:source ?value :fallback false} coalesce ?now)
                                           (?now boolean-not ?flipped)
                                           (assert (?item ?flag ?flipped)))))
  (?form :syntax-form `(app/toggle ?command ?flag)))
```

She applies it, and with it the two lines of the list's text again. Each line gets a warning:

*`(app/toggle :grocery/toggle-weekly! :grocery/weekly)`: the rules `syntax-expansion*#4Buw6M` and `syntax-expansion*#CJ1oH5` conclude different forms of it, and every one of them is compiled. Where that is meant, approve the two together, once for every form: `(assert (deduce:1:4Buw6M1X1gG9JpCTnvw7bskBB2G3B9m76Fc9jgtzbUFp :syntax-approved-with* deduce:1:CJ1oH5W7hvZMvxXbz33FLwK3DG4xZ2o6cqT3Lgy8g4g3))`. Where it is not, uninstall one of the rules, rename the operator one of them takes, or have one leave this shape to the other with an `unless`.*

A rule is named by what it means. Alice's rule means something else than Bob's, so it is another rule, with another name, and Bob's is still there. Nothing was edited. Both rules read the same form and both conclude. That is what the star in `:syntax-expansion*` says: a form can have several expansions, and Dialog compiles each one. The warning shows each rule by the start of its name, and gives both names in full in the fact it spells out.

Here one rule is meant to replace the other. A rule is uninstalled by its name, and Alice takes Bob's from the warning:

```clj
(uninstall deduce:1:4Buw6M1X1gG9JpCTnvw7bskBB2G3B9m76Fc9jgtzbUFp)
```

She applies the two lines again. They expand by her rule alone, and the warning is gone. A tap on the eggs marks them weekly. Bob pulls, and his phone holds her rule in place of his.

One thing is left over. A rule about syntax says what a form means at the moment it is compiled. The rule that Bob's rule about syntax made of the weekly line was compiled and stored then, and it is a definition in its own right. Uninstalling the rule about syntax does not uninstall the rule it made. So the store now holds two rules for `:grocery/toggle-weekly!`, the old and the mended, and a tap meets the conditions of both.

That does no harm here. Both read the flag as it stood in the turn of the command, so where there is a flag both write the same value, and where there is none only the mended one writes. It would do harm if the two disagreed. The old one is uninstalled like the rule about syntax, by its name:

```clj
(uninstall rule:2pgJRF4UEjoQyecCMj1EJqYSVn85G2SSZskRRPmSr742)
```

## When both are meant

Alice opens the list and finds the eggs changed, and not by her. The list should say who changed an item last. A device keeps who is using it in its session, beside [the shop it is in](./layers.md), so that is one more rule on every toggle.

Bob leaves Alice's rule alone and adds a rule beside it, for the same form:

```clj
(concept :grocery/user :the demo.grocery/user :as entity)
(concept :grocery/by :the demo.grocery/by :as entity)

(rule (deduce (?form :syntax-expansion* `(rule (_ ?command {:item ?item})
                                           (_ :grocery/user ?who :in :session)
                                           (assert (?item :grocery/by ?who)))))
  (?form :syntax-form `(app/toggle ?command ?flag)))
```

The same warning comes up, for Alice's rule and his. This time both are meant: a toggle flips its flag and says who did it. The warning spells out the fact that says so, and Bob writes it:

```clj
(assert (deduce:1:4cWQSEFu4Ybzyb2hwMvaMf2mj2Td1qtpYkghLbWLm3jC
          :syntax-approved-with*
          deduce:1:CJ1oH5W7hvZMvxXbz33FLwK3DG4xZ2o6cqT3Lgy8g4g3))
```

The fact is stored and synced, so the warning is gone on Alice's laptop too. It approves these two rules with each other, at every form. If Alice adds a third rule while she is offline, nobody has approved it with Bob's, and after the sync both of them are asked.

Bob applies the lines again. Every line that says `app/toggle` now stands for two rules. When Bob ticks off the eggs, one writes that they are done and the other writes `(item:2 :grocery/by person:bob)`.

`:grocery/by` and `:grocery/user` are written in Bob's rule and not in the lines that use it. A name in what a rule concludes means what its author's concepts say. So Alice's `(app/toggle :grocery/toggle-low! :grocery/low)` writes `demo.grocery/by`, though her text has no concept of it. A rule whose author declares no such name is refused when it is written.

There is a third way out, when two rules are each meant for some uses. One of them leaves a shape to the other with an `unless`, as the error rule did. What a text means never depends on the order its rules were written in, or the order they reached a replica.

## Whose word it is

Anyone who can write to the space can add a rule for `app/toggle`. That is true of every word with a namespace. A word without one, such as `rule`, is Dialog's, and so is one under `dialog/`. A rule for such a word is refused where it is written. The relations follow the same line: `:syntax-form` and its kin have no namespace and are Dialog's, and yours have one.

## Patterns

A form after a backtick, in a premise, is a pattern. These are its parts:

| Written | Takes |
|---|---|
| `app/toggle`, `:grocery/done`, `4` | that word, keyword or value, and nothing else |
| `?flag` | any one part, which fills `?flag` |
| `_` | any one part |
| `... ?rest` | every part that is left, as a list |
| `... _` | every part that is left |
| `{:flag ?flag}` | a record with that key |
| `{:note (option ?note)}` | a record with or without that key |
| `#{... (assert ?a)}` | a set, whatever its order |

A pattern is closed. It is met only when it accounts for every part of the form. A record in a pattern is closed too, where a record that a fact is read through takes one that holds more. A key the pattern does not name is one part too many, and a key it names has to be there unless it says `option`. A use that leaves out a key is refused, and the message names the key.

A list is taken in the order written, and `...` may stand before the last part.

A set has no order, so a set pattern divides the set by shape. Each part with `...` holds every member that fits it:

```clj
`(app/change #{... (assert ?a) ... (retract ?r)})
```

`?a` holds every asserted fact and `?r` every retracted one, in whatever order they were written. A variable that was filled this way is written under `...` in a set of the conclusion, `` `#{... ?a} ``. Where two parts of a set pattern fit one member, the more specific part takes it, and two parts that are equally specific are refused when the rule is written.

What may be missing is marked on both sides, as in a [query](./definitions.md#what-may-be-missing). A rule that takes `(option ?note)` in its pattern writes `(option ?note)` in what it concludes, and where the use left the key out, the fact is left out too.

## What a rule about syntax may conclude

| Relation | What it says of the form |
|---|---|
| `:syntax-expansion*` | it is compiled as this form |
| `:syntax-error*` | it is refused, with a reason, at the part `:at` names |
| `:syntax-warning*` | the reason is reported, and nothing is refused |

A rule may also conclude a relation of its author's, and other rules about syntax may read it. One rule can gather what a form asserts, another what it retracts, and a third can read both and conclude the expansion. No order is declared anywhere. A rule that reads what another concludes runs after it, as any two rules do.

<div class="aside">

**Implementations.** Rules about syntax are run in [`dialog-notation/src/syntax_rules/`](https://github.com/dialog-db/dialog-db/tree/feat/notation-integration/rust/dialog-notation/src/syntax_rules). The line the chapter follows, with every rule name, warning and refusal printed on the way, is run by [`tests/guide_macros.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/guide_macros.rs). Storing and finding a rule by its word is pinned by [`tests/syntax_rules_synced.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/syntax_rules_synced.rs), and approval by [`tests/syntax_approval.rs`](https://github.com/dialog-db/dialog-db/blob/feat/notation-integration/rust/dialog-notation/tests/syntax_approval.rs).

</div>

## A tag before a form

Bob wants a short way to write the price of an item in cents. He gives
`shop/cents` a rule that puts the number in place of the call.

```clj
(concept :grocery/price :the demo.grocery/price :as natural)

(rule (deduce (?form :syntax-expansion* ?amount))
  (?form :syntax-form `(shop/cents ?amount)))

(assert (item:milk :grocery/price #shop/cents 315))
```

`#shop/cents 315` and `(shop/cents 315)` give the rule the same form.
A tag takes a record, a list, a set, a call or another tag the same way.
A quote keeps the call as data. The printer keeps the tag where Bob wrote
it. A replica that reads the stored rule sees the call.

When several forms touch after a tag, the tag takes them together as a
quoted list. These two spellings give a rule the same parts.

```clj
#shop/path "/items/"(entity ?item)"/edit"
(shop/path '["/items/" (entity ?item) "/edit"])
```

A space between parts ends the template. Inside a string every character
keeps its ordinary meaning. The author of the rule chooses what to do
with each part.

### A tag that reads and writes a literal

Bob wants to link to the page where he edits a note. He writes the
address once, with the type and name of the part that changes.

```clj
(pattern notes/edit #route "/notes/"(entity ?note)"/edit")

(concept :grocery/example :the demo.grocery/example :as any)
(assert (example:address :grocery/example #notes/edit {:note note:123}))
(assert (example:fields :grocery/example #notes/edit "/notes/note:123/edit"))
```

The first fact holds `"/notes/note:123/edit"`. The second holds
`{:note note:123}`. A text gives the tag something to read. A record
gives it the fields to write. The checker refuses a missing, extra or
mistyped field before writing either fact.

A pattern can use one Bob defined earlier in the same document.

```clj
(pattern version/semver #text (natural ?major)"."(natural ?minor)"."(natural ?patch))
(pattern package/release #text (text ?name)"@"(version/semver ?version))
(pattern package/path #route "/packages/"(package/release ?release))
```

`#package/path "/packages/dialog@1.23.4"` gives
`{:release {:name "dialog" :version {:major 1 :minor 23 :patch 4}}}`.
The pattern carries a copy of each pattern it uses. A replica reads
one rule to learn the whole spelling. Changing an earlier pattern takes
effect in the patterns that use it when Bob defines them again.

This experiment checks literals only. The captures are nonempty text,
a natural number, an entity or another pattern. A separator ends a
capture at its first occurrence. Formatting refuses a record if the
result would read back as a different record. Both constructors take
their literal portions exactly as written. Neither escapes URL characters.
A version here has three numbers. It does not cover prerelease versions
or build metadata.
