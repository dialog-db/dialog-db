# Metaprogramming

In [Definitions](./definitions.md#bobs-list), Bob wrote an effect that flips whether an item is done. This chapter starts on the day he needs that effect a second time.

## The same effect twice

Some things Bob buys every week. He wants a second checkbox on each item, so that he can mark those and put them back on the list on Monday. That takes a flag, and a command that asks for it to be flipped:

```clj
(claim :grocery/weekly :the demo.grocery/weekly :as boolean)
(claim :grocery/toggle-weekly :the demo.grocery/toggle-weekly :as {:item entity})
```

It also takes an effect. Bob copies the one he has and changes the names:

```clj
(effect (_ :grocery/toggle! {:item ?item}) @name :demo.grocery/flip
  (?item :grocery/done ?done)
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(effect (_ :grocery/toggle-weekly! {:item ?item})
  (?item :grocery/weekly ?weekly)
  (?weekly boolean-not ?flipped)
  (assert (?item :grocery/weekly ?flipped)))
```

It works, but Bob now has one idea written down twice: *when this command arrives, flip that flag*. Only the command and the flag differ. A third flag would make a third copy, and if the idea turns out to have a mistake in it, he will have to find and mend every one.

He would rather write only what differs:

```clj
(app/toggle :grocery/toggle-weekly! :grocery/weekly)
```

Dialog answers that nothing says what this is. So Bob says it.

## Saying what a form means

He starts from the two things he already has. The first is the line he wants to write. He puts a variable wherever one use will differ from the next:

```clj
(app/toggle ?command ?flag)
```

The second is the effect that line should stand for, with the same two variables where the names were:

```clj
(effect (_ ?command {:item ?item})
  (?item ?flag ?value)
  (?value boolean-not ?flipped)
  (assert (?item ?flag ?flipped)))
```

What is left is to say that the first becomes the second. Bob has said things of this kind before. His `:grocery/item` was a rule: where an item has a name and a done flag, it has a record of both. This is a rule too: where a form is written like the first, it expands to the second.

```clj
(assert (?form :syntax-expansion* `(effect (_ ?command {:item ?item})
                                     (?item ?flag ?value)
                                     (?value boolean-not ?flipped)
                                     (assert (?item ?flag ?flipped))))
  (?form :syntax-form `(app/toggle ?command ?flag)))
```

It reads like the rules before it. The premise, at the bottom, finds something and fills the variables. The fact at the top is asserted for as long as the premise is met. What it finds is a piece of Bob's own code, a **form**, where `:grocery/item` found groceries. `:syntax-form` holds how the form is written, and `:syntax-expansion*` what it becomes.

The backtick is the one new mark. It says that the form after it is a value, to be matched or built, and not something to carry out. The effect in the rule is not an effect yet. It is the text of one, with two places to fill.

A rule like this is a **rule about syntax**. Other languages call it a macro.

## One use, step by step

With the rule in place, Bob writes his line again:

```clj
(app/toggle :grocery/toggle-weekly! :grocery/weekly)
```

Dialog reads it and has a form. It has no meaning for `app/toggle` of its own, so it gives the form to the rules, as a fact like any other. The entity, `form:F` here, is a hash of the form, and the value is the form as Bob wrote it:

```clj
(form:F :syntax-form `(app/toggle :grocery/toggle-weekly! :grocery/weekly))
```

That is what the rule's premise asks for. The pattern is laid over the value, part by part:

| The pattern | What Bob wrote | |
|---|---|---|
| `app/toggle` | `app/toggle` | the same, so the rule applies |
| `?command` | `:grocery/toggle-weekly!` | fills `?command` |
| `?flag` | `:grocery/weekly` | fills `?flag` |

With both filled, the premise is met and the rule asserts its fact. The form has an expansion, and Dialog puts it where the line stood:

```clj
(effect (_ :grocery/toggle-weekly! {:item ?item})
  (?item :grocery/weekly ?value)
  (?value boolean-not ?flipped)
  (assert (?item :grocery/weekly ?flipped)))
```

Nothing filled `?item`, `?value` and `?flipped`, because they are not in the pattern. They are the effect's own variables, and pass through as variables. Dialog renames them at each use, so that they never mix with a variable of the text around them. They are shown here by the names Bob gave them.

From here on it is the road Bob's first effect took. `effect` expands in its turn, to an `induce`, the names are resolved through his claims, and the rule is compiled and stored.

The result is the copy he wrote by hand, and that can be taken literally. A definition is [named by what it means](./definitions.md#names-types-and-order), and these two mean the same, so they are one rule with one name. Bob can delete both effects from his text and write two lines in their place:

```clj
(app/toggle :grocery/toggle! :grocery/done @name :demo.grocery/flip)
(app/toggle :grocery/toggle-weekly! :grocery/weekly)
```

## The tap that does nothing

Bob adds the second checkbox to his view and taps it for the eggs. Nothing happens.

The eggs were on the list before there was a weekly flag. They have no `:grocery/weekly`, so the premise `(?item ?flag ?value)` finds nothing, and an effect whose premises find nothing writes nothing. The effect he copied by hand had the same mistake. The difference is that now there is one place to mend it.

## Forms are facts

Reading turns text into forms, and a form is a value like any other. To a rule, each one is a fact:

```clj
(form:F :syntax-form `(app/greet person:ada "Hello"))
```

The backtick quotes the form after it: the value of this fact is the form as written. The entity `form:F` is the hash of the form, so the same form written in two places is one entity.

The compiler gives these facts for the forms it is compiling, and they last for that compile. A rule reads them like any fact in `:memory`, and the query engine runs it like any rule.

## Patterns

In a rule, a quoted form can have blanks in it, and is then a pattern. Inside the backtick:

- A constant matches itself. `app/greet` matches only `app/greet`.
- A variable, `?who`, matches any one part and binds it.
- `... ?rest` takes everything left in a run, and `... _` takes it without a name.
- A pattern is closed: it matches only when it accounts for every part of the form.

So `` `(app/greet ?who ?text) `` does not match `(app/greet person:ada "Hello" :loud)`, because nothing accounts for `:loud`. A rule that should apply to every use of a word says so with `` `(app/greet ... _) ``, which fits whatever the parts are, a struct among them, as in `(app/greet {:who person:ada})`.

A list pattern takes its parts in the order written, and can name what comes last:

```clj
`[?first ... ?between ?last]
```

A set has no order, so a set pattern divides the set by shape. Each part with `...` holds every member that fits it:

```clj
`(app/do #{... (assert ?a) ... (retract ?r)})
```

Here `?a` collects every asserted fact and `?r` every retracted one, whatever order they were written in. A collected variable is used under `...` in what the rule concludes, `` `#{... ?a} ``, and nowhere else.

A part without `...` is a constant that has to be there. `` `#{:quiet ... ?rest} `` fits a set that holds `:quiet`, and `?rest` is the set of everything else. A variable in a part without `...` is refused: a set has no first member to give it.

Where two parts fit a member, the more specific one takes it. Two parts that are equally specific are refused when the rule is defined.

To say something of each member, ask for the members. Each one is then a row, as with any premise:

```clj
(?form :syntax-form `(app/do #{... ?effects}))
(?effects collection-member ?effect)
(?effect = `(assert ?fact))
```

A map pattern names keys, and a key written in it has to be there. A use that leaves one out is refused, and the error names the key. One that may be left out is written with `option`:

```clj
`(app/do {:assert #{... ?a} :retract (option #{... ?r})})
```

## A part that may be missing

A person can have a nickname, and need not. Ana's form takes one as a key that may be left out:

```clj
(claim (:app/name text) :demo.app/name)
(claim (:app/nick (option text)) :demo.app/nick)

(concept (?form :syntax-expansion* `(assert (?who :app/name ?name :app/nick (option ?nick))))
  (?form :syntax-form `(app/person ?who {:name ?name :nick (option ?nick)})))
```

`(app/person person:bob {:name "Bob"})` asserts the name and nothing else. The mark stands on both sides, for the same reason it stands in a [query](./definitions.md#what-may-be-missing): whoever reads the rule sees what may not be there. A plain `?nick` in the expansion is refused, and so is the mark where the claim does not say `option`.

The mark can also be passed on, to a key of another form that takes it. The key is then left out there too:

```clj
(concept (?form :syntax-expansion* `(app/person ?who {:name ?name :nick (option ?nick)}))
  (?form :syntax-form `(app/friend ?who {:name ?name :nick (option ?nick)})))
```

## Premises beside the pattern

A rule about syntax can have more premises, like any rule. A test says what kind of thing a part is:

```clj
(concept (?form :syntax-error* {:at ?text :reason "a greeting is text, not a number"})
  (?form :syntax-form `(app/greet ?who ?text))
  (integer ?text))
```

`unless` narrows a rule so that it leaves a special case to another rule:

```clj
(claim (:todo/tag keyword) :demo.todo/tag)

(concept (?form :syntax-expansion* `(assert (?t :todo/tag ?k)))
  (?form :syntax-form `(app/tagged ?t ?k))
  (unless (?form :syntax-form `(app/tagged ?any :urgent))))
```

## What a rule can conclude

| Relation | What it says of the form |
|---|---|
| `:syntax-expansion*` | it becomes this form, which is compiled in its place |
| `:syntax-claim*`, `:syntax-deduction*`, `:syntax-induction*` | it compiles to this core form |
| `:syntax-error*` | it is refused, with a reason, at the part named by `:at` |
| `:syntax-warning*` | something is reported, and nothing is refused |

A rule may also conclude a relation of its own, which other rules about syntax read. One rule can gather what a form asserts, another what it retracts, and a third can read both and conclude the `induce`. A rule that reads what another concludes runs after it, as with any two rules.

Expanding repeats until no form has an expansion left.

Beside each conclusion the compiler says which rule gave it:

```clj
(?form :syntax-origin* {:concluded ?expansion :rule ?rule})
```

A rule or a query can read this.

## Variables of the expansion's own

A variable the pattern binds is replaced by what it bound. Any other variable in an expansion belongs to the expansion, and is new each time the rule is used.

```clj
(claim (:memo/text text) :demo.memo/text)

(concept (?form :syntax-expansion* `(concept (?t ?name ?x) (?t :memo/text ?x)))
  (?form :syntax-form `(app/memo-kind ?name)))
```

`?name` came from the pattern. `?t` and `?x` are the expansion's own. A variable that an expansion names only once is refused, since it joins nothing: it is either a misspelling or a place for `_`.

## When two rules expand one form

Every rule for an operator is in force at once, and every expansion is kept: that is what the star in `:syntax-expansion*` says. If a second rule gives `(app/greet person:ada "Hello")` another expansion, the form compiles to both.

That is how one form can stand for several definitions. It is also how a mistake hides, so Dialog warns when two different rules both expand one form and give different results, and the warning names both rules. An author who meant one of them narrows the other with `unless`, as above.

Where both are meant, any member who can write to the space says so once, and the warning is gone for those two rules:

```clj
(assert (deduce:1:A :syntax-approved-with* deduce:1:B))
```

Say Ana adds a rule and approves it with the one already there, while Ben, offline, does the same with a rule of his own. After they sync, nobody has approved Ana's rule with Ben's, so the warning comes up for both of them. A rule that is edited is a new rule, and is asked about again.

A form can stand as a premise as well. `(app/tall ?who)` in a query, with two expansions, holds where either of them holds, and `(unless (app/tall ?who))` where neither does.

Two replicas with the same forms and the same rules compile the same records, whatever order the rules arrived in. What is already compiled stays as it is when a rule is added later.

## Relations on a form

A form can carry relations about itself, written `@key value` among its parts:

```clj
(effect (_ :grocery/toggle! {:item ?item})
  @name :grocery/flip
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))
```

The relation becomes a fact about each definition the form gives. A name given this way finds a rule. Two rules are the same rule when their stored form is the same.

## Who may define what

An operator with a namespace, such as `app/greet`, is open: anyone who can write to the space can add a rule for it. An operator without one, such as `concept`, belongs to Dialog, and so does one under `dialog/`. The names of relations follow the same rule, so yours have a namespace: `:app/greeting`. The relations of syntax, such as `:syntax-form`, are Dialog's too. Only the reader writes `:syntax-form`, and only a rule concludes the others.

Two words are special for now. `view/html` is a library's by its name, and is still refused, because Dialog expands it itself. A host can add a display of its own, such as `view/tui`, and then that word is taken on that host.

Dialog's own written forms are built in, and behave as rules of the same kind would. For `concept` the rule is this one, written with the map form of `deduce`:

```clj
(deduce
  {:when   #{(?form :syntax-form `(concept (?subject ?relation ?value) ... ?premises))
             (keyword ?relation)}
   :assert #{(?form :syntax-expansion*
                 `(deduce {:when   #{... ?premises}
                           :assert #{(?subject ?relation ?value)}}))}})
```

## Stored and synced

A rule about syntax is compiled like any definition. It ends as a primitive `deduce`, with its variables numbered and its premises sorted, and the hash of that is its identity. Ana and Ben can write the same rule with different variable names and store one rule.

A replica that holds only part of a space fetches the rules for the operators it meets.

A rule can reach a replica that cannot use it, because a newer Dialog wrote it or because it was damaged. That rule is set aside, with a warning at each form it would have expanded. Everything else keeps working.

To change a rule, retract the old one and assert the new. A form that expands to a rule about syntax puts that rule in force from the next text on. An `@name` on a rule about syntax is not kept yet.
