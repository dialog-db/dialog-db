# Metaprogramming

The [Definitions](./definitions.md) chapter followed Bob's effect down to what Dialog stores. One step on that way, [expanding](./definitions.md#expanding), turned `effect` into `induce`, and the chapter said in passing that expanding is done by rules. This chapter is about those rules. They are ordinary rules, and an app can write its own.

## A form of Ana's own

Ana writes the notes app for her team. She wants to write `(app/greet person:ada "Hello")` in place of the assertion it stands for. She says what the form means with a **rule about syntax**:

```clj
(claim (:app/greeting text) :demo.app/greeting)

(concept (?form :syntax-expansion* `(assert (?who :app/greeting ?text)))
  (?form :syntax-form `(app/greet ?who ?text)))
```

Read it as any rule: where a form `?form` has the shape `(app/greet ?who ?text)`, that form expands to `(assert (?who :app/greeting ?text))`.

**In:**

```clj
(app/greet person:ada "Hello")
```

**Out:**

```clj
(assert (person:ada :app/greeting "Hello"))
```

The rule is stored and synced like every other rule. Ben works in the same space on another laptop. After the next sync he can write `app/greet` too. Nothing in Dialog had to change.

Ben's text needs no claim of `:app/greeting`. A name in what a rule writes means what its author's claims say, so Ana's rule writes `demo.app/greeting` wherever it is used. A name that none of her claims declares is refused when she writes the rule. If Ben has an `:app/greeting` of his own, claimed for something else, Ana's rule never touches it. To let the user choose the relation, take it as a part of the form:

```clj
(concept (?form :syntax-expansion* `(assert (?who ?relation ?text)))
  (?form :syntax-form `(app/greet-as ?relation ?who ?text)))
```

A name the form passes means what the text that wrote the form says.

## Forms are facts

Reading turns text into forms, and a form is a value like any other. To a rule, each one is a fact:

```clj
(form:F :syntax-form `(app/greet person:ada "Hello"))
```

The backtick quotes the form after it: the value of this fact is the form as written, not what it would mean if it ran. The entity `form:F` is the hash of the form, so the same form written in two places is one entity. Nobody writes these facts. The compiler gives them for the forms it is compiling, and they hold for that compile alone, the way a deduced fact holds while its premises do. So they are in no layer, a rule reads them with no `:in`, and nothing that watches a layer ever sees one. The text itself is never stored.

That is all a rule about syntax needs. It reads `:syntax-form` like a rule reads any relation, and the query engine runs it. Dialog has no separate machinery for macros.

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

Where two parts fit a member, the more specific one takes it. Two parts that are equally specific are refused when the rule is defined. So a set pattern never depends on order, and it matches a set in one way or not at all.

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

A rule may also conclude a relation of its own, which other rules about syntax read. One rule can gather what a form asserts, another what it retracts, and a third can read both and conclude the `induce`. No order is declared anywhere: a rule that reads what another concludes runs after it, as with any two rules.

Expanding repeats until no form has an expansion left.

Beside each conclusion the compiler says which rule gave it:

```clj
(?form :syntax-origin* {:concluded ?expansion :rule ?rule})
```

A rule or a query can read this. Nobody writes it.

## Variables of the expansion's own

A variable the pattern binds is replaced by what it bound. Any other variable in an expansion belongs to the expansion, and is new each time the rule is used, so it can never collide with a variable the author wrote.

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

The result never depends on the order rules were written in or arrived in. Two replicas with the same forms and the same rules compile the same records.

A rule added later changes nothing already compiled.

## Relations on a form

A form can carry relations about itself, written `@key value` among its parts:

```clj
(effect (_ :grocery/toggle! {:item ?item})
  @name :grocery/flip
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))
```

The relation becomes a fact about each definition the form gives. No rule about syntax has to pass it along. A name given this way finds a rule; it is no part of what the rule is. Two rules are the same rule when their stored form is the same.

## Who may define what

An operator with a namespace, such as `app/greet`, is open: anyone who can write to the space can add a rule for it. An operator without one, such as `concept`, belongs to Dialog, and so does one under `dialog/`. The names of relations follow the same rule, so yours have a namespace: `:app/greeting`. The relations of syntax, such as `:syntax-form`, are Dialog's too. Only the reader writes `:syntax-form`, and only a rule concludes the others.

Two words are special for now. `view/html` is a library's by its name, and is still refused, because Dialog expands it itself. A host can add a display of its own, such as `view/tui`, and then that word is taken on that host.

Dialog's own written forms could be rules of the same kind. This is what `concept` comes to, written with the map form of `deduce`, since `concept` cannot define itself:

```clj
(deduce
  {:when   #{(?form :syntax-form `(concept (?subject ?relation ?value) ... ?premises))
             (keyword ?relation)}
   :assert #{(?form :syntax-expansion*
                 `(deduce {:when   #{... ?premises}
                           :assert #{(?subject ?relation ?value)}}))}})
```

In 0.6 they are built in, and behave as these rules would.

## Stored and synced

A rule about syntax is compiled like any definition. It ends as a primitive `deduce`, with its variables numbered and its premises sorted, and the hash of that is its identity. Ana and Ben can write the same rule with different variable names and store one rule.

A replica that holds only part of a space fetches the rules for the operators it meets, and no others.

A rule can reach a replica that cannot use it, because a newer Dialog wrote it or because it was damaged. That rule is set aside, with a warning at each form it would have expanded. Everything else keeps working.

<div class="aside">

**What is not built yet.** A form that expands to a rule about syntax does not put that rule in force for its own text, only for the next one ([#1796](https://github.com/dialog-db/dialog-db/issues/1796)). An `@name` on a rule about syntax is not stored with it, so changing a rule means retracting the old one and asserting the new ([#1774](https://github.com/dialog-db/dialog-db/issues/1774)).

</div>
