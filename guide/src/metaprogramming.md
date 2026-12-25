# Metaprogramming

The [Definitions](./definitions.md) chapter followed Bob's effect down to what Dialog stores. One step on that way, [expanding](./definitions.md#expanding), turned `effect` into `induce`, and the chapter said in passing that expanding is done by rules. This chapter is about those rules. They are ordinary rules, and an app can write its own.

## A form of Ana's own

Ana writes the notes app for her team. She wants to write `(app/greet person:ada "Hello")` in place of the assertion it stands for. She says what the form means with a **rule about syntax**:

```clj
(concept (?form :syntax/expansion* `(assert (?who :app/greeting ?text)))
  (?form :syntax/form `(app/greet ?who ?text)))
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

## Forms are facts

Reading turns text into forms, and a form is a value like any other. To a rule, each one is a fact:

```clj
(form:F :syntax/form (app/greet person:ada "Hello"))
```

The entity `form:F` is the hash of the form, so the same form written in two places is one entity. Nobody writes these facts. The compiler gives them for the forms it is compiling, and they hold for that compile alone, the way a deduced fact holds while its premises do. So they are in no layer, a rule reads them with no `:in`, and nothing that watches a layer ever sees one. The text itself is never stored.

That is all a rule about syntax needs. It reads `:syntax/form` like a rule reads any relation, and the query engine runs it. Dialog has no separate machinery for macros.

## Patterns

A backtick says that what follows is syntax. Inside it:

- A constant matches itself. `app/greet` matches only `app/greet`.
- A variable, `?who`, matches any one part and binds it.
- `... ?rest` takes everything left in a run.
- A pattern is closed: it matches only when it accounts for every part of the form.

So `` `(app/greet ?who ?text) `` does not match `(app/greet person:ada "Hello" :loud)`, because nothing accounts for `:loud`.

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
(?form :syntax/form `(app/do #{... ?effects}))
(?effects collection/member ?effect)
(?effect = `(assert ?fact))
```

A map pattern names keys, and a key written in it has to be there. One that may be left out is written with `option`:

```clj
`(app/do {:assert #{... ?a} :retract (option #{... ?r})})
```

## Premises beside the pattern

A rule about syntax can have more premises, like any rule. A test says what kind of thing a part is:

```clj
(concept (?form :syntax/error* {:at ?text :reason "a greeting is text, not a number"})
  (?form :syntax/form `(app/greet ?who ?text))
  (integer ?text))
```

`unless` narrows a rule so that it leaves a special case to another rule:

```clj
(concept (?form :syntax/expansion* `(?t :todo/tag ?k))
  (?form :syntax/form `(app/tagged ?t ?k))
  (unless (?form :syntax/form `(app/tagged ?any :urgent))))
```

## What a rule can conclude

| Relation | What it says of the form |
|---|---|
| `:syntax/expansion*` | it becomes this form, which is compiled in its place |
| `:syntax/claim*`, `:syntax/deduction*`, `:syntax/induction*` | it compiles to this core form |
| `:syntax/error*` | it is refused, with a reason, at the part named by `:at` |
| `:syntax/warning*` | something is reported, and nothing is refused |

A rule may also conclude a relation of its own, which other rules about syntax read. One rule can gather what a form asserts, another what it retracts, and a third can read both and conclude the `induce`. No order is declared anywhere: a rule that reads what another concludes runs after it, as with any two rules.

Expanding repeats until no form has an expansion left.

Beside each conclusion the compiler says which rule gave it:

```clj
(?form :syntax/origin* {:concluded ?expansion :rule ?rule})
```

A rule or a query can read this. Nobody writes it.

## Variables of the expansion's own

A variable the pattern binds is replaced by what it bound. Any other variable in an expansion belongs to the expansion, and is new each time the rule is used, so it can never collide with a variable the author wrote.

```clj
(concept (?form :syntax/expansion* `(concept (?t ?name ?x) (?t :memo/text ?x)))
  (?form :syntax/form `(app/memo-kind ?name)))
```

`?name` came from the pattern. `?t` and `?x` are the expansion's own. A variable that an expansion names only once is refused, since it joins nothing: it is either a misspelling or a place for `_`.

## When two rules expand one form

Every rule for an operator is in force at once, and every expansion is kept: that is what the star in `:syntax/expansion*` says. If a second rule gives `(app/greet person:ada "Hello")` another expansion, the form compiles to both.

That is how one form can stand for several definitions. It is also how a mistake hides, so Dialog warns when two different rules both expand one form and give different results, and the warning names both rules. An author who meant one of them narrows the other with `unless`, as above.

Where both are meant, any member who can write to the space says so once, and the warning is gone for those two rules:

```clj
(assert (rule:A :syntax/approved-with* rule:B))
```

Say Ana adds a rule and approves it with the one already there, while Ben, offline, does the same with a rule of his own. After they sync, nobody has approved Ana's rule with Ben's, so the warning comes up for both of them. A rule that is edited is a new rule, and is asked about again.

The result never depends on the order rules were written in or arrived in. Two replicas with the same forms and the same rules compile the same records.

A rule added later changes nothing already compiled.

## Relations on a form

A form can carry relations about itself, written `@key value` among its parts:

```clj
(effect (_ :grocery/toggle! {:item ?item})
  @name :grocery/flip
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped)
  (assert (?item :grocery/done ?flipped)))
```

The relation becomes a fact about each definition the form gives. No rule about syntax has to pass it along. A name given this way finds a rule; it is no part of what the rule is. Two rules are the same rule when their stored form is the same.

## Who may define what

An operator with a namespace, such as `app/greet`, is open: anyone who can write to the space can add a rule for it. An operator without one, such as `concept`, belongs to Dialog. The `:syntax/` relations are Dialog's too. Only the reader writes `:syntax/form`, and only a rule concludes the others.

Dialog defines its own written forms the same way. This is its rule for `concept`, written with the map form of `deduce`, since `concept` cannot define itself:

```clj
(deduce
  {:when   #{(?form :syntax/form `(concept (?subject ?relation ?value) ... ?premises))
             (keyword ?relation)}
   :assert #{(?form :syntax/expansion*
                 `(deduce {:when   #{... ?premises}
                           :assert #{(?subject ?relation ?value)}}))}})
```

## Stored and synced

A rule about syntax is compiled like any definition. It ends as a primitive `deduce`, with its variables numbered and its premises sorted, and the hash of that is its identity. Ana and Ben can write the same rule with different variable names and store one rule.

A replica that holds only part of a space fetches the rules for the operators it meets, and no others.

<div class="aside">

**What is not built yet.** On `feat/notation-integration` a rule about syntax is written `(expand …)` and `(syntax …)`, the first that matches is taken, and it lives as long as the program that read it. Rules about syntax as this chapter writes them, run by the query engine, are on the branch `feat/syntax-rules-engine-alone` ([#1409](https://github.com/dialog-db/dialog-db/issues/1409)). Keeping every expansion with a warning, and approving two rules together, are being built ([#1692](https://github.com/dialog-db/dialog-db/issues/1692), [#1691](https://github.com/dialog-db/dialog-db/issues/1691)); today two rules that disagree are an error. Set patterns, required keys and the origin of an expansion are on branches ([#1659](https://github.com/dialog-db/dialog-db/issues/1659), [#1685](https://github.com/dialog-db/dialog-db/issues/1685), [#1481](https://github.com/dialog-db/dialog-db/issues/1481)). Storing a rule about syntax and finding it on a replica that holds part of a space are not built ([#1189](https://github.com/dialog-db/dialog-db/issues/1189), [#1410](https://github.com/dialog-db/dialog-db/issues/1410)).

</div>
