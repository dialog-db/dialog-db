# Metaprogramming

The [Definitions](./definitions.md) chapter followed Bob's effect down to what Dialog stores. One step on that way, [expanding](./definitions.md#expanding), turned `effect` into `induce`, and the chapter said in passing that expanding is done by rules. This chapter is about those rules. They are ordinary rules, and an app can write its own.

## A form of Ana's own

Ana writes the notes app for her team. She wants to write `(app/greet person:ada "Hello")` in place of the assertion it stands for. She says what the form means with a **rule about syntax**:

```clj
(concept (?form :syntax/expansion* `(assert (?who :app/greeting ?text)))
  (?form :syntax/form `(app/greet ?who ?text) :in :meta))
```

Read it as any rule: where a form `?form` being compiled (that is the `:in :meta`, explained below) has the shape `(app/greet ?who ?text)`, that form expands to `(assert (?who :app/greeting ?text))`.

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

Reading turns text into forms, and a form is a value like any other. The reader writes each one down as a fact:

```clj
(form:F :syntax/form (app/greet person:ada "Hello") :in :meta)
```

The entity `form:F` is the hash of the form, so the same form written in two places is one entity. These facts are in the layer `:meta`. It lasts for one compile, it is never stored or synced, and no effect is triggered by what is in it. That is why a rule about syntax reads its form `:in :meta`: with no `:in` it would read `:memory`, where no form ever is, and Dialog refuses such a rule with a reason. The text itself is never stored.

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

Here `?a` holds every asserted fact and `?r` every retracted one, whatever order they were written in. A part without `...` holds exactly one member. Where two parts fit a member, the more specific one takes it. Two parts that are equally specific are refused when the rule is defined, so a set pattern never depends on order.

## Premises beside the pattern

A rule about syntax can have more premises, like any rule. A test says what kind of thing a part is:

```clj
(concept (?form :syntax/error* {:at ?text :reason "a greeting is text, not a number"})
  (?form :syntax/form `(app/greet ?who ?text) :in :meta)
  (integer ?text))
```

`unless` narrows a rule so that it leaves a special case to another rule:

```clj
(concept (?form :syntax/expansion* `(?t :todo/tag ?k))
  (?form :syntax/form `(app/tagged ?t ?k) :in :meta)
  (unless (?form :syntax/form `(app/tagged ?any :urgent) :in :meta)))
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

## Variables of the expansion's own

A variable the pattern binds is replaced by what it bound. Any other variable in an expansion belongs to the expansion, and is new each time the rule is used, so it can never collide with a variable the author wrote.

```clj
(concept (?form :syntax/expansion* `(concept (?t ?name ?x) (?t :memo/text ?x)))
  (?form :syntax/form `(app/memo-kind ?name) :in :meta))
```

`?name` came from the pattern. `?t` and `?x` are the expansion's own. A variable that an expansion names only once is refused, since it joins nothing: it is either a misspelling or a place for `_`.

## When two rules disagree

Every rule for an operator is in force at once. If two rules give one form two different expansions, the form is refused as ambiguous and the error names both rules. The author settles it by narrowing one of them with `unless`, as above.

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
  {:when   #{(?form :syntax/form `(concept (?subject ?relation ?value) ... ?premises) :in :meta)
             (keyword ?relation)}
   :assert #{(?form :syntax/expansion*
                 `(deduce {:when   #{... ?premises}
                           :assert #{(?subject ?relation ?value)}}))}})
```

## Stored and synced

A rule about syntax is compiled like any definition. It ends as a primitive `deduce`, with its variables numbered and its premises sorted, and the hash of that is its identity. Ana and Ben can write the same rule with different variable names and store one rule.

A replica that holds only part of a space fetches the rules for the operators it meets, and no others.

<div class="aside">

**What is not built yet.** On `feat/notation-integration` a rule about syntax is written `(expand …)` and `(syntax …)`, the first that matches is taken, and it lives as long as the program that read it. Rules about syntax as this chapter writes them, run by the query engine, are on the branch `feat/syntax-rules-engine-alone` ([#1409](https://github.com/dialog-db/dialog-db/issues/1409)). Set patterns are being built ([#1465](https://github.com/dialog-db/dialog-db/issues/1465)). Storing a rule about syntax and finding it on a replica that holds part of a space are not built ([#1189](https://github.com/dialog-db/dialog-db/issues/1189), [#1410](https://github.com/dialog-db/dialog-db/issues/1410)). How the canonical form writes a form taken as data is open ([#1550](https://github.com/dialog-db/dialog-db/issues/1550)).

</div>
