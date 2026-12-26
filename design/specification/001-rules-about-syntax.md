# 001 Rules about syntax

> Revised on 2026-12-23 to the direction Irakli set that day: a rule about
> syntax is an ordinary rule, evaluated by the engine, stored as any rule is.
> Revised: "Text and forms" (the rest), "Rules about syntax" (what a rule
> concludes), "The relations of syntax are reserved", "Rules about syntax are
> stored", "How a rule about syntax is evaluated" (new), "What a rule about
> syntax reads", the security considerations and five conformance cases.
> Revised on 2026-12-25, when the expander that rewrote forms was removed
> (dialog-db#1461) and after his "Warning first" (dialog-db#1692) and "Approve
> by pair" (dialog-db#1691): invariants 1 and 4, "What two rules are compared
> by", "Two rules that differ" (it was "Ambiguity"), the "Algorithm", "The
> rules and claims in force for a source text", and the conformance cases that
> refused a form as ambiguous. What is built is said by
> #1776 and the issues of "0.6 · Macros as data". Each decision
> with his words: `design/macros/design-clauses.md`.
>
> The work is in two stages, by his decision of 2026-12-24. Stage A: such rules
> replace the expander, read from the source text. Stage B:
> they are stored, synced and found on a partial replica. "Rules about syntax
> are stored" and what it requires elsewhere belong to stage B and wait on the
> canonical stored form of a definition. The stages order the work and do not
> cut it: "I don't care about syntax rules if users can't define them and sync
> them".

- Status: draft
- Builds on: [specification 000](000-foundation.md)
- Implementations: none merged. A driver that evaluates such rules on the query
  engine is on branches without a pull request (dialog-db#1353, #1407)
- Explored in: [macros, how matching clauses combine](../macros/design-clauses.md), [prior art on metaprogramming](../macros/prior-art-metaprogramming.md)

## Introduction

Ana writes the notes app for her team in Dialog notation. She wants to write
`(app/greet person:ada "Hello")` in place of the assertion it stands for. So
she writes a rule about syntax that says what the form means:

```clj
(deduce
  (?f :syntax-expansion*
      `(assert (?who :app/greeting ?text)))
  (?f :syntax-form
      `(app/greet ?who ?text)))
```

When her source text is compiled, `(app/greet person:ada "Hello")` becomes
`(assert (person:ada :app/greeting "Hello"))`, and that form is compiled.

A rule about syntax is a rule like any other. The database stores it and syncs
it to peers. Ben works in the same database on another laptop. After the next
sync, he can write `app/greet` in his own source texts. Dialog defines its own
forms beyond the core this way, such as `concept`. A library adds a form such
as `view/tui` the same way, with no change to an implementation.

This specification builds on specification 000 (Foundation). It states how text
becomes forms. It states how a rule about syntax matches a form, and what the
form becomes. It states how several matching rules combine, how errors and
warnings are reported, and what is kept after a source text is compiled.

## Goals

- A source text compiles to the same records, with the same errors and warnings,
  whatever order its forms and its rules about syntax are written or arrive in,
  and whatever their variables are named.
- A form that compiled keeps working. A rule about syntax that is added,
  changed or retracted later changes nothing already compiled.
- A library or a peer defines a new form by asserting rules, with no change to
  an implementation.
- Every error and warning is data, at the place in the text it concerns.
- Two independent implementations expand a source text to the same compiled
  records and the same errors and warnings.

## Non-goals

- The core forms, such as `deduce`, `claim` and `assert`, and what each one
  compiles to. A later specification states them. Here a core form is a form
  that the compiler accepts as it is.
- The spelling of a claim, and of the electors such as `(max ?t)` that a claim
  holds.
- A way to declare which of two rules wins when they expand one form
  differently. Such a declaration can come later, because it only accepts forms
  that this specification refuses.
- Reading the types that are inferred from the output of the same source text. A
  rule reads the claims in force, as the section "What a rule about syntax
  reads" states.
- Storing the source text. A form names its text by a hash, and the text stays
  with its author.

## Text and forms

A reader turns text into forms. Each expression at the top level of the text
is one form. A form is a tree of nodes, and each node is a map whose `type`
says what it is:

| Node | Fields | Written as |
| ---- | ------ | ---------- |
| `:application` | `operator`, a node, and `operand`, a `:parameters` node | `(app/greet …)` |
| `:parameters` | `items`, a list of nodes, and `terms`, a map from a label to a node | the parts of an application |
| `:variable` | `name`, text | `?who` |
| `:blank` | none | `_` |
| `:constant` | `value` | `"Hello"`, `42`, `true`, `:open`, `person:ada` |
| `:reference` | `name`, a symbol | `app/greet`, `concept` |
| `:map` | `entries`, a map from a node to a node | `{:title ?t}` |
| `:tuple` | `items`, a list of nodes | `[a b]` |

`...` and the form after it are one node, a rest, as in `... ?premises`. The
reader reads them as one node wherever they stand: in a pattern, in an
expansion, in a premise, in a claim, in markup. Space between the two is
allowed, and `...?premises` reads the same. Decided by Irakli on 2026-12-23,
asked whether one node only after a backtick would do: "Everywhere". The
reason is the last paragraph of this section: the members of a set are kept by
their content, so a `...` and the form after it, as two members, would part.

As built, each taken by an agent and open until Irakli confirms it:

- The rest node is an application whose operator is the reference `...`, with
  the form after it as its one operand: `... ?premises` and `(... ?premises)`
  are one node. No form is named `...`, so nothing else is written that way.
- A `...` with nothing after it, before a closing bracket, a label or the end,
  takes a blank: `(todo ?t ...)` reads as `(todo ?t ... _)`, and is printed so.
- Among the entries of a map, `...` stays a key with its value, as in
  `{:author ?who ... ?rest}`. An entry is one unit already, and a map is
  matched by key.
- As the operator of an application, `...` is the word alone.

For example, the reader reads `(app/greet person:ada "Hello")` as this tree:

```clj
{:type     :application
 :operator {:type :reference :name app/greet}
 :operand  {:type  :parameters
            :items [{:type :constant :value person:ada}
                    {:type :constant :value "Hello"}]}}
```

The reader gives the database two kinds of facts, in a layer that exists while
the source text is compiled:

- A form, `(form:F :syntax-form T)`, where `T` is the tree. The entity
  `form:F` is named by the hash of `T` alone. So two places in the text that
  hold the same form give one entity.
- An occurrence for each place where a top-level form is written:
  `(occ:O :syntax/of form:F)`, `(occ:O :syntax/in source:H)` and
  `(occ:O :syntax/written W)`. The entity `source:H` is named by the hash of the
  whole text. `W` maps each path in the tree to the span of text that the node
  was read from.

A reader must name a form by its tree only, and never by its position in the
text. An edit to the text gives a new `source:H` and new occurrences, and every
form that the edit leaves alone keeps its entity. The database never stores
the text. `source:H` only names it, so a span stays exact for the text it was
read from.

When part of the text does not read, the reader reports an error at the first
span that it cannot read. The source text is then refused, as the section "A
change of source is atomic" states.

A tree is one composite value of Dialog, a map as the table above gives it.
`form:F` is the hash that Dialog gives to a composite value. The members of a
map or a set in the text are hashed by their content, so the order they are
written in does not change `F`. The items of a list and of an application keep
their order. The names of variables are part of the tree, so `(app/a ?x)` and
`(app/a ?y)` are two forms. They can still compile to one record.

## Rules about syntax

A rule about syntax is a `deduce` like any other. It is one because of what it
reads and concludes: a relation of a form `?f`. Irakli, on 2026-12-23: "I also
think syntax rules should be regular rules not something made to look like
them". It concludes one of these:

- `(?f :syntax-expansion* E)` says that the form becomes `E`, a form that is
  compiled in its place.
- `(?f :syntax-claim* C)`, `(?f :syntax-deduction* D)` and
  `(?f :syntax-induction* I)` say what the form compiles to: `C`, `D` or `I`
  is a core form of that kind.
- A relation of the author's own, such as `(?f :app.do/assert* ?fact)`, which
  other rules about syntax read. Irakli, on 2026-12-23: a rule "could deduce
  syntax-claim, syntax-deduction syntax-induction all having concrete form
  that can be then compiled. Syntax rules can produce whatever intermediate
  relations to get there."
- `(?f :syntax-error* {:at ?part :reason "…"})` refuses the form, at the place
  where `?part` matched.
- `(?f :syntax-warning* {:at ?part :reason "…"})` reports something about the
  form, and refuses nothing.

A rule that reads what another concludes is evaluated after it, as with any
two rules. No order is declared anywhere.

Open: whether an expansion carries a star. Decided "Starred" on 2026-12-22,
when an expansion was the only result. The driver that is built takes
`:syntax-expansion` as one form of a form, and refuses two that differ.

The premise `(?f :syntax-form P)` matches the pattern `P` against a form's tree.

### Patterns and expansions

A backtick says that the value after it is syntax. A backtick holds no other
mark. Inside a backtick, these rules hold:

- A constant in a pattern matches only an equal constant.
- A variable `?x` in a pattern matches any node, and binds it.
- `... ?x` in a pattern matches the rest of a run, which is every remaining
  operand of an application, or every remaining member of a set or a map.
- A pattern is closed. A form matches only when the pattern accounts for every
  part of it, by a constant, a variable or a rest.
- In an expansion, `?x` is replaced by what it bound, and `... ?x` writes the
  rest back in place.

For example, `` `(app/greet ?who ?text) `` matches
`(app/greet person:ada "Hello")`, with `?who` bound to `person:ada` and `?text`
bound to `"Hello"`. It does not match `(app/greet person:ada "Hello" :loud)`,
because the pattern does not account for `:loud`.

Open: what a reader gives for a backtick. The implementation reads `` `form ``
as `(quasiquote form)`, the way it reads `'x` as `(quote x)`, and prints it
back with the backtick. So `quasiquote` is a word that no source text defines,
and a form written `(quasiquote form)` is the same as `` `form ``. The reader
knows nothing else about a backtick, which keeps its part small while dropping
the backtick is undecided.

A backtick must not stand inside a backtick, except in a rule for an operator
without a namespace. Only an implementation's own rules are for such an
operator, as the section "Operators and who may define them" states. Any other
form that holds a backtick inside a backtick is refused, with an error at the
inner backtick.

In a rule that may hold one, these rules hold as well:

- `?x` is replaced by what it bound at every depth, also inside the inner
  backtick. The inner backtick is written out as a backtick.
- What is filled in is not read again for variables. So a variable of the form
  that has the name of one of the rule's variables stays as it is.
- A variable that only the expansion names is the expansion's own, as the
  section "Variables an expansion introduces" states. In a rule that the
  expansion gives, that is every variable of the given rule which the pattern
  does not bind.

A rule about syntax holds a backtick. So only such a rule of Dialog's own can
give a rule about syntax. For example, Dialog can define a short form for a
rule about syntax by this rule:

```clj
(deduce
  (?f :syntax-expansion*
      `(deduce (?g :syntax-expansion* `?output)
               (?g :syntax-form `?pattern)
               ... ?premises))
  (?f :syntax-form `(syntax ?output (source ?pattern) ... ?premises)))
```

With it, `(syntax (assert (?who :app/greeting ?text)) (source (app/greet ?who ?text)))`
becomes a rule that expands `(app/greet ?who ?text)` to that assertion. This
specification does not define the form `syntax`. The example shows only the
backtick inside a backtick.

A library's rule can expand to such a form of Dialog's, with one backtick. So a
library can define a form that defines forms, through Dialog's own.

### Premises beside the pattern

A rule about syntax can narrow its match with more premises:

- A test of a value type that a claim can declare, such as `(keyword ?r)`,
  `(text ?t)` or `(entity ?e)`. A constant part binds its value, so the test
  checks the value.
- A test of a claim in force.
- A negated premise, such as `(unless (text ?t))`.
- A shape that the form does not have, ``(unless (?f :syntax-form `pattern))``.
  The rule matches no form that this pattern matches. A variable of this
  pattern is its own, and binds nothing in the rule.

The last one keeps two rules for one operator apart. A general rule names the
shape of the special case, and leaves a form of that shape to the rule that is
for it:

```clj
(deduce
  (?f :syntax-expansion* `(?t :todo/tag ?k))
  (?f :syntax-form `(app/tagged ?t ?k))
  (unless (?f :syntax-form `(app/tagged ?any :urgent))))
```

A rule that concludes an expansion can test that a claim is in force. It must
not test that a claim is absent, and it must not negate `:syntax-expansion*`.
Such a rule is refused when it is asserted, with an error at that premise. A
peer's rule of this kind is set aside and reported, as specification 000
states.

A rule that concludes an error or a warning can negate either one. Its negated
premises are evaluated once every expansion of the form is known, in the last
pass over the source text.

The reason is that a claim which an expansion gives is in force for its own
source text. Suppose a rule gave a claim for `:bug/open` only when none is in
force. It gives the claim, the claim is then in force, so the rule no longer
gives it, and so on without end. A test that a claim is in force has no such
turn: more claims in force only let more of those tests hold.

This rule turns a `concept` whose relation is written as a keyword into a
`deduce`:

```clj
(deduce
  (?f :syntax-expansion*
      `(deduce {:when   #{... ?premises}
                :assert #{(?s ?r ?v)}
                :name   ?r}))
  (?f :syntax-form
      `(concept (?s ?r ?v)
         ... ?premises))
  (keyword ?r))
```

These premises test the kind of node that a variable is bound to:

| Premise | Holds for |
| ------- | --------- |
| `(variable ?x)` | a variable |
| `(application ?x)` | a form with an operator |
| `(map ?x)` | a map written with keys, `{:title ?t}` |
| `(set ?x)` | a set, `#{…}` |
| `(list ?x)` | a list, `[…]` |
| `(fact ?x)` | a fact, with its subject or without one |

A test holds for the node as it is written. So `(text ?x)` does not hold for a
variable, because the text says nothing about its value.

Open: the tests of the prelude of 2026-12-23. Building the relational spelling kept
`(relation ?r)` for the prelude's rule for `concept`, which needs it, and
dropped `(send ?x)`, which no rule used. `(vector ?x)` is `(list ?x)`.

Open: how a test of a claim in force is written. An earlier draft wrote
`(relation ?r)`, after a test of the prelude of 2026-12-23 that asks whether a relation
is written with its full name. No decision stands behind that test.

Open: a test that a part equals a constant, such as a text that is empty,
while a variable still names the part for `:at`. No premise above says it.

Open: how a rule that gives several forms is written. It concludes one
expansion for each form, and the `deduce` shown here has one conclusion.

### Variables an expansion introduces

A variable in an expansion that the pattern binds is replaced by what it bound.
Any other variable in an expansion is the expansion's own. Nothing declares it.
Each use of the rule gets a variable that no other part of the compiled form
uses, so a variable of the expansion never meets a variable of the form that
has the same name.

```clj
(deduce
  (?f :syntax-expansion* `(concept (?t ?name ?x) (?t :memo/text ?x)))
  (?f :syntax-form `(app/memo-kind ?name)))
```

Here `?name` is what the pattern bound, and `?t` and `?x` are the expansion's
own.

A rule whose expansions name one of their own variables only once is refused
when it is asserted, with an error at that variable. A variable that is named
once joins nothing. So it is either a variable of the pattern whose name is
misspelt, or a part where any value will do, which `_` says:

```clj
; refused: `?titel` is named once, and the pattern binds `?title`
(deduce
  (?f :syntax-expansion* `(?t :todo/title ?titel))
  (?f :syntax-form `(app/titled ?t ?title)))

; any value will do
(deduce
  (?f :syntax-expansion* `(?t :todo/due _))
  (?f :syntax-form `(app/has-due ?t)))
```

A rule that concludes several expansions counts a variable across all of them,
because the forms that one use gives can stand in one place and share the
variable.

The name of the expansion's own variable is derived from the entity of the form
being expanded, the path of that form in the top-level form, and the name that
the rule gives the variable. It never depends on the order that rules are tried
in, or on what arrived first. The name must be one that a reader cannot read,
so that no author can write it.

Decided by Irakli on 2026-12-22, to revisit if it ends up a pitfall. It replaces
a premise, `(:hint syntax/fresh ?variable)`, that bound each such variable. The
premise cost one line for each variable of a rule that an expansion writes.

What the check does not catch: a misspelt name that is written the same way
twice, and a variable that is named once in each of two top-level forms of one
rule. What it refuses although the author meant it: a variable that is named
once for the reader's sake, such as `?c` in `(?c :todo/toggle! {:item ?todo})`.
Found by building: of 25 rules whose expansion has variables of its own, 4 were
refused. One named a variable once where any value would do. One named the
subject of a command once, as above. One was a test of this section. One meant
its variable to meet a variable of the form, which no expansion can do.

Trial, run after the decision (`design/macros/trial-own-variables`). The
lowest-tier model wrote six rules from a short description, eight times for
each of three descriptions. With this rule stated, 48 of 48 rules were right.
With the premise stated in its place, 46 were right and 2 were refused: the
author did not declare the variables of a rule that the expansion writes. With
nothing stated, 43 were right and 5 were refused, each for a variable named
once where any value would do. Each of the 5 was put right from the text of the
error alone. No rule was accepted and wrong. The trial does not show that the
check catches a misspelt name, because no run misspelt one.

Open: renaming a variable in a rule changes the name that each use derives, and
so the identity of every rule that the expansion gave. The premise it replaces
had a hint apart from the variable's name, which did not have this.

Open: how the name is derived today. The implementation names the variable by
its own name and a number, the least that no variable of the top-level form
carries yet. So the name depends on the order of the steps. That order is fixed
while one rule expands a form. It is not fixed once every matching rule runs,
and the name must then be derived as this section states.

Open: the variable that names the form, `?f` above. Taken to unblock, to
confirm: it is one variable, the same in `:syntax-form` and in every
conclusion, and the pattern does not bind it. A rule that breaks this is
refused when it is asserted.

### Operators and who may define them

A rule about syntax is for the operator of its pattern, such as `app/greet`.
The pattern must name that operator. A pattern whose operator is a variable is
refused when the rule is asserted.

A rule can rewrite anything inside the form it matches, and nothing outside it.
For example, a rule for `deduce` can change the head of a `deduce` and add a
premise to it. A rule for `app/overdue` says only what `(app/overdue ?t)`
becomes, also when that form is a premise of a `deduce`.

A rule reads the parts of its form as they were written. An implementation must
expand a form before the forms inside it, and then expand the parts that its
expansion left in place. For example, an `effect` says what it writes with
`(assert …)`. That part belongs to the `effect`, so it is not the core form
`assert`, which writes a fact once:

```clj
(effect (?todo :todo/toggle! {}) :name :app.todo/flip
  (?todo :todo/done false)
  (assert (?todo :todo/done true)))
```

A fact is not a form that a rule can expand, because it has no operator. This
includes a fact written without its subject, whose first part is a keyword, such
as `(:bug/close! {:ident "BUG-15"})`. No rule about syntax matches it. The
compiler gives it its subject, as the specification of the core forms states.

The section "Forms inside a form" states where such a form is looked for.

An operator without a namespace, such as `concept` or `deduce`, is short for the
same name under `dialog/` and belongs to Dialog. Only the implementation's own
rules may be for such an operator, in either spelling. `view/html` is refused in
the same way until the implementation defines it by rules.

- A source text's rule for an operator without a namespace is refused, with an
  error at the operator.
- A peer's rule for an operator without a namespace is set aside and reported,
  as specification 000 states. Every other rule keeps working.

Any member of a database may assert a rule for an operator with any other
namespace.
Every rule for one operator is in force at once. A second rule for an operator
is never refused for being a second.

### The relations of syntax are reserved

The relations `:syntax-form`, `:syntax-expansion*`, `:syntax-error*` and
`:syntax-warning*` are claims of Dialog's own domain, `dialog.syntax`. Names
with the prefix `dialog.` are reserved, so nothing that an application, a
library or a peer writes can state a fact of them:

- Only the reader writes `:syntax-form`, into the layer that is dropped when
  compilation ends.
- Only a `deduce` concludes `:syntax-expansion*`, `:syntax-error*` or
  `:syntax-warning*`. An `assert` of one is refused, and so is any other rule
  that would write one. Nothing is stored.
- A peer's stored fact of one of these relations is set aside and reported, as
  specification 000 states. Expansion never reads it.

The names of the three relations that a rule concludes carry a star. A starred
name holds many values of a subject, and an unstarred name holds one, elected.
Every expansion, error and warning of a form must be seen: two rules that differ are found
only when both expansions are, and one rule can give several forms.
`:syntax-form` carries no star, because a form has one tree.

What marks a stored rule as a rule about syntax, and what it is found by, is a
fact under `dialog.` as well, written by Dialog when the rule is stored and
never by the author. Irakli, on 2026-12-23: "Classification can be stored as
dialog. Prefixed attribute which is reserved for dialog." The reservation
holds where a local write is committed. A peer's data arrives already written,
so a peer that can write can write such a fact. An implementation must take the
fact as an index, and must check it against the rule itself before it uses
the rule.

So a form's expansions come only from rules about syntax. Every one of them is
subject to the section "Operators and who may define them", and an error can
name the rule behind each.

Open: the reservation as decided refuses a rule's conclusion that names a
`dialog.` relation. A rule about syntax is such a rule. So these three
relations are an exception to it, for a `deduce` only.

Open: whether the short spelling `:syntax-expansion*` stands for the full name
`dialog.syntax/expansion*`, or the full name is written.

### Rules about syntax are stored

A rule about syntax is stored and synced as other rules are, in the form other
rules are stored in. There is no form of storage for rules about syntax alone.
Irakli, on 2026-12-23: "I do not think we should make custom forms for the
syntax rules which increases decoherence, on the contrary if we find a need for
a thing in syntax rule we probably have a need for it in regular rules".

- What is stored is the compiled rule in its canonical form, as data. The text
  is not stored, and nothing stored has to be parsed. "We should be storing
  data not strings that we then need to parse."
- The rule is named by the hash of its canonical form. Two spellings of one
  rule, with other names for its variables or another order of its premises,
  are one rule.
- What the author wrote is derived from the rule and its source map, as the
  section "What is kept after compilation" states.
- What is stored carries a version, so that a later release can migrate it.
- A stored rule about syntax is found by the operator of the form it matches. A
  replica fetches the rules of the operators that a source text applies, and
  the rules of the relations those rules read. It need not hold any other rule
  about syntax. Irakli, on 2026-12-23: "we work with partial on demand query
  driven replication and that means syntax rules that are not used should not
  be replicated".

Open: the canonical form itself, for a rule whose premise holds a pattern and
whose conclusion holds an expansion. Irakli: "define a good canonical form that
makes most sense for us and migrate everything to it". It is not designed.

Open: a rule about syntax that a replica cannot read, such as one stored by a
later release. Specification 000 sets a peer's rule that does not decode, type
or plan aside, and reports it. For a rule about syntax that lets two releases
compile one form to different records. The other choice refuses a form of that
operator until the replica can read the rule.

Open: a compile on a replica that cannot reach the rules it has not fetched.
Proposed: the compile fails, and never goes on with the rules that the replica
happens to hold, since another replica would compile the form with all of them.

Open: whether a compiled record names the rules about syntax it was compiled
under, so that a later change of them can be found.

### The rules and claims in force for a source text

A source text can write a rule about syntax and use it, with the two in either
order. It can declare a claim and hold a form whose expansion depends on that
claim, in either order as well. A rule or a claim that an expansion gives
counts like one that is written. For example, one source text can hold both of these forms:

```clj
(deduce
  (?f :syntax-expansion* `(assert (?who :app/greeting ?text)))
  (?f :syntax-form `(app/greet ?who ?text)))

(app/greet person:ada "Hello")
```

The rules and claims in force for a source text are the least set that holds:

- the stored rules about syntax and claims that its forms lead to, as they are
  when compilation starts;
- each rule about syntax and each claim that the source text writes;
- each rule about syntax and each claim that a form of the source text comes to
  under the rules and claims of this set.

What a form comes to is judged once, under the whole set. So an error or a
warning that holds only under a part of the set is not reported, and the order
of the forms of the source text makes no difference. A rule that is refused
when it is asserted is not in the set.

An implementation finds the set in passes: it evaluates the forms under what it
has, adds the rules and claims that they come to, and evaluates again until
nothing is added. A source text whose passes do not end within a bound is
refused, and the error names the rules about syntax and the claims that the
last two passes do not share.

As built on 2026-12-25, there is one pass. The stored rules, and the rules and
claims that the source text writes, are in force for every form of it, in every
order, and so is a claim that a form comes to. A rule about syntax that a form comes to is refused, and not put in
force: the decision that it is in force for its own source text ("Same
document", 2026-12-23) is not built.

Open: the value of the bound on passes.

Open: what a form that is refused in one pass gives to the next. A rule that
one form comes to can conclude an error about that same form. Proposed: errors
and warnings are judged under the last set only, and in every pass a form gives
the rules and claims of each of its expansions.

## Expansion

Expansion takes a form and the rules about syntax in force, and gives the core
forms that the form becomes. It happens when a source text is compiled.

### How a rule about syntax is evaluated

What a rule about syntax concludes of a form is what the query engine
concludes, evaluating the rule as it evaluates any rule over the facts that
the reader gave. That is the meaning of the rule.

An implementation may reach the same conclusions another way. It may match the
pattern of each rule against each form before it asks the engine, and fill in
the expansions itself. Whatever it does, it must give exactly what the engine
alone gives: the same expansions and results, the same errors and warnings, and
the same rule named for each. Irakli, on 2026-12-23: "inversion should be
implementation detail like JIT to boost evaluation, but everything should still
work without it that is to say we need to fill engine gaps."

- An implementation must be able to evaluate every rule about syntax with the
  engine alone.
- Nothing of a faster way is stored or synced.
- Where the engine cannot evaluate a rule that this specification allows, the
  engine is changed, for every rule and not only for rules about syntax.

As built on 2026-12-24, the engine alone does not yet evaluate every rule this
specification allows. It evaluates the rules that port the core form, and gives
what the faster way gives for 410 of 447 compared parts. Three features were added to rules to get there. Irakli
took two as features of rules on 2026-12-24: a list pattern that names its
last items, `[?first ... ?between ?last]`, as spelled; and a pattern that each
item of a run matches, to be written with no word, `[?head ... [?id ?qty]]`,
where the one form after `...` describes every item left and each variable in
it holds the list of what it took (built as `[... (each PATTERN)]`, so the
notation changes). The third, a formula that gives a member of a collection
and the collection without it, is not taken. In its place, his leaning of the
same day and not built: a set pattern parts a set by shape. A run in it,
`... PATTERN`, holds every member that fits PATTERN, whatever the order of the
set or of the pattern's parts, so `#{... (assert ?a) ... (retract ?r)}` gives
two sets from one in one match. Irakli: "order or algorithm does not matter
you just get multiple sets from the one source set". A member is in one run only: where two runs
fit it, the more specific takes it, so in `#{... (assert ?a) ... (?op ?x)}`
`?op` holds no `assert`, in whichever order the two are written (his
expectation and leaning of the same day; "more specific" is the reading to
confirm). A set pattern is closed: a member that fits no part means no match,
and `...` alone or `... ?other` lets the others through. More specific is decided from the left,
his words of the same day: two patterns are compared part by part as written
and the first part that differs decides, so `(assert ?a)` is more specific than
`(?op :b)`. Where two runs are equally specific, as two map patterns of which
neither holds the other, the pattern is rejected where the rule is defined
(his words: "we reject spelling where two patterns have equal specificity";
read as: where the two can fit one member). A part written without `...`
holds exactly one member, the one it is the most specific part for, decided
the same day. Two runs, two parts without dots, or a part and a run, of equal
specificity are rejected: `#{?first ... ?rest}` is not allowed, his words
being "if you do need it not use sets". That a set is not empty is said by a
premise. No order of a set is part of what a set pattern means.

Two rules of one form are told apart by their entities and never by their
names, decided on 2026-12-24 and not built: as built, each rule writes its
name beside what it concludes.

Decided on 2026-12-24, not built: a relation on a form is written among its
parts as `@key value`, `(effect HEAD @name :hello/world PREMISE …)`, and is not
for a rule about syntax to carry. Irakli: "I would not like syntax rule to be
aware of all relations user may want to assign to the expanded form". A key
with no namespace names a relation under `dialog.meta/`, as proposed by him and
to confirm; a key with one names that relation. Labels, `name:`, are dropped.
A keyword among a call's parts is a part in order: `(app/call 1 :k 3)` has
three parts, and `:in` in a fact stays as it is.

A relation that holds several values is starred, and each `@key* value` is one
fact. `@doc/tag* :greeting, :lobby` is the short way to write `@doc/tag*
:greeting` and `@doc/tag* :lobby`, decided on 2026-12-24. Inside a map and
a list a comma is a blank, his direction of the same day. To confirm: a set
with them; inside a call a comma anywhere else is refused, where today it
reads as part of a word; a key with no star given two values is refused.

When a form gives more than one definition, the relation is a fact about each
of them, decided on 2026-12-24: `(app/do @name :todo/finish {…})` that gives
an `induce` and a `deduce` names both. So the facts are written after
expansion, by the core and by no rule.

A rule may read a form's `@key value` as a fact about the form,
`(?f dialog.meta/name ?n)`, decided on 2026-12-24; a rule that does acts as a
decorator does in other languages. It need not, and the relation lands on each
definition either way. Not built, and it may come after the core parts.
A name written `@name` is no part of what identifies the definition, and is
the one way to name it, decided on 2026-12-24: the core form's `:name` field
goes, and the same body under two names is one definition with two names. Not
built: an effect's name is inside its stored body today, and each rule in
this document and in the port is written with `:name`.

As built, an interim to be removed: the reader is unchanged, and each form a
rule reads is kept with a second fact that holds its keyword pairs as named
parts, by this rule: from the first part that is a keyword, two at a time
while the first of the two is a keyword. Four rules that port the core form
read `... {?key ?value}` only to pass pairs on, which the decision above makes
unneeded.

Open: a bound on what the engine spends matching one form. The faster way
refuses a form that fits a pattern in too many ways. The engine has no such
bound, so a pattern that names more than two members of one set is refused.

Open: whose the loop is. As built, it is the compiler's: it asks for the
conclusions of every form of the source text, makes each expansion a form, and
asks again, until no form has an expansion left, with the bounds of invariant
7 on that loop. The other way lets rules write each expansion back as a form,
so that the engine's own rounds are the loop.

The kind of a result is the relation it is concluded under. Each of those
relations holds many values, so everything that rules conclude of a form
stands, under one relation or several.

Dialog's own words, `concept`, `effect` and the short `deduce`, are expanded by
the implementation itself and not by rules about syntax. Irakli, on 2026-12-25:
"macros for core forms could be builtin to speed those up". What each needs
before a rule can take its place is written in
`rust/dialog-notation/src/phase/expand/word.rs`. A rule about syntax may give a
form of such a word, and is evaluated the same whichever way the word is.

### Definitions

- A match is a rule about syntax, a form, and a binding under which every
  premise of the rule holds for that form.
- The result of a match is the set of core forms that its expansion ends at,
  once every form in it is expanded in turn.
- The kind of a core form is its operator, such as `claim`, `deduce` or
  `induce`.
- Two core forms are equal when they compile to the same record. The names of
  their variables and the order of their premises make no difference.

### Invariants

1. Order does not matter. What a form comes to is the same for every order
   of the rules in force and of the forms of the source text. So are its errors
   and warnings. They are also the same for every naming of the rules'
   variables, and for every order in which the rules arrived. Irakli, on
   2026-12-23: "I would prefer us to address it so replicas converge even if
   rules got installed in them in different order".
2. Equal results are one. Core forms that are equal compile to one record,
   whichever matches gave them.
3. Different kinds stand together. When one match ends at a `claim` and another
   ends at a `deduce`, the form becomes both.
4. Different results of one kind stand together too, and are told of. When two
   rules conclude different forms of one form, every one of them is compiled,
   and a warning names the two rules, until a member approves the pair.
   Decided by Irakli on 2026-12-25, "Warning first" and "Approve by pair", in
   place of the refusal he decided on 2026-12-22 and 2026-12-23. No rule is
   preferred for being newer or for naming more of the form.
5. An error refuses the form. A `:syntax-error*` of a form, from any match,
   refuses the form. A `:syntax-warning*` is reported, and refuses nothing.
6. Expansion ends at core forms. An expansion is itself a form, and it is
   expanded in turn. A form that no rule expands must be a core form, or it is
   refused as unmatched.
7. Expansion is bounded. A step is one match applied to one form. A form is
   refused when a chain of steps from it to its core forms is longer than a
   bound. The bound counts the steps of one chain, and never every match that
   was tried. So it is the same in every order of the rules, and for every
   method of expanding.
8. Compiled forms stay. Expansion happens only when a source text is compiled. A
   change to the rules about syntax afterwards changes no compiled record.

The bounds of invariant 7 are these, for each top-level form:

- A chain of expansions, each inside or after the one before, is at most 32 long.
- An expansion holds at most 16 times the nodes of the top-level form, and 1,024
  more.

The error names the bound that the form passed, and the top-level form. It
names no rule, because which match passes a bound first depends on the order
that a method takes them in.

Open: a bound on what one top-level form reaches. The chain alone leaves room.
Two rules that each rewrite `(app/x …)` another way reach 24573 forms in a
chain of 12 steps. A count of every match is no bound, because it depends on
the method. Proposed: a bound on the distinct forms that the top-level form
reaches, which is the same for every method. The readings need one as well.
Ten forms inside a `deduce`, each with two matches, give 1024 trees at step 4
of the second list of the algorithm, with every chain one step long.

### What two rules are compared by

Two rules are compared by what each concludes of one form, and not by what that
ends at. Compared are the values of `:syntax-expansion*`, `:syntax-claim*`,
`:syntax-deduction*` and `:syntax-induction*`, whichever of these relations
each is concluded under. Two rules differ about a form when each concluded such
a value of it, and one concluded a value that the other did not.

- One rule that concludes several values does not differ from itself, and two
  rules that differ only in the names of their variables are one rule.
- Two rules that conclude the same values do not differ, however many.
- What an error or a warning says is not compared.
- A rule that concludes nothing of a form is no party to it.

Suppose one rule expands `acme/badge` to a `concept`, and another expands it to
a `deduce`:

```clj
(concept (?p :app/badge "A")
  (?p :app/status ?s))

(deduce (?p :app/badge "B")
  (?p :app/status ?s))
```

The two differ. The form becomes both rules, and the warning names the two
rules about syntax. The same is said when the `concept` ends at the very
`deduce` that the other rule gives. The form then compiles to one record, since
equal results are one (invariant 2), and the warning is still given.

The alternative is to follow each rule to the core forms it ends at and compare
those, as this specification said before. It warns less, but what it says of
two rules depends on every other rule in force, so an approval of the two could
stop holding when a third rule arrives.

Every conclusion is followed to its end, and no rule is preferred for naming
more of the form. Suppose one rule expands `(app/pair 1 ?b)` to `(app/pair 2
?b)`, and another expands `(app/pair ?a ?b)` to a `deduce` that holds `?a`.
Both take `(app/pair 1 3)`. The form becomes a `deduce` that holds `2` and one
that holds `1`, and is warned of. An author who means one of them only writes
the other rule so that it does not take the form, with the pattern of the first
under `unless`.

### Forms inside a form

A form inside a form is an application whose operator is a reference. It can
stand at any depth of the tree, outside every backtick. A rule about syntax
matches it as it matches a top-level form.

- A form inside a backtick is syntax that a rule holds. It is not expanded
  where it stands. It is expanded once a match has written it into an
  expansion.
- A match on a form inside puts its expansion in the place where that form
  stood. Nothing else of the form around it changes.
- A form inside that no rule matches stays as it is. What compiles the core
  form around it accepts it or refuses it.
- An application that an author means as data must be written inside a
  backtick. Outside one, a rule for its operator expands it.

An expansion changes only the place of the form that it replaces. Irakli, on
2026-12-23, about an `unless` that a library writes and whether there is a use
for an expansion that affects the forms around it: "I don't have case for
changing around so I'd keep it simpler until we need it". The agent's reading:
a form that moves a part into another place of the form around it, as `unless`
moves a premise, stays a form of Dialog's own until a case needs otherwise.

For example, with a rule that expands `(app/overdue ?t)` to
`(?t :todo/overdue true)`, the `unless` of this form holds that fact once the
form is compiled:

```clj
(deduce (?t :app/on-time true)
  (?t :todo/title ?x)
  (unless (app/overdue ?t)))
```

A form is expanded before the forms inside it, as the section "Operators and
who may define them" states. So a form inside is expanded only when no rule
matches a form around it.

A form around a form inside is not tried again once that form is expanded. A
rule matches a form as its author wrote it, or as an expansion wrote it, and
never as the expansion of one of its parts left it.

For example, the only rule for `app/total` has the pattern
`(app/total (app/cost ?a ?b))`, and another rule expands `(app/price ?x)` to
`(app/cost ?x 1)`. The form `(app/total (app/price ?x))` is refused as
unmatched. A rule that takes any part there has the pattern `(app/total ?p)`.
It writes `?p` into its expansion, and `?p` is expanded there.

Two matches on one form inside that expand it differently mean either, where the
form is a premise, and refuse the form around it where exactly one form must
stand. The section "Two rules that differ" says which.

Open: a form inside whose operator has rules, none of which matches. The
exploration proposes that it is refused as unmatched, with the known forms of
its operator, unless it is a core form.

Open: a core form that holds an application as part of its own syntax. The
form `(retract (effect :todo/toggle! :name :app.todo/flip))` names an effect to
revoke. The `effect` inside it is no form to expand, and the rules for `effect`
refuse it for having no head. The first implementation looks for forms inside
only where a core form holds premises, facts and their values, and leaves such
a part as written. Proposed: the specification of the core forms says which
parts of a core form are its own syntax, and no form is looked for in those.

Open: a rule that concludes several forms, matched on a form inside. Proposed:
each of them stands in the place of that form, where several can stand: among
the premises of a rule, the members of a list and the parts of an application.
Where one form must stand, as the value of a field, the form is refused. The
first implementation does this.

Open: where a diagnostic of a form inside points. The exploration proposes the
path of that form in the top-level form, followed by the path of the part in
it. A form that an expansion wrote has no span, and points at the form that
the expansion replaced.

### Two rules that differ

When two rules conclude different forms of one form, neither was wrong when it
was written. This happens when two members of a database each assert a rule for
`acme/badge`, and the two meet at the next sync. Both may be meant, and it may
be that neither member knew of the other's rule. So both take part, and the
form is warned of.

The warning must:

- name both rules alike, each by its entity, and by its name where it has one
- read the same on every replica, so it names neither rule as the newer one
- give the fact that approves the two, as it is to be written
- say what to do where it is not meant: retract one rule, or have it leave the
  form to the other

A member who means both approves them once, for every form:

```clj
(assert (rule:A :syntax-approved-with* rule:B))
```

The fact syncs, and holds whichever of the two it names first. It is about the
pair and not about a form or an operator. An edited rule has another entity, so
its pairs are warned of again. No rule may conclude the relation, so an
approval is always one that a member wrote.

Several expansions of one form are too many in a few places. A form that stands
as a premise means either of them: it holds where one of them holds, and
`(unless …)` of it holds where none does. Irakli, on 2026-12-25: "Either
expansion". Where exactly one form must stand, as the value of a field or the
head of a rule, several expansions refuse the form, and the error names the
rules.

Open: who asserted each rule. The warning would help more if it named the two
members. As built, it names the rules alone.

### Unmatched forms

A form that no rule expands, and that is not a core form, is refused. The error
says that no known form of its operator matches. It lists the patterns of the
rules for that operator, sorted by their canonical form, and never in the order
they were written or arrived:

```
(concept :grocery/item …) matches no known form of concept. Known forms:
  (concept (?subject ?relation ?value) … premises)
```

A rule can give its own reason in place of that list. It concludes an error
when no expansion holds for the form:

```clj
(deduce
  (?f :syntax-error*
      {:at     ?head
       :reason "is no head of a concept: one relation of one subject, (?t :todo/card {:title ?x})"})
  (?f :syntax-form
      `(concept ?head
         ... ?_))
  (unless (?f :syntax-expansion* ?_)))
```

### Algorithm

What a form comes to is defined by the invariants. This section gives one
method that reaches it, which an implementation may replace by any that reaches
the same.

A chain is a form still to be asked about, with the rules it came through. To
expand a written form `F`, given the rules about syntax in force `R`, perform
the following steps. They return a set of core forms and the warnings, or the
error that refuses `F`.

1. Let the open chains be one chain, `F` with no rule. Let the result be empty.
2. While a chain is open, evaluate one round:
   1. Give the engine the form of every open chain as facts, and evaluate `R`
      over them. A rule in `R` reads the forms of the round and the claims in
      force. A rule that reads what other rules conclude of a form is evaluated
      after those.
   2. If an error was concluded of a form, return the error. Report every
      warning that was concluded of one, and every two rules that differ about
      one and are not approved together.
   3. For each value of `:syntax-expansion*` of a form, open a chain at that
      value, with the rule added to those of the chain it came from. If the
      chain is then longer than the bound, or the value is a form that the
      chain has been at, return the error for it.
   4. Add each value of `:syntax-claim*`, `:syntax-deduction*` and
      `:syntax-induction*` of a form to the result, each equal value once.
   5. Where nothing was concluded of a form: if `R` has a rule for its
      operator, return the unmatched error, and otherwise add the form to the
      result.
   6. If `F` has grown past the bound on its size, return the bound error.
3. For each form in the result, find the forms inside it that a rule in `R` may
   take, outside every backtick and inside no other such form.
4. While there is a form inside to ask about, evaluate a round over them, as in
   step 2. Of a form inside:
   - An error refuses `F`, and a warning is reported.
   - One expansion stands in its place, and is asked about in the next round.
   - Several expansions of a premise make one rule for each, or under `unless`
     one rule with all of them denied. Anywhere else they refuse `F`.
   - A result refuses `F`, because a claim or a rule stands on its own.
   - Where nothing was concluded, it stays as it is, and the forms inside it
     are asked about in the next round.
5. Return the result.

The forms of a source text share their rounds. No round reads what another
round concluded, so the forms can be taken in any order, together or apart.

A form around a form inside is never asked about again. So a rule sees a form
as its author wrote it, or as an expansion wrote it, and never as the expansion
of one of its parts left it.

A core form that the result holds is given to the compiler, which reads it as
it reads one that an author wrote. The compiler refuses a form whose operator
nothing takes.

## Diagnostics

An error or a warning of a form is the relation `:syntax-error*` or
`:syntax-warning*`, with a map of two keys:

- `:at` holds a variable of the rule's pattern. The diagnostic points at the
  span of text that the variable's node was read from.
- `:reason` holds the text that the author reads.

An implementation must report each diagnostic at that span. A warning refuses
nothing. Diagnostics are deduced, and a query can ask for them while the
source text is compiled.

## What a rule about syntax reads

A rule about syntax reads three things: the form it matches, with the
expansions of that form; the relations of a form that other rules about syntax
conclude; and the claims in force when the source text is compiled. A rule
whose premises read any other fact is refused when it is asserted.

So two replicas that compile the same text with different claims in force can
compile it to different records. Each compiled record is kept as it is.

The claims in force include every claim of the same source text: one that is
written at any place in it, and one that an expansion in it gives. The section
"The rules and claims in force for a source text" states how they are found.
So a claim and a form that depends on it give the same result together as they
give one after the other.

Two forms can give a claim of one relation. Two equal claims are one, as
invariant 2 states.

Open: what holds when two claims of one relation differ, such as a claim that
is written and a claim that a `concept` gives. The written one often adds an
election or a full name that the `concept` does not know, so the two are seldom
equal. Proposed: a claim that is declared wins over a claim that is inferred,
also when the declared one is already stored, and the compiler applies that.
No rule about syntax has to test for it. This holds only while a rule can test
that a claim is in force and nothing more of it.

## What is kept after compilation

Compilation gives records, such as a rule or a claim. Each record is atomic. A
fact asserted about it later does not change it.

- Kept: each compiled record, and its source map. The source map holds the
  names as written and what printing the form back as written needs.
- Dropped: the layer that the reader filled. Its forms and occurrences go when
  compilation ends, with every expansion and diagnostic deduced from them.
- Stored as rules: the rules about syntax themselves.

Expansions, errors and warnings are always deduced, so they are computed when a
query asks, and never stored.

### A change of source is atomic

A source text is what is evaluated at once. Either every form in it applies, or
none does. When one form is refused, nothing of the source text is stored, no
command in it is sent, and the errors of every form are reported together.

A peer's rule that is set aside is not part of this. Its commit is already
made, and everything else in it keeps working.

## Security and privacy considerations

- A peer's rule about syntax can change what Ana's next compile of a form gives,
  or add to it. It cannot change a record that is already compiled. The warning
  names both rules, so Ana can approve them or retract one.
- A peer's rule cannot make compilation run forever. The bound of invariant 7
  refuses a form whose chain of steps is too long, and the bound on passes
  refuses a source text whose rules do not settle.
- A relation has no owner. Anyone who can write to the database can store a
  rule that concludes into a relation that another author's rules read, and
  can write a fact under `dialog.`, since the reservation holds only where a
  local write is committed. So nothing here prevents a peer with write access
  from changing what a form compiles to. What an implementation can do is
  detect it: name the rules behind each result, and check an index entry
  against the rule it names. Irakli, on 2026-12-23: "I don't think there is
  real defense available besides not giving write access to untrusted peers."
- A peer cannot change Dialog's own forms, because a peer's rule for an
  operator without a namespace is set aside.
- A rule for an operator expands a form of that operator wherever it stands
  outside a backtick, also inside a form that another library defines. An
  author who means such a form as data writes it inside a backtick.
- A rule reads only its form and the claims in force. So a rule cannot copy
  other data of the database into a compiled form.
- The database never stores the source text. A source map keeps the names as
  written, which can reveal what the author called things.

## Conformance

### A form expands alike in every order of its rules

Setup: a source text with three forms, and four rules about syntax for their
operators. Compile it under every order of the rules and of the forms, and
with the rules' variables renamed. Pass: every run gives the same compiled
records, and the same errors and warnings with the same text.

### A rule added after compilation changes no compiled record

Setup: compile `(app/greet person:ada "Hello")`, then assert a second rule for
`app/greet` that expands it differently. Pass: the compiled record is
unchanged. Compiling the form again gives both assertions and a warning that
names the two rules.

### Two equal results give one record

Setup: two rules for `app/greet` whose expansions differ only in the names of
their variables. Pass: the form compiles to one record.

### A concept gives a claim and a rule

Setup: a rule for `concept` that expands to a `claim`, a second that expands
the same form to a `deduce`, and the form
`(concept (?i :app.grocery/item {:name ?n}) (?i :grocery/name ?n))`. Pass: the
form compiles to one claim and one rule, and the warning names the two rules.

### Two results of one kind that differ are both compiled, with a warning

Setup: two members each assert a rule for `acme/badge`. The rules expand
`(acme/badge (?p :app/status ?s))` to different `deduce` forms. Pass: the form
compiles to both, and one warning names both rules. The text of the warning is
the same on two replicas that received the rules in opposite orders. After
`(assert (rule:A :syntax-approved-with* rule:B))` of the two, it is not given.

### Rules that reach one kind through different operators are both compiled

Setup: one rule expands `(acme/badge (?p :app/status ?s))` to a `concept`, and
another expands it to a `deduce` with another value. Pass: the form compiles to
both, and the warning names both rules.

### Rules that rewrite different parts of one form give one record

Setup: three rules. The first expands `(app/pair 1 ?b)` to `(app/pair 2 ?b)`.
The second expands `(app/pair ?a 3)` to `(app/pair ?a 4)`. The third expands
`(app/pair 2 4)` to a `deduce`. Compile `(app/pair 1 3)`. Pass: the form
compiles to one record in every order of the rules. The first two rules differ
about it, so the warning names them.

### An error from any match refuses the form

Setup: a rule that expands `(app/greet ?who ?text)`, and a rule that concludes
an error when `?who` is a keyword. Compile `(app/greet :someone "Hello")`.
Pass: the form is refused with that error, at the span of `:someone`.

### A warning refuses nothing

Setup: a rule that concludes a warning for `(app/greet ?who ?text)` when `?who`
is a keyword. Compile `(app/greet :team "Hi")`. Pass: the form compiles, and
the warning is reported at the span of `:team`.

### A form that no rule matches lists the known forms of its operator

Setup: two rules for `concept`, and the form `(concept :grocery/item …)`.
Pass: the form is refused as unmatched. The error lists both patterns, in the
same order for every order of the rules.

### A rule's own error replaces the list of known forms

Setup: the rules of the case above, and the rule of the section "Unmatched
forms" that concludes an error when no expansion holds. Pass: the form is
refused with that rule's reason, at the span of `:grocery/item`.

### A variable that the expansion names once refuses the rule

Setup: assert a rule whose expansion holds `?x` once, where the pattern does not
bind `?x`. Pass: the rule is refused when it is asserted, with an error at `?x`.
Nothing is stored. The same rule with `_` in place of `?x` is accepted, and so
is one whose expansion holds `?x` twice.

### A pattern whose operator is a variable refuses the rule

Setup: assert a rule whose pattern is `(?core ... ?parts)`. Pass: the rule is
refused when it is asserted, with an error at `?core`. Nothing is stored.

### A rule for a premise leaves the form around it alone

Setup: a rule expands `(app/overdue ?t)` to a fact, and a `deduce` holds
`(app/overdue ?t)` among its premises. Pass: the compiled rule has that fact in
place of the premise, and its head and other premises are as written.

### The form around a form inside is not tried again

Setup: the only rule for `app/total` has the pattern
`(app/total (app/cost ?a ?b))`. Another rule expands `(app/price ?x)` to
`(app/cost ?x 1)`. Expand `(app/total (app/price ?x))`. Pass: the form is
refused as unmatched, and the error lists the pattern of `app/total`. Expand
`(app/total (app/cost ?x 1))`. Pass: the rule for `app/total` matches.

### A rule reads the parts of its form as written

Setup: one rule expands `(app/outer (app/inner ?x))` to a `deduce` that holds
`?x`, and another expands `(app/inner ?x)` to a fact. Compile
`(app/outer (app/inner 1))`. Pass: the first rule applies, and the second does
not.

### A form inside is expanded at any depth

Setup: a rule expands `(app/overdue ?t)` to a fact, and a `deduce` holds
`(unless (app/overdue ?t))` among its premises. Pass: the compiled rule holds
that fact as a premise that must not hold.

### A form inside a backtick is not expanded

Setup: a rule for `app/overdue`, and a second rule about syntax whose pattern
holds `(app/overdue ?t)` inside its backtick. Pass: the second rule is stored
with its pattern as written.

### A rule that names more of a form is not preferred

Setup: one rule expands `(app/pair 1 ?b)` to `(app/pair 2 ?b)`, and another
expands `(app/pair ?a ?b)` to a `deduce` that holds `?a`. Compile
`(app/pair 1 3)`. Pass: the form compiles to two rules, one of each value, and
the warning names both rules about syntax.

### No rule expands a fact without a subject

Setup: compile `(:bug/close! {:ident "BUG-15"})` with any rules about syntax in
force. Pass: no expansion is derived for that form, and it is not reported as
unmatched.

### A source text uses a rule that it writes

Setup: a source text holds a rule about syntax for `(app/greet ?who ?text)`,
written out, and the form `(app/greet person:ada "Hello")`. Pass: the source
text compiles to that rule and to one assertion, in both orders of its two
forms.

### A backtick inside a backtick is refused in a library's rule

Setup: assert a rule about syntax for `app/define` whose expansion holds a rule
about syntax, with its own backticks. Pass: the rule is refused, with an error
at the inner backtick. Nothing is stored.

### A rule of Dialog's own fills in a backtick inside a backtick

Setup: the rule for `syntax` of the section "Patterns and expansions", as one of
the implementation's own. Expand
`(syntax (assert (?g :app/x ?output)) (source (app/k ?g ?output)))`. Pass: the
result is one rule about syntax. Its own variable is none of `?g` and `?output`.
With that rule in force, `(app/k a :b)` expands to `(assert (a :app/x :b))`.

### A source text uses a rule that one of its own forms expands to

Setup: the same rule for `syntax`. A source text holds
`(syntax (assert (?who :app/greeting ?text)) (source (app/greet ?who ?text)))`
and `(app/greet person:ada "Hello")`. Pass: the source text compiles to one
rule about syntax and to one assertion, in both orders of its two forms.

### A source text whose rules do not settle is refused

Setup: the same rule for `syntax`. A library's rule expands `(app/gen ?n)` to
`(syntax (app/gen (s ?n)) (source (app/tick)))`. Compile a source text that
holds `(app/gen z)` and `(app/tick)`. Each pass gives one more rule for
`(app/tick)` than the pass before it. Pass: the source text is refused at the
bound on passes, with the same error on every run.

### A rule sees a claim written after its form

Setup: a rule expands `(app/label ?r)` only when `?r` is claimed. A source
text has `(app/label :bug/open)`, followed by a claim for `:bug/open`. Pass:
the form expands, in every order of the two forms, and as when the claim is
evaluated first.

### A rule sees a claim that an expansion gives

Setup: one rule expands `(app/kind ?r)` to a claim for `?r`. Another expands
`(app/label ?r)` only when `?r` is claimed. A source text has
`(app/label :bug/open)` and `(app/kind :bug/open)`, and no claim for
`:bug/open` is in force. Pass: both forms expand, in every order of the two.

### Two forms that expand to one claim agree

Setup: a rule expands `(app/kind ?r ?note)` to a claim for `?r`. A source text
has `(app/kind :bug/open "a")` and `(app/kind :bug/open "b")`, and no claim for
`:bug/open` is in force. Pass: there is no error, and the result holds one
claim.

### A rule that concludes an expansion cannot test that a claim is absent

Setup: assert a rule that concludes an expansion of `(app/label ?r)`, with a
negated test that `?r` is claimed. Pass: the rule is refused when it is
asserted, with an error at that premise. Nothing is stored.

### A rule that concludes an error can test that a claim is absent

Setup: one rule expands `(app/kind ?r)` to a claim for `?r`. Another expands
`(app/label ?r)` to a fact. A third concludes an error of `(app/label ?r)`
when `?r` is not claimed. Compile a source text with `(app/label :bug/open)`
and `(app/kind :bug/open)`. Pass: it compiles, in every order of the two.
Compile `(app/label :bug/open)` alone. Pass: it is refused with that error.

### One refused form stops the whole source text

Setup: a source text with a claim, a form with a misspelled operator, a command,
and a second form that is refused. Evaluate it. Pass: both errors are reported,
the claim is not stored, and no rule receives the command. Correct both forms
and evaluate it again. Pass: the claim is stored, and the command is received
once.

### A source text's rule for an operator without a namespace is refused

Setup: a source text asserts a rule for `greet`. Pass: the rule is refused, with
an error at `greet`. Nothing is stored.

### A peer's rule for an operator without a namespace is set aside

Setup: write a rule for `concept` through the path a peer's data takes. Pass:
the replica opens, every other form compiles as before, and a query reports
the rule as set aside.

### An expansion that never ends is refused at the bound

Setup: a rule that expands `(app/loop ?x)` to `(app/loop (app/loop ?x))`.
Pass: the form is refused at the bound, with the same error in every order of
the rules.

### The bound counts one chain of steps

Setup: a rule expands `(app/overdue ?t)` to a fact, and a `deduce` holds eight
such forms among its premises, each with another variable. Pass: the least
bound on a chain that accepts the form is the least that accepts the same
`deduce` with one such form.

### A fresh variable is new in each use

Setup: a rule whose expansion names `?invocation` twice and whose pattern does
not bind it, used by two forms of one source text. Pass: the two compiled records use different variables, and
compiling the source text again gives the same two variables.

### A fact of an expansion is refused

Setup: assert the plain fact that the form `(app/greet person:ada "Hello")`
has the expansion `` `(assert (person:ada :app/greeting "Bye")) ``. Pass: the
assertion is refused, and nothing is stored.

### A peer's fact of an expansion is set aside

Setup: a rule about syntax for `app/greet` is in force. A peer syncs a stored
fact that gives `(app/greet person:ada "Hello")` another expansion. Pass: the
fact is set aside and reported. The form compiles as it did before the sync,
and no warning is given.

### The engine alone gives what a faster way gives

Setup: every rule and form of the other cases. Evaluate each with the engine
alone, and with whatever the implementation does to be faster. Pass: the two
give the same expansions, results, errors and warnings, with the same text and
the same rules named.

### A rule reads what another rule about syntax concludes

Setup: one rule concludes `(?f :app.do/assert* ?fact)` for each
`(assert ?fact)` inside an `app/do` form. A second concludes the same of each
`(retract ?fact)`, under `:app.do/retract*`. A third reads both relations and
concludes one `:syntax-induction*` of the form. Compile an `app/do` form with
two asserts and one retract, under every order of the three rules. Pass: every
run gives the same one `induce`, with both asserts and the retract.

### A rest is one node wherever it is read

Setup: read `` `#{(app/a ?x) ... ?others} `` and the same set with its members
written in the other order. Pass: the two are one form, with one entity. Keep
the pattern as a value and read it back. Pass: it matches the same forms as
before. Setup: read a form that holds a `...` and a form after it outside any
backtick, such as a premise or markup. Pass: the two are one node there too.

### A stored rule about syntax is found by its operator

Setup: a database that holds the rules of `app/greet`, the rules of
`app/label`, and the rules of four hundred other operators. A replica that
holds only the head compiles `(app/greet person:ada "Hello")`. Pass: it
fetches the rules of `app/greet` and of the relations they read, and no rule
of `app/label`. The compiled record equals that of a replica that holds every
rule. A second compile fetches nothing.

### An index entry that its rule does not bear out is not used

Setup: write, as a peer does, a fact that marks a rule as a rule for
`app/greet`, where the rule's pattern is for `app/label`. Compile an
`app/greet` form. Pass: the rule is not applied to it, and the entry is
reported.

### A rule that reads a fact other than a claim is refused

Setup: assert a rule about syntax with the premise `(?x :app/status ?s)`.
Pass: the rule is refused when it is asserted. Nothing is stored.

### Compilation leaves its source maps and drops its forms

Setup: compile a source text. Pass: the compiled records and their source maps
are stored. No `:syntax-form`, occurrence, expansion or diagnostic remains
once compilation ends.

### Two places that hold one form share its entity

Setup: a text that writes `(app/greet person:ada "Hello")` twice. Pass: the
reader gives one `form:F` and two occurrences of it.

## References

### Normative

- [Specification 000](000-foundation.md) (Foundation).

### Informative

- The exploration [macros, how matching clauses combine](../macros/design-clauses.md),
  which records each decision of this specification under the name of the
  person who made it.
- [Prior art on metaprogramming](../macros/prior-art-metaprogramming.md):
  Racket's `syntax-parse`, Shen, Cinch, Lux, Turnstile and attribute grammars.
- `design/macros/design-forms.md` on the `feat/notation-integration` branch,
  which decided the tree of a form on 2026-11-11.
