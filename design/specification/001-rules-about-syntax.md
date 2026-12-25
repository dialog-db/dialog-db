# 001 Rules about syntax

- Status: draft
- Builds on: [specification 000](000-foundation.md)
- Implementations: none
- Explored in: [macros, how matching clauses combine](../macros/design-clauses.md), [prior art on metaprogramming](../macros/prior-art-metaprogramming.md)

## Introduction

Ana writes the notes app for her team in Dialog notation. She wants to write
`(app/greet person:ada "Hello")` in place of the assertion it stands for. So
she writes a rule about syntax that says what the form means:

```clj
(deduce
  (?f :syntax/expansion
      `(assert (?who :app/greeting ?text)))
  (?f :syntax/form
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

A reference named `...` marks the rest of a run, as in `... ?premises`. The
tree gives it no meaning of its own, and the rules about syntax read it.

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

- A form, `(form:F :syntax/form T)`, where `T` is the tree. The entity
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

A rule about syntax is a `deduce` that concludes one of three relations of a
form `?f`:

- `(?f :syntax/expansion E)` says that the form becomes `E`.
- `(?f :syntax/error {:at ?part :reason "…"})` refuses the form, at the place
  where `?part` matched.
- `(?f :syntax/warning {:at ?part :reason "…"})` reports something about the
  form, and refuses nothing.

The premise `(?f :syntax/form P)` matches the pattern `P` against a form's tree.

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

### Premises beside the pattern

A rule about syntax can narrow its match with more premises:

- A test of a value type that a claim can declare, such as `(keyword ?r)`,
  `(text ?t)` or `(entity ?e)`. A constant part binds its value, so the test
  checks the value.
- A test of a claim in force, such as `(relation ?r)`.
- A negated premise, such as `(unless (relation ?r))`. A negated premise over
  `:syntax/expansion` of the same form is allowed, and it is evaluated once
  every expansion of the form is known.

This rule turns a `concept` whose relation has a short name into a `deduce`:

```clj
(deduce
  (?f :syntax/expansion
      `(deduce {:when   #{... ?premises}
                :assert #{(?s ?r ?v)}
                :name   ?r}))
  (?f :syntax/form
      `(concept (?s ?r ?v)
         ... ?premises))
  (keyword ?r)
  (unless (relation ?r)))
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

### Variables an expansion introduces

Every variable in an expansion must be bound by a premise. A variable that the
expansion introduces is bound by the premise `syntax/fresh`, with a hint for
its name:

```clj
(:invocation syntax/fresh ?invocation)
```

Each use of the rule gets a variable that no other part of the compiled form
uses. A rule whose expansion holds a variable that no premise binds is refused
when it is asserted, with an error at that variable.

The name is derived from the entity of the form being expanded, the path of that
form in the top-level form, and the hint. It never depends on the order that
rules are tried in, or on what arrived first. The name must be one that a reader
cannot read, so that no author can write it. Two `syntax/fresh` premises with
one hint, in one rule, give one variable. A rule that needs two variables uses
two hints.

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

An operator without a namespace, such as `concept` or `deduce`, belongs to
Dialog. Only the implementation's own rules may be for such an operator.

- A source text's rule for an operator without a namespace is refused, with an
  error at the operator.
- A peer's rule for an operator without a namespace is set aside and reported,
  as specification 000 states. Every other rule keeps working.

Any member of a database may assert a rule for an operator with a namespace.
Every rule for one operator is in force at once. A second rule for an operator
is never refused for being a second.

### Rules about syntax are stored

A rule about syntax is stored and synced as other rules are. A peer's rule
about syntax that does not decode, type or plan is set aside and reported, as
specification 000 states.

## Expansion

Expansion takes a form and the rules about syntax in force, and gives the core
forms that the form becomes. It happens when a source text is compiled.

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

1. Order does not matter. The expansion of a form is the same for every order
   of the rules in force and of the forms of the source text. So are its errors
   and warnings. They are also the same for every naming of the rules'
   variables, and for every order in which the rules arrived.
2. Equal results are one. Core forms that are equal compile to one record,
   whichever matches gave them.
3. Different kinds stand together. When one match ends at a `claim` and another
   ends at a `deduce`, the form becomes both.
4. One kind, two results, is ambiguous. When two matches both end at core forms
   of one kind, and those forms differ, the form is refused as ambiguous.
5. An error refuses the form. A `:syntax/error` of a form, from any match,
   refuses the form. A `:syntax/warning` is reported, and refuses nothing.
6. Expansion ends at core forms. An expansion is itself a form, and it is
   expanded in turn. A form that no rule expands must be a core form, or it is
   refused as unmatched.
7. Expansion is bounded. A form that does not reach core forms within a bound
   is refused. The bound counts matches, so it is the same in every order.
8. Compiled forms stay. Expansion happens only when a source text is compiled. A
   change to the rules about syntax afterwards changes no compiled record.

The bounds of invariant 7 are these, for each top-level form:

- A chain of expansions, each inside or after the one before, is at most 32 long.
- The form takes at most 4,096 matches in all.
- An expansion holds at most 16 times the nodes of the top-level form, and 1,024
  more.

The error names the bound that the form passed, and the rule whose match passed
it.

### What two rules are compared by

Two rules are compared by what their expansions end at, and not by the first
form that each one gives. Suppose one rule expands `acme/badge` to a `concept`,
and another expands it to a `deduce`:

```clj
(concept (?p :app/badge "A")
  (?p :app/status ?s))

(deduce (?p :app/badge "B")
  (?p :app/status ?s))
```

The `concept` ends at a `deduce` too, and the two `deduce` forms differ. So the
form is ambiguous.

Two rules for `concept` can stand together when one ends at a `claim` and the
other ends at a `deduce`. Two rules that each rewrite another part of one form
agree when both orders of rewriting end at the same core forms.

### Ambiguity

When two rules expand one form differently, neither one broke when it was
defined. The form is ambiguous, because nothing says which one the author
means. This happens when two members of a database each assert a rule for
`acme/badge`, and the two meet at the next sync.

The error for an ambiguous form must:

- name both rules alike, each by its pattern and by the member who asserted it
- read the same on every replica, so it names neither rule as the newer one
- offer to retract either rule
- suggest renaming the operator of one rule, so that the two no longer meet

For example:

```
(acme/badge (?p :app/status ?s)) is ambiguous: two syntax rules expand it differently
  - acme/badge, asserted by did:key:…alice
  - acme/badge, asserted by did:key:…bob
Retract one of them, or rename one so the two no longer meet.
```

The words of the message are an example. The facts it holds are required.

### Unmatched forms

A form that no rule expands, and that is not a core form, is refused. The error
says that no known form of its operator matches. It lists the patterns of the
rules for that operator, sorted by their canonical form, and never in the order
they were written or arrived:

```
(concept :grocery/item …) matches no known form of concept. Known forms:
  (concept (?subject :relation ?value) … premises)
  (concept (?subject :domain.name/relation ?value) … premises)
```

A rule can give its own reason in place of that list. It concludes an error
when no expansion holds for the form:

```clj
(deduce
  (?f :syntax/error
      {:at     ?head
       :reason "is no head of a concept: one relation of one subject, (?t :todo/card {:title ?x})"})
  (?f :syntax/form
      `(concept ?head
         ... ?_))
  (unless (?f :syntax/expansion ?_)))
```

### Algorithm

To expand a form, given a form `F` (a tree) and the rules about syntax in force
`R` (a set), perform the following steps. They return a set of core forms, or
the errors that refuse `F`.

1. Find every match of a rule in `R` that concludes an expansion of `F`.
2. Find every match of a rule in `R` that concludes an error or a warning of
   `F`, with the expansions of step 1 known.
3. If step 2 found an error, return every error that it found.
4. If step 1 found no match, return `F` when it is a core form.
5. If step 1 found no match, return the unmatched error.
6. For each match of step 1, expand every form of its expansion with these
   steps, and count each match against the bound. The core forms they return are
   the result of the match.
7. If the count passes the bound, return the bound error.
8. If step 6 returned an error for a form, return that error.
9. For each kind of core form, compare the core forms of that kind among the
   results that hold one. If two results differ, return the ambiguity error for
   their rules.
10. Return the core forms of every result, each equal one once, with the
    occurrence of `F`.

## Diagnostics

An error or a warning of a form is the relation `:syntax/error` or
`:syntax/warning`, with a map of two keys:

- `:at` holds a variable of the rule's pattern. The diagnostic points at the
  span of text that the variable's node was read from.
- `:reason` holds the text that the author reads.

An implementation must report each diagnostic at that span. A warning refuses
nothing. Diagnostics are deduced, and a query can ask for them while the
source text is compiled.

## What a rule about syntax reads

A rule about syntax reads two things: the form it matches, with the expansions
of that form, and the claims in force when the source text is compiled. A rule
whose premises read any other fact is refused when it is asserted.

So two replicas that compile the same text with different claims in force can
compile it to different records. Each compiled record is kept as it is.

The claims in force include every claim written in the same source text, at any
place in it. So a claim and a form that depends on it give the same result
together as they give one after the other.

A claim that an expansion gives is not in force while its source text is
compiled. An implementation must report an error when a rule tested for a claim
of a relation, found none, and another form of the same source text then
expanded to one. The error names both forms, and says to write the claim or to
evaluate that form first. There is no error when the form that made the test
expands to an equal claim itself, because the result is the same either way. For
example, two `concept` forms for `:bug/open` each expand to its claim, and the
two equal claims are one.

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
  or refuse that form as ambiguous. It cannot change a record that is already
  compiled. The ambiguity error names both rules and who asserted each, so Ana
  can retract one.
- A peer's rule cannot make compilation run forever, because the bound of
  invariant 7 refuses the form.
- A peer cannot change Dialog's own forms, because a peer's rule for an
  operator without a namespace is set aside.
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
unchanged. Compiling the form again refuses it as ambiguous.

### Two equal results give one record

Setup: two rules for `app/greet` whose expansions differ only in the names of
their variables. Pass: the form compiles to one record.

### A concept of a full relation gives a claim and a rule

Setup: a rule for `concept` that expands to a `claim`, a second that expands
the same form to a `deduce`, and the form
`(concept (?i :app.grocery/item {:name ?n}) (?i :grocery/name ?n))`. Pass: the
form compiles to one claim and one rule, and nothing is ambiguous.

### Two results of one kind that differ refuse the form as ambiguous

Setup: two members each assert a rule for `acme/badge`. The rules expand
`(acme/badge (?p :app/status ?s))` to different `deduce` forms. Pass: the form
is refused as ambiguous, and the error names both rules and both members. The
error text is the same on two replicas that received the rules in opposite
orders.

### Rules that reach one kind through different operators are ambiguous

Setup: one rule expands `(acme/badge (?p :app/status ?s))` to a `concept`, and
another expands it to a `deduce` with another value. Pass: the form is refused
as ambiguous, and the error names both rules.

### Rules that rewrite different parts of one form agree

Setup: three rules. The first expands `(app/pair 1 ?b)` to `(app/pair 2 ?b)`.
The second expands `(app/pair ?a 3)` to `(app/pair ?a 4)`. The third expands
`(app/pair 2 4)` to a `deduce`. Compile `(app/pair 1 3)`. Pass: the form
compiles to one record in every order of the rules.

### An error from any match refuses the form

Setup: a rule that expands `(app/greet ?who ?text)`, and a rule that concludes
an error when `?who` is a keyword. Compile `(app/greet :someone "Hello")`.
Pass: the form is refused with that error, at the span of `:someone`.

### A warning refuses nothing

Setup: a rule that concludes a warning for `(app/greet ?who ?text)` when `?text`
is empty. Compile `(app/greet person:ada "")`. Pass: the form compiles, and
the warning is reported at the span of `""`.

### A form that no rule matches lists the known forms of its operator

Setup: two rules for `concept`, and the form `(concept :grocery/item …)`.
Pass: the form is refused as unmatched. The error lists both patterns, in the
same order for every order of the rules.

### A rule's own error replaces the list of known forms

Setup: the rules of the case above, and the rule of the section "Unmatched
forms" that concludes an error when no expansion holds. Pass: the form is
refused with that rule's reason, at the span of `:grocery/item`.

### A variable that no premise binds refuses the rule

Setup: assert a rule whose expansion holds `?x`, which no premise binds. Pass:
the rule is refused when it is asserted, with an error at `?x`. Nothing is
stored.

### A pattern whose operator is a variable refuses the rule

Setup: assert a rule whose pattern is `(?core ... ?parts)`. Pass: the rule is
refused when it is asserted, with an error at `?core`. Nothing is stored.

### A rule for a premise leaves the form around it alone

Setup: a rule expands `(app/overdue ?t)` to a fact, and a `deduce` holds
`(app/overdue ?t)` among its premises. Pass: the compiled rule has that fact in
place of the premise, and its head and other premises are as written.

### A rule reads the parts of its form as written

Setup: one rule expands `(app/outer (app/inner ?x))` to a `deduce` that holds
`?x`, and another expands `(app/inner ?x)` to a fact. Compile
`(app/outer (app/inner 1))`. Pass: the first rule applies, and the second does
not.

### No rule expands a fact without a subject

Setup: compile `(:bug/close! {:ident "BUG-15"})` with any rules about syntax in
force. Pass: no expansion is derived for that form, and it is not reported as
unmatched.

### A rule sees a claim written after its form

Setup: a source text with a `concept` for `:bug/open`, followed by a claim for
`:bug/open`. Pass: the `concept` expands to a rule and no claim, in every order
of the two forms, and as when the claim is evaluated first.

### Two forms that expand to one claim agree

Setup: a source text with two `concept` forms for `:bug/open`, and no claim for
it. Pass: there is no error. The result is one claim and two rules.

### A test that another expansion would change is refused

Setup: a rule expands `(app/label ?r)` one way when `?r` is claimed and another
way when it is not. A source text has `(app/label :bug/open)` and a `concept` for
`:bug/open`, and no claim for it is in force. Pass: the error names both forms, in every
order of the two. With the claim written out, the source text compiles.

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

### A fresh variable is new in each use

Setup: a rule that binds `?invocation` with `syntax/fresh`, used by two forms
of one source text. Pass: the two compiled records use different variables, and
compiling the source text again gives the same two variables.

### A rule that reads a fact other than a claim is refused

Setup: assert a rule about syntax with the premise `(?x :app/status ?s)`.
Pass: the rule is refused when it is asserted. Nothing is stored.

### Compilation leaves its source maps and drops its forms

Setup: compile a source text. Pass: the compiled records and their source maps
are stored. No `:syntax/form`, occurrence, expansion or diagnostic remains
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
