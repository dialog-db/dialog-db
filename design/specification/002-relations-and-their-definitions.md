# 002 Relations and their definitions

- Status: draft
- Builds on: [specification 000](000-foundation.md)
- Implementations: none
- Explored in: [types across definitions](../exploration/types-across-definitions/README.md)

## Introduction

Ana and Ben write rules in one database, each on a laptop that is often
offline. Ana writes a concept that gives `:k/p` keywords. Ben writes another
that gives `:k/p` any value. A third rule reads `:k/p`. That rule must mean the
same on both laptops, whichever concept arrived there first.

This specification builds on specification 000 (Foundation). It states where
the types of a rule come from, and what makes two rules one rule. It states
which values a reader of a relation gets when several rules define it. It
states which definitions an implementation can skip, and which rules a replica
fetches.

The examples use two concepts and a claim:

```clj
(claim (:c/label text) :app/label)

; K gives keywords, because :c/k is declared as a keyword
(concept (?x :k/p* {:m ?v})
  (?x :c/k ?v))

; Y gives any value, because :c/any is declared as any value
(concept (?x :k/p* {:m ?v})
  (?x :c/any ?v))
```

## Goals

- One text of a rule compiles to one rule, whatever other rules a replica holds
  and in whatever order they arrived.
- A rule that compiled keeps its meaning when another definition is added,
  changed or retracted.
- A reader gets the values that fit the type it needs.
- A definition that cannot answer a reader costs that reader nothing.
- A replica fetches the rules that an operation concerns, and no others.

## Non-goals

- The set of types, and how a value of one number type is read as another. A
  later specification states them. Here "the type reads a value" means that a
  value can be read as that type, as an integer reads the float 2.5 as 2.
- The spelling of claims and of electors such as `(max ?t)`.
- Rules about syntax. Specification 001 states them.

## Definitions of a relation

A definition of a relation is a stored rule that concludes the relation. A
`concept` and a `deduce` each give one. A relation can have several definitions,
and each adds what it concludes.

A declared claim is a claim that an author writes to say what a relation holds.
An inferred claim is what a `concept` says of its own relation when no claim is
declared for it. K has the inferred claim that `:k/p` holds `{:m keyword}`.

## Types of a rule

The types of a rule come from the rule's own text and from the declared claims
of the relations that it names. A rule must not take a type from a definition
of a relation, or from an inferred claim.

A variable has a generic type until the rule itself makes it concrete. Three
things in a rule do that:

- A premise that reads a relation with a declared claim, in the place of that
  variable.
- A type written on the variable, such as `(text ?v)`.
- A formula or a comparison that takes values of one type.

For example, the first rule below reads a record with a member `m` of a generic
type. In the second, `?v` is a text, because `:c/label` is declared as text.

```clj
(concept (?x :k/q ?v)
  (?x :k/p* {:m ?v}))

(concept (?x :k/q ?v)
  (?x :k/p* {:m ?v})
  (?x :c/label ?v))
```

The inferred claim of a concept serves that concept alone. An author who wants
other rules to rely on the type of `:k/p` declares a claim for it.

Open: a rule that reads the whole value, as in `(?x :k/p* ?r)`. The concepts of
`:k/p` all give a record with a member `m`, so an author can expect to be told
that `?r` is one. Proposed: a check can use this to report a mistake, and the
stored rule does not hold it.

### The claim that a use refers to

Two declared claims of one name with different types are two relations. When a
rule uses a name, the declared claims in force decide which relation it means:

- When one declared claim fits the use, the rule refers to that relation. The
  stored rule holds the type of that claim.
- When several fit, the rest of the rule can decide between them. When it
  does not, the rule is refused. The error lists the claims that fit, and the
  author writes the type, as in `(text ?v)`.
- When a claim is declared and none fits, the rule is refused, and the error
  lists the declared claims.
- When neither a claim nor a definition of the name is in force, the rule is
  refused.

Two replicas can each declare a claim while they are apart, so claims that
differ can always meet. Both stay in force after the sync, and every compiled
rule keeps the relation that it refers to.

Open: a rule that only copies a value between two relations of one name, where
the types of both are undecided. Proposed: it is refused as ambiguous.

Open: two concepts of one name whose records have different members, and a
member that is optional in one of them.

## Identity of a rule

A stored rule is a function of its text and of the declared claims that its
uses refer to. Its identity follows from what is stored. The invariants are:

1. Definitions do not matter. Adding, changing or retracting a definition of
   any relation changes the identity of no other rule.
2. Order does not matter. The order in which rules arrive changes no identity,
   no answer, no error and no warning. The same holds for the order in which one
   source text writes its rules and its claims.
3. Names do not matter. Renaming the variables of a rule changes no identity.

So a source text that is evaluated again, after any other rules arrived, stores
nothing new while the declared claims that it uses are the same.

The declared claims in force do matter, because they say what a name means. Ana's
replica has one claim for `:c/k`, and Ben's has another of a different type. One
text that reads `:c/k` compiles to two rules on the two replicas, and each refers
to the relation that its author had in force. After a sync, the same text is
refused as ambiguous until its author writes the type.

## The values a reader gets

A reader of a starred relation, such as `:k/p*`, gets every value that its type
reads, from every definition and from the stored facts.

A relation without a star has one value for a subject, elected among those that
the subject has. The election is among the values that the reader's type reads.
A reader with a generic type elects among all of them.

For example, `:k/p` has no star, K gives `x:1` the value `{:m :done}`, Y gives it
`{:m "done"}`, and the value of K wins between the two:

| Reader | Gets |
| --- | --- |
| `(?x :k/p {:m ?v})` | `:done` |
| `(?x :k/p {:m (text ?v)})` | `"done"` |
| `(?x :k/p {:m ?v})` with `(?x :c/label ?v)` | `"done"`, where it is also the label |
| `(?x :k/p {:m (keyword ?v)})` | `:done` |
| `(?x :k/p {:m (integer ?v)})` | nothing |

The type of a member of a record counts as the type of a plain value does.

A reader can name a value, as in `(?x :k/p {:m "done"})`. The election is by the
type of that value, and the elected value is then compared. So a reader never
finds a value of its type that lost the election. For example, a todo whose
`:todo/status` was `"open"` and is now `"done"` is not found by a reader that
names `"open"`.

## Skipping a definition

An implementation can leave a definition out of the evaluation of a reader when
no value of the type it concludes can be read by the reader's type. It should do
so without fetching the body of that definition.

The invariants are:

1. Skipping changes no answer. A reader gets the same values when no definition
   is skipped.
2. A definition whose value is generic is evaluated for every reader.
3. A reader whose type is generic evaluates every definition.
4. A definition is evaluated when its type is not stored, does not decode, or is
   stored less exactly than it is, such as a record without its members.

For example, the reader with `(text ?v)` can skip K, and it evaluates Y.

### The stored type of a definition

The index that finds the definitions of a relation holds, for each of them, the
type that it concludes, with the members of a record. The type is a function of
the stored rule alone, so it is the same on every replica and never goes stale.

A peer can store a type that is not the type of its rule. An implementation
that skips the rule for that reason loses the values of that rule only. Every
other answer must stay as it is.

Rules stored before this index held types get them when the database is
upgraded. Until then they are evaluated for every reader.

Open: the layout. The type can follow the name of the relation in the same entry,
or stand in an entry of its own. The number of blocks that a replica fetches
decides between them.

## What a replica fetches

A replica holds a part of the database and fetches the rest when it needs it.
An operation must fetch the rules that it concerns and must not fetch the body of
any other rule. This holds for what is fetched ahead of need as well.

The rules that an operation concerns are:

- For a read: the definitions of the relations it reads, and of the relations
  that those definitions read, and so on.
- For a commit of facts: the rules that the written relations can wake, and
  the rules that a read by one of them concerns.
- For a commit of a rule: the rules that a read of its premises concerns, and
  the rules that wait for a relation it concludes.
- For opening a database, and for a pull: none, beyond what the operations above
  need.

A premise whose relation is a variable, such as `(?x ?relation ?v)`, reads the
stored facts and no deduced value. So it adds no rule to the ones that an
operation concerns.

Open: an author can expect such a premise to read deduced values too, since every
other premise does. To give them, a read would concern every definition that the
replica can reach, which is what this section forbids. Proposed: it reads stored
facts only, and the check says so with a warning.

The number of blocks that an operation fetches must not grow with the number of
rules that it does not concern, beyond the depth of the index.

Open: a rule that says it needs a relation that its body does not read. An
index by the relations that a rule reads cannot find it. Proposed: a local
author is refused when the rule is committed, and a peer's rule is set aside when
it is read, and reported.

## Security and privacy considerations

- A peer can add a definition to any relation, so a reader with a generic type
  can get values that its author did not expect. An author who needs one type
  writes it, or declares a claim.
- A peer's definition or claim cannot change a rule that is already stored.
- A false type in the index can hide only the values of the rule it is
  stored for.
- What a replica fetches shows a remote which relations the replica reads. This
  specification does not hide that.

## Conformance

### One text gives one rule in every order

Setup: K, Y, and the reader `(concept (?x :k/q ?v) (?x :k/p* {:m ?v}))`. Install
them in each of the six orders, in one source text and in three, and by a pull.
Pass: the reader has the same identity each time, and it answers the values of K
and of Y.

### An alternative definition changes no other rule

Setup: a rule that defines `:k/b` and reads `:k/b` itself. Install a second
definition of `:k/b` before it, and in another database after it. Pass: the first
rule has the same identity in both.

### A source text evaluated again stores nothing new

Setup: evaluate the reader, then Y, then the reader again. Pass: one rule is
stored for the reader, and retracting it leaves none.

### An inferred claim gives no type to another rule

Setup: K alone, and a reader with a generic `?v`. Pass: the stored reader names
no type for `m`.

### A name that nothing declares or defines is refused

Setup: a source text with a rule that reads `:grocery/price`, where no claim
declares the name and no rule defines it. Pass: the source text is refused, the
error names `:grocery/price` at the place where it is written, and nothing is
stored. Add a claim for it to the same source text, before the rule or after it.
Pass: the source text compiles.

### A name with two declared claims is refused until a type is written

Setup: `:todo/rank*` declared as an integer and as a text. Pass:
`(?t :todo/rank* ?x)` is refused with both listed, `(?t :todo/rank* (text ?x))`
answers the texts, and `(?t :todo/rank* ?x)` with `(?x > 2)` answers the
integers.

### Two claims that meet in a sync change no compiled rule

Setup: two replicas each declare `:c/k`, one as a keyword and one as a text, and
each compiles a rule that reads it. Sync them. Pass: both rules keep their
identities and their answers, and a new rule that names no type is refused.

### A reader gets the elected value of its type

Setup: the table in the section "The values a reader gets", with the value of
K winning, and again with the value of Y winning. Use a member of a record and a
plain value, each both derived and stored. Pass: each reader gets the value in the
table in a query, in a rule, in a standing query, and in a rule that a commit
wakes.

### A definition of another type is neither evaluated nor fetched

Setup: K and Y on a remote, and a fresh replica that reads `{:m (text ?v)}`. Pass:
Y is evaluated, K is not, and the body of K is not fetched.

### A definition that can match is never skipped

Setup: a reader with a generic type, a definition with a generic value, a
definition of floats with a reader of integers, and a definition without a
stored type. Pass: each definition is evaluated.

### Skipping changes no answer

Setup: every reader and definition of the cases above. Pass: the answers are the
same with skipping turned off.

### A false stored type hides the values of its own rule only

Setup: a peer stores a rule that concludes texts with the type keyword. Pass:
every value that another rule or a stored fact gives is answered as before.

### An unused rule is not fetched

Setup: a remote with 1,000 rules that concern nothing below, and a fresh
replica. The replica reads a relation, commits a fact, commits a rule, pulls, and
polls a standing query. Pass: no body of those rules is fetched, with fetching
ahead turned on and turned off.

### The blocks fetched do not grow with unused rules

Setup: the case above with 100, 1,000 and 10,000 such rules. Pass: the number of
blocks that each operation fetches differs by no more than the depth of the index
does.

## References

### Normative

- [Specification 000](000-foundation.md), Foundation.

### Informative

- [Specification 001](001-rules-about-syntax.md), Rules about syntax, which reads
  the claims in force.
- [Types across definitions](../exploration/types-across-definitions/README.md),
  the exploration that this specification records.
