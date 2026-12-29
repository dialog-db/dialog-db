# Polarity: negation and the type narrowing

> Design note. Records the polarity discipline adopted for rule-level
> type narrowing and the reasoning behind each direction.
> User-facing behavior is
> summarized in `notes/guide.md`; this note is the
> rationale.

Rule-level inference computes, per variable, the meet of the kinds of
every slot the variable appears in. The result is read as an
occurrence-typing fact: "in every row that survives the positive
premises, `?x` inhabits this type." Two questions follow, one per
direction of flow between the positive body and a negated premise.

## Direction 1: negated premises do not contribute to inference

Settled, and semantics-bearing. The running counterexample:

```text
Person { name: ?name, nickname: ?nickname }   // nickname is maybe
unless club/banned(_, ?nickname)
```

The negated `club/banned` lookup demands a present `?nickname` in its
value slot. If that demand contributed to the rule-wide meet, the
inference would strip `Nothing` from `?nickname`, the optional lookup
would demote to a required scan, and people without nicknames would
be dropped from the result before the negation ever ran. The rule
says "unless the nickname is banned"; the narrowed reading would be
"must have a nickname, and it must not be banned", which the author
did not write and can write explicitly if wanted.

The general statement: a negated premise constrains which rows are
*rejected*, so its demands are facts about rows that do not survive.
Inference describes rows that do survive. Mixing the two changes the
meaning of rules.

`TypeEnv::infer` therefore skips `Premise::Unless` entirely.

## Direction 2: the types of the premises outside hold under `unless`

A read of a field that holds one value chooses among the values of the type
it reads: the newest text of a field read as text, though a keyword is newer.
So the type of a read decides what it answers, and a premise under `unless`
has to be read as of the type it would have outside it:

```clojure
; :k/p of ?x: "done", then the keyword :done, which is newer
(_ :c/label* ?v) (?x :k/p ?v)            ; ?v is a text: :k/p holds "done"
(_ :c/label* ?v) (unless (?x :k/p ?v))   ; so this fails for "done"
```

Without the type the second would choose among all the values of `:k/p`, find
`:done`, and hold for the row the first holds for. The criterion is that a
premise and the same premise under `unless` part the rows: each row of the
premises beside them is kept by one of the two and by one alone.

`read_under_unless` in `rust/dialog-query/src/planner/plan.rs` gives a read
under `unless` the type its variable has from the premises outside:

- A read with no type of its own takes that type.
- One with a type of its own takes what both hold.
- A number the two read in ways of their own (a `natural` and a `float`)
  keeps the way each reads it, and the two meet by value, as two reads
  outside `unless` do.
- A variable an equality ties to a constant is of that constant's type, as
  with the constant written in its place.

This does not touch the first direction. What stands under `unless` still
gives its variables no type outside.

The type was kept out at first, on the ground that it had no effect there and
that a negated premise should mean the same wherever it is written. The first
stopped being so when reads began to choose by type, and the second gives an
`unless` that does not say the opposite of its premise.

## Related settled points

- `Absent` matches nothing in any scalar slot, in both polarities. In
  positive position this is the filter-by-default semantics; under
  negation it makes "Bob has no nickname" pass "unless the nickname
  is banned" instead of being treated as having every banned nickname
  in the store.
- `unless` over a `maybe` premise is rejected at analysis
  (`NegatedOptional`): the optional lookup always yields a row for a
  bound entity, so its negation is vacuously false.
- Negation placement is structural, not a cost accident: a negation's
  named variables are hard requirements in its schema, so it is
  feasible only after its binders have run.
