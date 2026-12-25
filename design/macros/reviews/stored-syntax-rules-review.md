# Review: rules about syntax, stored and synced (the design)

Reviewed: `design/macros/stored-syntax-rules.md` at `c7523597b` on
`claude/project-thread-5mnftx`. No code of the slice was pushed yet, so this is
of the design, and of what it builds on: the driver (`3aa3670b`) and the
canonical value (#1696, `5f45b209c`).

**Ran** means a program here showed it: `probes/every-expansion.rs` (the test
`joint`), or `probes/canonical-cost.patch` applied to
`rust/dialog-query/src/definition/tests.rs`. **Reasoning** means nothing was run.

Verdict: the direction holds. S1 to S3 have to be answered in the design before
the code settles. S4 is the maintainer's.

## Must answer

### S1. Two rules, each good alone, stop every form when they meet (ran)

The design sets aside a rule that is bad by itself. It says nothing of rules
that are bad together, and those pass every commit check, since each was
committed on a replica that did not hold the other.

    ; replica 1                              ; replica 2
    (?f :app/a* 1) unless (?f :app/b* _)     (?f :app/b* 1) unless (?f :app/a* _)

Each alone, the driver expands every form. Both, the round fails:
`the engine left a rule about syntax out of its answer: … closes a cycle … with
an absence test`. The form `(app/other todo:2)`, which neither rule touches,
fails with it.

A second case, refused already when the rules are read: one rule has
`(unless (?f :app/a* _))`, and a peer adds a rule that concludes `:app/a*` from
a `count`: `unless of a relation that a rule which gathers concludes is not yet
supported`. Again nothing compiles.

The cause is in the driver, not in storing: `Rules::of` returns one error for
the whole set, and a round that leaves a rule out is an error. That is right
for one author's text and wrong for a set that synced. `design-principles.md`,
"Data never breaks a working system", asks for the rest to go on.

What the design has to say: which rule of such a pair is set aside, by a choice
that every replica at one revision makes alike and that does not depend on
which operators were asked for; and that only forms that need it are affected.
The engine already picks one for ordinary rules (it named `demo.app/b` here).

The last point is the harder one. The fixpoint of call 9 loads the rules
reached from the operators of *this* text. Two texts reach different sets, so
the pair can meet in one and not in the other.

### S2. Checking that a peer's rule is canonical can take minutes (ran)

Call 11 sets aside a rule that "is not canonical", so each replica computes
`Definition::canonical` of what a peer wrote. Its bound, `WHOLES`, counts the
orders compared and not the work. A rule with N variables that nothing tells
apart, each read by two premises, is accepted, and its cost grows about eight
times for each doubling:

| N | the rule as text | canonical |
|---|---|---|
| 64 | 6 KB | 0.75 s |
| 128 | 12 KB | 5.8 s |
| 256 | 24 KB | 48 s |

(The dev profile, which builds this crate at `opt-level = 1`. A release build
moves the numbers and not the growth.)

At that growth 100 KB is about an hour, and any peer that can write can store
one. The bound has to be on work, counted and not timed, since whether a rule
is accepted is part of the format. It belongs to #1696, not to this branch, but
this branch is the first to run it on a peer's data.

### S3. A rule that names no operator is accepted and never found (ran in one text; the lookup is reasoning)

    (?f :syntax/warning* "seen")  when  (?f :syntax/expansion* _)

The driver accepts it, and in one text it warns of every form that is expanded.
Stored, it has no `operator` fact, since it has no pattern, and no `reads` fact,
since call 8 indexes no relation of syntax. Call 9 starts from operators and
follows relations of authors' own. So no lookup finds it: it works in the text
that defines it and does nothing after it is synced.

It is not the "one real gap" the design names, which is of rules that name no
relation of syntax. Index what such rules *read* (`on:dialog.syntax/expansion`
under `reads`; few rules do, so the objection to indexing conclusions does not
apply) and look it up with the operators, or refuse the rule at the commit.

## The maintainer's

### S4. A rule of a newer version refuses the forms of its operator (call 11)

The specification lists this as open ("a rule about syntax that a replica cannot
read"), so it is not this session's to take, even marked provisional. Against
the call as written:

- It rests on "which it can also do with a rule that disagrees". Since #1692 a
  rule that disagrees no longer stops a form written on its own.
- A value that cannot be read says its operator only through the index, which
  the design rightly does not trust elsewhere. So one fact, `:version "9"`
  indexed at `operator:app/greet`, stops that operator on every replica there
  is, the newest too. (reasoning)
- Indexed at an operator with no namespace, `operator:concept`, it would stop
  every text, unless the check of call 10 comes first. The design should say
  that it does. (reasoning)
- It does not reach its aim: a newer rule reached through `derives` or `reads`
  has no operator to refuse, so two releases still differ there. (reasoning)

The alternative: set it aside as everything else, and warn at each form of the
operator that a rule there could not be read. The form compiles and its author
knows. The cost is what the specification says: a record compiled on the older
release lacks what the newer rule would add.

## Smaller

- **S5, the round trips leave out the expansion (reasoning).** An expansion can
  apply an operator the text did not, so its rules are looked up only once it is
  made. That is one more lookup, and one more read of rules, for each step of a
  chain. The operators of a rule's templates are in the value just read, so
  they can be looked up in the same step as its relations. Measure a chain of
  three on a cold replica, not only one step.
- **S6, a template's names need their claims too (reasoning).** Call 7 resolves
  `:app/greeting` where the form is used, which follows the decision that a
  compile reads the claims in force. On a partial replica those claims are one
  more thing to fetch, and a replica that never declared the name refuses the
  form. The count and the end to end test should have such a name.
- **S7, a rule torn by two commits (reasoning).** A rule is four or more facts.
  One replica withdraws it while another asserts it again. "They settle as any
  fact does" holds of each fact. Test that all of one rule's settle the same
  way: a body with no index is found by no lookup, with nothing said at the
  form.

## What held

- Judging a rule by its value alone, and an extra index entry as a report.
- A lookup of a block that cannot be fetched fails the compile, as the
  specification proposes.
- `v0.5.0` and the base of this branch skip a `dialog.rule/source` that is not
  bytes where they load rules, so an older release goes on (read, not run).
  Its commit check refuses one, which this branch has to change.
- `deduce:1:…` is of the value with its relations resolved, so it does not have
  the fault of the fallback entity (F2 of `every-expansion-review.md`).
