# Relations: journal

## Reflective inquiry

|  | Understanding | Activity |
|---|---|---|
| **Status** | Concepts and queries overlap; the maintainer finds the pair one abstraction too many and sketched a language of declared attributes, queries, `deduce` and `assert`, in two spellings. The current code handles a reverse lookup and a nested concept (run 2026-12-04). | **Describing.** The situation and the sketches are written down. No problem statement, no second approach examined. |
| **Agenda** | What two definitions under one name mean to a call that leaves the value unbound, when they differ by the value's shape and not by a constant. What a command's subject is. Whether a rule is ever disabled by anything but its own retraction. What the change costs: one fixture ported as a spike. | Ask the first agenda question. Then state the problem, write one library both ways with what each stores, and port one fixture. |

## Open, to think through before a direction is chosen

- **A layer chosen at run time for a fact that has an entity.** The
  maintainer, 2026-12-04: for a command the layer can be the subject;
  "for non command it's less obvious and needs some thought". A subject
  and a value leave no place for a third thing. Candidates, none
  examined: a wrapper on the value at the read and write,
  `(?note :note/text (in ?layer ?text))`; the layer as a scope around
  several relations, `(in ?layer (?note :note/text ?text))`; the layer
  as part of the subject, `([?layer ?note] :note/text ?text)`. The
  library port lists where the libraries need it.
- **Picks.** Whether a pick is ever a property of the claim, or always
  of the read.
- **Several definitions under one name.** Queries add up as rules do;
  views must not, and only the renderer in use is computed.

## Hypotheses about the problem (none tested)

- A concept braids three things: declaring attributes, a read pattern,
  and a write shape. Each is needed; the braid is what costs.
- Labels exist only because a group has several fields. A relation of a
  subject and a value needs none, and the label-order machinery goes.
- Authors cannot tell when to write a concept and when a query.
- Partial concepts are the symptom of declaring a group where a read
  wanted a subset.

## 2026-12-04, Describing: second thoughts about concepts

**Asked.** What made him doubt concepts. Answer in the top story's
description, quoted. Seven objections to the first sketch were put to
him; his answers are in [sketches.md](sketches.md).

**Learned.**

- "A query has one body" (2026-12-02) was about conjunction. Two
  definitions under one name that differ in a head constant are a
  disjunction, and a call that fits both is meant to take both. The
  notation at `7aea9d73` refuses that call (`Error::Several`). That is
  this session's reading built yesterday, and it is wrong against this.
- The current notation accepts a concept whose own entity is the value
  of a line (a reverse lookup), given a cardinality on that line, and
  writes and reads it. It accepts a concept that applies another, and
  its canonical form keeps the inner one by name.
- Rule skipping by a retracted concept may not be wanted at all: "maybe
  we don't need to disable by attribute not sure".

**Decided.** Nothing. Stored definitions holds piece 2 until this topic
has a direction.
