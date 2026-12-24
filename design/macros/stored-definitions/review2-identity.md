# Second review of the stored form: identity and the engine

Read: `design/macros/stored-definitions-design.md` at `1bbf298f`. The
first review is `review-identity.md` beside this file. Experiments:
`rust/dialog-notation/tests/stored_definitions_review2_identity.rs` (6
pass; lines `REVIEW2 …`). The design's own test was run at `1bbf298f`:
17 pass. The record was read at `f1ab460a`, entries of 2026-12-24.

**Verdict: holds with named changes.** The new centre removes every
break of the first review. It adds one of its own: nothing fixes the
compile that turns an authored rule into the stored ones (finding 1).

## 1. Part 14, checked

| # | in the document, and holds? |
|---|---|
| 1 | Yes. Run: `DESIGN set: empty and one-variable are the same rule(s): false`. On the engine the two rules answer alike today, so they are two entities with one meaning until step 0 |
| 2 | Yes for the engine: no new atom, 22 vectors (a label, not the text). What now decides a body is the lowering, which nothing fixes: finding 1 |
| 3 | Yes. The cost moved to the match and is cut by refusal: "more than 2 members of one set named in a pattern … is not yet supported on the engine" (run) |
| 4 | Yes, as read. Its open point, that the relations of a form are not reserved, is said and not read |
| 5, 6 | Yes: withdrawn with the nodes |
| 7 | Yes: cases are marked M or B, entities asserted. Case 4 is true of the four rules and not in general: finding 3 |
| A, B, C | Yes: no format; B taken; C confirmed and extended |

## 2. What the new centre breaks

### 1. The compile is part of what a stored rule means, and nothing fixes it. *Must change.*

Where: part 1 ("A format number fixes four functions"), part 2.4, part
3 (check 2), part 13 items 1, 4, 6.

The four functions start at a body. The function before them, text to
bodies, is `lower/whole.rs`, and it has no number. Step 0 already owes
it two fixes for sets and 23 listed differences. Each fix changes the
entities a rule compiles to.

- *A fix does not reach what is stored.* Release X stores rule R as
  S_x. Release Y fixes the lowering and stores the same text as S_y.
  After sync both are in force on every replica. Part 13 item 6 calls
  these "duplicates that mean the same". A fix is the case where they
  do not: one form, two expansions, a conflict on that word everywhere
  until someone retracts S_x by entity. Under the withdrawn design a
  fix changed no stored byte.
- *The one migration has no checked input.* A map is trusted after
  check 2: its text "must give exactly the records that `gives` names",
  compiled by "the release that prints it". A release with another
  lowering fails check 2 by construction, and a release that writes
  another layout has another lowering. Yet part 3 has that release
  migrate "by compiling it again from `written`". Either it trusts
  `written` and `gives` as a peer wrote them, and a peer can exchange a
  rule at migration, or it keeps every old lowering to check with.

Settled by: a number for the compile, kept as a format's functions
are, with vectors from text to entities; a statement that a release
keeps each lowering it shipped, or offers no migration; and a rule for
one `form:` whose records came from two lowerings (the later displaces
the earlier, as a name does).

### 2. The layout a stored rule depends on is wider than part 2.3 lists. *Must change.*

Where: part 2.3 ("the first three are the layout"), part 13 item 1. A
stored body also fixes, for good:

- what it concludes: `syntax.rule/expansion` and the shape of the value
  built. "A changed shape is a new relation name" is said of what a
  rule reads. Rules of two layouts would conclude two shapes into one
  relation.
- the order of a set. A form's value keeps a set in the order of its
  members' bytes (`syntax.rs:1098-1128`; `REVIEW2 order #{(b 1) (a 2)}
  is kept as #{(a 2) (b 1)}`). A compiled conclusion writes a set in
  the order the template was written (`REVIEW2 template set (app/x 1 2)
  Engine`: one spelling gives `#{(p 1) (q 2)}`, the other `#{(q 2)
  (p 1)}`). So a concluded value is not the value its form has. The
  driver reads it back as a form, so a compile agrees. Whatever reads
  the concluded value itself, at step 6 or by position, does not.

Settled by: the concluded relations and the order rule in layout 1,
and vectors of rule, form and the concluded value's bytes.

### 3. A rule respelled is one entity only where no set names two members. *Should change.*

Where: part 1 point 3, part 2.4, part 11 case 4. Measured, one name on
both spellings (`REVIEW2 spelled …`). One entity: other variable names;
named parts in another order; a once-named variable against a blank.
Two entities: two unlike members in another order (part 2.4 admits
it); `#{(item ?a) (item ?b)}` with the template's two uses exchanged,
which is a renaming; two alike members nothing tells apart; a set in
the template in another order. Point 3 and case 4 read as if order
never mattered. #1480, which the first version closed, is not named.

It is a duplicate and not a divergence, as claimed: both spellings in
force give one expansion, for a plain template and for one with a
variable of its own (`REVIEW2 both …`, both evaluators). The price:
every spelling stored matches every form, and an unnamed one is never
displaced. Settled by: saying so on the first page, #1480 kept open by
number, and a case "two entities, one expansion".

### 4. Withdrawing an authored rule needs a count. *Should change.*

Where: part 2.5, part 3 (`gives`). Two forms can give one record:
`#{... _}` and `#{... ?members}` compile to one rule under two `form:`
entities (`REVIEW2 shared …: 1 shared`). Withdrawing one form's records
must leave a record another form gives. The document does not say so.
No rule shared by two rules of different meaning was found, in three
tries.

### 5. The "proposed" vectors are bodies nothing writes or evaluates. *Should change.*

Where: part 2.4, part 13 item 9; said in "What was not verified". If
choice 7 puts something back into a conclusion, those 11 entities move
again. They are not vectors before choice 7 is measured.

### 6. His question on a set's own order. *Question for the maintainer.*

The order exists (finding 2); the record has the session's reading.
For this design, taking it would mean:

- `#{?a ?b}` compiles to a list pattern: one binding, no
  `collection/apart`, no search at step 6.
- The order plain variables are written in becomes meaning. `#{?a ?b}`
  and `#{?b ?a}` over one template are then two rules that differ;
  today they are one. Both evaluators and the respelling cases change.
- The order is of encoded bytes: 3 before 20, `"b"` before 3, `(b 1)`
  before `(a 1 2)`, `(a 2)` before `(b 1)` (`REVIEW2 order …`). It
  becomes part of the layout and of what an author must know.
- It does not serve a member with a shape: where `(a ?x)` stands
  depends on what `?x` binds. Two shaped members still need
  `collection/apart`, which he has not taken. So
  `#{(item ?a) (other ?b)}`, which compiles today (`rule:GXtRFVub…`),
  has no compiled form and is refused for storing. Which rules of the
  port that removes was not checked.

## 3. Choices 1, 5, 6 and 7

**Choice 1: answerable, and it leans.** The question gives a cost to one
answer only: "which every replica compiles each time it loads it". The
14 to 22 ms is the withdrawn design's slower path; its text had a
faster one and a local copy of what was lowered. The proposed answer's
costs are not in the choice: one rule as one to four, a layout kept for
good, the compile frozen (finding 1), and choices 5 and 7, which exist
only under it. A third answer is absent: the authored rule as the
identity, with the compiled rules derived on each replica and never
synced. Every quotation under the choice supports the proposal.

**Choice 5: not answerable from what is written.** It shows no body,
does not say what each construct does or which rules need it, and says
"these features were not reviewed". It names `each`, `collection/member`
and `collection/apart`; part 8 and the record name `after`, `each` and
`collection/apart`. It is overtaken: the first two are taken ("Take as
spelled", "Without each"), the third is not. The document does not say
what that "no" removes (finding 6). No lean: it proposes nothing.

**Choice 6: answerable.** It leans a little: "yes" is given its worst
cost, every replica fetching every such rule, when an index by what a
rule reads is a fact of the kind `takes` is. The handover's other
answer, "an ordinary rule", is not shown.

**Choice 7: not his to answer, and the document says so.** Neither way
is tried; his recorded answer is "I'm bit lost here". It is a
measurement for step 0. What is his is in part 13 item 9 and not in
the choice: if neither way serves, stored entities move again.

## 4. Sound, as run

- A compile does not depend on a claim for a name in its template
  (`REVIEW2 claim …: true`).
- The 22 vectors decode, are stored as their entities and encode to
  the same bytes; (a) without its name is one entity under two names,
  none, and another spelling (the design's test).

## 5. Not verified

- The install, the fixpoint, the verdicts, the map and its checks:
  none is built.
- Finding 1's two meanings for one text are argued from step 0's own
  list. No second lowering exists to run.
- Whether a stored fact under `syntax.form/*` reaches a compile.
- Which rules of the port name two members of a set.
- Parts 4, 5, 9 and the claims of part 2.7. The engine changes behind
  `after` and `each`, which the record says no one has reviewed.
