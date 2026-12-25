# Journal

|  | Understanding | Activity |
|---|---|---|
| **Status** | A range comes only from constants. With bounds held as facts, every shape reads its whole list at a first poll, and a one-row move reads 2.4 to 4.5 times that (P0). A derived list reads about three times the list even with constant bounds. A list is a keyed collection (maintainer); an inductive head can write its entries. The order of two tied concept premises followed the canonical spelling, which follows the constants by design; a narrowed scan now estimates below an unnarrowed one (on a branch, not on main). | Directing: decision 2 is D; decision 1 is B (maintainer, 2026-11-26), building started 2026-12-02. sketch.md says how a window and a scroll are written and awaits his confirmation. The tie rule (H6) is a proposal, not built. |
| **Agenda** | P0's keyed case in both forms, the ask's constants and bounds as facts, before and after P1. Whether B on the keyed path reaches a window's worth (H1) and makes a move independent of size (H2). Whether a natural bound can be read in an integer field's kind (H5). | The maintainer confirms or corrects sketch.md. Then its "Not agreed yet" list, one question at a time, starting with who finds the next bounds. B on the keyed path with P0's numbers before and after. |

## 2026-12-01, Directing: where the range of a window's scan comes from

**Asked.** The coordinator's brief: a bound that an earlier premise binds,
the subscription's cover and a move, the derived case, and which store
gives one list's members adjacent keys. Soundness first; as small as the
acceptance needs.

**Learned.** The problem has two causes that do not depend on each other:
where a range comes from (decision 1) and what a list's members are
stored as (decision 2). Main's inductive rules store their conclusions,
so the derived case may not need a range pushed through a rule at all.
A keyed collection's positions are text, so the integer follow-up of
#924 does not arise for lists kept that way.

**Decided.** Not decided. The recommendation (B with D) rests on open
hypotheses H1 to H4. The problem statement still lacks P0's numbers.
Out of scope: an offset by count (needs exact ranks, spike section
"what cannot work"), orders no index has, and cursor plus limit. The
last needs the reverse walk (P4) and is a separate decision once a
window narrows.

## 2026-12-01, Directing: P0's numbers, and a planner tie they exposed

**Asked.** What does a window read today, in each shape and each form,
at two sizes? Why did one rule read 562 rows under one namespace and
1,024 under another? Is the canonical order following the constants a
bug in `canonical.rs`?

**Learned.** P0's table (direction.md, "The before") fills the problem
statement: only the field with constant bounds reads a window's worth.
The namespace difference was a tie between two concept premises that
both estimated 2,100, broken by the stored order, which is the canonical
spelling's. That order can follow the bounds because the variable labels
come from colour refinement over premises with their constants, and
`where` sorts before `assert` in DAG-CBOR. It is the least spelling over
labellings doing its job, not a bug: the defect was the planner reading
the order as a preference. H3 became a fact, H4 became a fact. The
decisions of 2026-12-01 (a collection key is a labelled head field; a
list is a keyed collection) settle decision 2 as D and add the ask's
constants as a column of decision 1.

**Decided.** The coordinator chose the narrow fix: a scan narrowed by a
proved range estimates below an unnarrowed one
(`fix/ranged-concept-estimate`), with no tie-break rule, and P0's
body-first pin moved from 1,024 to 150 in the same change. A tie that
goes to the premise a pending comparison filters (H6) is written as a
proposal only, for the cases the fix does not reach: bounds held as
facts, and two variables compared. Decision 1 is not decided; it waits
for both forms' numbers after P1. The estimate fix rests on no open
hypothesis; H6 does, and is not built.

## 2026-12-02, Directing: what was agreed, written down

**Asked.** The maintainer: "we need to write up a sketch of how we agree
window and scrolling can be expressed and then capture it in our design
document", because "this workstream keeps slipping and I'm not even sure
it's building what we last agreed on".

**Learned.** Reading his messages of 2026-11-24, 11-26 and 12-01 again:
he decided B on 2026-11-26. This topic recorded decision 1 as open,
waiting for numbers, and so nothing built it. Two more differences
between what he said and what is built: the chat fixture has no threads,
and the fixture carries the segment form beside the fact form without
saying which is the target. Six things the sketch needs were never
discussed (sketch.md, "Not agreed yet").

**Decided.** Decision 1 is B, on the maintainer's word; H1 and H2 stay
open hypotheses under it, and H2 failing reopens it. The sketch is not
confirmed.

**Backtracked.** No phase change. The Approach section is corrected.
