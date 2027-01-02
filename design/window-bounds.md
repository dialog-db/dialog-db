# A window whose bounds a fact holds reads its whole list

Phase: **Directing**

## Description

A paged view keeps its window as a fact (the paged-views spike,
`design/macros/paged-views-spike.md` on `spike/paged-views`): a window
entity names a list and the keys `from` and `to`, one standing query
reads the window and the members of its list between those keys, and a
scroll is a commit that writes new bounds. The maintainer chose this
shape over one live query per segment with constant bounds
(coordinator, 2026-12-01: "decided last week").

The spike measured 8 µs per row of the whole list for a window move, and
says "the bounds come from a join and do not narrow the scan". #924
narrows a scan only by an interval that a comparison with a constant
proves. Its tests pin that a window whose bounds a fact holds reads every
row: 1,026 rows of 512 messages, 20,002 of 10,000, against 150 for the
same window with constant bounds. The sapling backport plan found that no
sapling commit narrows by a bound that an earlier premise binds, and none
narrows a field that a rule derives.

`rust/dialog-repository/src/repository/branch/paging_tests.rs` (P0,
`feat/paging-acceptance`) pins what a window of 50 rows reads at 512 and
10,000 rows, for a field, a rule-derived item and a keyed collection,
with constant bounds and with bounds held as facts, at a first poll and
at a move by one row. The table is in
[direction.md](window-bounds/direction.md), under "The before". Only the
field with constant bounds reads a window's worth (150 at both sizes).

Running P0 found a second cause, in the planner: two concept premises
that cost the same were ordered by the rule's canonical spelling, so the
same constant window read 150 or 1,024 rows at 512 depending on its
attribute names, and 150 or 20,000 at 10,000. `fix/ranged-concept-estimate`
fixes that for constant bounds (not on main).

## Problem

A renderer that keeps its window as a fact cannot have a first poll or
a scroll cost a window's worth of rows: at 10,000 members a window of 50
held as a fact reads 10,053 rows at its first poll and 40,469 at a
one-row move over a field, 20,106 and 40,719 over a keyed collection,
and 30,053 and 120,520 over a rule-derived list. The causes are three.
A scan's range comes only from a constant written into the rule, and the
window's bounds are values bound while the query runs. Where the list is
concluded by a rule at query time, no range reaches the facts below the
rule. And on main a keyed collection's scan has no key range, so it
reads the whole list.

## Approach

Decision 2 is D: a list is a keyed collection (maintainer, 2026-12-01),
with stored membership as the condition for a window to narrow.

Decision 1 is B: the window is a fact in `session:` and a scan takes its
range from the incoming row. The maintainer said so on 2026-11-26 ("We
should do this") and again on 2026-12-01 and 2026-12-02. Earlier text of
this topic called it open pending the numbers of both forms; that was
the coordinator's reading, not his, and it is why B was not scheduled
until 2026-12-02. The ask's constants (#950) stay as the comparison, not
the target.

How a window and a scroll are said, line by line with the message each
line comes from, what is built, and what is not agreed yet:
[sketch.md](window-bounds/sketch.md). It awaits the maintainer's
confirmation.
