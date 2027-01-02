# Direction

Problem: a renderer that keeps its window as a fact pays for the whole
list at every first read and every scroll, because a scan's range can
only come from a constant written into the rule; where the list is
concluded by a rule no range reaches the facts below it; and a range of
a key shared by many lists passes over the other lists' members.

There are two decisions, because the problem has two causes that do not
depend on each other: where a range comes from, and what a list's
members are stored as. Each matrix is one decision.

## 1. Where the range of a scan comes from

| criterion \ approach | A. Status quo: a constant of the rule (#924) | B. The incoming row: a comparison whose other side an earlier premise binds bounds the scan with that row's values | C. Re-instantiation: the subscription reads the window, then plans the page with the window's values written in as constants |
|---|---|---|---|
| a window held as a fact, first read | 🔴 reads every row of the list (1,026 of 512, 20,002 of 10,000, #924's tests) | reads the rows in the range and their fields, as #924 does for a constant (hypothesis H1) | reads the rows in the range, as #924 does for a constant |
| a move of the window by one row | 🔴 the delta-join that the move starts binds the changed bound and reads the rest of the rule on each side of the change, the whole list each time (hypothesis H2, P0 pending) | the same delta-join, with a range on each side: about two windows and the rows it re-derives (hypothesis H2) | a new plan and a new read of the page, then a diff against the rows held: about one window, plus the re-plan |
| one query, written once, pages any window | yes, with no narrowing | yes | 🟡 two layers: a query of the window, and one page query per window value, which the engine has to own and keep live |
| what stays sound | the comparison filters each row | the comparison still filters each row; a range is taken only for a field #924 already admits, and only when the bound's value has a kind whose meet with the field's is not empty; otherwise the scan reads as today | the comparison filters each row; a stale instance must never answer after the window moved |
| rows of one call that bind different bounds | not applicable | 🟡 a plan built from the first row holds only for rows with the same bounds; each other row needs its own plan, or the call reads unbounded (rule: never apply one row's range to another's) | each window value is its own instance |
| where the change lives | nothing | the planner (`narrow` marks a comparison against a bound variable), `ConceptQuery::bounds` (takes the interval from the `Match`, not from `proved`), the attribute scan (same, for an attribute premise) | the subscription and the live-query layer, outside the planner; a second kind of standing query |
| works over a derived list | 🔴 no | 🔴 not by itself: a derived field has no scan (see decision 2) | 🔴 not by itself, for the same reason |
| an integer field and a natural bound (#924 follow-up) | 🔴 empty meet, reads everything | 🟡 the same empty meet unless the bound is read in the field's kind first; a value is in hand at evaluation, so its kind can be the field's when it converts without loss (hypothesis H5) | 🟡 the same problem as a constant |
| cost to build | none | 🟡 moderate: #924's machinery with the interval from the row; planner ordering already puts a premise with a constant entity first (hypothesis H3) | 🔴 a new standing-query shape, re-plan on every window move |

## 2. What a list's members are stored as

| criterion \ approach | Status quo: a derived concept, `list/item` with fields `list` and `key`, concluded by a rule per list | D. A keyed collection of the list: the rule writes the member as an entry `<list domain>/<key>` of the list entity | E. Push the range into the rule: a bound on a derived field reaches the scan in the rule's body that binds it | F. A composite index on (list, key) |
|---|---|---|---|---|
| a range of one list's keys reads that list only | 🔴 a range of `key` interleaves every list's members | the entity index sorts by entity, then attribute, so one list's entries sit side by side in key order (sapling `log_tests.rs`, 251175439, `it_reads_a_window_of_a_sequence`) | 🟡 narrows the body's scan of the key, which still interleaves lists, unless the body also reads one list | sorts one list's members together |
| the list is concluded by a rule | yes | 🟡 only if the rule is inductive: an `InductiveRule` runs at commit and writes its head as durable facts (`transaction/induce.rs`), so its conclusions have a scan; a deductive rule read at query time has none. Whether an inductive head can write a keyed collection entry is hypothesis H4 | yes, read at query time | 🟡 needs the same stored conclusion |
| keys | any type | 🟢 text: fractional position keys order as appends do (`dialog/position`), so an integer position never meets the number-kind problem | the body's key type, with decision 1's integer row | any |
| exists on main | yes | the collection type and its reads (`Keyed::Dictionary`, `Keyed::Sequence`); the key range is 251175439 (P1, not on main yet) | no | no |
| cost to build | none | 🟡 P1 (two sapling commits), plus run-time bounds on the key (decision 1, B, on `ConceptQuery::key_bound`), plus a check that induction writes entries (H4) | 🔴 sideways passing of a range through every rule shape: chains, several rules for one concept, folds, recursion each need their own soundness argument | 🔴 a new index in the storage format, a sync change |
| what an entity in two lists does | 🔴 conflicts: one `list` and one `key` per member under cardinality one (spike, finding 6) | one entry per list, each in its own list | as status quo | as D |

## Recommendation, not decided

**B with D.** B moves the range from the rule's text to the row the
query is evaluating, which is the only thing a window held as a fact
changes, and it reuses #924's admission rules, so what is sound today
stays sound. D gives one list's members their own run of keys, makes
positions text, which sidesteps #924's integer follow-up for lists, and
fixes the spike's "entity in two lists" conflict. E is not needed if D
holds, because the members are stored. C is rejected for now: it adds a
second kind of standing query to get what B gets from the existing
delta-join, if H2 holds.

The recommendation rests on open hypotheses H1 to H4 (claims.md). P0's
numbers settle H2's "before" side. H4 needs a look at `induce.rs` and,
if it holds only in part, a test. If H4 fails, decision 2 falls back to
E or to the app writing entries itself, and this matrix is reopened.

Order if it is taken: P0 (measure), P1 (251175439: a keyed collection
narrows by a constant key range), B on the keyed path first
(`key_bound` from the row), then B on a field, each with P0's rows-read
numbers before and after.

## Read again under the decisions of 2026-12-01

Three things changed the frame after the matrices above were written.

**1. A list is a keyed collection (maintainer, 2026-12-01).** The list
is the entity and the order key is in the attribute's name
(`xyz.list.item/?k of: ?l`). That is column D, chosen. What is left of
decision 2:

- The engine on main scans a keyed collection by its domain prefix under
  the entity: every key of one list, and no other list's (claims). A
  range of keys is P1 (251175439, with 89939b4ab under it). Before P1 a
  window over a keyed list reads the whole list, not every list.
- A derived keyed collection has no entries to range-read. A deductive
  rule's keyed head is concluded at query time from its body; a key
  range on the head reaches no scan unless it is pushed into the body
  (column E, with E's cost). An inductive rule writes the entry as a
  fact at commit (fact, `it_induces_an_entry_into_a_sequence`), and a
  stored entry narrows like an asserted one. So for a window to narrow,
  list membership has to be stored: asserted by the app or written by an
  inductive rule. The spike's `(rule (list/item ...) (todo ...))` as a
  deductive rule would read every todo on each poll, and it also sits in
  the open cardinality-one bug (derived entries elected per entity, not
  per key).
- The key orders as its name's bytes. A dictionary key is a name: a
  number written into it orders as text ("10" before "9") unless it is
  written fixed-width or in an order-preserving encoding. A sequence key
  (`dialog/position`) is a fractional position: positions order as the
  appends and inserts that made them, and say nothing about a number the
  app holds. Neither orders by a field of the member.
- Two members with the same key are one attribute of the list. Under
  cardinality one the second replaces the first. A key that is a title
  or a date needs the member, or a position, appended to stay unique;
  then a window's bounds compare against the composite, and a range
  "from b to d" has to be written as from `b` to the key just after `d`'s
  last member.

**2. Bounds can be an ask's constants (feat/notation-poc, 6d05fb3ac).**
A view takes an ask's constants, so `(list/span list:todos from: "b"
to: "d")` lowers to a query whose bounds are literals, and P1 narrows it
with no new engine work. A scroll is then a new ask: a new standing query
(sapling's shape). The window held as a fact keeps one standing query and
makes a scroll a commit, and needs run-time bounds (B). The trade:

| criterion \ approach | Ask constants: the window's bounds are the view's arguments; a scroll is a new subscription | Window as a fact (B): the bounds are a fact in `session:`; a scroll is a commit |
|---|---|---|
| engine work beyond P1 | none (claimed; P0 measures it after P1) | 🟡 B: bounds from the incoming row, on the key path first |
| rows read by the first poll, 512 / 10,000 | ? P0 after P1 | ? P0 after P1 and B |
| rows read by a one-row scroll, 512 / 10,000 | ? a new first poll, plus the renderer's diff of about 50 rows | ? a delta: about two windows if H2 holds |
| what a renderer does on a scroll | 🟡 drops one subscription, opens another, diffs the old page against the new, and holds both while they overlap or shows a gap | writes the bounds, receives a delta of the rows that left and entered |
| what stays sound | each subscription answers its own constants; a stale page is dropped by the renderer | the comparison filters every row; the delta is the engine's, so no renderer diff to get wrong |
| maintainer's decision of 2026-11-26 | 🔴 not the shape chosen | the shape chosen |

If the ask-constant form reaches a window's worth of rows with only the
backport and the fact form needs B, the 11-26 decision costs B. That
trade is for the maintainer with the numbers, which P0 measures on both
forms before and after P1.

**3. The "before" (research/ivm-audit/measurements.md).** A one-row move
of window-joined at 10,000 reads 80,214 rows, four times its own first
poll: maintaining the window costs more than re-reading it. With a
constant bound on main before #924 the scan read the whole list.

P0's pins (`paging_tests.rs`), rows read on main 8651a8029 with the
estimate fix below, a window of 50 rows. Each repeats from run to run.

| shape | size | constant bounds, first poll | bounds as facts, first poll | bounds as facts, move by one row |
|---|---|---|---|---|
| field | 512 | 150 | 565 | 2,517 |
| field | 10,000 | 150 | 10,053 | 40,469 |
| derived `list/item` | 512 | 1,586 | 1,589 | 6,664 |
| derived `list/item` | 10,000 | 30,050 | 30,053 | 120,520 |
| keyed collection | 512 | 1,124 | 1,130 | 2,767 |
| keyed collection | 10,000 | 20,100 | 20,106 | 40,719 |

Only the field with constant bounds reads a window's worth. Every
window held as a fact reads the whole list at its first poll, and its
move reads 2.4 times (keyed) to 4.5 times (field at 512) its first poll. The derived list reads about three
times the list even with constant bounds, because nothing narrows below
the rule. The keyed collection reads the whole list, and only that
list, because main scans it by its domain prefix (P1 is the key
range). Without the estimate fix, the field with constant bounds read
1,024 at 512 under `test.paging.l7` and 20,000 at 10,000 under
`test.paging.list` (the finding below).

**What this changes in the recommendation.** Decision 2 is decided (D),
with stored membership as the condition for narrowing. Decision 1 gains
a column, the ask's constants, which costs nothing past P1 and gives up
one standing query. B stays the recommendation only if the maintainer
keeps the window as a fact once both forms' numbers are in.

## Finding: the planner orders a window's scans by the names of its attributes

The same window rule, over the same 512 messages with constant bounds
256 to 306, reads 562 rows when its attributes are named
`test.paging.l1/*` and 1,024 when they are named `test.paging.l7/*`
(main c3bfbfff5, before #924; each repeats from run to run).

The rule as stored, logged where it is planned (`plan_exact`):

| namespace | stored premise order | plan, with each step's estimate | what the evaluation read |
|---|---|---|---|
| `l1` | key concept, body concept, `>=`, `<` | key [2100], `>=` [1], `<` [1], body [1100] | the key scan in full: 512; the comparisons keep 50; body looked up for those: 50. Total 562 |
| `l7` | body concept, key concept, `>=`, `<` | body [2100], key [1100], `>=` [1], `<` [1] | the body scan in full: 512; key looked up for each: 512; the comparisons drop 462. Total 1,024 |

Where the tie is broken: with nothing bound, both concept premises
estimate 2100. `Planner::plan` takes a premise only on a strictly lower
cost, so the earlier one in the stored order wins. The stored order is
the canonical spelling's: premises sorted by their encoding
(`rule/canonical.rs`, `spell`). The stored rule names a concept
premise's fields `#0`, so what the sort compares is the concept, whose
identity comes from its attribute names. Nothing in the order looks at
which premise a comparison filters.

Is the cheaper plan the one a principled tie-break would pick? Yes. Of
two premises that cost the same, the one that binds a variable a
pending comparison filters lets the comparison run before the next
scan, and every later step runs on the rows it keeps. Plan A applies
that rule and Plan B does not. A tie-break by name picks A for some
names and B for others. A planner that orders the window premise first
only by luck will not narrow reliably: B's narrowing (decision 1) has
to make the narrowed scan cheaper in the estimate, or the tie has to
prefer the premise that feeds a comparison, or both. Whether #924's
narrowing already lowers the key scan's estimate on main 8651a8029 is
measured next.

On main 8651a8029, with #924's narrowing, the same probe reads (first
poll, constant bounds, field shape; repeated twice):

| namespace | 512 | 10,000 |
|---|---|---|
| `test.paging.l1` | 150 | 150 |
| `test.paging.l7` | 1,024 | 150 |
| `test.paging.list` | 150 | 20,000 |

#924's narrowing does not lower the ranged premise's estimate, so the
tie stands, and whether a constant window narrows depends on the
rule's whole encoding: the same namespace flips between the two sizes,
whose rules differ only in the bounds (256..306, 5,000..5,050). That
fits the canonical spelling choosing the least encoding of the whole
rule among its labellings (`rule/canonical.rs`), not yet traced step by
step. The derived and keyed shapes read the same under every namespace.

Why the order follows the constants (traced one step, 2026-12-01). A
concept premise encodes as `{assert: <concept>, where: <terms>}`, and
DAG-CBOR orders a map's keys by length first, so `where` and its
variable labels come before the concept's attribute bytes. The labels
come from colour refinement, and a variable's first colour is the shape
of each premise it occurs in with variables as holes and constants kept,
so `?key`'s colour carries 256 and 306, or 5,000 and 5,050. Which of
`?key` and `?body` takes the smaller label, and so which concept premise
sorts first, can follow the bounds. That is what a least spelling over
labellings does: the identity does not depend on how a writer spells the
rule, and the constants are the rule, not its spelling. Not a bug in
`canonical.rs`. The defect was the planner reading that order as a
preference.

Fixed for constant bounds (`fix/ranged-concept-estimate` at 90430f046,
on `feat/paging-acceptance`, not on main): a concept whose field takes a
proved range estimates as a range scan, `CONCEPT_OVERHEAD +
RANGE_SCAN_COST` plus a lookup per other field (1,100 against 2,100 for
a one-field concept), so it is planned first whatever the stored order.
A rule that proves no range plans as before: with no proved set the
cost chain is unchanged, and `it_plans_concepts_that_nothing_narrows_as_listed`
pins the order and the 2,100. A perf sweep against 8651a8029 changed no
counter in any of its 33 scenarios; none of them lists the body first,
so the sweep shows nothing else moved, not that this helps. The
estimate does not check whether the field is stored or derived: over a
derived field it is optimistic, and only the order is affected.

## Proposal, not built: a tie goes to the premise that a pending comparison filters

What the estimate fix does not cover. It lowers the cost only of a
field a comparison with a constant proves at plan time. A window held
as a fact proves nothing at plan time: its bounds are variables that the
window premise binds, so after the window premise runs, the key concept
and the body concept again estimate the same, and the order is again the
stored spelling's. The same holds for any comparison between two
variables, and for decision 1's B, where a bound arrives in the row.

The proposal: when two feasible premises tie on cost, take the one that
binds a variable that a pending comparison reads, the comparison whose
other side is already bound or constant. The comparison then runs before
the next scan, and every later step runs on the rows it keeps. If both
or neither do, keep today's order.

| case | today | with the estimate fix | with the tie rule |
|---|---|---|---|
| constant bounds, key listed first | key first | key first | key first |
| constant bounds, body listed first | body first | key first | key first |
| bounds held as facts, after the window premise | the stored order | the stored order | key first: its comparisons can run |
| two variables compared, neither from a scan of a range | the stored order | the stored order | the premise that completes the comparison |

What it does not do: it ranks nothing that is not a tie, so it cannot
make a plan whose costs differ worse. It reads the pending comparisons
at each step, which the greedy loop has in hand (`remaining`). It does
not narrow anything: with bounds held as facts the key's scan still
reads the whole list unless B gives it the row's range; the tie rule
only makes the comparisons run before the body is read. P0's fact
numbers (565 at 512, 10,053 at 10,000: the key's whole scan, the 50
bodies and the 3 window facts) are the key-first plan under P0's
namespaces. Under a spelling that lists the body first, the same window
would read about twice that (hypothesis: the body's whole scan plus a key
lookup per message; not measured, since no namespace in P0's probe
produced it for the fact rule).

## Not built: estimates that know a concept is derived

The planner cannot tell a stored concept from a derived one. A concept's
rules are resolved at evaluation (`Provider<SelectRules>` in
`ConceptQuery::evaluate`), after the body was planned by `plan_exact` or
`plan`, which get no rule set. So every concept estimate, the
unnarrowed 2,100 and the narrowed 1,100 alike, prices a scan that a
derived concept does not have. The estimate fix adds no new kind of
wrong cost; it inherits this one.

What would make concept estimates true for derived concepts: resolve the
rules of each concept premise of a body before planning it, and pass the
planner the set of derived premises, costed by their rules' bodies or at
least kept out of the narrowed estimate. Its price is a rule lookup per
body premise per evaluation, which the perf gate would show, and a
change to the planner's inputs. Decided against for the estimate fix
(coordinator, 2026-12-01); the derived window's rows read are pinned
under two namespaces and both sizes, so an order change that costs rows
shows there.
