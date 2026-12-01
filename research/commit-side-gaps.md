# Commit-side costs that grow with the data

**Status:** Exploring. Three causes reproduced by tests; two fixes proposed
as sound and being built; one cause open.

Extends the incremental-maintenance audit (`research/ivm-audit/audit.md`
on `origin/research/ivm-audit`), which looked at subscriptions, to what a
commit itself reads. Read from `origin/main` at `c3bfbff`.

## Question

Profiling tonk showed a structural notebook commit (adding one block to a
512-block notebook) taking 2 s in the browser, over 99% of it one
inductive rule evaluated in full. Which engine behaviours make a commit
read in proportion to the data instead of to the change, and which of them
can be fixed without risking a wrong answer?

## The reproductions

Each is a test on `research/commit-side-gaps` that asserts a count, never a
time, and fails on `main`. The repository tests run on the volatile and the
filesystem provider; the counts are the same on both.

| | test | measure | 128 | 512 |
|---|---|---|---|---|
| a | `induce/derived_premise_tests.rs`, move commit | rows the induction round views read | 129 | 513 |
| a | same, insert commit | same | 261 | 1029 |
| b | `branch/plan_order_tests.rs`, no row in the four-attribute concept | rows the first evaluation reads | 128 | 512 |
| b | same, one row | same | 514 | 2050 |
| c | `dialog-corpus` `tree/keyed_probe_tests.rs` | index entries inside the probe's range | 128 | 512 |

The shape of (a) and (b) is tonk's: a notebook as a linked list
(`doc.notebook/first`, `doc.block/next`), a recursive deductive rule
deriving where each block is reached from (`doc.reach/root`, one
attribute, cardinality one), and an inductive rule that reads a transient
`insert` command together with that relation.

Rows read are counted where a fact scan hands rows to the query engine: the
subscription's own counter for (b), and for (a) a counting cover that the
test build attaches to each induction round view (the seeded-firing oracle's
own reads are taken back off).

## (a) An inductive rule over a derived premise is evaluated whole

**Cause.** `induce.rs`, round loop: a candidate fires in full, not seeded,
when any of its premises overlaps an attribute that changed *derivedly*
this round (`expanded`, from `expand_through_deduction`). A write of
`doc.block/next` reaches `doc.reach/root` through the recursive rule, so
the insert rule is fired in full on every commit that moves, removes or
adds a block: on a move or remove, where nothing dispatched the command,
and in the second round of an insert, where the stimulus is the rule's
own write and the command has expired. The command premise has no row in
any of those rounds, so the firing cannot conclude anything. What it costs
depends on (b): with the recursive premise planned first, it is the
whole fixpoint.

**Can the derived change become a seed?** Not for tonk's rule, not
soundly with what exists. A seed binds a *fact* into the premise it
matches. The derived relation's change is rows of a fixpoint, not facts
of the round. Subscription maintenance finds such rows' heads with
`affected_entities`, but it returns `None` (recompute) as soon as it
reaches recursion (`affected.rs`, the audit's "plain rule reading a
recursive concept" row), and tonk's relation is recursive. Turning it into
a seed needs what the audit lists for that gap: a retained fixpoint per
recursive concept, with the rows it reports moved used as the derived
premise's delta. That is the real fix for (a), and it is large.

**Fix options.**

1. *A positive premise with no row cannot conclude.* Before firing a
   candidate in full, evaluate alone each of its positive concept premises
   over a transient concept, against the round view, and stop at the
   first row. If one has none, skip the firing.
   - Covers: every move or remove commit, and the second round of every
     insert, in tonk's shape. Cost per candidate: one probe per transient
     premise, an index lookup when the concept is stored.
   - Does not cover: a full firing whose command premise *has* a row (a
     commit that dispatches the command and also writes what the derived
     relation reads). It still evaluates the whole body.
   - Sound: the premise is evaluated exactly as the body would read it,
     against the same view, with nothing bound. A conjunction with a
     member that has no rows has no rows; binding more only removes rows.
     The probe chooses transient premises only because they are the ones
     likely to be empty and cheap to check; transience is not what makes
     the skip correct, so a transient concept that still holds durable
     rows, or that a deductive rule derives, is probed as it is and found
     non-empty.
2. *Fire in full through the empty-or-small premise first.* The same probe,
   collecting the premise's rows (when there are few) and evaluating the
   body from them. Sound for the same reason. Equivalent to fixing the plan
   order for this one premise; (b) is the general form.
3. *Retained fixpoint per derived premise* (above). Covers all of (a),
   including the case option 1 leaves, and is the precondition for an
   insert costing its delta.

**What none of these change.** The insert's first round is seeded
correctly (the command row binds `after`), and still reads the whole
relation: the fixpoint is not goal-directed. `fixpoint.rs` says so ("this
evaluator computes the component's full fixpoint and joins the caller's
bindings against the result afterwards"). So after option 1 an insert still
costs one full derivation of the relation, O(N) per added block and
O(N²) to build a notebook. Option 1 halves an insert and removes moves and
removes; it does not remove the quadratic. That takes magic-set
(goal-directed) evaluation of the recursive component, or option 3.

## What stays O(N) per insert, and what would remove it

After (a) and (c), an insert by command still reads the whole recursive
relation once: 131 rows at 128 blocks, 515 at 512 (the test's own
numbers, on the fix branch). So building a notebook of N blocks reads
O(N²) rows in all. This is a documented gap, not a fix in this round.
Three things would each have to change, and they are worth sizing
separately because the obvious one, goal-directed evaluation, does not
remove it.

1. **Goal-directed (magic-set) evaluation** of the component, with the
   caller's `this` bound (`fixpoint.rs` module docs: "Goal-directed
   (magic-set) filtering of the component's answer space is future work").
   It narrows the fixpoint to the facts that can reach the goal. For a
   block's position along a linked list, those are the links from the
   head to the block: O(position), which is O(N) for an append at the end.
   It helps a reader asking about the first blocks of a long list, and a
   relation with many independent components (many notebooks), where it
   cuts the work to one notebook. It does not make an append to one long
   list sublinear. Size: a rewrite of the component's rules per adornment
   (magic predicates and their seeding), and a plan cache keyed by the
   rewritten rules. Large.
2. **A fixpoint retained across commits.** A subscription already keeps
   one: `Continuation` (`fixpoint.rs`) holds the answer table and
   continues it with a poll's additions (`extend`, semi-naive) and
   deletions (`retract`, DRed), rebuilding where either declines. The
   commit side has nothing like it: each induction round derives the
   relation from nothing. Keeping a table per recursive concept that
   inductive rules read, keyed by the branch head it was derived at, and
   continuing it from each round's writes, is item 5 of
   `research/ivm-audit/dbsp-reassessment.md` (on
   `origin/research/dbsp-reassessment`: "for recursion, return the
   table's delta, run DRed per matched position, and continue a retained
   fixpoint under a reading rule") applied to commits. With it an insert
   reads its delta: one new link, one new row. Its costs: the table's
   memory per relation per line (O(N) rows, held between commits); its
   invalidation when a rule of the component, or the line's head by any
   other path (a pull, a merge), moves; and the rebuilds DRed declines
   into (a deletion two base premises of one rule match, or one under
   negation, per the audit). Large, and the precondition for (a)
   option 3.
3. **An indexed join against the table.** Even with the table retained,
   a reader joins each of its input rows against the table by a nested
   loop (`ConceptQuery::evaluate_unsorted`: `for answer in table.iter()`
   per input, after `table.to_vec()` copies it). That reads no rows from
   the store, so it does not show in rows read, but it is O(N) CPU and
   an O(N) copy per evaluation. The table would need an index on the
   columns a caller binds (`this` here). Moderate, and pointless without
   item 2.

So rows read per insert become O(1) only with item 2, and CPU per insert
becomes O(1) only with items 2 and 3. Item 1 is the wrong tool for tonk's
shape.

## (b) The planner reads a recursive concept first, unbound

**Cause.** `ConceptQuery::estimate` (`dialog-query/src/concept/query.rs`)
is built from attribute counts and cardinalities: `CONCEPT_OVERHEAD` plus
the lead attribute's scan plus a lookup per other attribute. It cannot see
that a concept is derived, let alone recursive. A one-attribute
cardinality-one concept with nothing bound costs 1000 + 1100 = 2100; a
four-attribute one costs 1000 + 1100 + 3 × 100 = 2400. So the recursive
relation is read first, with no caller binding, the fixpoint runs to
completion, and only then is the other concept read, empty or not.

The test measures it on a deductive rule (`doc.picked`), not only an
inductive one: this is the engine's planner, used by every query. With no
row in `pick`, 128 and 512 rows are read where 0 would do.

With `doc.reach/root` as cardinality *many* the order flips (an unbound
cardinality-many scan costs 5000) and the test reads 0 rows. So the gap
needs a recursive relation of cardinality one, which tonk's position is.

**Fix options.**

1. *Let the plan know what is derived.* Rule bodies are planned per
   adornment in `ConceptRules`, after rules are resolved; at that point the
   rule set of each premise's concept, and whether it is recursive
   (`ConceptRules::recursion`), is knowable. A premise over a recursive
   concept read with `this` free would be costed as the fixpoint it is (at
   least an index scan of each base relation). Planning is a pure function
   of `(rule, adornment)` today (`plan_cache.rs`); it would become a
   function of the rules the premises resolve to as well, which the plan
   cache key must then carry.
2. *Cost a derived concept's free read above a stored one's*, without
   knowing recursion: any concept whose rules include an installed one.
   Same plumbing as 1, weaker signal.
3. *Order by emptiness at run time* (the probe of (a) option 1, generalised
   to the conjunction evaluator). Covers empty premises only, costs a probe
   per premise per evaluation.

Every reordering is sound: a conjunction's rows do not depend on the order
its members are read in, and the planner already refuses orders whose
negations or formulas would read unbound variables. What can go wrong is
cost: a stored concept with many rows read first in front of a small
recursive one. Option 1 is the one with a defensible cost model.

**What none of these change.** With one row in `pick`, reading it first
binds `this`, and the fixpoint is still derived whole (the same
non-goal-directed evaluation as in (a)), and then joined by a nested loop
over the whole table (`evaluate_unsorted`, `fixpoint::join` per answer).
So (b) fixes empty premises, and only lowers the constant for non-empty
ones. The one-row case also reads 4 rows per reached block (2050 at 512):
each of `pick`'s three unbound attributes is read once per probe of the
concept's implicit rule. That is a separate plan question inside the
concept's own rule and is not chased here.

Not fixed in this round: option 1 touches the plan cache's key and every
query's plan, which needs the perf sweep and a maintainer decision on the
cost model.

## (c) A keyed probe with entity and value bound scans the whole collection

**Cause.** `dialog_corpus::tree::selector_range` picks the index by
priority: a bound entity wins, then a value, then an attribute. A read of
one entry of a keyed collection, `{ this: ?notebook, block: { ?key: ?this } }`
with the notebook and the block both bound, has an exact entity, an exact
value and the attribute only as the domain's prefix. On the entity index
(entity, attribute, value) the value comes after an attribute that is only
a range, so the range is the entity's whole collection, and every entry in
it is read and checked. On the value index (value, attribute, entity) the
exact value leads, and the range is the entries holding that value under
the prefix. The test counts 128 and 512 entries for one match.

**A second finding, a refusal on `main`.** A tree scan checks each entry in
its range against the selector (`match_selector_and_key_ref`). The
in-memory stores (the session overlay, a stack's memory layers, a
transaction's staged writes; `ephemeral.rs` `Facts::scan_within`) return
the range as it is. For this shape the range holds the collection's other
entries, and they reach the query with a value that contradicts the bound
one: the read fails with `Cannot assign variable: Can not set "is" to
Entity(block:1) because it is already set to Entity(block:3)`. Reproduced
with a rule body whose earlier premises bind the notebook and the block:
committed, 1 answer; the same facts in the session overlay, an error. It
is a refusal, not a wrong answer, but a commit whose staged writes hold
members of the collection a rule probes would fail the same way.

**Fix options.**

1. *In-memory reads check each entry against the selector*, as the tree
   does, whenever the selector's range can hold entries it excludes. This
   fixes the refusal and is required by option 2, whose value-index range
   holds other entities' entries between its bounds.
2. *Route to the value index* when the entity is exact, the value is exact
   and the attribute is only a prefix (or absent).
   - Better: when the value is selective, as an entity reference into a
     collection is (a block sits in one notebook). Reads one entry instead
     of the collection.
   - Worse: when the value is common under the prefix and the entity's
     collection is small: a dictionary of flags,
     `{ this: ?task, tags: { ?name: true } }`, would read every `true`
     under `tags/` of every task instead of one task's tags. Neither index
     is right for every value without statistics, so the rule is limited
     to entity-typed values, the case collections of references take. An
     entity value shared by many holders (a status entity, a common tag
     entity) still reads its holders.
   - Sound: the range of either index holds every fact the selector
     matches, and both the tree and (with option 1) the in-memory stores
     check each entry. A subscription's cover records the range the scan
     reads (`Demand::record` calls `selector_range`), so it covers the new
     range. The order rows come out in is unchanged where a merge join can
     see it: with the entity and the value both constant, the entity index
     (entity, attribute, value) and the value index (value, attribute,
     entity) are both sorted on the attribute, which is what
     `sort_order_of` in `dialog-query/src/sort_order.rs` reports for that
     shape already.

**How it composes with #924** (`feat/ranged-concept-scan`, open). #924 does
not change `selector_range`'s routing; it narrows scans by value *bounds*,
and adds `selector_admits_key` in `dialog-corpus/src/model/match.rs` with a
per-entry check in `Facts::scan_within` for selectors with value bounds,
because a value-index range spans other attributes. That check is option 1
for one case. Built on `main`, option 1 adds the same helper with the same
body in the same place, and checks entries for every selector whose range
can over-read: a superset of #924's condition. Whichever lands second
keeps one copy and the wider condition. #924's `sort_order_of` change (a
value range reads the value index) concerns value bounds and an
unbound-or-bound entity; option 2 applies only to an exact value, so the
two do not meet there.

## What lands

| fix | branch | sound because |
|---|---|---|
| (c) option 1, in-memory reads filtered | `fix/memory-scan-filter` | a filter only removes entries the selector excludes, which the tree already removes |
| (c) option 2, value index for entity + entity value + prefix | `perf/keyed-probe-by-value` (on the above) | see (c) |
| (a) option 1, skip a full firing whose transient premise is empty | `perf/induce-empty-premise` | see (a) |
| (b) | not built | needs the cost-model decision above |

Each with its test, the gate and a perf sweep against `main`; results
are reported per branch.
