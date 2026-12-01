# Where incremental view maintenance works, and where it does not

Read from `origin/main` at `853c04c`. Every row of the table in section 2
is pinned by a test; the ones no test pinned before are the probes in
`rust/dialog-repository/src/repository/branch/subscription/audit_tests.rs`,
which assert, step by step, the path each poll took and that the
subscription equals a fresh select. Their output is in the
[journal](journal.md) (entry of 2026-12-01).

Paths below are under `rust/`. `subscription.rs` is
`dialog-repository/src/repository/branch/subscription.rs`; `affected.rs`
and `fixpoint.rs` are under `dialog-query/src/concept/query/`.

## 1. The mechanism

**What a subscription records.** Every evaluation runs against a
`QueryEnv` built `with_demand` (`subscription.rs`, `evaluate`, line 1392).
Each fact scan records the key range its selector covers
(`Demand::record`, line 259, through `QueryEnv::record_demand`,
`session.rs:1060`); each rule-discovery scan records into a second set
as well (`Demand::record_rules`, line 286), and a rule set served from
the rule cache replays the ranges that assembled it
(`Demand::record_rule_ranges`, line 299). The range is what the scan
*would* read, found or not, so an absence is demanded too. A scan that
can read `dialog.branch/tree`, `dialog.branch/edition` or
`dialog.branch/revision` sets the head flag (`selects_head`, line 181).
The cover is the union of all of these, merged into disjoint ranges.

**When a poll is skipped** (`Subscription::poll`, line 806). Nothing
moved (branch head, session overlay sequence, each memory layer's
sequence, each durable layer's head): `Ok(None)`. Otherwise, unless a
durable layer moved or the head moved under a head-dependent cover
(line 850), the poll classifies the change against the cover:

- a tree move is diffed *within the cover*
  (`touched`, line 1039, `differentiate_covered`): subtrees outside it are
  not loaded;
- an overlay or memory-layer move reads the instants minted since the
  pinned sequence and keeps the facts whose three index keys fall in the
  cover (`touched_overlay`, line 1175; `touched_memories`, line 1006;
  `touched_by`, line 515). A ring that no longer reaches the pin
  (`LOG_CAPACITY`, 1024 instants, `ephemeral.rs:65`) is treated as a rule
  change.

`Touched::Nothing` advances the pins and returns `Ok(None)`: the skip.
`Touched::Rules` (a change inside a rule-discovery range) recomputes.
`Touched::Facts` goes to `maintain`.

**What maintenance restricts, and to what** (`maintain`, line 1195).
It finds a set of *head entities* and re-derives each by evaluating the
query restricted to that entity (`Application::restrict`,
`dialog-query/src/query/application.rs:63`), at most `MAINTAIN_WINDOW`
(16) at once (line 1359). The set is:

- for a query that is not a concept query, the changed facts' subjects;
- for a concept query, `affected_entities` (`affected.rs:294`) over the
  concept's resolved rules: an entity-local rule contributes the changed
  subjects of attributes it reads (`reading_attribute`, line 470); any
  other rule contributes the heads a *delta join* finds (`rule_heads`,
  line 500; `sideways_heads`, line 638): the changed fact bound into the
  premise it can match, the remaining premises planned and evaluated
  from those bindings, `?this` projected. The join runs on the side the
  derivation holds: the branch as it is for a fact that became readable,
  and for one that stopped, the pinned revision under the overlay rewound
  to the pinned sequence (`before`, line 981; `rewound`, line 634). A
  negated premise swaps the sides.

Before discovery, a change under an attribute some reachable non-local
rule reads as cardinality one is *widened* to every claim of the cell,
before and after (`elected_attributes`, `affected.rs:101`; `widened`,
`subscription.rs:576`), because which claim is elected can move.

`restrict` returning `Restriction::Unsupported` for any head, or
discovery returning `None` (recursion anywhere reachable,
`affected.rs:329`, or an unplannable sideways join), makes `maintain`
return `Ok(None)` (line 1349) and the poll recomputes.

**What state a subscription holds** (`struct Subscription`, line 398):
the query; the pinned revision, overlay sequence, memory-layer sequences
and durable-layer heads; the `Demand`; the kept rows indexed by entity
(`Kept`, `subscription/kept.rs`); a retained fixpoint answer table for a
recursive concept; the counters. It holds no operator state and no
integrated inputs: no join index, no support counts.

**What `recomputes` counts**: `self.recomputes += 1` (line 894), each
whole evaluation of the query: the first poll and every fallback.
`maintenances` (line 876) counts every poll `maintain` answered,
including a recursive concept's poll that the retained fixpoint answered
by building the fixpoint again from nothing (section 3). So for a
recursive concept `recomputes` under-counts whole evaluations.

## 2. By query shape

"Skipped" is a commit the query read nothing of. "Touched" is a commit
inside the cover. Retraction is a row losing its last derivation.

| shape | skipped when untouched | when touched | retraction | pinned by |
|---|---|---|---|---|
| attribute query (`AttributeQuery`) | yes | restricted to the changed subjects | the subject re-derived to no row | `it_maintains_covered_writes_without_recompute`; `probe_an_attribute_query` |
| concept over stored fields | yes | restricted to the changed subjects (implicit rule is entity-local) | the same | `it_scopes_maintenance_to_touched_entities`; `probe_a_concept_over_stored_fields` |
| concept derived by one rule (entity-local) | yes | restricted to the changed subjects | the same | `it_maintains_derived_concept_subscriptions`; `probe_a_concept_derived_by_one_rule` |
| rule joining two entities | yes; and a change outside what the plan read (an employer whose company has no name yet) is skipped too | restricted to the heads the delta join finds (a company renamed: each of its employees) | head found by joining against the state before; re-derived to no row | `it_maintains_cross_entity_conformance`, `it_retracts_a_row_when_two_supporting_facts_go_together`; `probe_a_rule_joining_two_entities` |
| rule with a negated premise (another entity) | yes | restricted to the heads found by the join on the flipped side | the same | `it_maintains_a_choice_flip` (entity-local); `probe_a_rule_with_a_negated_premise` (cross-entity) |
| rule with a `reduce` | n/a | n/a: a deductive rule with `reduce` is refused at compile, `TypeError::ReduceInOpenRule` (`dialog-query/src/rule.rs:198`) | n/a | `probe_a_rule_with_a_reduce` |
| recursive rule | yes | the retained fixpoint is continued: additions semi-naively (`extend`, `fixpoint.rs:1241`), deletions by DRed (`retract`, line 1402); the kept result is then **diffed whole** (`Kept::replace`, `subscription.rs:1299`) | DRed over-delete and re-derive; **rebuilt from nothing** when a deletion matches two base premises of one rule, or a negated or optional one; counted as a maintenance either way | `it_grows_the_demand_cone_with_recursive_rules`; `probe_a_recursive_rule` (76 rows read for a retraction, 780 for the first poll), `probe_a_recursive_rule_whose_retraction_rebuilds` (818 rows read for a retraction, 857 first) |
| plain rule reading a recursive concept | yes | **recomputed whole**: `affected_entities` returns `None` for any recursion it reaches | recomputed | none before; `probe_a_rule_reading_a_recursive_concept` |
| rules in a stack's `session:` layer | yes | restricted, as the same rule over the branch: a primary commit is diffed, a `session:` write is read from the layer's instants | the same | `it_derives_through_a_rule_in_its_own_layer_on_a_volatile_branch` (delta only); `probe_rules_in_the_session_layer` |
| a rule reading a formula (`math/sum`) | yes | restricted to the changed subjects (a formula premise keeps a rule entity-local) | the same | none before; `probe_a_rule_reading_a_formula` |
| a rule with a range comparison (`>=`) | yes | restricted to the changed subjects | the same | none before; `probe_a_rule_with_a_range_comparison` |
| fold, `Branch::subscribe_fold` | yes | each inner query maintained; only the moved groups folded again, or stepped by a running value | the group's row retracted or stepped | `it_folds_only_the_group_a_change_moves`; `probe_a_fold` |
| fold, `Branch::subscribe(fold)` | yes | **recomputed whole** (`Fold` has no `restrict`) | recomputed | none before; `probe_a_fold` |
| fold ordering by standing (`last`, `top`) under `subscribe_fold` | yes | **the whole fold evaluated afresh** (`afresh`, `subscription/fold.rs:193`, counted in `evaluations`) | the same | `it_maintains_a_sum_per_group_and_evaluates_a_last_afresh` |
| nested fold (a fold's inputs a fold) | yes | the outer fold is a standing fold; its **inner fold is a plain subscription, recomputed whole** | recomputed | none before; `probe_a_nested_fold` |
| `PremiseQuery` | yes | on `main`, **recomputed whole**: `PremiseQuery` has no `restrict` (default `Unsupported`). With `perf/premise-query-maintained` (merged on this branch), restricted to the heads the delta join finds over its premises, when it names its entity and holds no resolver | on `main` recomputed; with the change, as for a rule | `probe_a_premise_query_joining_two_entities`, `probe_a_premise_query_with_a_range_comparison` (both now assert the change); `premise_maintenance_tests.rs` |
| cardinality-one read with a ranking (newest claim of a cell) | yes | restricted to the cell's entity; the cell widened to all its claims | the winner retracted uncovers the claim beneath | `it_updates_an_electing_subscription_on_retractions`; `probe_a_cardinality_one_read_with_a_ranking` |

Two shapes outside the list surfaced while probing. A typed attribute
query, `Query::<A>` (`StaticAttributeQuery`), cannot be subscribed:
`Subscription::poll` needs `Q::Conclusion: Conclusion`, and
`StaticAttributeStatement` does not implement it (a compile error, so no
probe). And every subscription recomputes, whatever its shape, when a
rule-discovery range moves, when a durable layer of its stack moves, when
a head-dependent cover sees the head move, and when a memory ring no
longer reaches its pin (section 1).

## 3. Semi-naive evaluation

**In the recursive fixpoint, yes.** `fixpoint.rs` opens "Semi-naive
fixpoint evaluation for recursive concepts", and `delta_rounds`
(line 906) is the textbook form:

```rust
for delta_index in 0..split.occurrences.len() {
    let delta = table.delta_rows(&ProgramAnalysis::node(
        &split.occurrences[delta_index].predicate,
    ));
    if delta.is_empty() {
        continue;
    }
    derived.extend(
        fire_occurrence(member, split, delta_index, &delta, &totals, env).await?,
    );
}
```

one recursive occurrence reads the last round's delta, its siblings the
running total. A subscription over the recursive concept keeps the
answer table between polls (`Continuation`, line 1777): additions seed
the delta rounds (`extend`), deletions run DRed (`retract`). Both decline
to a rebuild (`evaluate_table`, line 1815) on shapes they do not model:
`extend` on "a negated or optional premise a new fact matches ... or a
non-local nested concept", `retract` when "two or more of a rule's base
premises match any deletion, or a deletion matches a negated or optional
premise".

**In maintenance in general, no.** What maintenance does is DRed with
goal-directed re-derivation, as the module says: "for each touched
entity the retained rows are over-deleted and re-derived by evaluating
the query *restricted to that entity* ... A row with surviving alternate
derivations is simply re-derived, which handles the multi-derivation
retraction case ... exactly, without counting." The change is used
twice: to gate (the cover), and to *find* heads (the delta join in
`affected_entities`, which is a semi-naive step: one premise bound to the
delta, the rest read from the state). It is not used to *compute* the new
rows: each head is evaluated again from its facts, every premise of every
rule on the way, whatever fraction of them the change touched. So the
cost of a maintained poll is (heads found) × (cost of one restricted
evaluation), not the size of the delta.

What it would take to make maintenance delta-driven across the board:
for each rule, the delta rule `Δhead :- Δp_i, p_1..p_{i-1} (new), p_{i+1}..p_n (old)`
per premise, evaluated to rows, not to heads; deletions handled by
support counts or by DRed's re-derivation on the deleted rows only;
negation by the same rule with the sides swapped (affected.rs already
does this for heads); a fold by running values (subscription/fold.rs
already does this for `count`, `sum`, `min`, `max`, `count-distinct`).
The pieces exist in three places, applied to heads, to recursive
components and to folds; they are not one evaluator. Section 4 says what
each gap needs; semi-naive rows instead of heads is the step that would
remove the per-head re-evaluation cost, and it is not needed to close any
of the gaps in the table, which are all *recompute whole* versus *restrict*.

## 4. Each gap, why, and what closes it

**`PremiseQuery`.** `PremiseQuery` implements neither `restrict` nor
`concept`, so `maintain` takes the attribute-query branch (subjects) and
`restrict` answers `Unsupported` for the first one: recompute. Its own
doc says so: "A subscription over it evaluates it again whenever what its
premises read changes: it is never restricted to one entity." It cannot
simply become a rule: it exists to ask formulas and resolvers no rule may
hold (`TypeError::SuppliedInRule`). Closing it needs (a) a `restrict`
that pins the `this` variable and plans the body with it bound, and (b)
the affected-entity discovery run over a body that is not a stored rule.
Part 2 ([premise-query.md](premise-query.md)) does both.

**`Branch::subscribe(fold)` and the nested fold.** `Fold` has no
`restrict`. `subscribe_fold` exists and maintains a fold well; the gap is
that a fold as an inner query of another fold is a plain `Subscription`.
Closing it: let `FoldSubscription` take a standing fold as its inputs (an
inner subscription is anything that reports `Delta`s of rows with
`Application::bindings`), so a nested fold is folds of folds, each
refolding only its moved groups.

**A plain rule reading a recursive concept.** `affected_entities`
returns `None` at the first concept whose bundle has a recursion
(`affected.rs:329`). The recursive concept's own rows are maintained by
its retained fixpoint, but only when it is the subscribed concept. Closing
it: keep a retained fixpoint per recursive concept the cone reaches, and
use the rows it reports moved as that concept's affected heads (both
sides), so discovery continues above it as it does above a non-recursive
target.

**Recursion with retraction.** Retraction is DRed over the answer
table: suspects found by pattern-matching the deleted fact into the
retained table, removed, re-derived bottom-up, then delta rounds
(`retract`). It declines to a rebuild on a deletion two base premises of
one rule match, or one under negation or optional; and the rebuild is
counted as a maintenance (`probe_a_recursive_rule_whose_retraction_rebuilds`:
818 rows read where the continued case reads 76). After either, the
subscription diffs the whole result (`Kept::replace`), so a recursive
view of n rows costs at least n in memory per poll. Closing: count a
rebuild as a recompute so the counters tell the truth; for two matched
base premises, run the over-delete once per matched position (the
standard multi-delta DRed); return the table's own delta to the
subscription instead of the total.

**Standing-ordered folds (`last`, `top`).** The kept rows carry no
standing, so the fold is evaluated afresh. Closing: keep the standing on
the kept input rows (the `Match` has it) and order within the moved group.

**Retraction through a join, today.** The maintained shapes use
re-derivation, not support counting: a head found on the side the lost
derivation held is re-derived whole, and a surviving derivation simply
re-derives it (the module docs quoted in section 3). Retraction of two
supporting facts in one commit is handled by joining each against the
state before (#708, `it_retracts_a_row_when_two_supporting_facts_go_together`).

**Negation, today.** An entity-local negated attribute contributes the
changed subject; a cross-entity one binds the changed fact into the
negated premise and joins on the opposite side (`Side::derivation`),
which `probe_a_rule_with_a_negated_premise` shows maintained both ways.
A negated concept premise takes the target's affected heads with the
sides swapped.

**Aggregation, today.** No deductive rule aggregates (`ReduceInOpenRule`).
`affected_entities` still carries a comment about "a reducing rule"
(near line 333) that no rule can now reach. Aggregation is a `Fold`, and
under `subscribe_fold` it is maintained per group, by running value where
the aggregator has one.

**The indexes a delta join reads.** The durable tree holds every fact
under its entity, attribute and value keys (`fact_index_keys`), and a
sideways join is an ordinary plan over the `QueryEnv`, so each bound
premise is a range read of the matching index: the delta join *is* an
indexed join on the durable tree, and the cover-scoped diff never loads
subtrees outside the cover. In-memory layers (the session overlay, a
stack's memory layers including `session:`) hold the same three keys in
one ordered map (`Facts`, `ephemeral.rs:247`, "Every held fact under each
of its three index keys"), and a read is a range scan of it
(`scan_within`, line 329, `self.map.range(range.start(), range.end())`),
after a per-attribute count answers a read of an attribute the layer
holds none of without building the range. So they are indexed, not
scanned; each read does collect its rows into a `Vec<Fact>` and wrap them
in a stream (`session.rs:1527`), which a frame-budget profile should
expect to see.

## 5. Ordering

By how often a UI view takes the shape, then by what a commit costs it
today:

1. **`PremiseQuery`** — the only way to ask `notation/read` and
   `notation/analyze`, so any editor view over parsed text; a whole
   evaluation per touched commit, so O(view) per keystroke. Smallest
   change of the list (Part 2).
2. **Nested folds and `subscribe(fold)`** — a count per group per
   project is ordinary dashboard material; the inner fold is O(inputs)
   per touched commit. Moderate change: a standing fold as an inner
   subscription.
3. **A rule over a recursive concept** — trees and outlines (a
   document's sections, a task's subtasks) read through a closure; whole
   recompute of the reading rule and the fixpoint. Larger change: a
   retained fixpoint per reached component.
4. **Recursive views themselves** — maintained, but O(result) per poll
   in memory and an invisible rebuild on some deletions. Moderate: return
   the table's delta; multi-position DRed.
5. **`last`/`top` folds** — "most recent activity" views; whole fold per
   touched commit. Small to moderate.
6. **Wide fan-out** (one rename touching many heads) — maintained, but
   one restricted evaluation per head, 16 at a time. This is the
   semi-naive-rows change of section 3; it costs the most and only pays
   where fan-out is large. Part 3 measures the per-head cost that decides it.
