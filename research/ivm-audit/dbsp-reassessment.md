# DBSP, reassessed

Written on `research/dbsp-reassessment`, cut from `research/ivm-audit` at
`bb1f263`. Paths are under `rust/` unless they start with `research/` or
`notes/`. `subscription.rs` is
`dialog-repository/src/repository/branch/subscription.rs`; `affected.rs`
and `fixpoint.rs` are under `dialog-query/src/concept/query/`; `fold.rs`
is `dialog-repository/src/repository/branch/subscription/fold.rs` on
`origin/main` (`c3bfbff`). Nothing here was newly measured: every number
comes from a probe, a perf baseline or `frame-budget.md`, cited where used.

## Summary and recommendation

**The engine is not plain flawed, and the measurements say so.** A
single-fact change to a 1,000-row view reaches its delta in 36 µs (stored
field, `session:` layer) to 984 µs (two-entity join, durable branch)
median, 3.1 ms at worst p99 (`frame-budget.md`, Results). Every shape
measured clears 60 FPS. What fails the bar is a set of specific shapes, and
the frame budget shows the costs that dominate are not the evaluation
strategy: half of a durable change is the commit (mint and signature), three
quarters of a durable poll is the cover-scoped tree diff, and a `session:`
poll is fixed per-poll machinery, 38 to 43% of it allocation
(`frame-budget.md`, "Where the instructions go"). A DBSP circuit removes
none of those three.

**The one shape measured to miss the frame by a wide margin is a window
whose bound is a fact.** `window-joined` (`dialog-perf/src/scenario/window.rs`,
`joined`) moves a 50-row window over 30,000 messages and reads 240,410 rows
and 3.88 G instructions per move (`perf/baseline/window-joined.json`); at
the frame budget's rate of roughly 5 to 6 thousand instructions per µs that
is on the order of 700 ms (an estimate from instruction counts, not timed).
DBSP's answer to that shape is to hold the whole list indexed in operator
state. This engine's store already is that index; the gap is that the
planner cannot push a bound held in a fact into the scan's range.

**The engine is already the hybrid the maintainer describes**, minus one
step. The first poll hydrates top-down while recording the ranges it reads
(`Subscription::evaluate`, `Demand::record`); a change is filtered to those
ranges (`touched`, `touched_by`); a delta join finds the rows it moves
(`affected_entities`, `rule_heads`, `sideways_heads`) against the state
before and after. Where it departs from a circuit is that it finds *heads*
and re-derives each head whole (`maintain`, `Application::restrict`), not
*rows*. And it already holds DBSP-style operator state exactly where DBSP
needs it most: a standing fold keeps every input row's bindings by group
plus running values (`FoldSubscription`, `fold.rs` module docs), and a
recursive concept keeps its whole answer table (`Continuation`,
`fixpoint.rs`). The premise "no operator state per query" is not true of
folds and recursion today.

**Recommendation: stay, close the listed gaps, and take DBSP's algebra as
the specification and test oracle for each operator's delta, not as the
architecture.** Concretely, in order: (1) narrow a scan by a bound bound
from a fact (closes `window-joined`); (2) hand a commit's instructions to
its subscriptions instead of diffing the tree; (3) keep a prepared
environment and per-head plan on the subscription; (4) derive rows, not
heads, for joins, only if the fan-out measurement below shows per-head
re-derivation over budget; (5) for recursion, return the table's delta,
run DRed per matched position, and continue a retained fixpoint under a
reading rule. A full DBSP rewrite closes recursion-with-retraction and
fan-out by construction, and loses demand-driven reads of a partial
replica, which is the property the store is built around.

**What would change it:** evidence that tonk's working set is in practice
fully local and small (then DBSP's "state is the size of the inputs" costs
nothing the replica does not already hold), or a fan-out or recursion
measurement over budget that rows-not-heads and multi-position DRed cannot
bring under it. Three measurements decide it (section 5); none has been
taken.

## 1. What DBSP gives that this engine lacks, per gap

DBSP facts below are from the paper (Budiu et al., *DBSP: Automatic
Incremental View Maintenance for Rich Query Languages*, VLDB 2023,
arXiv 2203.16684, read in HTML through section 6.1) unless marked Feldera.

- **Incremental join, rows not heads.** DBSP: Theorem 3.4,
  `(a×b)^Δ = Δa×Δb + z⁻¹(I(a))×Δb + Δa×z⁻¹(I(b))`, so the output delta is
  computed from the input delta and the integrated inputs, and the join
  "contains ... two [integrations] from the join" (section 4.4); space
  O(|R|) (section 4.5). This engine computes the same three terms to find
  heads (`affected.rs`, `rule_heads`; the before and after sides,
  `subscription.rs`, `before`, `rewound`), then evaluates each head again
  from its facts (`maintain`, 16 at a time, `MAINTAIN_WINDOW`). Cost is
  heads × one restricted evaluation (`audit.md` section 3). **DBSP closes
  this by construction.** Whether it matters is the fan-out measurement
  (section 5): the frame budget's join touches one head.
- **Multiple derivations and retraction.** DBSP: Z-set weights and
  incremental `distinct` (Proposition 4.7), which needs the integrated
  relation. This engine: over-delete and re-derive per head, no counts
  (`audit.md` section 3, quoting the module docs). Both exact. **Not a gap.**
- **Negation.** DBSP: antijoin from join and `distinct`, so the same
  integrated state. This engine: the sides swapped in the delta join
  (`Side::derivation`, `probe_a_rule_with_a_negated_premise`). **Not a gap.**
- **Aggregates and folds.** DBSP: linear operators store nothing (section
  4.5, Theorem 3.3), so `count` and `sum` are free; what DBSP stores for
  `min`/`max` was not found in what was read (**not verified**). This
  engine: `FoldSubscription` keeps input bindings per group and running
  values for `count`, `count-distinct`, `sum`, `min`, `max`
  (`fold.rs`, `step`, `build`). Gap left: a fold ordering by standing
  (`last`, `top`) is evaluated afresh (`fold.rs` module docs, `afresh`).
  DBSP would keep an ordered trace per group; so would the fix `audit.md`
  section 4 names (keep the standing on kept rows). **Closed by either; the
  fix is local.**
- **Nested folds.** Closed on `main` by #916 (`Standing`,
  `subscribe_nested_fold`, `c3bfbff`): each level a standing fold, no level
  evaluated whole. Left: a change below an outer row is reported as that
  outer row retracted and asserted whole; `origin/feat/nested-fold-levels`
  (`c0d5c7b`, `fold/levels.rs`, WIP) reports it at its level. DBSP would
  flatten the nesting into relations and leave the reassembly to the UI.
  **Not a DBSP gap**; it is an output format question, and the per-level
  form is what Zero does (section 2).
- **Recursion with retraction.** DBSP: nested circuits, incremental
  recursion "preserves the stream of changes to recursive relations
  produced by the iterative fixed point computation, and adjusts this
  stream" (section 6), over Z-sets, so a deletion is a negative weight.
  Whether that holds for every non-monotone shape was not read in detail
  (**not verified** beyond sections 5 and 6.1). This engine: semi-naive
  `extend` and DRed `retract`, which decline to a rebuild when two base
  premises of one rule match a deletion, or a negated or optional premise
  does (`fixpoint.rs`, `retract`, `extend`); the rebuild reads 818 rows
  where the continued retraction reads 76
  (`probe_a_recursive_rule_whose_retraction_rebuilds`); the kept result is
  then diffed whole (`Kept::replace` via `self.results.replace`,
  `subscription.rs`, `maintain`). **DBSP closes this by construction**,
  at the cost of per-iteration traces held across steps.
- **A plain rule reading a recursive concept.** Recomputed whole
  (`affected_entities` returns `None` at recursion, `affected.rs`;
  `probe_a_rule_reading_a_recursive_concept`). A DBSP circuit composes the
  recursive subcircuit with the rest. **Closed by construction**; the local
  fix is a retained fixpoint per reached component feeding its row delta
  into discovery (`audit.md` section 4).
- **Windows.** DBSP and Feldera have no demand: magic sets, parameterized
  views and point lookups were not found in the paper or the Feldera docs
  read; ad-hoc queries "are evaluated in batch mode using Apache Datafusion"
  (docs.feldera.com). A window over a fact-held bound is a join of the
  bound with the whole list, so the list sits in an integrated trace; a
  move is then cheap. **DBSP closes the per-move read cost by holding the
  list**. Here the list is already held, indexed, in the store; the missing
  piece is the planner passing the bound into the selector's range. The
  constant-bound case is addressed on `origin/sapling` (`89939b4` bound a
  scan by an attribute range, `2511754` narrow a keyed collection by a
  comparison on its key, `88f67a7` and `4bb71eb` one evaluation per entry,
  `03c02ee` bind a changed entry, `ae310ae`/`06b8fff`/`49a8543` reverse
  scans); the fact-held bound is not.
- **Demand.** DBSP maintains whole relations; Feldera's bootstrapping of a
  new view reads "existing pipeline state", and "Materializing all tables
  in the program ... ensures that the pipeline can be bootstrapped"
  (docs.feldera.com/pipelines/modifying, an Enterprise feature). This
  engine reads only demanded ranges, lazily, of a store it does not hold
  (`notes/incremental-subscriptions.md`, "Replication model"). **DBSP does
  not close this; it removes it.** One qualification: recursion here is
  not demand-driven either. `fixpoint.rs` computes "the component's full
  fixpoint and joins the caller's bindings against the result afterwards"
  (module docs, "Goal-directed (magic-set) filtering ... is future work").

Not closed by DBSP either way: the durable commit (2.2 to 2.4 M
instructions per one-fact commit), the tree diff that finds a commit's
facts (1.6 to 1.8 M), and per-poll environment, demand recording and
allocation (`frame-budget.md`, top three costs). A circuit needs a change
stream as input; producing it is cost 2, and stepping a circuit has a fixed
cost of its own that has not been measured for anything comparable here.

## 2. What this engine has that DBSP would cost

- **Demand-driven reads of a partial, content-addressed replica.** Every
  scan reads a key range of a lazily loaded tree (`Demand::record`;
  `differentiate_covered` loads no subtree outside the cover,
  `subscription.rs`, `touched`). A DBSP join's state is O(|R|) of each
  input (section 4.5): to stand, it must hold every `person/employer` and
  every `company/name`, not the ones a view shows. On a partial replica
  that is the replication the design avoids
  (`notes/incremental-subscriptions.md`, "Approach").
- **No join state per query.** A join's "integrated input" here is the
  store's three indexes (`fact_index_keys`; in memory `Facts`,
  `ephemeral.rs`), shared by every subscription. DBSP's integrators exist
  because a circuit has no index to probe; this engine has one. Per
  subscription it keeps the kept rows (`Kept`, `subscription/kept.rs`), the
  cover, and, for folds and recursion only, operator state (section
  summary). Memory per subscription has not been measured for any shape.
- **Recursion with retraction, already.** Semi-naive plus DRed with
  declines (`fixpoint.rs`), sound by falling back. Weaker than DBSP in cost
  on the declining shapes, equal in answers (every probe equals a fresh
  select, `audit_tests.rs`).
- **Self-correction.** Re-derivation from the store cannot drift; a missed
  delta (the ring no longer reaching the pin, `LOG_CAPACITY`) is detected
  and recomputed (`audit.md` section 1). A circuit's integrated state that
  misses a delta is wrong until rebuilt; with a partial replica and
  merges from peers (`Tree::integrate`) the stream of changes is not a
  single ordered log, which DBSP assumes. Whether a merge can be turned
  into an exact Z-set delta for a circuit was not examined (**not
  verified**; the cover-scoped diff of two roots does produce one,
  `dialog-search-tree` `differentiate`).

Prior art, as it bears on this. **Zero** (verified against
`rocicorp/mono` `packages/zql/src/ivm`: `operator.ts`, `join.ts`,
`take.ts`, and zero.rocicorp.dev/docs/queries): operators `fetch` to
hydrate and `push` changes; a join indexes the parent side only and
fetches children `{constraint}`-ed; changes are `ADD`, `REMOVE`, `CHILD`,
`EDIT` with no weights; output is hierarchical with child changes nested
in the parent; the client holds "the union of all active queries'
results"; `take` keeps `{size, bound}` per partition and refills after a
removal by fetching past the bound. It is the closest system to this
engine: demand-driven, store-as-index, no integrated inputs, a window as
a bound plus a fetch. It publishes no latency numbers. **datalogui**
(datalogui.dev; `github.com/datalogui/datalog`, last commit June 2022):
in-memory sorted relations, counts per datum for retraction, a `.view()`
with `recentData()`, React `useQuery`; `take`/`drop` filter a fully sorted
array; no demand; no published numbers. It is not what this engine should
have aimed for: it materializes everything and is unmaintained.
**rs-rhizome, PomoLogic/PomoRA/PomoDB**: as the coordinator summarised
them (textbook semi-naive, incremental for one non-recursive stratum, no
retraction; specs intending differential dataflow with retraction
unspecified); **not verified here**, and nothing below relies on them.

## 3. The maintainer's hybrid, assessed

"Hydrate a circuit with top-down evaluation, then feed deltas within the
demanded ranges into the circuit." Current `maintain`, step for step:

| hybrid step | today | where |
|---|---|---|
| hydrate top-down | first poll evaluates with demand recording | `Subscription::evaluate`, `QueryEnv::with_demand` |
| deltas within demanded ranges | change filtered to the cover; tree diff within the cover | `touched`, `touched_by`, `differentiate_covered` |
| delta through each operator | delta join per premise, bound to the changed fact, on the side the derivation held | `affected_entities`, `rule_heads`, `sideways_heads`, `before` |
| operator emits row delta | **no**: emits heads; each head re-derived whole, rows diffed per entity | `maintain`, `Kept::rederive` |
| operator state | none for joins (store indexes); input rows and running values for folds; answer table for recursion | `FoldSubscription`, `Continuation` |

So the hybrid is one change away for joins: evaluate the delta rule to
rows (`Δhead :- Δp_i, p_<i new, p_>i old`) instead of projecting `?this`.
What that adds and costs, per shape:

- **Joins.** Gains: the restricted re-evaluation per head disappears
  (re-derivation is 219 K of 686 K instructions for the `session:` join,
  `frame-budget.md`), and cost follows the delta's fan-out, not heads ×
  body. Needs: either a weight per kept row (to retract a row only when its
  last derivation goes; 8 bytes a row, but exact only if hydration counts
  derivations instead of deduplicating) or DRed on the deleted rows only.
  Operator state: none needed, the store answers the other side. The
  gain is unmeasured for fan-out above one (section 5).
- **Negation.** Same delta rule with sides swapped, already done for heads
  (`Side::derivation`). No new state.
- **Aggregates and folds.** Already hybrid: inner subscriptions feed row
  deltas into per-group state (`fold.rs`). `last`/`top` need the standing
  kept with the input rows and an ordered structure per group, O(group).
- **Nested folds.** Already level by level (#916); per-level deltas are on
  `feat/nested-fold-levels`. No circuit needed.
- **Recursion.** The answer table is the operator state, O(component).
  A DBSP nested circuit would add per-iteration traces to handle every
  deletion shape without a rebuild; the cheaper step is DRed per matched
  position and returning the table's delta (`audit.md` section 4). A
  demand-restricted (magic) fixpoint is what neither has.
- **Windows.** A circuit would hold the list; the hybrid's honest form is
  Zero's `take`: a bound plus a range fetch, the store as the index. That
  needs the planner to bind the window's bound before the scan and push it
  into the selector (`dialog-corpus` `selector_range` already applies
  value and attribute bounds, `apply_prefix_bounds`). No operator state.

In code: rows-not-heads for joins touches `affected.rs` (1,305 lines of
discovery today) and `maintain`; a general circuit with integrators
would be a second evaluator beside the planner and `fixpoint.rs`, which is
what `notes/incremental-subscriptions.md` rejected.

## 4. Decision matrix

Shapes in `frame-budget.md` are the stored field and the two-entity join;
"unmeasured" means no frame-budget number exists for that shape.

| criterion | stay, close the gaps | hybrid for specific operators (rows for joins, ordered state for `last`/`top`, multi-position DRed) | full DBSP rewrite |
|---|---|---|---|
| 60 FPS, measured shapes | met today (≤ 3.1 ms p99 at 1,000 rows) | met; join poll lower by up to the re-derivation share (unmeasured) | unknown; the commit and change-finding costs remain, circuit step cost unmeasured |
| 60 FPS, window as a fact | met once the bound is pushed into the scan (expected ~ window-sized read; unmeasured) | same | met by holding the list in a trace |
| 60 FPS, fan-out, recursion retraction | unmeasured; risk at large fan-out and declining DRed | addresses both | addresses both by construction |
| memory per standing query | kept rows + cover; folds: input rows; recursion: component table (unmeasured) | + a weight per kept row; + ordered rows per `last`/`top` group | integrated inputs of every join, distinct and aggregate: O(inputs), whole relations |
| partial replica | yes, reads demanded ranges lazily | yes | no, without a demand transform, which is this engine |
| soundness risk | low: re-derivation self-corrects, probes pin each shape | moderate: weights can drift; keep re-derivation as the fallback and the probes as oracle | high: new evaluator, merge-to-Z-set translation unexamined |
| work | gaps are local: planner bound passing, commit hand-off, prepared environment, DRed positions | the above plus a delta-rule evaluator to rows in `affected.rs` | a new evaluator, storage of traces, rewrite of `subscription.rs` (6,098 lines) and the fold and fixpoint layers |
| thrown away | nothing | head discovery becomes row derivation; the rest stays | demand recording, the cover, head discovery, re-derivation, `fixpoint.rs`'s continuation; the planner survives only for ad-hoc queries |

## 5. Recommendation, what would change it, what to measure

Stay, and close in this order: the fact-held bound (the only shape known to
miss the frame, by about 40×), the commit hand-off and the prepared
environment (the costs the frame budget found dominant for every shape),
then rows-not-heads and multi-position DRed if and only if the measurements
below put them over budget. Use DBSP's operator equations as the
specification of each delta and its Z-set reasoning to argue soundness, as
`notes/incremental-subscriptions.md` already proposed.

Evidence that would move it toward DBSP: (a) tonk's spaces are fully
replicated and fit in memory in practice, so demand saves nothing at view
time; (b) per-head re-derivation dominates at realistic fan-outs and rows
derivation cannot be retrofitted into the planner's evaluation; (c) DRed
declines on the deletions tonk views actually make (outlines, trees), so
recursive views rebuild routinely.

A remark on the bar. "Competing with Solid and Svelte" compares a
reactive store update (a write and a notification, no join, no
persistence) with a query engine over a persistent store; the two are not
the same work. The bar that can be tested is the one `frame-budget.md`
uses: change to delta, per open view and for all views a change touches,
inside what a frame leaves after layout and paint. That second clause,
many views, has not been measured.

The measurements that would decide it, none yet taken:

1. **Fan-out.** One fact moving N heads (a company renamed with N = 10,
   100, 1,000 employees in view), `session:` and durable, release build,
   p50 and p99, with the callgrind split between discovery and
   re-derivation. Decides rows-not-heads: if 1,000 heads stays under
   about 4 ms p99, leave it.
2. **Many views, one change.** K open subscriptions (K = 10, 50, 200, as a
   tonk screen holds them) over one branch and one single-fact change that
   touches one of them: total poll time. Each subscription computes its own
   cover diff today (`Subscription::touched` per instance); this is where a
   shared change hand-off, or a shared circuit, earns its keep.
3. **Window and recursion against the frame.** `window-joined` timed in
   wall clock at 1,000, 10,000 and 30,000 messages before and after the
   bound is pushed into the scan; and a 1,000-node outline (recursive
   concept, depth about 10) with an edge added, an edge removed and a
   removal DRed declines, poll time and the retained table's bytes. With
   it, bytes held per subscription for each shape, which no document
   reports today.
