# Aggregation: the `reduce` clause

Aggregation lives on deductive rules as a third clause beside `when` and
`unless`. The head stays an ordinary concept, so aggregate results compose —
any rule or query consumes a reducing rule's concept like any other. The
design goal, kept from the start: malformed aggregation is *unwriteable*
wherever structurally possible, with exactly one narrow analyzer check as the
residue of name-based head↔body binding.

## Shape

```yaml
deduce: DeptTotal
  dept:  entity
  total: uint
when:
  - Employee(?e, dept: ?dept, salary: ?salary)
reduce:
  total: sum(?salary)
```

Semantics, as a pipeline:

1. Evaluate `when` / `unless` exactly as today → rows (`Match` stream).
2. Group rows by the bindings of the **non-reduced head fields** (`dept`).
3. Per group, compute each `reduce` entry's fold over its input variable.
4. Emit one head row per group: grouping fields from the group key, reduced
   fields from the folds.

## Why the classic hazard cannot be written

The classic Datalog formulation `total(?dept, sum(?salary)) :- ...` defines
the grouping set as "head variables minus aggregated variables". Writing a
variable in both roles makes that definition self-contradictory (the variable
must be both excluded and included), so such systems must detect and reject.

Here, roles attach to **fields, not variables**:

- `reduce` is a name-keyed map over head fields. A field is aggregated iff it
  is a key in `reduce`; a `BTreeMap` key cannot be present and absent, so "a
  field both grouped and reduced" is unrepresentable.
- The grouping set is **derived** — the head fields not in `reduce` — never
  declared, so it cannot be declared inconsistently.
- The head is a plain `ConceptDescriptor`; there is no head slot an aggregate
  expression could occupy.
- A *variable* carries no role. It may feed a grouping field, a fold, or both.
  Feeding both is well-defined, not ambiguous: grouping happens first, so
  within a group both reads of the column agree (group by `?salary` and
  `sum(?salary)` yields the salary, as Datomic's legal
  `[:find ?salary (sum ?salary)]` does, whose head names nothing that tells
  two people apart). The classic contradiction was a statement
  about variables in a variable-defined grouping set; that sentence cannot be
  formed when the grouping set is made of fields.

The one representable error, and the single analyzer check this design needs:
a body variable named the same as a *reduced* field (body binds `?total`
while `reduce` defines `total`) — two definitions for one field. This is
inherently cross-clause and name-based (head↔body binding in this codebase is
name coincidence), so it cannot be a construction-time property. It is always
authored confusion, so it is a **hard error**, sibling of
`RequiredHeadFromOptional` in the analyzer. Optional cosmetic lint (later,
`DeadOptionality` tier): a variable feeding both a grouping field and a fold.

## Settled semantics

- **A fold is over the distinct combinations of what the head names**, as in
  Datomic (#1716, the maintainer, 2026-12-27): the head's variables, those
  inside its folds included. What else the body reads repeats nothing, by a
  blank or by a name, so a value a peer writes into such a relation moves no
  count. `count` alone in a head is `count-distinct`. A
  `query::Fold` built in Rust is over what its two queries select: one that
  selects the person sums the salaries of two people paid the same, one that
  selects the salary alone sums it once. `Reduce` by itself folds the rows it
  is given, unless `Reduce::over` names what tells them apart. A word of the
  notation for that, `:with`, is #1986.
- **Absent rows are skipped**, SQL-NULL-style: folds consume only `Present`
  bindings. Coalesce first for other behavior.
- **Empty groups do not exist** (groups arise from rows), but a group's fold
  inputs may all be Absent. The algebra decides the output type:
  - `count`, `sum` have identities (0) → output always present; reduced field
    may be required.
  - `min`, `max`, `avg` have no identity → over an optional input the output
    type admits `Nothing`, so the head field must be declared optional —
    enforced by the **existing** `RequiredHeadFromOptional` check. No new
    rule.
- **`min`/`max` require comparable types** (the range-predicate comparable
  set); `sum`/`avg` require numeric. Violations are construction-time errors
  on the reduce entry, checked against the head field's declared type at
  descriptor construction and against the body-inferred input type in the
  analyzer's typing pass.
- **`sum` accumulates in `i128`**, returns the narrowest fitting `Value`,
  errors loudly past representability. Datomic-style arbitrary-precision
  widening awaits a big-integer `Value` variant — a format decision tracked
  in bead dialog-db-65 (lexicographic encoding side; bijou is 128-bit-capped
  and zigzag-signed, so an arbitrary-precision order-preserving encoding
  would be bijou-inspired, not bijou). `avg` returns Float.
- **Phase-1 aggregators**: `count`, `count-distinct`, `sum`, `min`, `max`,
  `avg`. `median`/`variance`/`stddev` addable behind the same enum;
  `rand`/`sample` permanently excluded (nondeterministic in a convergent
  system).
- **Grouping keys** are compared by dag-cbor bytes of the group values (the
  fixpoint `AnswerTable` precedent; `Value` has no `Ord`).

## Selective and computing aggregators

> A deductive rule an author writes takes no `reduce`
> (`ReduceInOpenRule`): where a computed value belongs is not settled.
> What this section says of a fold in a head holds for the picking
> folds a concept field's `pick` runs.

An aggregator is *selective* when its result is always one of its
inputs: as an operation, `x ⊕ y ∈ {x, y}`, which makes it idempotent
too. `min`, `max` and `last` are selective. `count`, `count-distinct`,
`sum` and `avg` are *computing* aggregators: they produce a value none
of their inputs holds. InfluxDB draws the same line between its
selector and aggregate functions. The selective three share the order
a cardinality-one read elects a cell's
claims by (`Cardinality::newer`): `last` by the standing of the fact
each input was bound from, `min` and `max` by value, then by standing.
A cell is one group among many: `last` in a head is a cardinality-one
read over any group a body can name.

Under `last` a folded value competes with a stored claim of the head's
relation as any derived value does. A chosen value stands as the newest
fact of the row it was chosen from, and a computed one as the newest fact
of the rows it was computed from, so a claim stored before a later input
gives way to the fold (#1852). An input taken back leaves no fact to stand
as: the fold of what is left is no newer for it.

A fold reads every row of a group, so a caller's bindings never
restrict the rows within one: they join against the folded rows. A
constant the query names for a grouping field (the entity, or a head
field not reduced) restricts which groups are folded and nothing else,
so the body is evaluated with it bound, and a read naming one entity
reads one group. A grouping field bound by an earlier premise of the
caller is still joined against every group's fold.

## Selective aggregators on concept fields

A ranked read of a relation is not a fold a rule concludes into a
relation of its own. It is how a concept field reads its relation: the
field's `pick` names a selective aggregator, which chooses one claim of
each entity's cell. The attribute says what a write does, the pick what
a read returns, and the field's cardinality follows from its pick
unless it is written (`last` is one, every other pick many).

```json
{ "with": { "status": {
  "the": "account/status",
  "as": ["suspended", "active", "registered"],
  "pick": "min"
} } }
```

| pick | reads |
|------|-------|
| `last`  | the newest claim |
| `max`   | the greatest value, then the newest; over a listed `as`, the value listed last |
| `min`   | the least value, then the newest; over a listed `as`, the value listed first |
| `top`   | deprecated: the value listed first in the attribute's `as`, then the newest |

A listed `as` is a scale written least first, `[low, medium, high]`, so
`max` and `min` over it rank by the listing, not by the values' own
order, and take a listing of any type. `top` is deprecated and goes in
the next version: it reads the first listed value present, which is
`min` over the same list, and a list written least first is read with
`max`. A value the listing does not hold loses to every listed one under
all three. Every one is a total order, ties falling to standing and
then to the value's hash, so every replica holding the same claims
reads the same one. A read compares every claim of the cell: none
stops at a listing's first or last value.

Why a field and not a rule. A rule concluding the ranked value into a
relation of its own made that value compete with the relation's stored
claims: a status written by hand beat the fold until a newer state
arrived, and nothing written through the concept reached the states the
fold read. A field with a selective aggregator reads the one relation the claims live
in, and a write through the field adds to that relation, so there is
nothing to compete with. The ordering is the type's, so a comparison a
rule body makes and the election agree.

A ranking aggregator (`max`, `min`, `top`) reads a cardinality-many attribute: under one a write
succeeds the newest claim, and the cell keeps nothing else to rank.
Writing a lesser state adds a claim and changes nothing read;
un-suspending is retracting `suspended`.

Evaluation. A field over stored claims elects in the scan itself
(`AttributeQueryOnly` with a `Ranking`), comparing values and falling
back on the cardinality-one election, so it costs what a
cardinality-one read costs. A field over a relation some rule derives
is read by the concept's selecting rule, which folds the relation's
stored and derived claims with the aggregator. That fold reads the whole
relation unless the query names the entity, and like every fold it is
an aggregating edge: a concept whose aggregating field closes a cycle
through the relation it reads is set aside.

Selective aggregators in a cycle. A selective aggregator is a lattice join, but that does not
make every use of its result safe inside a recursion. The join only
rises while claims are added; a test on the elected value is safe inside
the cycle when it is upward-closed (`status ≥ active`, or equality to
the bounded top), and not otherwise (`status = active`, `status ≠
suspended`). Retraction lowers the join, but between evaluations, not
within one. The engine does not distinguish upward-closed tests yet:
cardinality-one reads that a rule decides on are set aside
(`Absence::Decided`), and an aggregating field over a derived relation is
an aggregating edge. Convergence across replicas does not depend on
this: a deterministic read of a merged set of claims converges whatever
it is.

## Stratification

A reducing rule's folds read complete relations, so every positive concept
premise of a reducing rule contributes an **aggregating edge** to the
program dependency graph (`session/dependencies.rs`): a third `Polarity`
treated like negation — an aggregating edge inside its own SCC is
`AggregationThroughRecursion`, exact sibling of `NegationThroughRecursion`,
same Apt-Blair-Walker/SCC machinery. Registration stays unconditional
(replica convergence); validity is checked at acquire, as for negation.

Future refinement, deliberately out of scope: `min`/`max` are monotone
lattice joins and could in principle pass through recursion (Flix-style
least-fixpoint semantics) where every use of their result is
upward-closed; their aggregating edges could later be downgraded (see
Selective aggregators on concept fields).
`sum`/`count`/`avg` stratify regardless (not idempotent).

## Composition and storage

A reducing rule deduces an ordinary concept — other rules and queries consume
it with no special machinery. Rules are stored under the reserved
`dialog.rule/*` namespace via the privileged install rail; reducing rules add
a `reduce` block to the same content-addressed descriptor
(`{ deduce, when, unless, reduce }`). Ad-hoc aggregation queries are reducing
rules over an anonymous head; no separate find-spec notation exists.

## Milestones (beads dialog-db-60..64)

- **A1** — core group-by fold: pure module over an `impl Selection` given
  (grouping field names, reduce entries); dag-cbor group keys; absent-skip;
  property tests over synthetic `Match` streams (grouping correctness,
  absent policy, overflow, determinism across row order).
- **A2** — typing: aggregator input/output types, identity-vs-no-identity
  optionality propagation, construction-time checks on reduce entries.
- **A3** — the `reduce` clause on `DeductiveRuleDescriptor` + evaluation
  wiring (group by non-reduced head fields, fold, emit) + the reduced-field
  name-collision hard error + notation round-trip.
- **A4** — stratification: aggregating `Polarity`,
  `AggregationThroughRecursion`, tests mirroring the negation violations.
- **A5 (later)** — incremental maintenance under subscriptions
  (recompute-per-poll is correct first); materialized-aggregate performance.

## Test coverage matrix (acceptance for A3/A4; do not ship without)

Engine-level (A1, landed): grouping correctness, absent-as-input and
absent-as-group-key, identities vs Absent outputs, overflow, distinct-by-
bytes, permutation determinism, compare-machinery ordering, empty stream,
global group. Typing (A2): per-aggregator input rejection, output algebra,
optionality propagation both directions.

Rule-level (A3):
- The name-collision hard error (body variable named as a reduced field).
- The grouped-and-folded variable case is WELL-DEFINED, pinned: a head field
  and a fold fed by the same variable yields key x count / identity
  semantics, not an error.
- Optional-input min/max/avg forces an optional head field via the existing
  RequiredHeadFromOptional — pinned both ways (required head + optional
  input rejected; optional head accepted and yields Absent on all-absent
  groups).
- Descriptor round-trip: a reducing rule serializes/deserializes through the
  formal notation and through dialog.rule/* storage (privileged install
  rail), and the discovery scan hydrates the reduce block intact.
- Composition: a plain rule consuming a reducing rule's concept; a reducing
  rule over another reducing rule's concept (two strata); results correct.
- Overlay rules: an uncommitted reducing rule staged on a transaction
  resolves in pending-view queries.

Subscription lifecycle (A3 acceptance, using recompute-per-poll):
- Subscribe over a reducing rule's concept; assert facts -> poll delta shows
  the old aggregate row retracted and the new one asserted.
- Retract contributing facts -> aggregate updates; retracting a group's last
  row -> the group's row disappears from the subscription.
- Optional-input min/max group transitioning between present and Absent
  output across polls.
- A subscription over a CONSUMER of the reducing concept (composition depth
  2) also updates on base-fact changes.

Stratification (A4):
- Reducing rule in its own SCC -> AggregationThroughRecursion, mirroring
  every NegationThroughRecursion test shape.
- Aggregation over a recursive-but-lower-stratum concept: fixpoint completes
  first, fold sees the full relation — pinned with a recursive ancestor-
  style fixture.
- Combined negation + aggregation strata in one program.

Cross-cutting: all tests #[dialog_common::test] (native + wasm dedicated
worker); rule-level determinism across insertion orders of base facts.
