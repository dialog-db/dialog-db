# A relation's key: head constants that discriminate

Status: Directing. Nothing is built beyond the view substitution fix
(205101f6b). The decision is the maintainer's.

## Frame

The maintainer, 2026-12-01:

- "We need to support head constant discrimination in regular rules
  also."
- "rules still define concepts (relations in datalog terms) it's just
  concepts map those relation to associations so it's like there are
  rules generated for concepts that do it and there are reverse rules
  also that derive relation from associations."
- On rule against query: aggregation is kept out "because nothing
  bidirectional is imposed"; recursion could be quarantined as in rules,
  "and then only distinction would be whether deductions can be asserted
  or not"; "it is pretty convenient to define queries without having to
  define concepts for them first".

The reading tested here (the coordinator's, put to the maintainer):

1. A rule derives tuples of a relation. A concept maps a relation to
   associations: forward, a tuple becomes one fact per field on an
   entity; reverse, facts joined on the entity give the tuples back.
2. Every relation has a key, and a row's entity is derived from its key.
3. Rule and query then differ in defaults only: whether the relation can
   be asserted, and its default key.
4. One stratification check: a fold is treated as a negation is.
5. A head term no positive premise binds is an input.

## The problem, as the tests show it

Two rules of one head for one entity, told apart by a constant, cross
(`rust/dialog-notation/tests/head_constants.rs`):

```
(rule (thing/label ?x is: ?l display: :tui) (thing/kind ?x is: ?l))
(rule (thing/label ?x is: ?l display: :gui) (xyz.thing/size of: ?x is: ?l ...) (< ?l : 10))
```

`(select (thing/label thing:a is: ?l display: ?d))` answers four rows,
not two (`it_answers_each_of_two_rules_for_one_entity_once`), and the
`:tui` ask answers two (`it_selects_one_of_two_rules_for_one_entity_by_a_constant`).
The same two definitions written as `query` are refused as `Twice`
today (`it_*_two_queries_for_one_entity_*`).

## Reading 1 holds: the crossing is a lossy join

Fact. `rust/dialog-query/src/rule/deductive/head.rs`: "A rule's heads, one
per attribute"; each head field becomes its own rule over the shared
body (an `Origin`), and a concept read joins the attributes on `this`
(`notes/attribute-heads.md`: "Its rows are the join of its attribute
relations on the entity"). That is the decomposition of
R(this, is, display) into (this, is) and (this, display). It is lossless
only when `this` determines the row. Two rules for `thing:a` break that,
and the join gives back the two spurious tuples.

`notes/attribute-heads.md` calls this "the EAV model, not a bug" and
names the remedy: "a rule that wants `(group, role)` to stay paired
derives a membership entity carrying both". Reading 2 makes that remedy
the engine's rule instead of the author's chore.

## Reading 2: the entity derived from a key

### Already so for queries

Fact. The notation's query lowering already keys a row by more than an
entity. `reported` (`expand/query.rs`): a row is reported under the
entity its reads are about, and "where more than one column is not the
entity, two rows of one entity could be read crossed, a field of one
beside a field of the other, so the row is also one record, which is
one value and keeps them together". With no entity the row is under
"an entity made of all its values" (`ROW_ENTITY`, the `id` formula). A
view layer does the same (`view/plan.rs`, `Plan::query`). So for a query
the lossless decomposition exists, by a record standing in for a key.

Hypothesis: two query definitions sharing an entity would not cross once
`Twice` is lifted, because each reports its own record and its own part
(`parted`). Settled by the two `*_two_queries_for_one_entity_*` tests
once definitions are a union.

### What derives the entity, and what it costs

Fact. `entity/derive` (`dialog-query/src/formula/entity.rs`) names an
entity from two values: `id:` and the references of both, "a function of
the two values, so equal values name one entity on every replica". More
than two values derive again from the result, in order. The notation's
`(:id domain label: term ...)` seeds it with the domain and the labels
(`compile.rs`, `seed`, `id`).

Cost per row: one value reference and one derivation per key field
beyond `this`. Hypothesis: small beside the body's reads; not measured.
It would be measured on the perf scenarios before a build is accepted.

### How a key is declared or inferred

This is where reading 2 needs more than it says. "Where a head constant
must discriminate, that field is part of the key" cannot be inferred
from a constant being there:

- Test (a), `it_concludes_the_constant_in_a_concepts_head`:
  `(rule (kind ?x class: :small) ...)`. `class:` is a value, not a key.
  Two rules concluding `:small` and `:large` for one entity should be
  elected between under cardinality one, not kept as two rows.
- The tests of `b` want `display:` to be a key, written the same way.

The two heads are spelled alike, so the key is a property of the
relation, not of a rule's head. Two real alternatives remain:

| | declared on the relation | inferred: every field but the value |
|---|---|---|
| what decides the key | the concept says which fields identify a row, beside `this` (spelling to settle, for example a field marked as key in its line) | the head's fields other than `is:` (or, under a fold, its grouping fields), as a query's are today |
| a concept with no declaration | key is `this`: unchanged, nothing stored moves | key widens to every non-`is` field: `(kind ?x class: ?c)` would keep two classes as two rows, losing cardinality-one election |
| a head with no concept (`thing/label` under `thing`, a query) | default needed anyway: every field but the value | the same |
| stored form | a concept declaring a key gets a new descriptor field, so a new identity; one that declares none keeps its bytes and identity if the field is left out when empty | no descriptor change; every multi-field concept's meaning changes |
| 0.5.0 migration | unaffected: 0.5.0 concepts declare no key | changes what 0.5.0's stored rules mean |

Recommendation: declared for concepts, inferred (every field but the
value) for a head no concept declares, which is what a query is.
Inferring for concepts changes the meaning of every stored multi-field
concept and drops cardinality-one election; that is the 0.5.0 migration
breaking, which the standing decision says to raise.

### What a key wider than `this` does

- **The entity and `this`.** The facts of a keyed row hang on the
  derived entity, not on `thing:a`. The head's written entity `?x`
  becomes a field of the row like `display:`. An ask
  `(thing/label thing:a ...)` binds that field, not `this`. The notation
  must lower a keyed head so; the asker writes the same thing as now.
- **Cardinality one.** Fact: a derived attribute "keeps one candidate
  per entity, the best standing then the greatest value"
  (`concept/query.rs`, `relation`). With the entity derived from
  (this, display), election runs per (this, display): one label per
  display, which is what `b` wants. Unchanged code.
- **The three indexes** (EAV, AEV, VAE). For stored facts of a keyed
  relation: a read by the whole key derives the entity and is an EAV
  lookup; a read by `this` alone, or by any non-key field, is a read of
  that field by value, served by VAE. For derived rows nothing is
  stored, and a read is a rule evaluation planned by its adornment, as
  now.
- **Identity and stored form of rules.** A rule's identity is its
  canonical spelling (`rule/deductive.rs`, `SPELLED`). If the notation
  writes the key derivation into the head, the rule's stored form
  carries it and the identity follows; no new engine field. If the
  engine derives the entity from a concept's declared key, the rule's
  bytes stay the same and the concept's descriptor changes. The second
  keeps rules unchanged and puts the key in one place.
- **Subscriptions and per-level changes.** A row's key is already its
  grouping fields for a fold and for a view layer, and a change is
  maintained per entity. A key-derived entity makes a change to one
  tuple touch one entity, as now.
- **Attribute heads.** With the entity derived from the key,
  `head.rs`'s decomposition is lossless and need not change. The change
  is where the head's entity comes from.

## Reading 3: rule and query differ in defaults only

Holds, with one contradiction to settle first.

- Fact. The engine refuses a fold in a deductive rule
  (`ReduceInOpenRule`, `dialog-query/src/error.rs`, `rule.rs`
  `compile_rule`) for assertability, not recursion: "A computed value is
  none of the claims it was computed from, so concluded into an
  attribute it would compete with the claims stored there; where it
  belongs is not settled".
- Fact. The notation refuses `distinct` in a rule for recursion: "a
  rule's conclusion is read by rules, so a fold in one could feed
  itself" (`expand/query.rs`, `query_forms`).
- These two reasons cannot both be the reason. The engine's matches
  the maintainer's ("nothing bidirectional is imposed"). Under reading
  3 a relation no write may target answers the engine's reason, and
  quarantine answers the notation's.

So `read_where_rows_are` ("a query's answer is read by whoever asks, and
by a query, never by a rule or a concept") is a limit of the notation
today, not a property of the model:

- A query has no installed relation for a rule to read: it is lowered
  per `select` into `query.row` rules that are never installed.
- Lifting it needs queries installed as rules of a derived-only
  relation, and reading 4 for recursion.

## Reading 4: one stratification check

Holds as a direction.

- Fact. Quarantine already sets aside one rule of a cycle through an
  absence test (`ProgramAnalysis::quarantined`,
  `notes/attribute-heads.md`, "Open rules and quarantine").
- A fold is an absence test in the same sense: a count over a set still
  growing has no least fixpoint.
- The notation's own refusal of a query calling itself (`reach`, "a
  query that calls itself is not answered yet") would go, replaced by
  that check.
- Recursion through no fold and no negation is ordinary, as for rules.

## Reading 5: inputs

Partly expressible today.

- Fact. The planner already refuses a premise whose required bindings
  are missing (`TypeError::RequiredBindings`, `planner/plan.rs`).
  `ConceptRules::plan` plans per adornment, the set of bound operands
  (`concept/query/rules.rs:310`).
- Fact. A deductive rule is refused at compile when a head term is
  bound by no premise ("its premises do not bind what its head concludes
  under ?limit", seen before 205101f6b for a view).
- So an input for a rule means moving that check from compile to plan:
  a rule is accepted, and planned only under adornments that bind its
  inputs.
- Such a relation cannot be enumerated, so it can be neither asserted
  nor maintained by a subscription that does not bind it. It is a
  derived-only relation by necessity.
- Queries already have this: a select's constants are substituted into
  the query before it is lowered (`selected`), so an input is bound
  before planning.

## Follow-up, not now

Plan-time pruning: a definition whose head constant cannot match the
ask need not be planned. Today every installed rule is planned
(`ConceptRules::plan`) and its rows are dropped after evaluation, which
is correct.

## What would decide it

1. Declared key against inferred key for concepts (the table above).
2. Hypothesis: lifting `Twice` alone makes query definitions a union
   with no crossing. The two query tests settle it.
3. Hypothesis: a key-derived entity for rules needs no change to
   `head.rs` or to election, only to where a head's entity comes from.
   It is confirmed if the two rule tests pass with a notation-only
   lowering that derives the entity from (`?x`, `display`) and carries
   `?x` as a field. It is refused if the engine rejects that head or if
   a read by `thing:a` misses rows.
