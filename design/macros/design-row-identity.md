# A relation's key: head constants that discriminate

Status: Decided 2026-12-01 (below), and built: the view substitution
(205101f6b), the query union (130767398), the key as a head field
(54820361, `tests/keyed.rs`), the whole of a keyed collection collected by
naming its read (c70f54de8, `tests/within.rs`), and the engine's election
per key (`fix/derived-dictionary-election`, merged here before main).

## Decided, 2026-12-01: a collection's key is an ordinary head field

The maintainer, 2026-12-01, of his own proposal: "OK I love it lets do
it and call it a decision". His proposal:

```
(concept (notebook/blocks ?n key: ?k block: ?b)
  (xyz.tonk.notebook/?k of: ?n is: ?b as: :entity cardinality: :one by: :position))
```

"that would give us more uniformity and allow"

```
(notebook/blocks note:book key: :N1 block: block:1)
```

The decision: a collection's key is an ordinary labelled head field. The
variable in a line's attribute name (`/?k`) is what makes that field the
key; nothing else declares it. A relation whose identity is wider than
its entity is a concept whose discriminating field is its key, and a
plain Datalog head works for rules:

```
(concept (display ?i variant: ?d markup: ?m)
  (xyz.display/?d of: ?i is: ?m cardinality: :one by: :name))
(rule (display ?i variant: :tui markup: ?m) ...)
(rule (display ?i variant: :ui markup: ?m) ...)
```

Agreed with it, the same day:

1. A concept's keyed lines share one key variable. Several keyed lines
   are then joined on (entity, key), which is lossless; "a concept holds
   one collection" becomes "a concept's keyed lines share one key". Two
   different key variables in one concept stay refused, with the
   present reason: they would give a row for every pair of entries.
2. A line with no key in the same concept is one value per entity,
   repeated on each of its rows. Allowed.
3. An assert binds the key; one that does not is refused with a typed
   error naming the key field.
4. One spelling. The entry form, `block: {?k ?b}`, is removed, not kept
   beside the flat one. The notation is unreleased, so the spelling owes
   no compatibility. The stored form of a keyed attribute does not
   change, so the 0.5.0 migration is not affected.
5. A plain, unkeyed field keeps its present meaning: an independent
   attribute of the entity, so two rules giving one entity two values
   there give both values, crossed with the entity's other fields.
   Writing the variant as a key is how a discrimination is said. A
   diagnostic pointing a rule at the keyed form is welcome, not
   required.

It supersedes the declared-key candidates (A) and (B) below and the
entry spelling the probe used. Both stay below as the record.

What it settles, against the readings below:

- Reading 2's key is the collection's key, and it is written where a
  field is written. Nothing is derived: `this` stays the entity, and the
  key is part of the attribute (`xyz.display/tui`), so the attribute
  heads decompose losslessly by construction (`rule/deductive/head.rs`
  unchanged).
- The `class: :small` against `display: :tui` question is answered by
  the concept: `class:` is an unkeyed field, `variant:` a key.

Keys are text, everywhere (agreed 2026-12-01; the spelling is put to
the maintainer as one question). `(notebook/blocks notebook:1 key: "N1"
block: block:1)`, `(display ?i variant: "tui" markup: ?m)`. A keyword
there is refused naming the field, with no conversion: a keyword is an
entity value, and a variable carrying one from a query's head is
compared with a stored key at run time, where no conversion of the
notation reaches. This bites only where a variant is stored as the key
of a keyed concept. A query head's `display: :tui` is an ordinary
entity-valued head field, needs no key at all, and stays a keyword; it
becomes text only where it is threaded into a key, `(display ?i
variant: ?d …)` asked with `display: "tui"`.

Facts established for building it:

- What a key may be. A key is the name half of the attribute
  (`dialog-corpus`, `Name`, `model/symbol.rs`). `by: :name` takes a
  symbol, which begins with a lowercase letter and passes
  `Symbol::validate`. `by: :position` takes a fractional position, which
  begins with an uppercase letter (`N1`). Anything else is refused
  ("Name must start with a letter ...").
- How a key is written today. A key the notation reads from a line is
  text: a constant key becomes `Value::String` (`declare.rs`,
  `Key::term`), and the notebook writes `"N1"`. A keyword, `:N1` or
  `:tui`, is an entity value in the notation (`N1:`, `syntax.rs`), not
  text. So the proposal's `key: :N1` and `variant: :tui` need the
  notation to read a keyword in a key field as its name. That is a
  hypothesis to settle by a test before building: either a keyword key
  is read as its name, or a key is written as text.
- `Key.label` already exists (`declare.rs`): a line's key records the
  head label whose term is the key variable. Tonk's command concepts are
  written `key: ?k` and use it. The flat form extends that path. What
  refuses the flat form for a stored collection today is the check
  pinned by `query.rs`'s "The key and the value as two fields of the
  head is refused" (its reason says "one entry").
- The cardinality-one election of derived entries (the probe below,
  row 5) is being confirmed in dialog-query as a bug on main. It gates
  this decision for rules: two rules concluding two keys of one entity
  must leave both entries.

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

Confirmed (130767398): two query definitions sharing an entity do not
cross once `Twice` is lifted. Each definition is answered on its own and
matched by its own head; the two `*_two_queries_for_one_entity_*` tests
pass.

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

> Superseded 2026-12-01 by the decision above: the key is a head field
> made a key by the variable in its line's attribute name. (A) and (B)
> are kept as the record.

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

## The variant as a collection key (probe, 2026-12-01)

> Superseded in spelling 2026-12-01: the probe wrote the entry form
> `show: {?k ?v}`, which the decision removes for `variant: ?k
> markup: ?v`. Its findings stand: rows 2 and 5 (derived entries of a
> cardinality-one dictionary elected per entity) are about the engine,
> not the spelling.

The maintainer asked why a separate key is needed when an attribute
already identifies things, and pointed at a dictionary: the variant as
the key of a collection field, one cell per (entity, key), `this` still
the entity:

```
(concept (display ?i show: {?k ?v})
  (xyz.display/?k of: ?i is: ?v as: :text cardinality: :one by: :name))
(rule (display ?x show: {"tui" ?n}) (thing ?x name: ?n))
(rule (display ?x show: {"gui" ?n}) (thing/noted ?x note: ?n))
```

Probed with what exists today, nothing built. The probe was a scratch
test, not committed. Facts, as it ran:

| # | question | result |
|---|---|---|
| 1 | a rule concludes into a keyed field, key a head constant | holds. Declared with `by: :name` (a dictionary, `The::Collection` with `Keyed::Dictionary`); without it the line is refused, "is over a collection, and says what a key is" |
| 1 | key a head variable the body binds | holds: `{?m ?n}` with `?m` from a body read concludes under the key the body gave |
| 2 | two rules for one entity, read by a key constant and by a key variable | under `cardinality: :many`: holds. A constant key answers that rule's row alone; a variable key answers one row per key; no crossing. Under `cardinality: :one`: fails. Each rule alone answers; together only one entry of the entity survives, the greater value (`"note A"` over `"A"`), in either order, so the `"tui"` ask answers nothing |
| 3 | two value fields keyed by one variant, `show: {?k ?v} title: {?k ?t}` | refused by the notation: "holds 2 collections, and a concept holds one: two would give a row for every pair of their entries" (`expand.rs`, the concept's check). A record value, `show: {?k {:label ?v :title ?t}}`, is the spelling that exists |
| 4 | threading: a caller's `?d` passed to the key | holds: `(display ?x show: {?d ?v})` in a query answers `display: "tui"` and `"gui"`, and an ask with `"tui"` selects |
| 5 | stored form | holds: each rule decodes to the same identity and bytes |
| 5 | cardinality-one election per cell | fails for derived rows. Stored entries elect per key: asserting `"tui" "x"`, `"gui" "y"`, `"tui" "z"` answers `gui: "y"` and `tui: "z"`. Derived entries under the same declaration elect once per entity across every key (row 2) |
| 6 | how it is declared | a concept line with `?k` in the attribute's name and `by: :name`. Nothing new is needed to say "a dictionary keyed by X" |

What this means for the declared-key proposal:

- For one value per variant, a dictionary does what the `b` tests want,
  with no new declaration and no derived entity: the variant is part of
  the attribute (`xyz.display/tui`), so the decomposition is lossless by
  construction. That covers `b` re-spelled, under `cardinality: :many`.
- Two things stand in the way of it being the whole answer:
  1. Derived entries of a cardinality-one dictionary are elected per
     entity, not per key, unlike stored ones. That breaks the rule that
     a derived fact behaves as an asserted one
     (`notes/attribute-heads.md`). Hypothesis for the cause: the election
     in `concept/query.rs` (`relation`, "keeps one candidate per
     entity") groups a collection's derived candidates by entity, where
     the stored read groups by entry. To be confirmed in dialog-query
     before anything else; if it holds, it is an engine bug, whatever is
     decided here.
  2. Several fields per variant need a record value, since a concept
     holds one collection. Whether that is acceptable is a spelling
     decision, not a soundness one.
- So: if (1) is fixed, a declared key is unnecessary for rules whose
  variant can be a collection key, and the `b` tests could be re-spelled
  that way. Whether `display: :tui` written as a plain field should keep
  crossing, or be refused, or be read as a key, is then the question
  left for the maintainer.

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
2. Settled: lifting `Twice`, with each definition matched by its own
   head, makes query definitions a union with no crossing (130767398).
3. Hypothesis: a key-derived entity for rules needs no change to
   `head.rs` or to election, only to where a head's entity comes from.
   It is confirmed if the two rule tests pass with a notation-only
   lowering that derives the entity from (`?x`, `display`) and carries
   `?x` as a field. It is refused if the engine rejects that head or if
   a read by `thing:a` misses rows.

## A query as a rule with a directive head (report only, 2026-12-01)

The maintainer asked whether a query should take the shape of the head
directives the notation already has, `(rule (assert (todo ?i title: ?t)) …)`,
that is `(rule (query (todo ?i title: ?t)) …)`. Answered from the code at
`d7f215eea`; nothing built.

### The head directives today

A rule's head is either bare or under one directive. From
`primitive.rs` (`Head`), `expand.rs` (`HEAD_WORDS`, `DIRECTIVES`) and
`src/prelude.clj`:

| head | what it means | what it compiles to |
|---|---|---|
| bare, `(todo/open ?t)` | derives: the relation holds while the premises do, and every rule reads it | `Step::Deduce`, a stored deductive rule |
| bare, of a command's relation | issues: the command holds for the next tick only | `Step::Transient` and `Step::Induce` (`Head::Hold`) |
| `(assert …)` | writes: on a match the facts are written and stay until retracted | `Step::Induce`, a stored inductive rule (`Head::Assert`); of a command's relation, `Head::Hold` as above |
| `(retract …)` | takes facts back on a match | `Step::Induce` (`Head::Retract`) |
| `(report …)` | the row is part of this document's answer | `Step::Query`: one read selected directly, or a rule deriving the report's own relation, named by the rule's site, laid over that one read; never stored (`compile.rs`, `report`) |
| `(syntax …)` | a rule about the notation: where its pattern matches, the form expands to the template | kept by the expander; `concept`, `select` and the command concept are such rules (`prelude.clj`) |
| `(warning …)` | a rule about the notation that says something of a form without refusing it | kept by the expander; a diagnostic |

`select` is prelude sugar for `(rule (report ?head) premise …)`
(`prelude.clj`, the first two rules). So the shape the maintainer asks
for exists, under the name `report`: an anonymous ask.

### What separates `(query …)` from `(rule (report …))` today

- **Naming.** A report is anonymous; its relation is named by the rule's
  site and is read only by the ask that wrote it. A query is named, kept
  in `Expander::queries` (now its union of definitions), and called by
  other queries and asked by `select`.
- **When it compiles.** A report compiles at once to one `Step::Query`. A
  query compiles to nothing where it is defined. At each `select` it is
  given the ask's constants, analyzed with every query it reaches, and
  lowered into `report` rules of `query.row`, one per part (`reported`,
  `expand/query.rs`). Those rules are laid over that read and stored
  nowhere.
- **Folds.** A report has none. A query collects, `(distinct ?x)`, and
  `count`. The notation folds in memory or lowers to the engine's `Fold`
  (`Selection::fold`, `select.rs`). A fold in a stored deductive rule is
  refused (`ReduceInOpenRule`).
- **Shapes and calls.** A query's `(is ?x {…})` and its calls of other
  queries are put together in memory by `Selection::answer`, outside the
  engine.
- **Storage.** A query gives no step to `stage`: no stored form, no
  identity, no upgrade (divergence 5).

### What `(query (name …) body)` as a stored rule would take

For the definition to be prelude sugar for a rule with a directive head,
compiled once and stored as a rule is:

1. **A named relation, called by name.** The head's relation is the
   query's name, not the rule's site, so a call is a read of it. The
   notation already reports several definitions under one part
   (`parted`), so this is a change of naming, not of mechanism.
2. **Compiled once, stored.** The lowering into `report` rules runs at
   definition rather than at each ask, and the rules are staged as
   `Step::Deduce`. That gives a stored form, identity and upgrade through
   the general path. What an ask gives by value is then a binding of the
   read, through the adornment (`ConceptRules::plan`), not a rewrite of
   the tree. This is where reading 5 (inputs) has to land first.
3. **What must stay special:**
   - **A fold in the body.** The engine refuses one in a stored
     deductive rule, for assertability (`ReduceInOpenRule`). A stored
     query needs the engine to admit a fold in a rule whose relation is
     derived-only. This is the contradiction recorded under reading 3.
   - **Shapes and joins of calls.** These are evaluated in memory today.
     A stored rule needs them in the engine: a record built from
     bindings, and a call as a premise.
   - **Inputs bound by the asker.** A head term no premise binds must be
     accepted at compile and required at plan time.
   - **Reading among terminal rules.** Acyclic today, refused by
     `reach`. Under reading 4, quarantined as rules are.
   - **Views.** The layer plan reads one definition of each query
     (`Plan::of`), and a union is refused until it is laid out.

### Which word

`report` already means "the row is part of this document's answer". It
is per document, anonymous, and read by nothing else. A query
definition is a relation other definitions read. Reusing `report` for
it would give one word two lifetimes: the ask's and the definition's.

Recommendation, mine: no directive for a query definition at all.
Under reading 3, a query is a rule whose relation cannot be asserted:
no concept maps it to associations. That is a property of the relation,
not of the rule's head. So `(query (todo/card ?t is: ?c) body)` would be
sugar for `(rule (todo/card ?t is: ?c) body)` over a relation no concept
declares, made derived-only by that absence. `report` stays the ask, as
`select` writes it. This is an opinion; the maintainer decides. The
evidence for it is that the table above already separates heads by what
happens to their facts (held, written, taken back, answered, expanded),
and a query's facts are held while the premises do: the bare head's
row.

Candidate, not decided (the maintainer, 2026-12-01): a word for the bare
head, `deduce`. Under it a deriving rule is written
`(deduce (todo/open ?t) body)`, and `(query (n …) body)` is simply
`(deduce (n …) body)` over a relation no concept declares. This agrees
with the recommendation above on what makes a query terminal: the
relation, not the head. It differs only in giving the deriving head a
word, as `assert` and `retract` have one, so the table's first row reads
`(deduce …)` rather than a bare head. What it would touch: the prelude
(`deduce` as sugar for the bare-headed `rule`), the expander's head
words (`HEAD_WORDS`, `expand.rs`), and every document and fixture that
writes a bare-headed `rule`. Nothing stored changes: the compiled rule
is the same `Step::Deduce`.
