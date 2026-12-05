# Design decision: what is stored beside a compiled definition so the written form can be shown

Serves the problem in [`../stored-definitions.md`](../stored-definitions.md).
The maintainer's goals, 2026-12-05: (1) the compiled form is stored,
the best representation for evaluating; (2) source mapping is stored
so the syntax the user wrote can be shown in search and when a rule is
quarantined, which implies the expansion that took place can be shown.
Naming is out of scope here: it is decided in
[`design-binding.md`](design-binding.md) and `stored-definitions.md`.

Status: **proposed by the supervising session, not decided.**

## Facts this rests on

From the code, read on 2026-12-05 (file and line in the journal entry):

- The stored rule body is a canonical exchange form, not what the
  evaluator runs. At load it is decoded, analysed, typed and planned;
  deductive plans and hydrated bodies are cached in memory; an
  inductive rule is planned again at every evaluation.
- The body has lost variable and field names, premise order,
  descriptions, the written name of a derived relation, and the domain
  and labels of an `(:id …)`.
- One written form installs several rules (a `do` of two subjects made
  3). Several written forms install one rule (renamed variables,
  reordered premises, `assert` and `assert*` of one fact, a macro and
  its expansion written by hand). Today the later writer replaces the
  name and description on the shared rule, and retracting one form's
  rule stops the other form's effect.
- Expansion keeps no trail: no macro identity, no call site. `Written`
  (spans, spellings, comments) is in memory only.
- Deductive and inductive rules share one stored format, told apart by
  the head key, and one analysis. They differ in how they are found
  (at query time by `derives`; at commit by `on`), how they run
  (on demand with a memo; seeded or full rounds), and what retracting
  one does (a deduced fact goes with its rule; what an inductive rule
  wrote stays). A `do` that mixes kinds is split at expansion, so the
  engine never sees a mixed rule.

From prior art, each checked against its source (links in the journal):

- No system derives what the user wrote from the compiled form.
  The ones that show the original with the file gone store it: a
  source map's `sourcesContent`, Postgres `prosrc`, BEAM's `Dbgi`.
  The ones that regenerate (Unison, a Postgres view) show a canonical
  print: comments, layout and anything expanded are gone.
- Postgres kept text beside the compiled form for defaults and CHECK
  constraints and removed it: the text went stale after a rename and
  applications trusted it. The pain came from text that could be read
  as the definition.
- The full chain of expansions is kept only inside compilers (Racket's
  `origin` property, rustc's `ExpnData`: the macro, its call site, its
  parent). Stored artifacts keep the endpoints (source maps, flattened
  by composing) or one view a level (JSR-45 strata). DWARF is the one
  stored format that keeps the whole chain, for inlining: a concrete
  instance, its call site, and a pointer to a shared abstract origin
  that many instances may have.
- Content addressing collapses things written apart (Unison's
  `Optional` and `Maybe` are one type). Unison keeps what differs
  (names, docs) outside the hash.

## The decision matrix

| criterion \ approach | A. Compiled only: print it back | B. Facts on the rule that undo what compiling lost | C. The written form as its own entity, and a map from it to the rules |
|---|---|---|---|
| shows what the user wrote, in search and on quarantine | 🔴 shows the core form with `?$0` names; a macro call is shown expanded; refuses most rules today (`restore.rs`) | 🟡 names and order come back; a macro call does not, since expansion is not undone | 🟢 the form is the one written, with its names, order, comment and macro calls |
| shows the expansion that took place | 🔴 nothing kept | 🔴 nothing kept | the map names each macro applied and where; the steps between are run again from stored macros, not stored |
| one form that became several rules | each rule printed apart | each rule patched apart | 🟢 one entity, with a row for each rule |
| several forms that became one rule | one print for all of them | 🔴 the later writer replaces the earlier (what happens today) | 🟢 each form keeps its own entity; the rule has several |
| retracting a form | retracts the rule, and so the other form's too | the same | the rule goes when the last form that maps to it goes |
| can it go stale and be read as the definition (Postgres's regret) | no text | no text | it holds references by entity and not by name, so a rename cannot leave it stale; it is never evaluated |
| cost in what is stored | none | a few facts a rule | the form, about the size of what was written, and a row a rule |
| what must exist first | nothing | nothing | 🟡 macros stored as entities, for the chain; without them, the form and the rows only |

B is what `feat/notation-stored-do` began (`syntax.meta/derived`). A
is `restore.rs` on that branch.

## Direction given by the maintainer, 2026-12-05: Unison's approach, and a map of presentation

"I think we need basically unisons approach but we also need to store
mapping so we can present order of parameters and premises as they
were written as opposed to canonical form. Or better yet have an
ability to order as in original. If I had to compromise I'd probably
compromise on closeness to written form." And before it: "we do need
canonical form optimized for turning into form evaluation needs."

This sets approach C below aside as proposed. The written form is not
stored as a tree of its own. What is stored:

1. **The canonical definition**, one form, which is both what identity
   is taken from and what evaluation is built from. Names are not in
   it; a reference is the entity referred to. Its encoding is chosen
   for being turned into the evaluator's form cheaply; what that takes
   is being measured (journal).
2. **A presentation**, beside it and never part of its identity: for
   each canonical variable and head field the name written; the order
   the parameters and the premises were written in, as a permutation
   of the canonical order; the comment. And, for showing expansion,
   each macro application: the macro, its arguments in terms of the
   canonical definition's parts, and which premises and heads it
   produced.

Showing a definition is the canonical definition put in the
presentation's order with the presentation's names, each reference
printed with the name its entity has now, and each recorded macro
application folded back into its call.

What follows from it:

- A presentation cannot change what a definition means. A wrong or
  missing one costs the order and the names, and the definition is
  shown in canonical order with `?$N`.
- A fold is shown only if expanding it gives the parts it claims to
  have produced; otherwise those parts are shown expanded. This is
  where closeness to what was written is given up first.
- Several written forms of one rule are several presentations of one
  definition, none replacing another. A form that became several rules
  is one presentation over several definitions.
- Renames show, a click resolves and uses are found as in the section
  on references below, now for the whole definition and not a copy.
- Not recoverable: layout, comments other than the leading one, and
  any spelling the canonical form does not distinguish.

**Must hold for this to work**, and does not today: the canonical
form may not reduce to a hash anything that has to be shown. Today
the labels and domain of an `(:id …)` and the name of a derived
relation are hashes in the body. The first has to be kept in the form
or in the presentation; the second is a reference and is shown by its
name.

Against the matrix this is B made whole: B failed on macro calls and
on several forms sharing a rule, and the recorded applications and the
presentation being its own thing answer those two.

## Proposed: the canonical form

By the supervising session, on [`evidence-load-cost.md`](evidence-load-cost.md).
Not decided.

A stored definition is **one body and a write for each fact it
concludes**:

- its kind first, deductive or inductive, so nothing is decoded twice;
- the body: typed reads of relations, formulas and negations, in
  canonical order with canonical variables, as now;
- the writes: for each, the relation with its type and cardinality,
  the entity term and the value term, and for an inductive rule
  whether it asserts or retracts. Each write is already in the shape
  the engine indexes and resolves by, `{this, value}` on the relation.

Why this shape:

- It is the decomposition to typed reads and writes the maintainer
  decided on, and it is what the engine makes of every rule at every
  load: splitting the head an attribute and compiling each piece
  again is 19% of a cold query.
- It keeps the body stated once, so the body's rows are still
  remembered once for all its writes. Storing a rule for each write
  would lose that, the cost pull request 788 measured.
- It makes the earlier proposal of a wide head and the decomposition
  the same thing: a `do` of one subject is one definition with n
  writes.

Two changes beside it, each measured:

- The identity of a definition is checked when it is committed or
  pulled and not rebuilt when it is loaded: 66 µs against about 195
  for one body. **Open**: whether every way a body reaches a replica
  passes such a check.
- Covering and implicit rules are not functions of the body and stay
  built in memory. That covering is built nine times a query with no
  cache on one path is a fault to mend, not a matter of format.

A new body format changes every rule's stored bytes: a breaking
change, with `upgrade_rules` as the path, and one change together
with the presentation, not two.

## Set aside: C, in three levels

Three levels, as JSR-45 has strata, each with its own identity:

1. **The compiled rule**, `rule:<hash>`, as the engine stores it now.
   Its identity is its canonical body and nothing about how it was
   written. Unchanged.
2. **The written form**, `source:<hash of the form as a tree>`: the
   form as read, before any expansion, with its variable names, order
   and comment. A tree, not text; layout is not kept. Its head says
   what kind it is (`concept`, `view`, `assert`, …).
3. **The map**, rows on the source entity, one for each rule the form
   became: the rule, the written names of its canonical variables, and
   for each premise and head of the rule the path in the written form
   it came from with the chain of macros that produced it (each a
   macro's identity and the path of its call, outermost first, as
   rustc's `ExpnData` and DWARF's inlined subroutine have it).

The steps between the written form and the rule are not stored. They
are run again from the form and the macros the chain names, when
someone asks to see them.

What this answers:

- Search and quarantine show level 2, with the part marked that the
  offending premise's path points to; the chain says which macro put
  it there.
- A rule is retracted when no source maps to it any more.
- Goal 1 as stated is not met by storing more: what is stored is the
  canonical form, and the form that runs is built from it in memory.
  **Opinion** (supervising session): keep it so, as Postgres stores a
  view's tree and not its plan, since a plan depends on the data and
  on the release; close the one gap found, that an inductive rule is
  planned at every evaluation, with a cache.

## References are held by what they refer to, not by spelling

The maintainer, 2026-12-05: names are stored too, but resolution is
separate; after a concept or a claim is renamed, the source shown must
carry the new name; and a click on a form must lead to its definition.

So the written form at level 2 is not the tree as spelled. Wherever
the form names another definition (a concept, a claim's relation, a
view, a macro) the tree holds the entity that name resolved to when
the form was installed, and the name is not part of the tree. What the
form binds itself (its variables, its own members) stays as written.

- **Showing it** prints each reference with the name its entity has
  now, so a rename shows everywhere at once and rewrites no source.
  This is what Unison does for every name; here it is done for
  references only, and the rest is as written.
- **Its identity** does not move when something it refers to is
  renamed, since no name is in it.
- **Going to a definition** follows the reference to its entity and
  from there to the sources whose rules define it. **Finding the
  uses** of a definition is the same fact read the other way: each
  source has a fact for each entity it refers to, and the database
  already indexes a fact by its value.
- It also answers the regret recorded for Postgres above: the stored
  form cannot go stale by a rename, because it never held the name.

What a reference points at is the thing a name names, not one rule: a
concept of several definitions is referred to as one relation. That
entity, and how a name is bound to it and moved, are the naming
design's.

**Open**, and the naming design's to answer: a claim's relation is
spelled in the key of every fact of it, so renaming a claim is either
a second name for the same relation or a rewrite of its facts. And
what a form holds for a name that resolved to nothing when it was
installed.

## Kinds and succession

The compiled rule has two kinds only, deductive and inductive. Whether
a form is a plain rule, a concept or a view is known at level 2, from
its head, and nowhere below. So succession is not a property of rules:

- a plain rule has none; it is its content, and is removed by
  retracting its form;
- a concept's definitions under one name are alternatives, all kept;
- a view has one definition for a name and display, the later
  replacing.

Which of these applies is read from the kind of the source a binding
points to. The binding itself, and what a name is, stay as the naming
design has them; this design adds only that a binding points to a
source, and a source says its kind.

## One core form, or two

**Proposed: two.** A deductive core form with one head (what
`concept` and `view` expand to) and an inductive one with an effect
set of `assert` and `retract` (what `do` is).

- The engine does not pay for the single form: a mixed `do` is split
  before it reaches it. No evaluation cost was found to recover.
- The two differ in when they run and in what retracting them does, so
  one form holding both says nothing a reader can rely on.
- With two, a core form of one subject is one rule of one kind, so the
  map has one row in the common case.

## Open

- Whether layout and comments beyond the leading one are kept.
- Whether the map's rows are facts of cardinality many on the source
  or a record value; the maintainer leaned to a record.
- Macros as stored entities: needed for the chain, and a design of
  its own.
- A `do` of several subjects stays several rules under one source.
