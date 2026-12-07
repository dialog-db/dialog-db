# Stored definitions: journal

## Reflective inquiry

|  | Understanding | Activity |
|---|---|---|
| **Status** | Definitions are in memory only; rules are stored with names already resolved. The maintainer decided what a concept is, what rebinding and retracting do, the prefix, and that macros are stored. The canonical form and the signature are built (`7aea9d73`). | **Designing.** The stored shape is written out fact by fact and four decisions are with the maintainer. Nothing writes a definition yet. |
| **Agenda** | Whether the engine's `concept:` entity and the notation's `definition:` are one thing (claims). Whether two facts of one entity can be elected apart. Whether rule resolution can leave a rule out by a fact beside its body. | The maintainer reads the worked example and decides 1 to 5 of the top story. Then piece 2, writing definitions, is briefed. Rule skipping follows storing. |

## 2026-12-03, Designing: the stored shape written out, and retraction

**Asked.** The maintainer, on being asked to sign off the stored shape:
"you need to give me much more details explanations and we should
probably document design somewhere also not just have it in the thread
here and implementation. Specifically I'd like to see what is the source
that would produce some entities and those relation." On the prefix:
"we should put things under dialog. prefix because that is only one we
have reserved." On macros: "Macros should also be stored." On a silent
winner: "Yes that is expected behavior." On a name that can never be
removed: "No we need to figure out retracting forms".

**Learned.**

- Labels became naming when the canonical form was built (piece 1),
  after the plan was accepted. The accepted `binding → definition` gives
  a reader no label order. This is a gap in the plan, found by writing
  the facts out.
- The engine already has an entity for a concept by its attributes,
  `concept:<hash>`, and every stored rule points at it. The plan
  introduced `definition:<hash>` for concepts without comparing the two.
- Macro uses and callee names are the same question: either a stored
  definition is closed, or retracting one thing breaks another. The
  maintainer's "concept in premise … should not be affected" needs it
  closed.
- The previous session's option 4 for skipping (retract the rules with
  the definition) was withdrawn for three breakages found by its worker;
  it is in the matrix as refuted so it is not proposed again.
- Running the code for the example corrected two of this session's own
  sketches: a read of part of a concept ends with `...`, and a write
  says every field.

**Decided.** By the maintainer: the `dialog.` prefix; macros are stored;
the silent winner stands; stored forms are retractable. Not decided:
decisions 1 to 5 of the top story. Each carries this session's opinion,
and decisions 1 and 3 rest on open hypotheses named in the claims.

**Backtracked.** From Building (the plan of 2026-12-02 was accepted and
pieces 0 and 1 built) to Designing, for the stored shape only: the
prefix changed, macros came into scope, retraction of names and
definitions had no design, and the binding could not carry labels.
Pieces 0 and 1 stand as built.

## 2026-12-05, Designing: the phases, in the relation notation

**Asked.** The maintainer, 2026-12-04, of the worked example: use a
prefix for each kind of form in place of `definition:`; "I thought
there was an agreement that we would not store source but rather store
source mapping info so that original source could be derived from the
definition"; write canonical variables `?1` or `?$1`, since `?v1` reads
as a version; and show "all the phases of the specific forms", with a
nested concept and a reverse lookup. He then doubted concepts as they
were, which became the [relations](../relations.md) topic. 2026-12-05:
"go back to defining to the transformation phases and how things get
stored and indexed inside db".

**Learned.** The relation notation changes what is stored. There are
two base forms, `claim` and `do`, and every other form is a rule about
syntax that expands to them (`relations/core.md`, pull request 964).
A `claim` is what this topic called a binding: the place a short name
is tied to an attribute.

The decision of 2026-12-04 that a concept's definitions are
alternatives breaks the way this topic closed a definition. A call
was replaced by the body of what it called; a read of something with
several bodies, some not yet written, cannot be.

**Written.** [`phases.md`](phases.md): one library through eight
phases, each marked built, decided, proposed or open, and the facts
that answer each question asked of a branch.

**Decided.** Not decided. Four things are open and listed in the
order they block; the first is what a read of a derived relation
becomes.

**Backtracked.** Within Designing: the worked example and the
matrices for binding, retraction and macros were written for today's
notation and its `definition:`, `source:` and `binding:` entities.
They stand as the record and are not current where `phases.md`
differs.

## 2026-12-05, Designing: a derived relation is an attribute; two questions go to evidence

**Asked.** Which of A, B, C a read of a derived relation becomes
(`phases.md`, phase 3), and the three questions behind it.

**Decided** (maintainer):

- C. A derived relation is an attribute, as a stored one is; every
  definition of it deduces that attribute and a read of it is a read
  of that attribute. "Types should be inferred at compile time since
  we always decompose to claims and those are typed." So a concept
  does not state its value's type: it follows from the claims its
  premises read.
- A source map is "probably" a record on the rule, not an entity of
  its own.
- Whether a `do` is one stored entity or one for each effect, and what
  a record-valued relation lowers to: "I don't know maybe offer
  evidence based solution".

**Open after C.** Where a derived relation's attribute comes from. A
`claim` says `:the`; a `concept` has no place for it yet.

**Set up**, before anything is read, so the answers are not fitted to
what is found.

*One entity or one for each effect.* What would decide it:

| criterion | how it is measured |
|---|---|
| naming, replacing and retracting a `do` is one act | whether one retraction of one entity stops every effect, shown by a test or by the code that would have to change |
| what a replica stores for a `do` of n effects | bytes and facts written, counted on a branch for n = 1, 2, 4 |
| what a commit costs when the `do` fires | instructions per commit for n effects over one body, against n rules of one head today, with the Perf harness's counter; and what pull requests 788, 790 and 792 already measured |
| what has to change | files and lines outside `dialog-notation`; whether the stored form of a rule changes, which is a breaking change to what a replica stores |

Hypothesis of the supervising session, written first: a grouping
entity over rules of one head (no engine change) is enough for the
first criterion and costs nothing on the fourth, and loses on the
third by evaluating one body n times unless the engine already shares
bodies. Refuted if the engine cannot stop n rules by one fact without
a change to rule resolution, or if sharing a body is already built.

*What a record-valued relation lowers to.* What would decide it:

| criterion | how it is measured |
|---|---|
| a read that names some members matches rows that have them | run on the port's fixtures in each lowering |
| a member can be constrained and found without reading every row | which index a read of `{:display :html}` or `{:title "Milk"}` uses, read from the plan |
| a keyed collection and `:cardinality` by key | whether each lowering can say it, by a test |
| a whole record bound to one variable, as the builtin rule for commands needs | by a test |
| what has to change in the engine | files and lines, and whether anything stored changes |

The candidates named so far: a concept of one attribute a member, as
the engine has today; one attribute whose value is the record, a
composite value (`design/composite-value.md`); the engine's keyed
collection (`The::Collection`). Hypothesis, written first: no one of
the three passes all five; a record of fixed members lowers to
attributes and a keyed collection to the engine's collection, and the
whole-record binding is the case that decides. Refuted if one lowering
passes all five.

## 2026-12-05, Designing: the evidence for the two questions

**Learned.** [`evidence-2026-12-05.md`](evidence-2026-12-05.md).

- The engine's rule already has a head of several attributes of one
  subject, with its body evaluated once. So a form with one head, which
  is what `assert`, `deduce`, `concept` and `view` are, can be one
  stored rule and one entity with no change to the engine. Only a
  form of several subjects, or one that asserts and retracts, cannot.
- The supervising session's hypothesis for a grouping entity is
  refuted: nothing beside a rule can stop it today.
- No lowering of a record passes every criterion. An attribute a
  member has the index and cannot be bound whole; one attribute with a
  record value binds whole and has no index of its members. The
  notation already uses the second for a query's rows.

**Proposed** by the supervising session, on that evidence:

1. A `do` of one subject, one polarity and one kind is one stored rule
   with a head of several attributes. `:name` and the other keys are
   facts of that one entity, and retracting it is one act. A `do` of
   several subjects stays a rule for each subject until a rule's stored
   body can hold several heads, which is a breaking change and its own
   decision.
2. A record is one attribute whose value is the record, which is what
   a `claim` already says with its one `:the`. A keyed collection is
   the engine's collection. An attribute a member is not a lowering at
   all: it is what several claims are.

Proposal 2 rests on a hypothesis not yet tested: that a read of a
derived relation with a member held to a constant, `(?t :todo/card
{:title "Milk"})`, carries the constant into the premises that derive
it, so the missing index of members is not felt for a derived
relation. Confirmed or refuted by the plan of such a read.

**Decided.** Not decided.

## 2026-12-05, Designing: the hypothesis under proposal 2 is refuted

**Learned.** [`evidence-2026-12-05.md`](evidence-2026-12-05.md),
sections 3 and 4.

- As the notation compiles a record answer today, a constant on a
  member is matched after every row is derived: 5033 node reads at
  N = 1000 with the constant and without it, against 13 for a stored
  concept. The hypothesis is refuted.
- In the engine, a rule with a head of an attribute a member does take
  the constant into the premise that holds it. The work still grows,
  about N/2, because the planner merge-joins derived steps without
  weighing them. That is a fault of the planner, not of the lowering.
- A stored rule that reads an attribute, and not a concept, has no
  trigger entry for it and does not fire on it. A fact, run.

**Proposed** by the supervising session, replacing proposal 2:

A derived record of one subject lowers to the wide head that
proposal 1 already makes: an attribute a member, of one entity. It is
the one lowering the engine carries a constant into today. The whole
record is put together where a read binds it whole, by the notation.
One attribute with a record value stays for a stored `claim` whose
`:the` is one attribute, where the value is written whole. A member of
many values in a derived record is the case this does not cover: two
of them read back crossed.

This rests on an opinion, that the planner's merge of derived steps
is to be mended and not designed around. With it mended the hypothesis
is that a constant read of a derived wide head costs what a stored
concept costs, confirmed or refuted by the same counts.

**Decided.** Not decided.

## 2026-12-05, Designing: what is stored so the written form can be shown

**Asked.** The maintainer: the compiled form is stored for evaluating;
source mapping is stored so the written syntax can be shown in search
and on quarantine, with the expansion that took place; views, concepts
and plain rules are told apart since their succession differs; naming
is separate and already written; prior art is to be consulted; and
whether one form for inductive and deductive rules was the best call.
Then: names are stored but resolved separately, a rename must show in
the projected source, and a click on a form must lead to its
definition.

**Learned.** From the code: the stored body is a canonical exchange
form, compiled again in memory at load; an inductive rule is planned
at every evaluation; expansion keeps no trail; several forms share one
rule and the later replaces the earlier's name and description on it;
`syntax.meta/name` on the rule goes against the binding design. From
prior art, checked against sources: nothing derives the written form
from the compiled one; what shows the original stores it; the chain of
expansions is kept by compilers (Racket `origin`, rustc `ExpnData`)
and, stored, only by DWARF for inlining; Postgres removed text kept
beside compiled forms because it went stale and was trusted; Unison
prints stored trees with the names of the moment.

Corrected: "probably a record" for the map was noted by this session
as decided and is written nowhere. It is open.

**Proposed.** [`design-source-map.md`](design-source-map.md): the
compiled rule unchanged; the written form as its own entity, a tree
holding references by entity and not by name; a map from it to its
rules with the chain of macros; kind read from the written form, and
succession from the kind; two core forms, deductive and inductive.

**Decided.** Not decided. `restore.rs` on `feat/notation-stored-do` is
approach A of the matrix and is not to be extended; the joining of a
one-subject `do` into one rule on that branch stands.

## 2026-12-05, Designing: the maintainer's direction on the stored form

**Asked.** The maintainer, in order: "we do need canonical form
optimized for turning into form evaluation needs"; then Unison's
approach with a stored mapping for the written order of parameters and
premises, and, if something has to give, closeness to the written
form.

**Learned.** The supervising session's proposal C stored the written
form as a tree of its own. The direction is the other way: one
canonical definition, and a presentation over it that cannot change
its meaning.

**Decided** by the maintainer: the canonical form is to be cheap to
turn into the evaluator's form; the approach is Unison's with a
presentation map. Recorded in
[`design-source-map.md`](design-source-map.md). Not decided: the
encoding (waits on the measurement of where loading spends), two core
forms, whether macros are stored before the first slice.

**Backtracked.** From proposal C to approach B of the same matrix,
extended.

## 2026-12-05, Designing: inline, and keep where it came from

**Asked.** The maintainer: "I think we inline everything so references
aren't something we depend on. Because someone may delete one of those
and rule becomes broken. So we inline but capture reference it came
from so we can show as reference despite it being inlined. Maybe I'm
missing something."

**Proposed** by the supervising session, in answer:

- Inline what is fixed when a definition is compiled: a macro's
  expansion, and a claim's relation with its type and cardinality.
  The second is already so in the engine's body. The presentation
  records the entity each came from, for showing and for a click.
- Do not inline the rules of a derived relation into its reader. The
  reader holds the relation it reads, with its type, as it holds a
  stored one; who derives it is found when it is read. Three reasons,
  as **hypotheses** until run: a concept's definitions are
  alternatives that may be added later, and on another replica, and a
  reader that inlined the ones it saw would not see the new one, with
  no merge that mends it; a recursive concept has no finite inlining;
  n alternatives read in k premises inline to n^k bodies.
- So deleting a concept's rules does not break its readers: the
  relation is read and nobody derives it, as with a stored relation
  nobody has written. **Hypothesis**, confirmed or refuted by a test
  that retracts a concept's only rule and reads a rule that depends on
  it: no error, no rows.
- This narrows the session's earlier claim that stored inferences must
  be checked. With the type inlined from the claim there is nothing
  inferred across rules to trust. What remains is a property of the
  rule set: two definitions disagreeing on a relation's type.

**Decided.** Not decided.

**Corrected**, same day. The last point of the entry above is wrong.
The maintainer asked how two definitions can disagree on a relation's
type and whether they are not then different rules. They are: two
rules deriving one relation at two types are two rules, each
consistent in itself. `ill-typed` in the engine is a verdict on one
rule, its head against what its own body infers
(`rust/dialog-query/src/rule/analyzer.rs`, `head_mismatch`; read), and
not on a set. So with the type inlined nothing across rules is left to
check for types. Not checked: what a reader at one type sees of rows
derived at another, and two rules giving one relation different
cardinalities.

## 2026-12-05, Designing: decomposed to typed fact reads and writes

**Decided** by the maintainer. To the supervising session's reading,
"inline everything means decompose down to typed fact reads and
writes, and remember which concept each read came from for display":
"Precisely this." And before it: alternatives need nothing of their
own, since an alternative only causes facts to be there to read.

So a stored definition holds typed reads and writes of relations and
nothing that refers to another definition; the presentation records
which concept a group of reads came from.

**Learned.** [`evidence-load-cost.md`](evidence-load-cost.md). A cold
query spends about half its time on rules the engine builds from each
stored body: heads split an attribute, covering rules onto the
attribute, implicit rules. 63% of hydrating one body recomputes the
canonical spelling and identity the bytes already are. An inductive
body pays for a failed deductive decode first.

**Hypothesis** (supervising session): the rules the engine builds at
load are the decomposition the maintainer has just decided on, done
at every load. If so, storing the decomposed form does it once at
compile. Confirmed or refuted by reading what head splitting,
covering and implicit rules produce, and by the cold query's time
with them stored. It sits against this session's earlier proposal
that a `do` of one subject is one rule with a wide head; which of the
two the stored form should be is open until that is read.

**Open**, carried: whether alternatives describing one entity combine
a fact at a time or a row at a time.

## 2026-12-05, Designing: alternatives, and two rules on one fact of cardinality one

**Asked.** Whether a concept's alternatives combine a fact at a time
or a row at a time. The maintainer: "I expect former and I believe
engine already works this way." And, of two local rules concluding
different values for one fact of cardinality one: pick what a read's
reconciliation would pick and drop the other, or keep both and let the
read pick; with a third he once considered, settling by the majority
of rules concluding each value, unsure whether it weakens determinism.

**Decided** by the maintainer, on the supervising session's
recommendation: both are kept and the read picks the winner, by the
reconciliation that settles two replicas writing at once.

**Opinion** (supervising session), not asked to be decided: against
majority. It is deterministic; it makes the answer follow how rules
are factored and not what they conclude, needs derivations counted and
the counts maintained, and lets a redundant rule turn a value. The
note of the majority idea was not found under that word in `notes/`,
`design/`, `research/` or the earlier transcript.

**Open**, being run: what the engine does today in each of these
cases, and whether alternatives do combine a fact at a time.

## 2026-12-05, Designing: what the engine does today, and a canonical form

**Learned.** [`evidence-load-cost.md`](evidence-load-cost.md), the
two later sections. The engine already does what the maintainer
decided and expected: alternatives combine a fact at a time (4 rows
from two alternatives of two many-valued members); two rules on one
fact of cardinality one are both kept and the read elects, by the
election that serves replicas; the loser returns when the winner is
retracted. Both hypotheses of the earlier entries are confirmed: a
reader of a derived relation is not broken by its rules going, and
the head split at load is the decomposition. Covering is not: it
undoes the split for a sole source.

**Proposed.** The canonical form in
[`design-source-map.md`](design-source-map.md): one body and a write
for each fact concluded, kind first, identity checked at commit and
not at load.

**Decided.** Not decided.

## 2026-12-05, Designing: the write-up, its review, and what a name does

**Written.** A guide chapter, `guide/src/definitions.md`, on the local
branch `docs/guide-definitions` (`e4162aa3`, not pushed): Bob's list
from text to stored facts and back, each listing marked run or
proposed. An independent review of the design followed it.

**Learned, run.**
- On the notation branch `concept` is a macro that pastes its body.
  Redefining `item` and writing the reader again left four rules of
  one name, old and new both firing.
- Reading one derived member requires the deriving body to match in
  full: an item with no name is not an `item`.
- The notation leaves `:control` out of the stored body, so a control
  read and a read of every layer have one identity.
- A negated read of several members of one entity is one premise and
  works; a negated conjunction of separate reads cannot be said.
- Pull does not check a rule body
  (`rust/dialog-repository/src/rules/error.rs:187`); the check at load
  is what makes a bad body inert and what keeps a body canonical.
- Stored against deduced, on main `9459be00`, volatile provider, two
  branches of one repository (not two replicas; equal-edition case not
  run). For a fact of cardinality one the value whose evidence is from
  the later commit wins; a deduced value's evidence is the newest fact
  its rule's body read, and the commit installing the rule does not
  count. In one commit the hash of the value decides. Neither stored
  nor deduced has priority, so a stored value over a deduced one holds
  only until the rule's inputs are written again. Cardinality many
  reads the union. Retracting the stored fact leaves the deduced one;
  removing the rule leaves the stored one. An inductive rule and a
  subscription both react to a fact that holds only by deduction (this
  refutes the supervising session's claim that triggers would miss
  them). An attribute premise does not see a deduced value where a
  concept read does. A read naming no layer sees every layer; session
  layers stand past every committed edition and so always win.

**Learned, argued and not run.** No source for a derived relation's
attribute meets the decisions as they stood: name and labels put the
name in every reader's identity; positions cross between alternatives;
a body's hash cannot be shared by alternatives; a minted one does not
meet across replicas. "A later view replaces the earlier" does not
hold for stored rules never recompiled. Retracting a definition two
authors share stops both (run earlier, evidence §1). Presentations
that point at canonical positions move with any change of order.

**The maintainer, 2026-12-05.**
- A concept is addressed by hash; a source map holds the hash and the
  name it had. A concept is not changed: a new one is defined and the
  name moved. A use whose concept is no longer named shows as
  `<name>#<hash segment>` and opens by hash, then history, then from
  the inlined form.
- "Alternatives are by head and I stand by it."
- Inclination, pushback invited: a definition of the same name and
  canonical head displaces the one there; under another name it is an
  alternative; a definition goes when all its names are gone, "names
  are like references in gc". Both choices need a way to be said.
- Datalogs, Dedalus among them, do not split stored from derived
  relations, and that should weigh in the decision.
- Two ideas put for comment: cardinality as the signal of replace or
  add; deductions as a layer whose lifetime is the tick.

**Opinions of the supervising session, not decided.**
- Liveness is derived, not enacted: a rule acts only if a live name
  reaches it; moving a name writes no retraction. Names are the only
  roots; a use is not one.
- A head is identified by declared attributes, as a claim's `:the`,
  and not by labels alone, or `todo{title,done}` and `item{name,done}`
  are alternatives of each other.
- Add or replace is said by the rule's own `:name`.
- A head that changes strands its readers silently; a warning is owed.
- Rule 4 of `design/relations/core.md` (stored or derived, never both)
  goes: a relation is a relation, as in Dedalus. Withdrawn with it: a
  `:derived` mark on a claim.
- Cardinality decides replace or add for a fact, which the election
  already does, and not for a definition: two rules of cardinality one
  may cover different entities, and a head may mix cardinalities.
- Deductions as a layer of their own, not `control:`, with a stated
  precedence against stored facts and a way to read one side. The
  measurement above is the case for it: today's order is by recency of
  evidence, which no author can predict.

**Open.** The maintainer's answer on roots and on what identifies a
head. Precedence of stored against deduced. Whether a deduced layer
can be addressed without materializing it. The written-tree option
against the presentation, now that a concept use is one read.

## 2026-12-05, Designing: one axis of layers, and what a retraction is

**The maintainer.**
- A layer for deductions, which a `claim` can name, so that a read
  chooses whether it reads deduced relations; a fixed layer is part of
  the relation's identifier, so a concept decomposes to a claim in
  that layer and is distinct from a stored claim of the same name.
- Asked whether one kind of rule, asserting and retracting into some
  layer, replaces deductive and inductive rules; and whether verbs for
  when a fact lands, beside layers for how long it lives, would serve
  better. On the layer alone deciding: "I think I'm maybe buying it."
- A retraction of a deduced fact can be defined. Two framings: it
  retracts and deduction concludes it again, so it has no effect; or,
  after propagator networks, a retraction asks "what if this was not
  true".
- Wants things reconciled "so no disagreements can occur".

**Opinions of the supervising session, not decided.**
- One axis. Landing now implies living while the match holds, so when
  and how long are not independent; a grid of verbs by layers has four
  cells of nine that mean something. The layer of the relation written
  says what a write means: deduction (holds while matched), control
  (one round), session and primary (written, kept).
- The stored effect carries no verb, only a fact or a retraction of
  one; `deduce`, `concept` and `view` are written forms that make the
  claim and the rule together.
- Retracting a deduced relation in a stored rule: the first framing,
  with a warning at install. What-if is a session layer's work, not a
  stored rule's.
- This revises "two core forms": one written form; the stored form
  names the layers it writes first.
- From memory, not re-read: Bloom's collection kinds and merge
  operators; Dedalus; truth maintenance in "The Art of the
  Propagator", which retracts premises and not conclusions.

**Learned, run** on main `9459be00`, volatile provider
(`scratch_whatif_tests.rs`, uncommitted).
- A retraction in a session layer masks the primary fact for a read
  through the stack, cardinality one and many, and what a rule deduces
  from it goes too. The branch read is unchanged. "What if this stored
  fact were not true" works today. The mask applies even to a read
  restricted to `memory:`.
- An assertion in a session layer is deduced from through the stack;
  nothing is stored.
- Retracting a fact that holds only by deduction returns `Ok`. On the
  branch nothing is written. In a session layer a tombstone is stored
  and the deduced fact is still read: a mask does not reach a deduced
  row. Not run: whether that tombstone later hides a stored fact of
  the same value.
- A deduced row keeps the body facts it cites, under internal names,
  and not the rule; a caller gets only standings. Nested derivations
  flatten to one list.
- A deduced row carries no layer. A read restricted to `memory:` or
  to `session:` returns it all the same, and `in: ?where` is left
  unbound for it.

**Follows.** A deduction layer is new work in the rule read path, not
a tag the engine already honours: the layer is a field of an attribute
scan only (`attribute/query/all.rs:71`). "Why does this hold" needs
the cited claims public, the rule at each step, and the tree kept.

## 2026-12-05, Designing: the primitive form of a fact

**The maintainer.**
- `:effect` becomes `:update`; then, in his own sketch, a key for each
  kind: `:when`, `:assert`, `:retract`.
- A primitive form names the resolved relation (`app.domain/name`),
  in updates and in `:when`, so that nothing is left to resolve.
- The fully desugared read should be settled, able to say the layer a
  fact is on and, later, its cause. Sketch:
  `(?layer claim/select {:the … :of … :is … :cause …})`.
- Formulas and resolvers are spelled by reference, not keyword:
  `dialog/claim`, `claim/one`, `claim/many`.
- Layers are identified by entities. A deduction's cause is derived
  from the facts it was derived from.
- Cardinality is not a field: a field can be a variable and
  cardinality cannot. It goes in the relation's name.
- All numbers live in one band; a type matters on a variable or a
  hole, not on a constant. A value may be a record.
- Deducing into `:memory` is fine: "select from that layer will see
  it, not that it will be retained." A deduction into `:control` may
  be wanted.
- Does not recall deciding that a session layer always wins; doubts
  priorities are needed, since rules can express them.
- A pitfall to avoid: a deduced relation that someone also stores
  into, which then competes with the deduction.
- A field to say whether a fact was deduced, as a boolean under an
  obvious name; not `:origin`, not extensional and intensional.
- Asked for a recommendation from prior art and not from his words.

**Opinions of the supervising session, not decided.** These replace
the earlier ones on one axis of layers and on verb-less effects, both
withdrawn.
- The kind of update is a key (`:deduce`, `:assert`, `:retract`), as
  SPARQL Update's `DELETE`/`INSERT`/`WHERE`, and as Eve's `bind` and
  `commit` into named databases (from memory). A layer is a place and
  nothing else. Deduction as a layer joined where a fact is with how
  it came to hold, and each wart met came from that join. The claim
  that a grid of verbs by layers has meaningless cells was wrong: it
  counted deduction among the places.
- One pattern in every set:
  `(layer claim/one|claim/many {:the :of :is :deduced :cause :this})`,
  with `(unless …)` in `:when`. `_` as the layer is any layer.
- No `:upsert`: an assert through `claim/one` succeeds the value
  there, as Datomic's `:db/add` on a cardinality-one attribute.
- `_` allowed in a retraction: `claim/one` takes the winner,
  `claim/many` every match.
- `:deduced` defaults from the claim: a use of a stored claim reads
  `:deduced false`, of a concept `:deduced true`. A fact stored into a
  deduced relation is then not read by its readers, on any replica,
  and nothing has to be refused; a warning at install is owed. This is
  near the `:derived` mark withdrawn earlier, as a default of the read
  and not a limit on writes.
- No priorities. A session layer wins because its writes stand later
  than every commit, which is the same rule and what a what-if needs.

**Learned, run** on main `9459be00` (`scratch_mixed_type_tests.rs`,
uncommitted).
- A read's type is applied before the election: with 7 and "seven" in
  one cell, a natural read gives 7 and a text read "seven" whichever
  is newer; an untyped read gives the newer.
- A cardinality-one write replaces only the newest claim of its own
  type group; all numbers are one group
  (`dialog-corpus` `tree.rs:1942`, `value.rs:659`). 7, "seven", then 9
  leaves "seven" and 9. With 7 and 8 both held, writing 9 leaves 7.
- Retracting the winner brings the earlier value back. A retraction
  takes no cardinality.
- No API retracts without naming the value; a `retract!` rule whose
  body reads the cell as one removes the winner, as many removes all.
- Read, not run: a read cannot bind a value's type to a variable
  (`constraint/type_of.rs:42`).

**Open.** The maintainer's word on `:deduce` as a key and on
`:deduced` defaulting from the claim. Whether a cardinality-one cell
holding an older value that returns on retraction is wanted.

## 2026-12-06, Designing: two forms, agreed

**Decided by the maintainer** ("I think we finally arrived to an
agreement").
- Two forms, and a rule cannot be both. One form for deductive and
  inductive rules "could be a pitfall because you can have a rule that
  is both". The single `do` is withdrawn.
  - `(deduce {:when #{…} :unless #{…} :assert #{…}})`
  - `(induce {:when #{…} :unless #{…} :assert #{…} :retract #{…}})`
- `induce`, not `update`. `:assert` in `deduce`, not `:then`.
  `:unless` is a key, not a wrapper.
- A formula is a relation spelled differently. Formulas and
  constraints may stand in `:when` and in `:unless`.
- One pattern for a fact in every set:
  `(layer claim/one|claim/many {:the … :of … :is …})`, the relation by
  reference, the attribute resolved, cardinality in the relation's
  name, a type only on a variable or a hole.
- A boolean field says whether a fact was deduced.
- Deducing into `:memory` is allowed; the layer says which reads see
  the conclusion. No priorities between layers.

**Proposed by the supervising session, not confirmed.**
- A member of `:unless` must not hold on its own (Datalog's negation
  of one atom; what `Negation(pub Proposition)` can hold). "Not both"
  is said by deducing the pair as a concept.
- The field's name `:deduced`, and its default coming from the claim
  (the maintainer: "I'm not sure").
- `_` in a retraction; `:cause` and `:this` as reserved fields.
- Every relation has a declaration, which `concept` and `view` write
  when none exists.
- A name keeps a definition active and moving it writes no
  retraction.

**Asked for by the maintainer.** The guide updated to this, covering
formula and constraint relations; a spelling settled for selecting a
collection in the primitive form; and the primitive forms typed, "not
just vibe it and make me call out every single form that was
overlooked".

**Method for the last.** The grammar is to be derived from the
engine's own types for a rule body, each production cited to the type
it stands for, with a table of every variant against its spelling and
"none yet" where there is none.

## 2026-12-06, Designing: the grammar derived from the engine

**Written.** The chapter rewritten to the two forms, on the local
branch `docs/guide-definitions-v2` (`fa6a09cc`, not pushed), with a
section "The primitive forms, completely": a grammar with the engine
type cited on each production, and a table of every construct a
stored body can hold on main `9459be00` against its spelling, marked
agreed, proposed or none yet. The inventory it was derived from is
kept at `engine-body-inventory.md` in the supervising session's
storage.

**Learned, read in code.**
- The fact pattern is the engine's attribute premise spelled again:
  `{assert: {the, cardinality, pick?, optional?}, where: {of, is,
  cause?, in?}}` (`rust/dialog-query/src/proposition/attribute.rs:33`).
  It is the only premise that binds a cause or a layer today.
- `pick` stands beside cardinality: last, all, max, min, and a
  deprecated top (`selective.rs:46`, `:208`).
- Six kinds of premise: attribute, optional attribute, concept,
  formula, constraint, resolver (`proposition.rs:36`). 28 formulas a
  rule may hold, 8 constraints, 5 `tree/*` resolvers; `notation/read`
  and `notation/analyze` are refused in a rule.
- A head is one concept of one entity `this` with one polarity; an
  inductive rule has `assert!` or `retract!`, never both
  (`rule/inductive/descriptor.rs:72`). The agreed `induce` with both,
  or with writes of several entities, needs a new body format.
- An author's stored rule cannot hold `reduce`
  (`ReduceInOpenRule`, `rule.rs:199`); `distinct` cannot be
  deserialized. Collecting in a stored rule is engine work.
- The engine refuses a negated optional read and a deductive rule
  negating its own conclusion (`rule/analyzer.rs:597`).
- A typed variable is storable; its type is written as raw bit masks
  through derived serde and not by its wire name.
- No spelling yet: concept `conforms`, a listed domain (`among`), a
  variable `:the`, `Value::Record`, sized number types, refinements.

**Proposed, for the maintainer.** Selecting within a cell by the
relation's name (`claim/one`, `claim/many`, `claim/max`,
`claim/min`); a keyed collection as `:the :domain/[symbol]` with
`:key ?k`; collecting across matches as an aggregator on a write's
value, `(distinct ?item)`, the write's other fields being the group.

## 2026-12-06, Designing: what 0.7's body format takes on

**Decided by the maintainer**, on reading the gaps between the agreed
forms and the engine.
- An `induce` with both `:assert` and `:retract`, and writes of
  several entities, are to be made storable: "This is why we were
  going on defining primitive forms."
- Aggregation in a stored rule is to be addressed, unless there is a
  good reason against.
- One pattern for stored and deduced facts is to be made true.
- A negated optional read, and a `deduce` negating its own conclusion,
  stay refused.
- `claim/one`, `claim/many`, `claim/max`, `claim/min`: ok.
- The layer of a deduction: the layer its asserted claim spells, and
  when it spells none, inferred from what it was deduced from. The
  same for a `concept` and a `view`, which spell none.
- Whether a fact was deduced is a field of the claim record, not a
  layer.

**Learned, read in code.** Why `reduce` is refused in an author's
rule (`rust/dialog-query/src/rule.rs:185`): "A computed value (a
count, a sum) is none of the claims it was computed from, so concluded
into an attribute it would compete with the claims stored there, and
nothing could be written through it. Where such a value belongs is not
settled". A keyed collection is, inside the engine, a variable
relation refined by its domain and the kind of its key
(`attribute/descriptor.rs:115`).

**Proposed by the supervising session.** A deduction that spells no
layer takes the layer of the newest fact it cites, the rule its cause
already follows. A type stored by its wire name. The reason `reduce`
was refused is answered by the `:deduced` field: a computed value no
longer competes with stored claims.

**Published.** `docs/guide-definitions-v2` pushed to origin at the
maintainer's word.

## 2026-12-06, Designing: the toggle, and a relation for each phase

**Asked by the maintainer.** The running example is a toggle; Bob
writes a short form and the chapter shows what it expands to; a view
is written `(view (?item :grocery/row {:html ?view}) …)` with the
markup bound in the body; each phase shows the formula or resolver
that takes its before to its after.

**Written.** `docs/guide-definitions-v2` at `f1a07fb6`, pushed.
Proposed relations: `notation/expand`, `notation/expand-step`,
`definition/resolve`, `definition/canonical`, `definition/shown`,
beside `notation/read` and `notation/analyze`, which main has.

**Learned, run** on main `9459be00`, volatile provider
(`scratch_toggle_tests.rs`, uncommitted, in a temporary extract).
- A toggle whose body reads a command in `control:`, reads `done`,
  applies `boolean/not` and asserts the result flips once a command:
  three commands gave true, false, true, one claim each time. It does
  not fire on its own write, and needs no retraction.
- The layer of a read is not in a rule's identity. Reading the command
  in `control:`, in any layer, or in `memory:` stores three bodies
  under one entity. Installing the `control:` reader and then the
  `memory:` reader on one branch left two `dialog.rule/source` facts
  on that entity, and the next command flipped nothing. Read in code:
  an attribute's identity holds its relation, cardinality, type and
  listed values, not its layer (`rust/dialog-query/src/identity.rs:8`).
  The layer in the pattern needs the layer in the identity.
- The stored toggle writes its typed variables as
  `{"primitive":{"bits":2}}`.

**Open.** A resolver reads content-addressed storage only
(`resolver.rs:13`), and a name moves; `definition/resolve` and
`definition/shown` were given a revision to read at, so a caller names
one. Whether that is the right way to let a relation read names.

## 2026-12-06, Building: the go-ahead

**Decided by the maintainer.**
- A formula with one input takes it bare: `(?done boolean/not
  ?flipped)`.
- The example is a toggle; Bob writes the short form and the chapter
  shows what it expands to; the view's head binds a variable for its
  markup and its markup holds the handler that invokes the command.
- The relations over text and forms are `syntax/read`,
  `syntax/analyze` and so on, after Racket; the cell is `form`; the
  columns are `start-column` and `end-column`. What reading gives is
  the form itself, quoted, with the comment as `:description`; a
  structured description, if wanted, is the analyzer's.
- No `:deduced` on a read unless its author asks ("Makes no sense why
  does it need to be deduced?"). The default from the claim is
  withdrawn; the field stays.
- The chapter shows the plan, not what comes out today.
- "Please go ahead with an implementation", and, going to sleep: "my
  hope is most of this can be implemented overnight so we can start
  using it to port things over".

**Read as.** The design of the chapter, built in the order of
[`plan.md`](plan.md). Phase: Building.

**How the night is run.** Two lines of work, each one worker at a
time: the engine against `main` from step 1, the notation against the
notation branch from step 9. Each step a draft pull request stacked on
the one before; nothing merged into `main`; no baseline, tolerance or
gate touched. A step whose criterion fails stops its line.

**Written.** The chapter at `c155b5b9` on `docs/guide-definitions-v2`,
pushed. It exposed: a handler is a fact inside a value, which no
pattern or value kind can hold; a view's own name is not a use;
canonicalizing needs the expanded form for the source map's order and
description.

## 2026-12-06, Building: the check-in after the first night

**Built.** Engine: #974 (the layer a rule reads is in its identity) and
#976 (a stored rule names its types), both green; step 3 (a head as a
set of writes) running. Notation: #973, #975, then #977, which
replaces them in mechanism.

**Backtracked.** #973 and #975 made the agreed spelling work by
rewriting it into the older spelling. The maintainer: "We didn't spend
all day discussing primitive forms and transformations phases just to
ignore it all. I'm disappointed." #977 rebuilds the notation on the
designed phases (read, expand, resolve, compile) with the primitive
forms as readable input, and deletes the rewrite. Not yet as designed:
expansion is a Rust step and not rules about syntax; queries have no
primitive form; no view, source map or canonical-form relation.

**Decided by the maintainer.**
- A value spelled as one value is stored as one value, a concept's
  record as much as a command's.
- A claim is identified by its name and its signature; two of one name
  and different types are both allowed.
- Every `:the` is `domain/name` and the domain holds a `.`; to be
  enforced. A concept gets no `:the` of its own: it uses a claim
  declared for it, or spells its relation in full, and `concept`
  expands to a claim definition and a `deduce` definition. (Not taken,
  the supervising session's call: deriving `concept.<ns>/<name>`.)
- Dialog does not say `tonk` anywhere; `dialog.command/…`.
- Warts are fixed at the cause: a dictionary key flattened to fit the
  engine, a rule that misses commands declared after it.
- The objective is the agreed model built coherently, "not pretending
  we built it while running something else".
- Commands. Two phases stay: asking, and the invocation that work
  happens under, "like bloom channel where you send something and
  receive something". The entity of a command's fact is derived from
  what it says; its channel is its layer. A claim declares it with no
  subject, `(claim (:todo/create {…}) {… :in :control})`; asserting
  `(:todo/create {…})` sends; a rule's `:when` reads what was
  delivered, binding the invocation when it wants one,
  `(?task :todo/create {…})`. No `:invoke!`, no `:perform!`, no
  library rule over a relation variable. Nothing is checked at
  delivery today; "when we'll have checks we'll simply assert more
  data on same invocation entity and in fact refusal would also be
  part of it".

**Learned, run.** The Perf gate failure on the notation stack was the
branch's older `neighbours()` in `rule/canonical.rs`, a reallocation a
call, fixed on main by #961 which the branch had missed by one commit:
22112 against 21708 reallocations on `rule-install`, and 21708 again
with that one file from main. Main merged into #964, #973, #975; the
gate passes on all three.

**Open.** `:name`: an assertion a built-in rule reacts to, or a
reversed relation. A rule that writes and has no name. Merging main
into `feat/notation-poc`. Expansion by rules about syntax.

## 2026-12-07, Designing: how a command is spelled

**Asked.** How a command is declared, sent and received, so that a
send writes no subject the author has to spell and a receive reads as
any fact; whether a rule that writes may go without a name, and how a
name is kept; in what order the rows of a repeat come; and what layer
a deduction takes when the facts it cites lie in several layers.

**Learned.** Every spelling set aside had one cause: a claim's entity
slot was being asked to say "derived". `command` removes the slot from
what is written. Built and tested on `feat/notation-engine`
(`rust/dialog-notation/src/phase/prelude.clj`, `tests/commands.rs`);
the formula's record is `{:relation … :payload …}`.

**Decided by the maintainer.**
- A command is declared with `command`, a written form like `concept`
  and `view`:

  ```clj
  (command (:grocery/toggle {:item entity})
    {:the :demo.grocery/toggle})
  ```

  It expands to an ordinary claim with `:cardinality :many :in
  :control` filled in, `(claim (entity :grocery/toggle {:item entity})
  {:the :demo.grocery/toggle :cardinality :many :in :control})`.
- A send is the short form, from a view's handler, a rule's conclusion
  or plain data: `:onchange (:grocery/toggle {:item ?item})`. The
  invocation's entity is computed from the relation and the payload by
  an ordinary formula, `entity/from`. A send in a rule expands to that
  formula as a premise and the write, so the primitive forms gain
  nothing new:

  ```clj
  :when   #{({:relation :demo.grocery/toggle :payload ?payload}
             entity/from ?invocation)}
  :assert #{(:control claim/many
              {:the :demo.grocery/toggle :of ?invocation :is ?payload})}
  ```

- A receive is an ordinary fact whose entity is the invocation,
  `(?invocation :grocery/toggle {:item ?item})`. It always writes the
  entity, as a variable or `_`. The short form is a send only: in a
  rule's `:when` or `:unless` it is refused, and the error shows the
  receive spelling.
- The payload is stored as one value. Two sends with equal payloads
  are one invocation.
- Set aside, each for one reason:
  - A reserved subject word, `(invoke! :grocery/toggle {…})`: a word
    in the entity slot that is no entity, which every reader of a fact
    has to know is special.
  - A variable subject on a send, `(?invocation :grocery/toggle {…})`
    in a conclusion: a variable no premise binds, the slot again saying
    "derived" in the place of an entity.
  - A reversed, payload-first spelling: a fact whose parts are out of
    the `(entity relation value)` order every other fact keeps, the
    slot moved rather than removed.
  - A `!` mark on the relation, `(:grocery/toggle! {…})`: "derived"
    said by a variant of the name, one relation with two spellings for
    renames and uses to keep apart.
  - A keyed record on one `:command` relation,
    `(:command {:grocery/toggle {…}})`: a command's name becomes a key
    in a value, outside what `:the`, the source map and renames track.
- A rule that writes and has no name is stored but not active: a name
  is what keeps a definition active. `:name` on a rule is an assertion
  a built-in rule reacts to.
- The rows of a repeat come in the order of the positional attribute
  they are read from. To order them by something else, derive a second
  positional relation and read the rows from that.

**Decided by the supervising session, unattended, open to overruling.**
The layer of a deduction that cites facts in several layers is the
topmost layer of the stack among them, not that of the newest fact.
This replaces the proposal of 2026-12-06, "what 0.7's body format
takes on".

**Open.** Whether a write of a command under an entity its author
spells, `(task:1 :todo/create {…})`, is refused now that `command` is a
claim of any entity.
