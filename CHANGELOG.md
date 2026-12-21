# Changelog

What changed, what it may break, how to move across, and why we did it.
Entries are grouped by the change a reader has to understand, not by
commit; each links the pull request that landed it and the note that
argues it in full. Newest first.

Versions follow [semver](https://semver.org) over two surfaces: the Rust
API, and what a replica stores and syncs. While dialog is 0.x, a change
that breaks either one bumps the minor version, and anything else bumps
the patch. The whole workspace shares one version. `0.1.0` is the commit
tagged `tonk-2026-10-03`, the last of the date tags. [RELEASING.md](./RELEASING.md)
says how to cut a release.

## Unreleased

### A test can hold a remote-fs GET after its read, behind the `helpers` feature

[#1164](https://github.com/dialog-db/dialog-db/pull/1164), replacing
[#1104](https://github.com/dialog-db/dialog-db/pull/1104) when
feat/m1.2 was consolidated into the integration branch (#1172).

`dialog_remote_fs::simulation::hold_get(digest)` returns a `GetHold`.
The next `archive.get` of that block reads as usual, reports what it
found to the hold, and waits in flight until the hold is released or
dropped. Only the next GET is held.

What this changes for you:

- New, behind the `helpers` feature: `simulation::hold_get` and
  `simulation::GetHold`. A build without the feature compiles the GET
  path as before, with no hold code in it.
- Gone: #1104's `simulation::hold_gets` and `simulation::Hold` (with
  `Hold::reached`), which held every GET of a block and cost one atomic
  load per GET in every build.
- `it_does_not_answer_an_abandoned_get_after_an_upload` parks its GET
  with the hold instead of racing the filesystem, so it no longer fails
  on fast runners.

Why: the test needs a GET that has read and not answered, and it used to
win that moment only by chance (#1103, #1146). Keeping the hold behind a
feature keeps it out of the read path of every build that ships.

### Breaking: a read naming no layer reads where it is evaluated, and a claim says no layer

Milestone 1.2, C1 part 4 (decision A'). This decision was taken by
agents on 2026-12-20, to confirm with the maintainer.

A read that names no layer elected one value across every layer, so a
`select` of a title answered the session's draft as soon as one was
written, and a claim could say `:in :session` to change what every read
and write of it meant. Now a read naming no layer reads where it is
evaluated. Evaluated directly, a `select`'s read, a page's top-level read
or a premise of an `induce`, `assert`, `retract` or `effect` rule, it
reads `:in :memory`, the primary, for a stored relation and a deduced one
alike; a deduced one is then evaluated within the primary. A member of a
definition's body, a concept's, a view's or a `deduce`'s, reads in the
layer the definition is read in, to any depth, so a definition read
`:in :session` reads its members in the session. A member naming a layer
keeps it. A claim says no layer: where a fact is kept is written on the
fact, read or written. Writes naming no layer still go to `:memory`. The
election across every layer is spelled `:in _`.

What this changes for you:

- An unmarked `select`, `(select (?t :todo/title ?x))`, answers what the
  primary holds: a value only the session (or another layer) holds is
  not answered, and of two values the primary's is. It answered the
  value elected across every layer; write `(?t :todo/title ?x :in _)` for
  that.
- A premise of an `assert`, `retract`, `induce` or `effect` rule naming
  no layer reads the primary; it read across every layer. A rule that
  must see the session writes `:in :session` on the premise, one that
  must elect across every layer `:in _`.
- A read of a concept or a view naming no layer, in a `select` or a
  page, evaluates it within the primary: its members naming no layer read
  the primary, and its members naming a layer keep it. Read `:in
  :session`, its members read the session. Read `:in _`, it elects across
  every layer as a bare read did.
- A definition read in another's body reads in the layer the outer read
  names, to any depth; a member naming a layer keeps it at every depth.
- A member written `:in _` inside a definition is still stored as a
  blank, and so is read in the layer the definition is read in (#1139,
  kept for v0.6). With a read naming no layer reading the primary, such a
  member no longer elects across every layer on the default read path: a
  concept `(?t :todo/title ?x :in _)` selected naming no layer answers
  the primary's title. Read the definition itself `:in _` for the
  election across every layer.
- A fold read directly, `(count …)` or `(distinct …)` in a select or in
  a map-form `induce`'s premise, naming no layer folds what the primary
  holds, as the read does; the fold's relation, named by a hash of what
  it reads, includes the layer, so its name changes. A fold in a
  definition's body folds where the definition is read, as before. A
  fold in an `effect`'s premise is still refused at the check, as it was
  since #1154 (pinned by `it_refuses_a_fold_in_an_effects_premise`).
- A select's report relation, a relation of the notation's own that is
  never stored or synced, is named by a one-pass hash of its rule's tree
  in place of the tree's content reference, which re-encoded each node
  under its parent and cost more the deeper the tree (every read naming
  a layer deepens it). Measured with callgrind per submit (check, apply,
  select over 50 to-dos) against `feat/m1.2` before this change: an
  unmarked concept select 88.75M → 44.90M instructions, an unmarked
  view select 77.43M → 40.69M; the default layer alone had added
  about 8% to each before the site was hashed once.
- A concept, view or `deduce` whose every member names its own layer,
  `(concept (?t :todo/pinned {:title ?x}) (?t :todo/title ?x :in
  :session))`, read in a named layer (`:in :memory`, the default of an
  unmarked read, or a bound `:in ?l`) is now evaluated within it, each
  member in the layer it names, and its deduction lies in the layer read.
  It answered only where its deduction's topmost cited layer was the one
  read, so an unmarked read answered nothing; a body citing two layers
  no stack orders no longer fails such a read with
  `EvaluationError::UnorderedLayers` (read `:in ?layer` with the layer
  free, or `:in _`, it still does). This is a change to `dialog-query`
  (`DeductiveRule::within_layer`). The named-layer and the free-layer
  reads disagree: `:todo/pinned`, whose one member reads `:in :memory`,
  read `:in :session` answers the primary's title in the session, while
  read `:in ?l` with the layer free it is not evaluated within a layer
  and answers the title in the primary alone, not once a layer.
- An attribute read of a relation derived on a cycle of rules naming its
  layer by a constant, which every unmarked read now does, answers what a
  read naming none answered, the fixpoint's rows, as a recursive concept
  read `:in` a layer already did. It failed with "derived on a cycle of
  rules … not supported there". A layer the read binds is still refused.
- A view kept as a shape and placed in another (a call), or selected,
  reads its body in the layer the call or the select names: a call read
  `:in :session` places the callee's body with `:session` on its members
  naming no layer, and a select naming no layer reads the shape's body
  in the primary. A call naming a layer was refused,
  `ShapeError::Called`; a select of a shape naming a layer was refused
  too, as a read of a shape's value other than by a select. A shape read
  in a layer a variable names, by a select or a call, is refused,
  `ShapeError::LayerVariable`, a new variant naming the remedies (a
  constant layer, or `:in _`).
- `(claim (:x/y text :in :session) …)` and `(claim (:x/y text) {:the
  :app.x/y :in :session})` are refused at the check,
  `Error::ClaimLayer`, a new variant naming the layer and the remedy,
  `:in :session` written on the facts; nothing of the document is
  written. `Error::Layered`, a claim saying two layers, is removed.
  `Claim::layer` is `None` for every claim a document declares;
  the claim a `!` name derives keeps `channel`, so `(:x/y! …)` reads and
  writes the channel as before. A claim declared in the channel, which a
  page's handler could post and a write of which went to the channel, is
  now written `:in :channel` on the fact, or sent by its `!` name.
- A claim declared under a `!` name, `(claim (:demo/go! …) …)`, is
  refused at the check, `Error::BangClaim`, a new variant naming the
  remedy: declare `:demo/go` and send `(:demo/go! …)`; `:demo/go!*`
  likewise, declaring `:demo/go*`. It was the claim
  the `!` name read, kept in the channel by its `:in :channel`; saying no
  layer, it would have kept its facts in the primary. A concept may still
  be named `:x/y!`: it derives and is never written.
- The notation's fixtures and tests are ported: the layered todo's
  `:layer/hidden`, `:sidebar/destination`, `:sidebar/dragging`,
  `:sidebar/over` and `:list/dragging`, the chat's page channel and
  window, the paged query's window, the notebook's `:notebook/retitled`
  and the draft of `tests/layers.rs` write and read `:in :session` on
  every fact; the haiku todo's command status is written by its `!` name;
  tests that meant the election across every layer read `:in _`.

Why: one place answers what a read naming no layer means, where it is
evaluated. A select no longer changes its answer with what a session
holds unless it says so, and a definition stays reusable in any layer,
as SPARQL's `GRAPH` scopes a pattern. A claim saying a layer made one
spelling of a fact mean different layers in different documents (R46 to
R48 agreed claims lose `:in`).

#### Compatibility and migration

- Rules whose premises name no layer compile differently: an `induce`,
  `assert`, `retract` or `effect` rule's premise naming no layer is
  stored `:in :memory` where it was stored with a blank layer, so such a
  rule has a new identity. Concepts, views and `deduce` rules compile as
  before (their unmarked members stay blank) and keep their identities.
  `rule_identities.rs` records the fixtures' new identities: twelve
  inductive rules move, among them the grocery flip written as an effect
  (#1154), `rule:F5kHQWoA4PJr3Ti21ssBDodNDK6g1s7fjoUuhsf4kBWd` to
  `rule:GYU7kfYDjSiB642kT2t4vYWDjypVyGbpDZh3KhGeQh6f`, as its premise
  reading `:grocery/item` names no layer. An effect whose only premise
  is its command keeps its identity. A peer's rule in the retired
  premised-`assert` form, its premise blank, is written `:in _` to
  compile to the identity it is stored under.
- A rule stored by an earlier release, its premise blank, is not
  rewritten: it loads and answers under its identity as stored, electing
  across every layer (pinned by `default_layer.rs`
  `it_answers_a_rule_stored_with_a_blank_premise_as_stored`, the
  grocery toggle `rule:Be38Z7rhqWNHacS5c9TxC1EmFpNwuVzwVmkkSGZ7ThLL`
  arriving through a pull). Written now with `:in _` on the premise, the
  same rule compiles to that identity.
- Every document submitted again after upgrading stores a second
  inductive rule beside each old one whose premise named no layer: the
  old rule keeps electing across every layer, the new one reads the
  primary, and both fire on the same trigger. Where the session holds a
  value the primary does not, the two read different values in one
  firing, and an unstarred head can be written twice with two values.
  Retract the old rules before submitting again: the entities a
  submission reports as installed, `Did::Installed` (an inductive rule's
  marked `Installation::Induction`), are the document's rules, so keep
  them from the earlier submission and retract each old inductive one by
  its entity, `(retract rule:…)`. Failing that, `(claim (:rule/source
  any) :dialog.rule/source) (select (?r :rule/source _ :in _))` lists
  every rule the branch stores, deductions included, each as its encoded
  body, not by the document that wrote it. `Branch::upgrade_rules`
  does not do it: a blank premise is a rule an author may still mean, and
  nothing stored says which document wrote it. A helper that retracts the
  rules a document replaces is open.
- An older release reads what this one writes: nothing new is stored but
  a layer constant on a premise, which it already reads. It answers a
  read of a definition pinned to its own layers `:in` a layer as it did,
  by the topmost layer the deduction cites.
- A document author writes `:in :session` (or the layer meant) on every
  fact of a relation whose claim said `:in`, reads and writes alike,
  drops `:in` from the claim, and writes `:in _` where a select or a
  rule's premise meant the value elected across every layer. A fact of
  several relations takes no `:in`: split it into one fact a relation.
  An embedder calls nothing: no stored fact moves, and no
  `Branch::upgrade_rules` is needed.

### Breaking: a branch stores its attributes, each an identifier, a type and a cardinality

[#1150](https://github.com/dialog-db/dialog-db/pull/1150) (milestone 1.2,
C5-1; R53 and R54 in `design/notation-requirements.md`; decision D2 in
`design/notation-handoff/2026-12-19-c5/plan.md`).

An attribute is an identifier, a type and a cardinality. Until now a
branch stored none of them: the notation held the attributes a document
declares in memory, so a document declaring nothing could not resolve an
attribute from the database. A branch now stores each attribute's
declaration as engine-written facts on the attribute's entity,
`the:<reference>` (`AttributeDescriptor::reference`), under the reserved
`dialog.attribute/*` names: `identifier` (the relation, or a collection's
`domain/[symbol]` or `domain/[position]`), `type` (the type's entity,
`text:`, when it has one), `cardinality` (`one` or `many`), `among` (the
values it lists, as a list, when it lists any) and `description` (when it
says, cardinality one). The engine writes them where an application
declares an attribute, which is what a document's claims are to go
through; installing a rule declares nothing. Two attributes over one
identifier under two types are two entities, and a read lists both.

What this changes for you:

- New: `Transaction::declare(&AttributeDescriptor)` declares an
  attribute, written at the commit as machinery. The attribute's entity
  then holds exactly that declaration: a fact held beside it (a peer's
  other type, another description) is withdrawn, which repairs a
  declaration set aside for it; a declaration with no description keeps
  the description held. Declaring one held exactly writes nothing, and a
  transaction left with nothing else to write mints no revision. An
  identifier under `dialog.` is refused there, `DeclarationError::Reserved`. `Transaction::undeclare` withdraws
  every `dialog.attribute/*` fact held on the attribute's entity,
  whoever wrote it, so the attribute is then neither listed nor set
  aside. Of a `declare` and an `undeclare` of one attribute in a
  transaction, the later wins.
  `Branch::attributes()` reads them back:
  `.named(&The, env)` lists every attribute of an identifier, all types
  and cardinalities at once, `.get(&Entity, env)` the one on an entity,
  and `.all(env)` every declaration the branch holds. Each answers a
  `Declared { attributes, set_aside }`; `.get` answers the
  `DecodedDeclaration`.
- New in `dialog_query::attribute`: `Declaration` (its `of`, `read`,
  `assert_into`, `retract_from`, `of_deductive` and `of_inductive`),
  `DecodedDeclaration`, `DeclarationError`,
  and the `dialog.attribute/*` relations in `attribute::declaration`; in
  `dialog_corpus::tree`, `ATTRIBUTE_STORAGE` and `is_attribute_storage`.
- `Transaction::declare` and `undeclare` are the only way to write
  `dialog.attribute/*`. An application's own write of one, a plain write
  or a statement it defines calling `Update::record`, into the primary
  or a layer, is refused, `CommitError::Fact(ReservedRelation)`, and
  writes nothing: these names are not among those `Update::record`
  writes as the engine's own (`is_engine_written`).
- A peer's declaration that is no attribute here (a type word naming no
  type, no cardinality, two types or identifiers, an identifier naming no
  relation or under `dialog.`, one missing a part or altered, so that it
  is not the attribute its entity names) is never read as an attribute:
  it is in `Declared::set_aside`, with the entity and the
  `DeclarationError`, and every other declaration and fact reads as
  before. A description that is not text is left out and reported there
  too, and its attribute stands. Two spellings of one type
  (`Text`, `text:`) are one type, and listed numbers read back as the
  declared type.
- Under no declared type, a listed number read back from a declaration
  may be in another number form of the same value (the integer `2` as
  the natural `2`): the same number to the attribute's identity, and to a
  pick ranking by the list (below).
- A field picking `top`, `min` or `max` over listed values ranks a claim
  of a listed number held as another type (the integer `2` where the
  natural `2` is listed) where the list places it; before, it ranked as
  unlisted.

#### Compatibility and migration

- What a replica stores changes: a declaration writes
  `dialog.attribute/*` facts. Nothing stored is rewritten, no key
  changes, and no rule's identity moves.
- An older replica holds no declarations. Opening it with this release
  reads as before; `Branch::attributes` answers only what was declared
  since. The declarations of the rules it already holds are written by
  the one-off upgrade C5-4 lands (`Branch::upgrade_rules`); until then an
  embedder can declare them with `Transaction::declare`.
- An older release reading what this one writes ignores
  `dialog.attribute/*`: the names are reserved machinery, read by no
  rule and refused to its applications, so it syncs them as facts and
  answers nothing different.
- Embedders: nothing to run for this change.

Why: the notation is to resolve an attribute, and refuse an ambiguous
one, from what the database declares (R54), and a dormant effect needs
the attributes a branch holds; neither can read declarations held in one
process's memory.

### Breaking: a top-level `assert` or `retract` with premises is refused; write an `effect`

[#1154](https://github.com/dialog-db/dialog-db/pull/1154) (target notation C4, R58, OQ8; the port of the
fixtures after [#1140](https://github.com/dialog-db/dialog-db/pull/1140)).

A top-level `assert`, `retract`, `assert*` or `retract*` with premises
after its head and attributes, `(assert (?item :grocery/done ?flipped)
:name :grocery/flip (_ :grocery/toggle! {:item ?item}) …)`, is refused at
the check, `Error::PremisedWrite`. The message says to write an effect
instead. A top-level `assert` or `retract` with no premise writes once,
as before. What is written whenever a fact comes to hold is an effect,
`(effect (_ :grocery/toggle! {:item ?item}) :name :grocery/flip …
(assert (?item :grocery/done ?flipped)))`, or the core `induce` it
expands to. The refusal is raised before any rule about syntax takes
the form, so a document's own rule that writes one is refused too.

What this changes for you:

- Write each named premised `assert`, `retract`, `assert*` and
  `retract*` as an `effect`. Its head is the premise it fires on, a fact
  of a stored claim, usually the command; `:name` follows the head; the
  other premises follow; and each head the old form wrote becomes an
  `(assert FACT)` or `(retract FACT)` in the body. The fixtures do this
  for their named rules: the chat's five, the grocery list's flip, and
  the haiku todo list's add, mark-done and retitle.
- A premised write with no name may be written as the core `induce` it
  expanded to, `(induce {:when #{premise…} :assert #{head}})`, which is
  the same rule under the same identity, or as an effect, which names it
  and makes it revocable. The layered todo, notebook, table and todo
  fixtures, and the tests, write their unnamed ones as the core
  `induce`.
- `Error::PremisedWrite` is a new variant. A form that was refused
  another way while premised, such as `(assert* (fact) premise…)` with a
  head not in a list, is now refused as `Error::PremisedWrite`; the
  prelude's refusals of a malformed `assert*` or `retract*` now speak of
  a write made once.
- The warning on an `induce` written with `:name` and no `:on`
  (`dialog_notation::UNREVOCABLE`) no longer arises from a premised
  `assert`, which is refused; it arises only from a core `induce`
  written so.
- An effect read through `phase::read` with a comment above it takes
  the comment as its `:description` after its `:name`, where the prelude
  looks for the name, rather than right after the head.
- The check now refuses a list that would hold itself in an effect's
  premises, `Error::Circular` or `Error::BoundTwice`, as it does in a
  `deduce`, an `induce` and a concept.

Why: once `effect` landed, the premised top-level write was retired
(R58: "assert / retract meant to be prelude macros and I do think we
could retire them", OQ8). A top-level write writes once. A rule that
writes whenever a fact holds is an effect, which says what it fires on
and is called by a name a revoke takes. Kept, the premised form made a
rule whose name was stored nowhere, so no revoke could reach it. It is
refused at the check, where its author can act on it (design
principles, "What is accepted runs"), never later.

#### Compatibility and migration

- Nothing stored is rewritten. A rule a replica holds that was written
  as a premised `assert` or `retract` is an unlabeled inductive rule,
  and it keeps its body and identity, loads, and fires as before, from
  its own replica or from a peer. Only writing the form is refused.
- A named premised rule rewritten as an effect is another rule, with
  another identity: an effect's name and trigger are part of what it is.
  Submitting the effect beside the old rule leaves both installed, and
  both fire. To migrate, retract the old rule by its entity and submit
  the effect in its place, in one document: `(retract rule:…)
  (effect …)`. A revoke by the effect's name, `(retract (effect
  :grocery/toggle! :name :grocery/flip))`, does not take the old rule,
  whose name was never stored; it reports that it took nothing. The
  fixtures' moved rules are the grocery list's flip (from
  `rule:Be38Z7rh…`), and the haiku todo list's add (from
  `rule:9yhyuf1e…`), mark-done (from `rule:Fhko5SJW…`) and retitle (from
  `rule:CJ3yE9Cu…`), and the chat's five named rules (`:chat/message`,
  `:chat/entry`, `:chat/create`, `:chat/open` and `:chat/scroll`), whose
  identities no test pins.
- An unnamed premised rule rewritten as the core `induce` it expanded to
  is the same rule, and needs nothing run.
- An effect is a labeled inductive rule, as #1125 and #1140 store it.
  v0.5.0, and a build of this line from before #1125, cannot read its
  body; they set it aside as `dialog.rule/invalid`, and every other rule
  and fact answers as before.

### Breaking: a document that writes a concept's relation is refused at the check

[#1130](https://github.com/dialog-db/dialog-db/pull/1130) (milestone 1.2;
finding 4 of #1097, the coordinator's call on its question 2, to
confirm).

A concept derives its relation from the relations its body reads. A
document could still assert or retract a fact of that relation,
`(assert (todo:1 :todo/home {:name "Away"}))`, or a rule could write
one, and the concept then answered the written fact beside what it
derives. Such a write is now refused at the check, naming the concept
by its relation and the relations its body reads, which are what a
document writes instead.

What this changes for you:

- A write of the attribute a concept or a view derives into is refused,
  `Error::Derived` ("`:todo/home`, a concept: a concept is read and
  never written; write the relations it reads instead, `:todo/name`,
  `:todo/where`"), however the document names it:
  - an asserted or retracted fact;
  - a write of an `effect` or an `induce`, with or without `:in` (but
    into the channel, below);
  - a primitive fact asserting the attribute in full;
  - a second claim declared over the attribute;
  - a retract by pattern, `(retract (i:1 :item/card _))`.
  The attribute is derived whether the concept's claim is inferred or
  declared, a `view/html`'s included; of two claims of one name, only
  the one the concept derives into. The check applies whether the write
  comes before or after the definition. A rule retracting the concept
  and a concept defining it anew in one document leave it derived.
  Nothing of the document is kept. Write the relations the concept
  reads.
- A `deduce` that concludes into a concept's relation is accepted, as
  before, and so is a write of it into the channel, `(:item/card!
  {…})` or `:in channel:…`: a page's host checks a handler's send again
  each time it fires, so refusing it would break a handler accepted
  before the concept was defined. A read of the relation in no layer
  sees the send for the round it holds, a recursive concept's own
  premise among them (to confirm: refusing the concept instead where a
  handler sends into its claim).
- A concept defined and its rule retracted in one document leaves the
  relation a plain claim's.
- The check knows a concept from the documents the analyzer has
  checked. An analyzer opened fresh over a branch holding only the
  concept's stored rule, and a rule written through `dialog-query`'s
  Rust API, do not meet it. Nor does a primitive assert whose `:the` is
  a variable; and in form-by-form checking, a concept refused after it
  was analyzed is still taken as deriving its attribute.

Why: a concept is derived, like a relation a Datalog rule derives or a
SQL view that is not updatable. A fact written under it answers beside
the derivation and is never taken back by it. Writing through a concept
can be added later without breaking a document; refusing it later
would break documents that rely on it.

#### Compatibility and migration

- Nothing stored is rewritten, and nothing new is written: an older
  release reads what this one writes. A fact of a concept's relation an
  older release, or a peer, wrote is still read, and is not re-checked.
  The replica opens and unrelated reads answer as before. For the
  subject it is of, such a fact can stand in place of the row the
  concept derives until it is retracted: a value the record does not
  hold hides the row (pinned as a finding,
  `it_hides_a_concepts_row_behind_a_peers_fact_of_its_subject`). The
  same holds of a fact this release wrote under a declared claim before
  a concept was defined over it.
- An inductive rule already stored on a branch that writes a concept's
  relation keeps firing: what is stored is not re-checked. That holds of
  one an older release kept, one a session that never checked the
  concept kept, and one this session kept before the concept was
  defined over its claim (to confirm: refusing the concept there
  instead).
- Such a fact can be taken away by a primitive retract naming the
  attribute in full, `(induce {:retract #{(:memory claim/one {:the
  :xyz.item/card :of i:2 :is …})}})`, which is let through; a retract
  through the concept's claim is refused. That a stored fact of a
  concept's relation is set aside and reported, not answered beside
  the derivation, is not built (to confirm).

### A deduced relation read `:in` a layer is evaluated within that layer

Milestone 1.2. This decision was taken by agents on 2026-12-19, to
confirm with the maintainer: SPARQL's `GRAPH ?g { … }` semantics, made
in the engine for every deduced relation, a concept or a `deduce`, that
is not derived on a cycle of rules.

A rule is stored with no layer, so its body read each relation across
every layer and elected one value before any reader asked: a read of a
deduced relation `:in` a layer only filtered that one value, which lay
in the topmost layer its body cited, and failed with
`EvaluationError::UnorderedLayers` where it cited two layers with no
order. Now a read naming a layer, by a constant or a variable, evaluates
the rule's body within that layer: each member of the body that names no
layer is read in it, a deduced relation or concept read in the body is
evaluated within it too, to any depth, a member negated with `unless` is
tested within it, as `FILTER NOT EXISTS` inside a `GRAPH`, and an
optional member is read within it, as an `OPTIONAL` inside a `GRAPH`. A
member naming its own layer keeps it, as SPARQL's inner `GRAPH` wins
over an outer one. A bare read and `:in _` elect across every layer as
before, and place a deduction in the topmost layer it cites. A relation
derived on a cycle of rules is not evaluated within a layer: it keeps
the behaviour it had before (see below).

What this changes for you:

- `(?t :todo/one {:title ?x} :in ?layer)`, with `?layer` free, answers a
  row a layer that holds the concept, with `?layer` bound to each, as the
  relation read `(?t :todo/title ?x :in ?layer)` does. It answered one
  row, the value elected across every layer. A `deduce`'s relation read
  the same way answers the same.
- `:in :memory` answers the primary's value though the session holds one
  too; it answered nothing. `:in :session` answers the session's, as
  before.
- A deduction whose facts are split across layers (a title in the
  primary, a rank in the session) answers in no layer for a read naming
  one; it answered in the topmost layer it cited. A bare read still
  answers it.
- Such a read of a body naming no layer no longer fails with
  `EvaluationError::UnorderedLayers` where the facts lie in two layers
  with no order: it answers in neither. A body whose premises each name
  their own layer is not evaluated within the read's layer, and still
  raises it.
- A member negated with `unless` and naming no layer, read in a layer,
  tests that layer alone: a block written in the session no longer hides
  the deduction read `:in :memory`. A bare read tests every layer as
  before.
- A body member written `:in _` cannot be told from one naming no
  layer, as both are stored as a blank: read in a layer, the outer layer
  fills it. Telling them apart needs a change to what is stored, and is
  open.
- A concept that reads a member in a named layer, `(?t :todo/flag ?f :in
  :session)`, read `:in :memory` answers the primary's other members
  beside the session's flag; it answered nothing, since its one
  deduction lay in the session.
- A rule that folds is not evaluated within the layer: what a fold takes
  of the outer layer is not decided yet.
- A recursive relation or concept, derived on a cycle of rules, keeps
  the behaviour it had before: its fixpoint keeps no layer, so read `:in`
  a layer it answers what a bare read answers, every row across every
  layer. A member of a body reading one, `(?x :g/reach* {:to ?y})` in a
  concept read `:in :memory`, is left reading every layer, while the
  body's other members read in the layer. Evaluating a cycle within a
  layer is open.
- An optional member read within a named layer, or binding each layer,
  runs once the layer is bound: `:in :memory` answers the primary's
  title with no flag where only the session holds a flag. Read `:in` a
  named layer, the layer is bound before any member runs, so a body
  whose one positive member names its own layer reads its optional and
  negated members in the layer named; read `:in ?layer`, the layer free,
  such a body binds no layer and is not evaluated within one, so its
  negated and optional members test every layer, as before (open).
- A rule that cannot be evaluated within the layer read fails the read
  with `EvaluationError::UnlayeredRule`, a new variant (a match over
  `EvaluationError` needs an arm for it), rather than answer it with the
  rule elected across every layer.
- An optional read `:in ?l`, with `?l` bound by an earlier premise, no
  longer fails with `EvaluationError::Assignment` ("Cannot assign
  variable") where the entity holds nothing in that layer: it answers
  the row with the value absent and `?l` still the layer it was bound to
  (`OptionalAttributeQuery`, pinned by `it_keeps_a_bound_layer_on_a_miss`).

Why: the notation's check already counts a deduced relation read `:in
?layer` as many values a subject (R45, R11), and a relation read `:in` a
layer answers that layer's value; a deduced read of the same relation
answered another thing, one value, none, or an error the check could not
foresee. The maintainer agreed on 2026-12-11 that reads narrow the
inputs (`design/notation-integration.md`, "Which layer a deduced fact is
in").

#### Compatibility and migration

- Nothing stored is rewritten, and no rule's identity changes: the rule
  evaluated within a layer is made from the stored rule as it is read,
  never stored, and cached beside the branch's plans, with its plans
  cached under the stored rule's identity and the layer read. A peer's rule
  stored before this change answers per layer under its identity
  (pinned by `concept_layer_tests` in `dialog-repository`). No
  `Branch::upgrade_rules` is needed.
- An older release reads what this one writes, as nothing new is
  written; it answers a deduced read `:in` a layer as it did, the one
  value elected across every layer, filtered by the layer.

### `(retract (s :a _))` retracts every fact it matches

[#1131](https://github.com/dialog-db/dialog-db/pull/1131) (target notation C4,
migration step 5).

A retraction at the top level with no premise may hold `_` as its entity
or as a value: it retracts every stored fact the pattern matches. `(retract
(todo:1 :todo/tag _))` retracts every tag of `todo:1`, `(retract (_
:todo/tag "a"))` the tag `"a"` from every entity, and `(retract (_ :todo/tag
_))` every tag there is. Each field of the fact is retracted on its own, so
an entity holding one field and not another has the one it holds
retracted, and every claim of a field is retracted, not the one a read of
one value elects, as a retract with premises already does.

What this changes for you:

- A top-level `retract` with `_` and no premise is taken; it was refused,
  "a write with no premise needs a value" or "needs its entity".
- The core form takes it the same way: an `induce` with no premise whose
  `:retract` holds `_` retracts by pattern.
- Refused at the check, `Error::Refused`, each until it is decided: a `_`
  inside a value (`{:x 1 :y _}`); `_` as the entity with more than one
  field, which would retract each field of every entity rather than the
  fields of the entities holding all of them; a concept, which holds no
  stored fact to take (a relation another rule deduces into is not yet
  told apart and is taken as a no-op, as a retract of one value of it
  already was, #1137); and a retract by pattern
  beside another write in one `induce`, which would read what that write
  stages. Taking any of them later is additive.
- A variable in a `retract` with no premise is still refused: `_` is the
  pattern.
- `_` as a layer, `:in _`, is still refused, `Error::Unplaced`.
- An entry of a collection with its key or value left out, `{"N1" _}`,
  is still refused: what it retracts is not decided.

Why: cleaning up after a gesture, such as a drag, retracted each value by
a rule of its own, where a pattern retracts them in one write (the
migration measured nine such rules in `layered-todo.clj` that five would
replace). It is also the shape revoking an effect by its trigger and name
is to take, `(retract (effect :app.todo/toggle :name :app/flip))`, which a
later change builds.

### `command` is gone: a command is a claim, sent by its `!` name

Milestone 1.2, C1 (R46–R48 in `design/notation-requirements.md`). The
`command` form of the prelude is removed. A command is declared as any
claim, `(claim (:todo/add {:title text}) :app.todo/add)`, and sent and
read in the channel as `(:todo/add! {…})`, the shorthand of the previous
entry.

What this changes for you:

- `(command (:todo/add! {…}) :app.todo/add)` is refused as an unknown
  form, `Error::Unknown`. Write `(claim (:todo/add {…}) :app.todo/add)`:
  the name without `!`, no `:in`.
- A command declared without `!` in its name, `(command (:grocery/toggle
  {…}) …)`, was sent `(:grocery/toggle {…})`. Its sends and reads are
  now written `(:grocery/toggle! {…})`; the bare name is the claim in
  the layer the fact names, or, unmarked, where an unmarked fact goes.
- A command's relation is no longer held to the channel: it may be
  written into any layer by its bare name, `(?i :mail/relay {…} :in
  :memory)`. A `!` fact naming a layer is refused, `Error::Sent`; a send
  into a named channel is written without `!`, `:in channel:outbox`.
- A rule that read a command declared without `!` by its bare name,
  `(_ :grocery/toggle {…})`, now reads that claim in the layer its read
  names, not the channel, so ported as written it never hears a send.
  Nothing refuses it: rewrite its reads as `(_ :grocery/toggle! {…})`. A
  page's handler posting the bare name is refused at the check.
- `check`'s declarations report a command as the claim it now is:
  `todo/add`, in no layer, where they reported `todo/add!` in the
  channel. Code reading `Declaration::Claim` names or layers sees the
  bare name.
- `command` is no rule name of the prelude: a document may name a rule
  `:command`.

Why: the agreed notation has one declaration form; where a fact is
kept is said by the fact, not by the kind of claim.

#### Compatibility and migration

- Nothing stored changes. The claim keeps the attribute the command
  gave it, so rules reading or writing it in the channel keep their
  identities. A document written with `command` no longer checks:
  rewrite each declaration as above.

### Breaking: `effect` writes an inductive rule fired by one relation and called by a name, and `(retract (effect …))` revokes it

[#1140](https://github.com/dialog-db/dialog-db/pull/1140) (target notation
C4, notation side; R58 to R61, OQ7, and the coordinator's Q7 and Q8
readings of 2026-12-19, to confirm). It writes what
[#1125](https://github.com/dialog-db/dialog-db/pull/1125) lets the engine
store.

`(effect (?c :todo/toggle! {:item ?todo}) :name :app.todo/flip premise…
(assert FACT) (retract FACT))` is a prelude word. It expands to the core
`induce` with its head among the premises, its writes under `:assert`
and `:retract`, and two keys: `:on`, the head's relation, and `:name`.
Each write is one fact, with its layer inside the fact, `(assert
(?todo :todo/status ?next :in :session))`. What must not hold is written
among the premises, `(unless (?todo :todo/done true))`, and goes under
the `induce`'s `:unless`. The core `induce` takes `:on` and `:name`
written by hand too, and that also makes a stored effect. (A premised
top-level `assert` took them as well until it was retired, in the entry
above.)

The check resolves `:on` through the claims to the attribute that the
premise reading it reads, `:todo/toggle!` to `:app.todo/toggle`. The
rule is labeled with that attribute and the name
(`InductiveRule::labeled`), so it is stored with `dialog.rule/trigger`
and `dialog.rule/name` beside its body.

`(retract (effect :todo/toggle! :name :app.todo/flip))` revokes every
effect stored firing on the trigger whose body holds that name, and
`:name _` every effect on the trigger. A revoke resolves the trigger by
its name alone, through the claims of that name. The effect's head
resolves it further, choosing among claims of one name by the fields,
layer and types of its value. A short name whose claims keep their facts
under several attributes is refused in a revoke, `Error::Ambiguous`; such
an effect is revoked by the attribute written in full, `(retract (effect
:app.x/a :name _))`. Effects are found by the `dialog.rule/trigger` index
and told by the label their body holds, never by a `dialog.rule/name`
fact.

What this changes for you:

- `effect` is a new un-namespaced core word (R40, OQ6). A document that
  defined its own rule about syntax for `(effect …)` now meets the
  prelude's rules first. A malformed `effect` is refused at the check as
  `Error::Refused`, saying which way: no head, no `:name` after the head,
  a name that is no keyword, a body with no `(assert …)` or `(retract …)`,
  a write of several facts or none, `:in` after the fact instead of
  inside it, or an `assert*` or `retract*` in the body.
- An `induce` with `:on` is refused at the check when no `:when` premise
  reads the trigger, `Error::Untriggered`; when `:on` or its `:name` is
  no relation's name, `Error::Unnamed`; and when its premises read a
  short `:on` as two attributes, `Error::Ambiguous`. A `deduce` with
  `:on` is `Error::Untriggerable`.
- A `(retract rule:…)` of a rule that an earlier form of the same
  document has retracted already, by a revoke or another retraction, is
  refused at the check, `Error::Unruled`. Before, it failed at apply as
  `ApplyError::NotARule`.
- `Error::Untriggered`, `Unnamed`, `Untriggerable`, `Ambiguous` and
  `Unruled` are new variants.
- An `induce` with `:on` is a different rule from the same body without
  it: its name and trigger are part of its identity.
- An `induce` with no `:on` compiles to the rule it compiled to before,
  with the same identity. That includes one with `:name` alone: there
  the name is still a fact about the form, and nothing stores it. Such a rule is now
  warned of at the check, a warning that names the rule and says how to
  make it revocable: add `:on <trigger>`, or write it as an `effect`
  (`dialog_notation::UNREVOCABLE` is the text it holds). A `deduce`'s
  `:name`, a concept's relation, is taken as before.
- `Step::Revoke { trigger, name }` is new. It is what a revoke compiles
  to, and `apply` stages it.
- `Did::Revoked { trigger, name, rules }` is new. A revoke reports what
  it took, the list empty where nothing matched, which is no error.
  `(retract rule:…)` across documents still refuses an entity that holds
  no rule, `ApplyError::NotARule`.
- `Did::Strayed(rule, Stray)` and `apply::Stray` are new. A revoke
  reports what it finds under the trigger index that the rule's body
  does not bear out: a `dialog.rule/name` the body does not hold, whether
  or not it is a symbol (`Stray::Name`), a body that fires on another
  trigger or on none (`Stray::Trigger`), and a body that does not decode
  (`Stray::Undecodable`). None of these takes part in which effects are
  revoked, and a rule reported so is left as it is.

Why: an effect is declared apart from its cause and revoked by its
trigger and its name (R57, R60, R61). Several effects on one relation
act as a union (R59), and a name may hold several of them (Q8), so a
revoke takes every effect that matches. A peer can leave index facts
that a rule's body does not bear out, so the body decides what a rule
is called and fires on. What is set aside is reported rather than
trusted or silently skipped (design principles, "Data never breaks a
working system"). What a check accepts runs, so a retraction that apply
would refuse is refused at the check.

#### Compatibility and migration

- Nothing stored is rewritten. Every rule a replica holds keeps its body
  and identity, and every document without `:on` or `effect` compiles
  to the rules it compiled to before.
- An effect is stored as a labeled inductive rule, which #1125
  describes. v0.5.0, and a build of this line from before #1125, cannot
  read its body. They set it aside as `dialog.rule/invalid`, and every
  other rule and fact answers as before. Nothing need be run.

### A concept whose premise elects a claim of a listed type or a keyword is accepted

[#1121](https://github.com/dialog-db/dialog-db/pull/1121) (milestone 1.2;
finding 1 of #1097).

A concept that elects one of a starred relation's claims on the premise,
`(concept (?a :account/standing {:status ?s}) (?a :account/status* (min ?s)))`,
over a listed type such as `[:suspended :active :registered :archived]`,
was refused at the check as `Error::Mistyped`: the member `:status` was
typed `entity`, since the type of a member did not look through the
elector to the claim the premise reads. It is now typed by that claim,
as a bare read `(?a :account/status* ?s)` is, and the concept answers one
row an entity, the claim the elector chooses, as the same elector
written in the concept's head does.

What this changes for you:

- A concept with `(min ?x)` or `(max ?x)` on a premise's value over a
  listed type or a `keyword` claim is accepted and runs through a
  select (and, as pinned for a listed type, a select kept standing).
  Its member is typed by the claim where no other read types it.
- A concept accepted before keeps its members as they were, each
  member's type and whether it is optional.
- Which case `min` and `max` choose over a listing is unchanged: they
  rank the cases by name, not by the listing, until ranked order (A2)
  is built.

Why: the check refused a document that runs, and the refusal named a
type, `entity`, the author never wrote.

### Breaking: an inductive rule may be called by a name and fire on a trigger, both part of what it is

[#1125](https://github.com/dialog-db/dialog-db/pull/1125) (target notation C4, OQ7; the
`effect` form that writes it follows).

An inductive rule written as an effect is found again, to revoke it, by
the attribute it fires on and the name it was given. `InductiveRule::labeled`
takes both, a `Label` of a `name` and a `trigger`, each a relation's
name, `domain/name`. They are part of the rule's body and so of its
identity: the same body under another name is another rule. The rule is
stored with them beside its body, as `dialog.rule/name` and
`dialog.rule/trigger`, each a symbol, which a branch derives from the body
as it does `dialog.rule/on` and the engine writes as its own. One a peer
wrote that the body does not hold is withdrawn by the next commit that
settles the rule's entity, such as one retracting the rule; what finds
an effect by its name reads the name its body holds. A rule written
without them is encoded, and so identified, as before.

What this changes for you:

- `InductiveRule::labeled(Label)` and `InductiveRule::label()` are new,
  and `Induce` has a `label` field.
- `InductiveRule::labeled` refuses a trigger no premise of the rule reads
  where it must hold, and a name or trigger that is no relation's name,
  as `TypeError::TypeInference` and `TypeError::InvalidAttributeSyntax`.
- `dialog_corpus::tree::RULE_STORAGE` holds `dialog.rule/name` and
  `dialog.rule/trigger`, so the engine writes them as its own; an
  application's write of either is refused as any write under `dialog.`
  is (R39), `DialogCorpusError::ReservedRelation`.
- A trigger or a name that is no relation's name is refused as
  `TypeError::InvalidAttributeSyntax` before the trigger is checked as
  one the rule reads.

Why: revoking an effect by its trigger and name (`(retract (effect
:app.todo/toggle :name :app/flip))`, decided 2026-12-16, OQ7) needs both
stored where a writer can find them, and stored so that a peer cannot
name a rule what it is not.

#### Compatibility and migration

- Nothing stored is rewritten: every rule a replica holds is written
  without a name or a trigger and keeps its body, bytes and identity.
- v0.5.0 reads no body of this release's format, labeled or not, as
  before. A build of this unreleased line from before this change cannot
  read the body of a rule written with a name or a trigger (its body has
  keys that build does not know): it sets the rule aside as
  `dialog.rule/invalid`, and every other rule and fact answers as
  before. So does this release a body a peer wrote whose label no rule
  it labels holds, such as a trigger the rule does not read. Nothing
  need be run.

### `(:name! …)` is the claim `:name` in the channel, whatever declares it

Milestone 1.2, C1 (R46 in `design/notation-requirements.md`). A claim
declared in no layer, `(claim (:todo/add {:title text}) :app.todo/add)`,
is sent and read as `(:todo/add! {…})`: `!` is shorthand for `:in
:channel`. A `!` fact names no other layer. A send into a named channel
is written without `!`, `(?i :todo/add {…} :in channel:outbox)`.

What this changes for you:

- A claim needs no `command` to be sent from a handler, a rule or data:
  `(:name! …)` resolves to the claim `:name`, kept in the channel.
- `Error::Sent` is new: a `!` fact that also says `:in` is refused at
  the check, the document writes nothing.
- `command` still declares a claim under its `!` name, and that claim
  comes first: the shorthand reads only a `!` name nothing declares. A
  concept named as a claim's `!` name, `(concept (?t :x/y! {…}) …)`
  beside `(claim (:x/y …))`, takes the name in either order the two are
  declared, as it did before. A concept's own relation has no `!` form.
- A starred claim's channel name is `:x/y*!`; `:x/y!*` is refused as
  misnamed, naming `:x/y*!`.
- A claim redeclared into a layer, `(claim (:x/y … :in :session) …)`,
  has no `!` form any more: a later `(:x/y! …)` is refused as misnamed.
  Claims lose `:in` in the next C1 step.

Why: the agreed notation drops `command` (C1); the channel is a layer a
fact names, not a kind of claim.

#### Compatibility and migration

- Nothing stored changes: a `!` name resolves to the attribute of the
  claim it names, the attribute a `command` gave it when declared under
  the same attribute, so a rule reading or writing the channel keeps its
  identity. A document accepted before is accepted now, with the same
  meaning: a `!` name a document declared, by `command` or a concept,
  is read as declared.

### Breaking: the older notation is gone, and a formula has one spelling

[#1097](https://github.com/dialog-db/dialog-db/pull/1097) (milestone 1.2,
criteria 4a to 4c; change C2 of the target notation).

The notation read a document through two pipelines: the agreed phases,
and, for every form they did not take, the older walker and its prelude
(`src/expand.rs`, `src/prelude.clj`, `src/definition.rs`). The older one
is deleted. A form in an older spelling now fails at the check as any
form the notation does not know does, or by the ordinary rule it
breaks; no refusal is written for an older form. A formula has one
spelling, the relation from a record of its inputs to its output,
`({:of ?x :with 1} math/sum ?s)`. Comparisons stay infix.

What this changes for you:

- The older spellings are refused at the check, most as
  `Error::Unknown` ("nothing says what … is"): a concept head or read
  with labels, `(concept (todo ?t title: ?x) …)`, `(todo ?t title: ?x)`,
  `(todo {:of ?t …})`; a command declared as a concept, and a send by
  labels, `(todo/add title: "x")`; labelled attribute lines,
  `(xyz.todo/title of: ?t is: ?x as: :text cardinality: :one)`; domain
  reads, `(xyz.todo ?t title: ?x)`; a positional select; `rule` in
  every shape; `report`, `view`, `assert!`, `retract!` and `when`.
  Write claims, facts, `concept`, `deduce`, `assert`, `retract`,
  `command` and `(:todo/add! {…})`, as `tests/fixtures/layered-todo.clj`
  does. The cases are in `rust/dialog-notation/tests/not_accepted.rs`.
- The operator and labelled formulas are refused: `(+ ?x ?y)`,
  `(+ ?a : ?b is: ?c)`, `(?r = (+ ?x : 1))`, `(text/concatenate … is:
  ?y)`, `(dialog/position ?b after: ?lo before: ?hi is: ?at)`,
  `(id ?t list: ?l text: ?x)`, `(syntax/read text: ?s …)`, and the
  prefix comparisons `(== ?a is: ?b)`, `(= ?a ?b)`, `(< ?a : ?b)`.
  Write `({:of ?x :with ?y} math/sum ?z)`, `({:member ?b :after ?lo
  :before ?hi} dialog/position ?at)`, `({:list ?l :text ?x} entity/from
  ?t)`, `({:text ?s} syntax/read {:at ?n :tree ?t})`, `(?a = ?b)`,
  `(?a < ?b)`.
- `!=` is gone, with the prelude's `:unequal` rules: `(?a != ?b)` is
  refused as `Error::Unsupported`, as any formula the notation does not
  have is. Write `(unless (?a = ?b))`.
- A bare fact at the top level, `(todo:1 :todo/title "milk")`, is no
  form: write `(assert (todo:1 :todo/title "milk"))`.
- `(claim (entity :grocery/done boolean) …)` is refused as any claim
  head that is no short name applied to a type is.
- A part written with a label on a form that takes none, `(assert
  (?t :todo/done true) once: true (?t :todo/list _))`, is refused
  (`Error::Refused`, "is a named part, and nothing here takes one").
  Before, the label was dropped and the rest of the form accepted.
- Rust API: `dialog_notation::definition` (`Definition`, `Kind`),
  `dialog_notation::Signature`, and `Error::Twice` and `Error::Ambiguous`
  (which only the older pipeline raised) are removed.
- `(retract rule:…)` is unchanged until a spelling for retracting a
  stored rule is agreed.

Why: the maintainer's ruling (2026-12-13) that the integration branch
carries no older forms, and that a removed spelling fails as any unknown
form does; and (2026-12-16) that a formula has one spelling, its
relation form, any other at most a prelude macro.

#### Compatibility and migration

- Nothing a replica stores changes, and nothing is rewritten. A rule
  installed from a document in either spelling is stored as the
  primitive rule it compiled to, so it runs as before and keeps its
  identity; an older release reads everything this one writes.
- `definition:` entities the older pipeline wrote on a branch stay
  there as ordinary facts; nothing reads them now.
- A document's text in an older spelling is refused when it is checked
  again: rewrite it in the agreed spelling (the migration map in
  `design/updates/target-notation.md`, Part 2).
- A rule a branch holds from a document in the older spelling keeps
  running. Checking and applying its port installs the port's rule
  beside it, under its own identity where the two differ (a derived
  attribute, `dialog.n.c.<hash>`, always does), so both answer. Retract
  the old one by its entity, `(retract rule:…)`.
- An analyzed tree an embedder kept from an earlier release compiles with
  `compile` unless it holds an operator formula (`+ - * /`), `!=`, `id`
  or the labelled `position`, refused as no formula, or a rule that
  writes into the channel under an entity no premise binds (what the
  older pipeline made of a send in a rule), refused as an unbound head
  variable.

### A read `:in ?layer` with the layer free reads one value a layer; `:in _` elects across every layer

Milestone 1.2, C1 (R45 in `design/notation-requirements.md`; the
maintainer, 2026-12-19: "`:in ?layer` makes relation cardinality many now
as opposed to one despite no * in the attribute name").

A read of a relation that holds one value a subject, written `:in ?layer`
with nothing else binding `?layer`, was refused at the check
(`Error::EveryLayer`), since milestone 1 had no reading for "every
layer's value". It now reads one value in each layer that holds one, so
in the definition reading it the relation holds many values a subject: a
select answers a row a layer, a starred concept a record a layer, a set
in a view an element a layer. A single-valued place it alone feeds, an
unstarred concept's field or one markup slot, is held to R11 and refused
at the check with `ShapeError::Undetermined`, naming the remedies (an
election or an aggregate, or a star). `:in _` reads across every layer
and elects one value, as a bare read did.

What this changes for you:

- `Error::EveryLayer` is gone. Its cases are accepted, or refused with
  `ShapeError::Undetermined` where one value is expected.
- `:in _` is accepted on a read, `(?t :todo/title ?x :in _)`, the one
  value elected across every layer, as a bare read; it was refused as
  "needs a layer compatible with its declaration". It is still refused on
  a write or a retraction (`Error::Unplaced`), on a claim declared for
  one layer, and in a deduction's head.
- A rule electing a value `(max ?l)` or `(min ?l)` in a layer variable it
  uses nowhere else, `(concept (?t :todo/top* {:label ?l}) (?t
  :todo/label* (max ?l) :in ?layer))`, now compiles to a rule that elects
  in each layer: a record a layer where it answered one record, the value
  elected across every layer. A select of the same read already answered
  a row a layer; the rule and the select now agree. The rule it compiled
  to before is the one `:in _` spells now.
- Any other rule reading a one-valued relation in a once-used layer
  variable keeps the variable where it was spelled as a blank. The check
  refused such rules before (`Error::EveryLayer`), so only a rule built
  another way (the Rust API) can hold one.

#### Compatibility and migration

- Nothing stored is rewritten, and no stored rule changes what it
  answers. A rule body holds the rule's canonical spelling, in which a
  once-used layer variable was a blank, so a rule stored from `(max ?l)
  :in ?layer` decodes as the rule `(max ?l) :in _` compiles to now, under
  the same identity, and goes on electing across every layer. It needs
  no `Branch::upgrade_rules`. Submitting the document again compiles the
  per-layer rule, under a new identity, beside the stored one until that
  one is withdrawn. A rule built through the Rust API reading so is the
  same case: its body holds the blank, and it keeps its identity and its
  answer.
- 0.5.0 refuses every format 6 body by its format number, as before. A
  build of `feat/m1.2` before this change decodes a per-layer rule this
  one stores, blanks its once-used layer and computes another identity,
  so the rule is inert there, with nothing reported; it refuses a
  document spelling `:in _`.

Why: the maintainer's ruling of 2026-12-19 makes an unbound layer a read
of every layer; refusing it, or electing across layers in a rule but not
in a select, answered the same read two ways.

### Nothing an application or a rule writes names a `dialog.` relation, but three declarations

Milestone 1.2 (`feat/m1.2`), R39 in `design/notation-requirements.md`;
the decisions are in `design/notation-handoff/2026-12-19-m1.2-prefixes/`.

The `dialog.` namespace holds what the engine writes itself. Until now a
commit refused an application's write of it except under six prefixes:
a rule's storage (`dialog.rule/source` and its indexes), concept markers
(`dialog.concept/*`), layers (`dialog.layer/*`), command rows
(`dialog.command/*`), provider rows (`dialog.provider/*`) and page
parameters (`dialog.site.param/*`). Under those, an application or a rule
could write what the engine relies on: a memory layer's
`dialog.layer/revision`, a command's `dialog.command/invoked`, the
`dialog.concept/transient` marker that makes a concept a command, or a
rule's storage facts by hand.

A commit now refuses every `dialog.` name an application writes, with
`DialogCorpusError::ReservedRelation`, but three declarations an
application still makes until each moves to a command the engine answers:
`dialog.layer/type` (declaring a durable memory layer),
`dialog.command/status` and `dialog.site.param/*`. The engine's own writes
go on: a statement it defines (a rule, `Transient`, `LayerDeclaration`, a
command's and a provider's rows, a rule's reports) writes its cells as
the engine's (`Update::record`), and a commit writes those as machinery,
as a stack already wrote a durable layer's pointer.

What this changes for you:

- An `assert`, a `deduce` or `induce` head and a command's rule naming
  any `dialog.` attribute but the three are refused at the check,
  `Error::DialogOwned`, as `dialog.branch/*` and `dialog.rule/invalid`
  were. The message no longer says rules, concepts, layers, commands and
  providers are writable.
- A commit writing one, into the primary, a durable layer or a session
  layer, is refused with `CommitError::Fact(ReservedRelation)` and writes
  nothing. A commit's write into a session layer was taken before. A
  session store applied directly (`Stack::session(..).apply`,
  `Branch::overlay`), past any commit, is not checked yet. A channel
  stores nothing, so what is dispatched into one is not refused: an
  engine's command an application invokes may be named under `dialog.`
  (`dialog.node.probe`).
- A rule concluding one is refused where it is installed: a deduction with
  `CommitError::InvalidRule` and `RuleError::Reserved`, an induction
  writing it into a constant layer other than a channel, `session:`
  included, with `ReservedRelation`. An induction whose head's layer the
  body binds is installed, and each firing that lands a reserved name in
  a store is set aside.
  A firing that derives one into a session layer is set aside and
  reported, as one into the primary was. A rule deriving or retracting
  another rule's `dialog.rule/source` is refused at install and its
  firing set aside; before, a valid body was installed and a retraction
  withdrew the rule.
- A rule installed through the API, or by `deduce` and `induce`, is
  stored as before. `branch.commit(stream)` of raw rule facts, or
  `transaction.integrate` of a batch read back from its serialized form,
  is an application's write and is refused: install a rule as a
  statement (`transaction.assert(&rule)`). So is a copy of a query
  layer's changes (`branch.with(&rule).changes()`): what is laid over a
  read is data, and committing it no longer installs the rule.
- The line is drawn for documents and rules. Rust code that implements
  `Statement` and calls `Update::record` can still write a rule's
  storage, the transient marker, command and provider rows and a layer's
  declaration as the engine does. It cannot write any other `dialog.`
  name, a durable layer's pointer included, which no mark carries.
- New: `Update::record`, `Update::unrecord`, `Update::record_in` and
  `Update::unrecord_in` (each defaulting to the ordinary write),
  `Changes::take_machinery`, `Changes::records`, `Changes::mark_recorded`,
  `Changes::has_recorded`, `Changes::reserved_application_write`, the
  `Overlaid` update (writes taken as ordinary ones, for what is laid over
  a read), `dialog_corpus::tree::RULE_STORAGE`, `is_rule_storage` and
  `is_engine_written`, and `dialog_query::rule::statement::RuleFact`.

Why: a rule deriving a layer's pointer failed a stack's commit, and on a
bare branch left a stack that could not open; a document or a rule
forging `dialog.concept/transient` turned a concept into a command. What the
engine keeps is written by the engine alone, refused where an author can
act on it, at the check, at install and at the commit.

### Breaking: dialog-html makes SVG elements in the SVG namespace

The milestone "Macros as data", delivery (f), the driver half: the
`dialog-html` driver can draw a display whose elements are SVG's.

A template's elements now carry the namespace a page makes them in. An
`[:svg …]` element and everything under it is SVG's. A template's root
may name its namespace with `:xmlns "http://www.w3.org/2000/svg"`, as a
row view drawn inside another view's `[:svg …]` must, since its template
is read on its own. `:xmlns` is read as the namespace and never set as an
attribute. The wire contract is now version 5: an element says its
namespace, and the page's applier and the in-browser host make an SVG
element with `createElementNS`.

What this changes for you:

- `dialog_html::HtmlNode::Element` has a new field, `namespace:
  dialog_html::Namespace` (`Html` or `Svg`). A struct literal of it
  needs the field, and a pattern needs it or `..`.
- `dialog_notation::view::Element` has a new field, `namespace`, and the
  crate exports `Namespace`, `HTML_NAMESPACE` and `SVG_NAMESPACE`.
- The wire contract is version 5. A page applier of version 4 refuses a
  version 5 stream whole, as it refuses any other version, so the page's
  `applier.js` and the host move together. An element read with no
  `namespace` is HTML's.
- An `:xmlns` that names a namespace other than HTML's or SVG's, is no
  constant text, or is written below a template's root, is refused where
  the template is read.
- A display's policy decides which namespaces its elements may be made
  in: `Policy` has a new method, `namespace`, which by default accepts
  HTML's alone. `dialog-html`'s HTML policy keeps that default, so
  `view/html` refuses `[:svg …]` as before, and refuses an element an
  `:xmlns` would make in SVG's namespace. Nothing a document writes
  today makes an SVG element. A display that does (`view/svg`) comes
  with a later change, with the safety floor every display keeps (no
  script, no handler attributes, no `foreignObject`, no SVG animation of
  another element's attributes).
- A `Set` that would give a node another namespace than it was made in
  is refused, as one that changes its tag is.

[#1112](https://github.com/dialog-db/dialog-db/pull/1112).

Why: a second display drawn by the same driver, SVG's, needs its
elements made where a page draws them.

#### Compatibility and migration

- Nothing stored is rewritten: an element's namespace is read from its
  template where it is drawn, and no fact or rule holds it.
- A view whose template writes `:xmlns` below its root, as a variable,
  or naming SVG's namespace under the HTML display was accepted before
  (as an attribute) and is now refused. Views landed after v0.5.0, so
  v0.5.0 stored none (R3). One stored or synced since is refused when it
  is drawn, as any template its display's policy refuses is, and every
  other view draws as before; write it again without `:xmlns`.
- The page wire is version 5. A page applier of version 4 refuses a
  version 5 stream whole, applying none of it, as it refuses any other
  version; a host and the `applier.js` its pages load are deployed
  together. A version 5 applier reads an element with no `namespace` as
  HTML's.

### Breaking: a rule about syntax that would burn past a bound of fuel is refused at the check

[#1108](https://github.com/dialog-db/dialog-db/pull/1108) (the milestone
"Macros as data", delivery (a): a peer's looping macro is refused at each
use).

A document's or a peer's rule about syntax could keep a check running
long past any time it is given: a set pattern, `#{?a ?b … (:wanted ?x)}`,
tries every way to take a set's members, a pattern or a member can be
made as large as its author likes, and a template can copy what a repeat
binds again and again. Now matching a rule's pattern and filling its
template burn fuel: one count of the steps they take, as a virtual
machine meters the instructions it runs. Each part of a pattern or a
template reached burns one; each turn of every loop over parts, members,
entries, names or rules burns one; a comparison of two trees burns one
for each pair of parts it compares and one for each byte of the lesser
leaf; and a copy burns eight for each part it allocates and one for each
byte of a name or a constant. So the time a check spends on rules about
syntax is its fuel times a small constant, whatever the rule. Each walk
of a form, every rule and step of it, may burn 4,194,304. A document may
burn 33,554,432, and for each walk of a form its check makes 8,192 more
and 48 more for each part of the form, a leaf one part however long its
name or constant. A walk may also burn 8 for each byte of its form's
leaves, of its own: burnt first, and never given back to the document, so
a macro can copy the long strings its form carries while a long string
funds no other form. The allowance funds any work of its own walk, so a
form holding 512 KiB of string may burn a whole walk's bound; that is
linear in the bytes written, about 0.02 seconds more a MiB. Checked form
by form, each form instead has a guaranteed base of 524,288 of its own
and the same grants for each of its walks, and once that is spent draws on a shared burst pool of
33,554,432. Base and pool last every pass of the check: a walk taken
again of the same form by the same rules in force,
every definition of them, is given again, burning and doing nothing; one
whose rules differ is taken again and charged. Forms, parts and rules
are known by their full text, each kept once a check. A built-in macro
may now be asked fewer times, since walks are given again. A form within
its base is never starved by the others; a lone form has its base and
the whole pool, so it gets one verdict checked whole or form by form;
and a heavy form that needs the pool can be starved by forms that drain
it, as it would be checked whole. The prelude's own rules burn none.
A form that runs out is refused as `Error::Endless`, naming the rule,
with the advice to name a set's wanted members first; a form refused
because the document's fuel ran out says so.

Measured 2026-12-20 in the dev profile: a walk in this crate's `phases`
tests burns at most 49,384, and the documents of its `deep_chain` and
`layered_todo` tests, which write no rule about syntax, burn none. A
macro of thirty-one conclusions used a hundred times burns at most 7,162
a walk, and `#{[:id ?i] [?k1 ?v1] [?k2 ?v2] ... ?r}` against sixty-one
members used a thousand times at most 7,071; both are taken. Each attack
the reviews of #1108 found that is refused is refused in 0.02 to 0.87
seconds more than its document takes to check without the rule: two
thousand uses of a rule padded with a hundred thousand parts in 0.78 to
0.87 seconds, a single form in at most 0.79, four hundred costly uses
beside a string of four million bytes in 0.26, and a `syntax/bound`
whose output would be quadratic in its input in 0.28. A thousand distinct
costly uses take 2.2 seconds checked form by form, against 0.08 for the
same forms no rule expands and 0.5 checked whole: each costs its base,
and the pool is spent once.

What this changes for you:

- A form whose expansion would burn past its bound is refused at the
  check as `Endless`, where the check used to run on: a set pattern's
  tries, a member pattern of many parts tried against each member, a map
  pattern tried against a large set, a template that copies more than
  its fuel. Once the document's fuel runs out, every use of a rule that
  burns more than its grant a walk is refused, the first use included,
  since each form is walked again after the others.
- Whether a set pattern finds its match within the bound can depend on
  the order the set's members are written in, since they are tried in
  that order. Put a set pattern's specific members first:
  `#{[:id ?i] [?k1 ?v1] [?k2 ?v2] ... ?r}` against sixty-one members
  finds `[:id …]` at its first try, and a document may use it a thousand
  times, where `#{[?k1 ?v1] [?k2 ?v2] [:id ?i] ... ?r}` burns 366,209 a
  walk: a document that uses it fifteen times is taken, and of one that
  uses it twenty times three uses are refused. Checked form by form,
  each use is walked once a check and fits its base, so all twenty are
  taken, and five such uses beside twenty forms refused for their fuel
  are taken too, where checked whole all twenty-five are refused. A walk
  draws on its grant first, then on its form's base, then on the pool,
  and leaves what it does not burn of its grant to the pool, as checked
  whole it leaves it to the document: a check form by form has at least
  the fuel of the check whole, and its bases besides. So a document taken
  whole has every form taken form by form, and where checked whole no
  form is refused for its fuel, every form refused whole is refused form
  by form. Where checked whole a form runs out of fuel, a refusal that
  follows from that form may be lifted form by form. And in a document refused
  whole for fuel, which forms run out follows the order of the walks, so
  form by form may refuse other forms than whole does. Two hundred such
  uses against thirty members beside a chain of eighty concepts, each
  refused in a pass of its own, are checked form by form in 8.0 seconds,
  against 8.0 for the same document whose rule names `[:id ?i]` first;
  the pass loop itself is quadratic in such a chain
  ([#1141](https://github.com/dialog-db/dialog-db/issues/1141)).
- A rule whose work grows with the form it walks is taken however often
  a document uses it, within 48 fuel for each part of the form a walk:
  `{:a ?x :b ?y :c ?z ... ?r}` used eight hundred times on maps of a
  thousand entries burns 38,879 a walk and is taken, in 11.6 seconds
  against 7.8 for the document with no rule. A long string or name earns
  the document no more than a short one, and its own walk an allowance
  for its bytes: twenty uses of a macro each carrying a string of two
  hundred thousand bytes are taken, checked whole or form by form.
- A document's `syntax/bound` burns fuel for every list it puts, so one
  whose output would be quadratic in its input is refused for its fuel
  before it is made. The prelude's own `:bound` rule burns none, and a
  `concept` written that way is still quadratic
  ([#1132](https://github.com/dialog-db/dialog-db/issues/1132)).
- Filling a template is linear in what it makes
  ([#1123](https://github.com/dialog-db/dialog-db/issues/1123)): a
  repeat's turn no longer copies every binding, and a set's members and
  a map's keys are told apart by hashing, not by comparing each with
  every one before it. `(app/q ?big ... ?x)` to `(app/r ... ?x)` at
  twenty thousand items takes 0.15 seconds where it took 45.8, to
  `(app/r #{... ?x})` 0.21 where it took 49.4, and a map's `{... ?r}` of
  twenty thousand entries 0.51 where it took 5.1.
- A match within the bound is unchanged.

Why: what a check is given must end, whatever rule about syntax a
document or a peer wrote. Counting at the places a review found costly
left other places uncounted, review after review; one meter that every
step of the matcher and the filler burns leaves none.

### Breaking: a rule about syntax refuses with a code its author chooses

[#1105](https://github.com/dialog-db/dialog-db/pull/1105) (the milestone
"Macros as data", delivery (d)).

A rule about syntax may name a code after its refusal's message:
`(refusal ?part "why" :svg/unknown-element)`. The form is then refused
as `Error::Coded(code, message)`, with the code written without its
leading colon (`svg/unknown-element`), so a caller can tell one refusal
of a macro from another by `matches!` on the code.

What this changes for you:

- New: `Error::Coded(String, String)`. A `match` on `dialog_notation::Error`
  that lists every variant needs an arm for it.
- The analyzer's rows of refusals give a coded refusal's code in `code`,
  where they gave `refused` before.
- A refusal that names no code is `Error::Refused`, as before.
- A refusal whose code has no namespace (`:greeted`) or is no keyword is
  refused where the rule about syntax is read: a name without a
  namespace is reserved for the notation's own, as a macro word is.

Why: a display defined as data, `view/svg` for one, checks its own
vocabulary and must say which check refused, the way a built-in macro's
refusal says by its variant.

### The layered todo's list lives in the layer edits go to

[#1090](https://github.com/dialog-db/dialog-db/pull/1090) (milestone 1's
demo, step 3).

The layered todo kept which todos are on its list, and where each stands,
in Base alone, so removing a todo in any layer took it off the list in
every layer. Adding, removing and moving a todo now write into the layer
edits go to, as a title or a tick does. The list shows a todo that any
shown layer lists, at the position the highest-ranked shown layer that
places it gives.

What this changes for you:

- `app.todo/item` and `app.todo/position` are claimed with no layer:
  the notebook writes them `:in` the selected layer, and reads them in
  each shown layer.
- Removing a todo takes it off the selected layer. A todo another shown
  layer lists stays on the list until that layer is hidden; one the
  selected layer does not list is not touched.
- A todo is on the list only while a shown layer lists it and a shown
  layer places it. The notebook always writes the two together, into one
  layer.
- A notebook from before this keeps its list in Base, which still shows
  it.

Why: the selected layer is the target of every change the notebook makes.

### A view keeps the folds it reads; a page's time fills a float field only; a position that does not parse is open

[#1087](https://github.com/dialog-db/dialog-db/pull/1087) (milestone 1's
combined review).

A view reading a fold, `(?b :board/score* (count ?n))`, read the rule
the notation stores for the fold. A peer that took that rule away made
the view show `0` or `#{}` for every subject, and nothing was reported.
A view now lays the rules of the folds it reads on the session overlay
while it is watched, as a standing select does, so it shows what the
fold answers whether or not the stored rule is there. A page's
`.timeStamp` is fractional in most browsers: a handler filling a
`natural` or `integer` field with it was accepted at the check and then
refused at every click, so it is refused at the check now. A peer's
`NaN` among the values a view gathers as a set is left out of the set,
and the set holds every other value. The page applier draws the page
again from its stream's `Begin` after ops it cannot apply part way, and
a select made with a value shows it once its options are placed.
A position a peer wrote that does not parse, such as `"zzz"`, was read
as no room at all, so nothing could be placed beside it, and a list
whose last position it was took no new member: it reads as an open
bound now, so a member is still placed. While it is the greatest
position a list has, a new member is placed as in an empty list, not
after the others.

What this changes for you:

- A handler filling a field of a type that is not `float` (or a sized
  float, or `any`) with `.timeStamp` is refused at the check with
  `Error::EventType`, the read named as `a float`. Declare the field
  `float`.
- `Shaped` has a `laid` field: the fold rules a view's levels hold on
  the overlay while they are kept.
- A view's gathered set leaves out a `NaN` a peer wrote, where it had no
  set at all.
- `Position::compute` with a bound that does not parse derives the
  position it derives for an open bound, where it returned no position.
- What a replica stores and syncs is unchanged.

Why: what the check accepts must run, and data a peer writes must not
change what unrelated data answers.

### A cycle of rules through a fact read is set aside whatever order its rules arrive in; reads nest to any depth

[#1025](https://github.com/dialog-db/dialog-db/pull/1025) (branch `feat/m1-keyed-read`).

A branch analyses the rules a read can reach before it evaluates them,
and sets a rule aside where a cycle runs through a negation, an optional
read or an election. The walk followed a rule's concept premises only,
so a cycle running through a premise read as a fact, `(?l :list/next* ?t)`
or a keyed read `(?l :list/item* {?k ?t})`, was seen from one end alone.
Installed in one order the cycle was set aside; in the other, or synced
from a peer, nothing was, and a select of either relation read the two
rules into each other until the stack overflowed and the process
aborted. The walk now follows every premise the evaluation follows, so
the same rule is set aside from every end, in every install order, local
or synced. Concept reads nest inside one another to any depth: a read
polled inside 16 others is polled from the top of the outermost read's
poll instead, so a chain of two hundred concepts each reading the next
answers through a select, a view and a peer's sync, on a bounded stack.
A read handed over that way wakes the task that polled it when it
yields, and when the outermost read's poll ends without polling it, so
it answers beneath a combinator that polls only the children it was
woken for. Were a cycle ever missed by the analysis, the read
that finds its deriving read's concept on its own derivation path fails
with `EvaluationError::ReadsItself`, naming the cycle; a read feeding
another its input is not on that path, so a concept read by every link
of a chain, or many times over in one body, is no cycle, and an acyclic
program never fails so, however deep. The branch then sets the newest
rule of that cycle aside, as the analysis would have, and the read runs
again without it and answers.

What this changes for you:

- A cycle through a negation closed by a rule reading a relation as a
  fact (named or keyed) is reported in `dialog.rule/quarantined` and left
  out of reads; a select of it aborted the process.
- New: `EvaluationError::ReadsItself` (with the `cycle` it went
  round), `Polarity::Opaque` and `Absence::Opaque` (a keyed read left an
  attribute read, which the fixpoint cannot follow inside its own cycle,
  so its cycle sets a rule aside), `ProgramAnalysis::reads`,
  `ProgramAnalysis::set_aside_over`, and `Relation::as_str`.
- A rule set aside because a read went round a cycle through it that
  the analysis did not see is reported in the read's report as
  `Entry::RuleSkipped` with the new `RuleError::ReadsItself`, and
  answered under `dialog.rule/quarantined` and `dialog.rule/error`, from
  the first read that meets the cycle until a rule fact changes. A read
  that had already yielded rows when it met the cycle ends with
  `EvaluationError::ReadsItself` after them, its report empty, and the
  next read answers each row once without the rule. Which rule is set
  aside depends on the cycle the read meets, not on where the read
  entered it, so replicas holding the same rules set aside the same
  rules whatever order they read in. Two rules committed concurrently on
  two replicas are equally new: the hash of the version carrying each
  breaks the tie, alike on every replica.
- Reads and commits that meet such a cycle together, on threads sharing
  the branch or as tasks polled in turn, end as one reader alone does:
  none fails with `ReadsItself` because another got there first, every
  one answers what a lone reader answers, and exactly the rules a lone
  reader sets aside are set aside. A run notes the epoch of the rules set
  aside when it begins and reads every rule set without the rules set
  aside by then; a rule is chosen only where that epoch still stands, and
  a run that met a cycle after it moved sets nothing aside and runs
  again.
- What is set aside for a cycle the analysis missed is kept in memory
  only: each process holding the branch, and each replica, learns it
  again from the first read that meets the cycle.
- A commit whose evaluation goes round such a cycle sets a rule of it
  aside as a read does: an inductive rule's body (in full, seeded by the
  commit's writes, or a command premise asked alone) and the read a
  write under cardinality one makes to succeed a derived value. The
  commit lands with its own facts and what its rules derive without the
  rule. The commit's result names no rule: what it set aside is visible
  through `dialog.rule/quarantined` after the commit, and where the
  commit itself installs a rule (which changes the rule facts the rule
  was set aside under) from the next read that meets the cycle. Before,
  the evaluation went round the cycle until the stack overflowed, as a
  read did.
- Where no rule of the cycle can be set aside (no rule the branch has
  installed concludes the cycle's concepts; no program found so far
  reaches this), an inductive firing that met the cycle is set aside
  alone and reported under `dialog.rule/set-aside`, and a write whose
  succession met it fails the commit with `CommitError::Read` holding
  `EvaluationError::ReadsItself`.
- `dialog_query`'s `it_reads_a_deep_chain_reading_each_concept_a_few_times`
  was rebuilt: it nested a concept's read inside its own read as a
  derivation, and that is now the definition of a cycle, which fails with
  `EvaluationError::ReadsItself`. It now reads each concept a few times
  as input, which is no cycle.
- The `helpers` feature's `hide_from_analysis` takes the branch to hide
  the relation on, and hides it on that branch only.
- An evaluation environment (`dialog_query::Scope`) provides the new
  `dialog_query::source::SetAside`, which takes a
  `dialog_query::source::MissedCycle` (the cycle and the epoch the run
  began at) and which an environment whose analysis sees every rule
  answers with `false`, and `dialog_query::source::AsideEpoch`, which
  such an environment answers with `0`.
- A read handed to the outermost read that is polled by that read's own
  task is not woken a second time as it yields or is let go: the task is
  already being polled. A read polled by another task's waker is woken
  as before.
- A chain of rules each reading the next answers however long it is;
  there is no nesting limit.
- Rules on different text keys of one keyed collection close no cycle.
  A rule concluding the entry under `"c"`, `(deduce (list:todos
  :list/item* {"c" ?t}) … (unless (?t :todo/done _)))`, and a rule
  reading the entry under `"b"` into `todo/done` meet at no entry, and
  neither is set aside; a named relation of a domain some rule concludes
  entries of is the entry under its name, so `(?t :todo/title "b")`
  meets only a rule concluding the entry under `"title"`. In an
  unreleased build the analysis took the whole collection for one
  relation and set one of the rules aside (or a read of the collection
  went round the rule concluding `"seen"` from the entry under `"title"`
  and set it aside with `ReadsItself`), so the read of `"c"` answered
  nothing. A rule concluding entries at a key it binds may conclude any
  entry and meets every read of one; a read at a key it binds reads every
  entry. A read of the entry at a text key evaluates no rule concluding
  another text key, and a read of an entry inside a read of another
  entry of the same collection is no cycle to the check above. A cycle
  through one entry is still one: a negation through the entry under
  `"c"` sets the newest rule aside, the same rule whichever read meets
  the cycle first, and a recursion through it reaches its fixpoint. A
  collection one of whose own entries or variable-key rules is on a cycle
  is analysed whole, as before, so a cycle through a negation from one
  entry to another of such a collection still sets a rule aside, the same
  from every read. A recursion of the rules of a relation alone, such as
  `todo/tag` reading `todo/tag`, neither folds the collection over its
  domain nor sets a rule of it aside, whichever read meets it first.
  Where a relation that is also the entry under its name has rules of
  its own and a rule of the collection concludes that entry (`todo/tag`
  and `todo/meta* {"tag" …}`), a negation through the two is a cycle,
  caught from every read: in an unreleased build no rule was set aside
  and the reads contradicted each other.
- A read of such a relation, at the top or in a rule's body (also when
  written `(?t :todo/meta* {"tag" _})`), runs the relation's own rules
  and the entries written under it, not the entries a collection rule
  concludes under its name, which a read of the collection
  (`(select (?t :todo/meta* {"tag" ?v}))`) answers. Likewise a top-level
  read of a relation with no rules of its own reads the entries written
  under it alone. Treat a relation and the entry under its name as one
  only in a rule's body, and only where one kind of rule derives it;
  this is a known limit.
- A rule set aside over a cycle the analysis missed is reported
  (`RuleError::ReadsItself`, `dialog.rule/error`, the read's report) with
  the cycle named by the relations it runs through, `xyz.todo/_symbol`,
  where it named a concept's identity, `concept:2SS4…`.

Why: data a peer writes must never break a working replica, and what
the checker accepts must run.

### A rule reading a keyed collection sees the entries another rule concludes into it

[#1025](https://github.com/dialog-db/dialog-db/pull/1025) (branch `feat/m1-keyed-read`).

A stored concept or `deduce` whose premise reads a keyed collection,
`(?l :list/item* {?k ?r})` or `(?l :list/item* {"b" ?r})`, read only the
entries written there: the entries a `deduce` concludes into the
collection were not seen, though a select and a view read them. Such a
read now reads the collection's attribute concept wherever some rule
concludes entries of it, by a variable key, a text key or a range of
keys, starred or unstarred, through a recursion over the collection,
and under a subscription.

What this changes for you:

- A concept, `deduce` or view reading a collection a rule concludes
  into answers the concluded entries beside the written ones; it
  answered the written ones alone.
- `dialog_query::source::DerivesRelation` takes a
  `dialog_query::rule::statement::Reach` (a relation, or a domain half
  of entries) instead of a `Relation`, and answers `true` for an entry
  of a collection some rule concludes entries of;
  `RuleRegistry::derives_relation` takes a `&Reach`. New:
  `DeductiveRule::reading_collections`, `Reach::half`, and
  `From<NameShape> for Keyed`.
- `DeductiveRule::reading_derived` (in v0.5.0) also rewrites a premise
  reading an entry of a keyed collection `derived` holds, at a text key
  or at a variable key, into a read of the collection's attribute
  concept at that key; it left such a premise as an attribute read. A
  caller passing a `derived` that answers `true` for a
  `The::Collection` gets the rewritten rule, where it got `None` or the
  premise unchanged.
- A read of a relation no rule reaches still asks for no rules and
  builds nothing: the branch marks the domains a rule concludes entries
  of in the set of derived relations it keeps.

Why: what the checker accepts must run; a keyed read in a rule was
accepted and answered less than the same read in a select.

#### Compatibility and migration

- Nothing stored is rewritten. A rule is stored as it was written; the
  rewrite of its keyed reads is made when a branch assembles the rules a
  read reaches, so a rule v0.5.0 stored reads concluded entries after
  the upgrade with nothing run, and v0.5.0 reads the rules this release
  stores as before (it answers their keyed reads from written entries
  alone).

### A value read as two types no value is of is refused by name at the check, and a select whose first read takes a record apart joins

[#1074](https://github.com/dialog-db/dialog-db/issues/1074).

Two reads joined through one value, by one variable or by two an equality ties, `(?p :a/n ?x) (?q :a/i ?x)`, `(?p :a/n ?x) (?q :a/i ?y) (?x = ?y)` or `(== ?x is: ?y)`, in a fact of one relation or of several, are refused at the check where no value is of both claims' types, at the read that contradicts, by a refusal that names both reads. And a select whose first read takes a record apart, `(select (?p :c/u {:v ?v}) (?q :r/f32 ?v))`, answers beside any other premise, reporting the record the read holds, as a select of that read alone does.

What this changes for you:

- A natural, an integer and a float read as one value are `Error::Unsupported`, as arithmetic of them is. The refusal says matching them by their exact value is planned for milestone 1.1 (#1078; the maintainer, 2026-12-18): a natural and an integer meet at the naturals, and a float matches a natural or an integer where it is a whole number equal to it. Until then it says to read the value through claims of one number type, or to declare one of the claims with a type that holds them both (a sized type, `float32` or `any`). Two types not both numbers, `text` and `natural` or `text` and `boolean`, are `Error::Refused`: no value is both, so the premises would match nothing. Before, the check let each through to Dialog-DB's inference, which refused the rule as `Error::Refused` naming a variable of its own, `c0`, and the bits of its types (`Primitive { bits: 4 } and Primitive { bits: 8 }`). The same holds in a select, a rule and a concept's body (a rule that also concludes such a value into a field of one of the types, refused before as `Error::Mistyped`, is now refused for its reads, `Error::Unsupported`), and for every read Dialog-DB types: a record's member, one that may be missing included, a value wrapped in its type, `(natural ?x)`, a keyword, which is the entity it names, and a fact's subject, which is an entity: `(?p :a/n ?x) (?x :a/t ?t)` is `Error::Refused`.
- `any` and a sized number (`natural8` to `natural128`, `integer8` to `integer128`, `float32`, `float64`) read every number, so beside one other number type they are accepted and answer, as before; a natural and an integer read beside them still contradict. A fact whose whole value may be missing, `(?p :a/i (option ?y))`, is not typed by Dialog-DB, and is compared by value and answers, as before.
- A select of two premises or more whose first read holds a record pattern, `{:v ?v}`, `{:v 0.1}` or `{:v _}`, answers: before, it was refused as "its premises do not bind what its head concludes under c0:", whatever the other premises read, unless the pattern named its rest (`{:v ?v ... ?r}`), since the report built the record again from the pattern and nothing binds the members a pattern does not name. A row reports the record as stored, the members the pattern does not name included.

Why: what the check accepts must run, and what it refuses it refuses where the author can act, in the author's terms (`.claude/rules/design-principles.md`). The maintainer ruled on 2026-12-18 that #1074 is fixed before milestone 1.

### Joins of an undeclared relation and positive variable equalities answer by inferred type, not premise order

[#1073](https://github.com/dialog-db/dialog-db/pull/1073), [#1071](https://github.com/dialog-db/dialog-db/issues/1071).

A join of an undeclared (`any`) relation with a typed read now answers through the inferred type regardless of premise order, whether the two premises share a variable, connect through a positive `=` between variables, or read through a concept or `deduce` rule. A declared field of a stored relation or a concept, joined with a read of another number type, keeps its own lens in every premise order; a field a `deduce` rule concludes does not yet ([#1080](https://github.com/dialog-db/dialog-db/issues/1080)).

What this changes for you:

- Joining an undeclared (`any`) relation with a typed read, such as `(?p :a/any ?v) (?q :r/f32 ?v)`, now answers the same rows in every premise order, whether direct, through a concept, or through a `deduce` rule. Before, the bare two-premise join missed rows whose stored precision differed from the typed lens (such as `0.1` stored as a 64-bit float joined with a `float32` read) when the typed scan ran first, and non-numeric cardinality-one cells holding mixed types could elect a newer value of another type instead of the inferred type.
- Positive variable-to-variable equalities (`(?v = ?w)`) now tie both variables' types in `TypeEnv` by the meet (`Kind::intersect`) of their connected component, so `(?p :a/any ?v) (?q :r/f32 ?w) (?v = ?w)` reads both sides through `float32` in every premise order. Disjoint number types tied by `=` still compare by value, and `!=` or `unless` do not narrow types.
- Joining a declared whole-number relation or concept field (`natural`, `integer`, or a sized one) with a `float32` relation, `(?p :a/n ?v) (?q :r/f32 ?v)`, now keeps the declared lens in both premise orders: a stored `0.5` read through `natural` is `0` and no longer matches a `float32` `0.1` or `0.5`, and a whole number `float32` cannot hold, such as `16777217` or `2^53 + 1`, no longer matches the `float32` it rounds to, when the `float32` scan runs first.

Why: type inference should decide answers, not premise order. Propagating caller-inferred types into undeclared concept fields once at plan time ensures the inner scan reads through the inferred type regardless of evaluation order, and requiring value-preserving conversion when a declared field binds a differently typed caller variable keeps each declared field's own lens.

#### Compatibility and migration

- Nothing stored is rewritten and no rule identity changes; an older build reads what this one writes, and nothing need be run. A stored rule whose body joins an undeclared relation with a typed read (directly or through `=`), or joins a declared whole-number relation or concept field with a `float32` read, can answer different rows once this build runs it: rows previously missed on the wrong premise order are now found, and rows previously matched through lossy truncation on a declared `natural` lens are no longer matched.

### Breaking: arithmetic is accepted only of one number type, and answers exactly where it is accepted

`design/notation-handoff/2026-12-14-cloud/legacy-number-ruling.md` ("Answered by the maintainer (2026-12-16, evening)"), `design/notation-requirements.md` ("Milestone 1.2").

A formula, by its engine name (`math/sum`, `math/difference`, `math/product`, `math/quotient`, `math/modulo`, `math/floor`, `math/round`, `math/truncate`) or infix (`+ - * /`, nested included), is accepted only where every operand and its result are read as one declared number type, `natural`, `integer`, `float` or `float32`, or are numbers written out that fit it (the maintainer, 2026-12-16: "Approve narrowing"). Three results are what the formula makes, not its operands' type: a quotient is a `float` (a `float32` of `float32` operands), a difference of naturals an `integer`, and a floor, a rounding or a truncation an `integer`. What arithmetic makes that no claim reads, `?s` of `({:of ?x :with 1} math/sum ?s)` or the term of infix inside infix, is of the type the formula makes, and is read so by the arithmetic it flows into. Every other mix is refused at the check, wherever the formula is written: in a select, a rule, a concept and a view, where it must hold, under `unless` and in `!=`. Natural with integer is for milestone 1.1 (#1079); the rest of exactness across number types is for milestone 1.2.

What this changes for you:

- Newly refused at the check, `Error::Unsupported`, naming the formula as written and the types it reads: operands or a result of two number types (`?n + ?m` into a `float32`, a `float` and a `float32` read, a natural sum compared with a `float32` read, a `float32` product joined with a `float` or a natural read); an operand or a result read as `any`, or as two number types (`(?p :a/any ?x) (?p :a/f32 ?x)`); a quotient into a natural or an integer; a difference of naturals into a natural; a floor, rounding or truncation into anything but an integer; and a number written out the type does not hold, `?f32 + 1e39` (a quotient reads its operands as floats, so a number written among them need only be a float's: `?n / 0.5` is accepted). A sized type is its own type (`natural8 + natural` is a mix), and `float64` is `float`. Before, each was accepted and could answer wrongly (re-review 5 found 1199 wrong cases of 3689). A formula or a write refused before as `Error::Mistyped` (`?n + ?i`, `?n + 1.5`, an operand that holds no number, a `float` product concluded into a `float32` field, a sum of `any` sent into text) is refused as before: this check is asked after the others.
- A number written out in a concept's field, or tied by `=` to it, whose variable the concept's body reads as two number types, `any` counted as one, is `Error::Unsupported`, as one tied to such a variable directly is: `(concept (?p :c/k {:x ?x}) (?p :a/any ?x) (?p :a/f32 ?x))` then `(select (?p :c/k {:x 0.1}))`. Before, its rows depended on which read the concept's body wrote first. For an embedder: `Claim` keeps such a member's types.
- The refusal names the types that contradict and the formula that converts between them where there is one: a float into an integer is `math/floor`, `math/round` or `math/truncate`; where none exists yet, as a natural into a float, it says so and names #1064.
- A quotient by a divisor a premise binds refused through `!=`, `(?r != (/ ?x : ?y))`, now says it of the `!=`; it stays `Error::Unsupported`, as the `unless` form is. Nested infix under `unless` or in `!=`, `(unless (?r = (+ (+ ?x : 0) : ?y)))`, stays `Error::Unsupported` (the maintainer, 2026-12-16), and its message now says why, a nested formula needs an intermediate result and `unless` negates one premise, and what to write: bind the intermediate outside `unless`, `({:of ?x :with 0} math/sum ?t) (unless ({:of ?t :with ?y} math/sum ?r))`. It is accepted where it must hold.
- A `float32` formula compared with a `float32` read answers each row by its own values: before, a read whose value a formula bound through a sized float checked every row against the first row's value, so `(?p :a/f32 ?x) (?p :r/f32 ?r) (?r = (+ ?x : 2))` answered a row of `-3` and `5` beside a row of `3` and `5`, and missed `0.5` and `2.5`. For an embedder: a cardinality-one or many scan whose value is pinned under a sized float decides how it binds each row for that row.
- What arithmetic makes, concluded into a field of a number type by a `deduce`, an `assert` or a concept, is of that type or refused at the check, `Error::Unsupported`: a natural sum into an integer relation and a `natural8` sum into a natural one are refused; before, both were accepted, and the `natural8` sum past its range concluded `300` into the natural. A `natural8` sum is a `natural8`, so it is accepted into a `natural8` field, where before it was `Error::Mistyped` as a natural; one past the range concludes nothing. A quotient of no float still takes the size of the float field it flows into.
- A variable tied by `=`, directly or along a chain, to a read of another number type is read as both, so arithmetic of it is `Error::Unsupported` as arithmetic of a variable read as both is: `(?p :r/f ?a) (?p :r/f32 ?b) (?a = ?b) (?a = (+ ?x : 1))` is refused like `(?p :r/f ?a) (?p :r/f32 ?a) (?a = (+ ?x : 1))`. Before, the tied form was accepted, and whether it answered depended on which read the planner ran first.
- The result is checked wherever it flows, not only where the formula writes it: through `=` between variables, in either direction and along a chain, `({:of ?x :with 1} math/sum ?s) (?r = ?s)` with `?r` in the head, and into a field of a command a view sends, `(:app/n! {:n ?n})`. A `natural8` sum written so into a natural field is `Error::Unsupported` as the direct write is; before, it was accepted, and the sum past `natural8`'s range concluded `300` into the natural.
- A head field of a sized number type, `natural8` to `natural128`, `integer8` to `integer128` or `float32`, a member of a record field among them, concludes or writes what a read of it reads: what the body binds is read through the field's type, so a value past its range concludes nothing and writes nothing, and no read of the relation, through any lens, sees it. A `natural8` `200 + 100` concluded into a `natural8` relation is neither `300` nor the `44` it would wrap to; before, the relation held `300`, which a read of it as `any` answered. Nothing wraps and nothing clips: a result past its head's type is no result, as a division of a whole number by zero is none (the maintainer, 2026-12-17; the guide's Numbers section says so). For an embedder: a compiled rule's head declares a sized natural or integer field's type (`as`), as it did a sized float's, and `dialog_query`'s head narrowing and its derived formula outputs, which read a sized float through its type, read every sized number type through its type.
- A `float32` result is the `float32` nearest it in whatever order the rule's premises are written: before, a formula whose operand is a `float32` read of a peer's wider float, `(?p :a/f32 ?x) (?p :r/f32 ?r) (?r = (/ ?x : 7))`, answered nothing where the same premises in the other order answered, as the planner could compare the result unrounded. For an embedder: a positive formula's output derived for a sized float is read through it whichever step binds it first.
- A formula under `unless` reads what it makes into a variable read through a sized float through that type, as the same formula where it must hold does: `(unless (?r = (+ ?x : ?y)))` of `float32` reads `0.1`, `0.5` and `0.6` no longer holds, as `0.1 + 0.5` is the `float32` `0.6`. For an embedder: `planner::Header` has a `viewed` field, the sized-float outputs of a negated formula, and `FormulaQuery::evaluate_viewed` is new.
- A difference of naturals compared with a number written out answers it: `({:of 5 :subtract ?x} math/difference -2)` finds a natural `7`, and `({:of ?x :subtract 5} math/difference 2)` is accepted and finds it too. Before, the first answered nothing and Dialog-DB refused the second ("Expected binding \"is\" whose kind meets SignedInt|Float"). For an embedder: a formula's literal in the signed image of its scheme adapts to the signed type, and a natural written there is admitted as the integer it is.
- `(select (?p :a/f32 _))`, a select whose first part has `_`, answers every subject that has a value; before, it was refused naming a relation of the notation's own, `dialog.n.report…` (#1049).

Why: what the check accepts must run (`.claude/rules/design-principles.md`), and the per-path fix rounds kept finding arithmetic of mixed number types answering wrongly. Milestone 1 keeps the forms it can make exact and refuses the rest where their author can act; exactness across number types is milestone 1.2's.

#### Compatibility and migration

- Every rule with arithmetic, `+ - * /` or a `math/*` name, compiles to a rule that reads its operands directly again, not through variables of its own (a quotient still reads its operands as floats through them; the result is still bound through one where the arithmetic must hold), so its identity moves against a build of this release before this change; storing the document again adds the new rule beside the one that build stored, which keeps computing as it did. A rule an earlier unreleased build stored with arithmetic this release refuses stays stored and keeps running, as a peer's rule does; the same document is now refused at the check. Nothing stored is rewritten, an older build reads what this one writes, and no released replica holds such a rule (v0.5.0 has no notation); nothing need be run.
- A rule concluding into a field of a sized natural or integer type, `natural8` to `integer128`, declares the field's type in its head, as one into a `float32` field already did, so its identity moves against an unreleased build before this change. A rule such a build stored is still found and runs, and what it concludes past the range, which a read as `any` sees, a read through the field's type does not. No released replica holds such a rule (v0.5.0 has no notation); nothing need be run.

### Breaking: two number annotations that disagree are a compile error, a read of `any` is narrowed to where its value goes, and a live select says what it left out

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (calls table, the 2026-12-14 rows on numbers, on narrowing `any`, on values a variable may never be, and on what a live select left out).

Numbers share one band: one number is stored at any precision, `2`, `2.0` and `+2` one number, and `natural`, `integer`, `float` and the sized words are lenses an attribute reads it through. The check now refuses a number whose annotation disagrees with the field it is written into, wherever it is written: a handler's send, a direct write and a rule's head (the maintainer, 2026-12-14: "We share one number band but if two type annotations disagree that should be a compile error"). Nothing stored and no read of a number changes. A variable read from a relation typed `any` is read as the type of the field it is sent, asserted or concluded into, so a value of another type is no match. A variable bound to a value it can never be (one holding itself, or two values that are no one value) is refused wherever premises are written. A select kept live says what its reads left out with each update, read from the evaluation that gave the rows.

What this changes for you:

- Writes that ran before and are now compile errors, `Error::Mistyped` naming the field's annotation and the variable's: a variable whose number annotation is not contained in the field's, an integer or a float into a natural, a float into an integer, a natural or an integer into a float, an unsized or a wider number into a sized one, a `float` or a `float64` read into a `float32` among them (the maintainer, 2026-12-14: "wider type can't flow int narrower one"). So `(rule (?x :b/n ?n) (?x :a/n ?n))` with `:a/n` an `integer` and `:b/n` an `integer64`, an `integer8`, a `float32` or a `natural` is refused (before, it ran: `7`, nothing for `300`, `7.0`, nothing for `-3`), and so is `(assert (?m :message/score ?n) (?m :message/n ?n))` from an integer into a float (before, read `7.0`), and a view sending `math/floor` of a natural into a natural field (before, posted the natural). A natural into an integer, and a sized number into a field of its kind of no fewer bits, are accepted. What `math/sum`, `math/product` and `math/modulo` make is the kind of their inputs read from claims, and `math/difference` of two naturals is an integer; before, each was "a number", which fit any number field. Of an input read from `any` it is a number of no kind told, which fits a number field or an `any` one and nothing else: sent or concluded into a text, boolean or entity field it is `Error::Mistyped` ("a number"); in an unreleased build it was accepted and the post refused. The message of `Error::Mistyped` says a value so read is not of the claim's type, no longer that the rule would conclude nothing.
- A number written out in a formula takes its type from where it flows, as one written into a field does (the maintainer, 2026-12-15: "if it's constant flowing into float it's probably fine, unless it's out of bound. We want to use general inference to decide types"). Beside an input read as a natural, `1.0` is the natural 1: `({:of ?x :with 1.0} math/sum ?r)` into a natural field is accepted and concludes `4` of `3`; before, Dialog-DB refused it ("Type inference failed … Primitive { bits: 4 }"). A formula of numbers written out alone is the number it computes, which fits where that number fits: `({:of 2 :with 1.0} math/sum ?r)` is 3, accepted into a natural, an integer or a float field and read back `3`; `1.0 / 2.0` is 0.5, a float alone. Before, such a formula was typed by how its numbers were written (a point made it a float, so `2 + 1.0` into a natural was `Error::Mistyped`, and `2 + 1` into a float too).
- A number written out into a float type takes the float of that type nearest it, and is refused only past the type's range (the maintainer, 2026-12-15); a natural or an integer field keeps the exact rule. So `16777217` and `0.1` written into a `float32` field are accepted and kept as the nearest `float32`, `16777216.0` and `0.10000000149011612`, and `1e39` into a `float32` is `Error::Refused`; before, `16777217` was refused. A number written out is kept so wherever it is written, a write, a rule's head, an inductive rule's head, a command's payload (and so a handler's send), a member of a record or an entry of a keyed collection. A number written out is never kept as written into a sized float field and read rounded: in an unreleased build `(?p :x/f32 16777216)` missed the `16777217` written in and `(?v <= 0.1)` missed the `0.1`. A number the type holds as written, `7` or `0.5` into a float, is kept as written.
- A field of a sized float type, `float32` or `float64`, a member of a record of that type and an entry of a keyed collection of it hold the nearest value of the type of whatever float of a size no type declares a rule concludes or writes into them, however the rule bound it: a number written out in the head, a variable `=` binds to one, directly or through a chain of variables, a quotient (below), and arithmetic of such floats, of numbers written out and of reads of the type itself. So `(deduce (?p :x/f32 ?k) … (?k = 0.1))` concludes `0.10000000149011612`, `({:of ?x :with 0.1} math/sum ?y)` of a `float32` `0.5` concluded into a `float32` field is `0.6000000238418579`, and so is `(deduce (?p :x/rec {:a ?y …}) …)` into a `float32` member and `(deduce (?p :x/keyed {"k" ?y}) …)` into a `float32` entry. What arithmetic makes of a float read from a claim is of the widest float type its operands are read as, `float32` of `float32` reads (before, an unsized `float`, so a refusal naming it now names `float32`). A value read from a `float` or a `float64` claim is of that declared type, and is refused into a `float32` field or member, `Error::Mistyped`, by a rule, a command an inductive rule asserts and a handler's send alike. A rule's head now declares the type of the field it writes into a sized float field (`as float:32`), and Dialog-DB reads the value the rule binds through that type, as a scan reads a stored fact; a record's sized float member is built of its variable read through the member's type. A handler's send is posted as a write of its command, which keeps a number in a `float32` field as its nearest. In an unreleased build the value was kept as it was bound, `0.1` and `0.6`, in a field, a member and an entry alike.
- A read through a sized float claim answers a number written out as the stored value read as that type compared with the number's nearest value of the type, for a pattern of the number, `(?p :x/f32 0.1)`, and for `=`, `!=`, `<`, `<=`, `>` and `>=`, each in a select, a rule's `:when`, a view, and under `unless` in each, and for a number written in a record's sized float member or a keyed collection's sized float entry, `(?p :x/rec {:a 0.1})` and `(?p :x/keyed {"k" 0.1})`, likewise. That includes a value stored unrounded, by a peer, a wider claim of the attribute or an unreleased build: the 64-bit `0.1` stored under a `float32` claim is found by `(?p :x/f32 0.1)`, `(?v = 0.1)`, a rule with either in its body, and `(unless (?p :x/f32 0.1))`, and `(?v != 0.1)` does not hold of it; a subscription draws it when it arrives. In an unreleased build `!=` and a comparison under a select's `unless` compared the number as written, so the `0.1` written in was both `=` and `!=` `0.1`, and a pattern, `=` and a rule missed a peer's `0.1` while `<=` and `>=` both held of it. A pattern is still an index lookup: Dialog-DB scans the range of stored numbers that read as the value, its bounds the midpoints to the value's neighbours, ties to even, and reads each through the type; a record's member is matched by the number its type reads. A record read under `unless`, `(unless (?p :x/rec {:a 0.1}))`, is now one proposition with its other members blank; before, Dialog-DB refused it ("its premises do not bind what its head concludes").
- A whole number written out past `2^53` compared with a read of an unsized `float` is compared as its nearest 64-bit float, as one compared with a `float32` read is compared as its nearest `float32`: `(?v < 9007199254740993)` over a stored `2^53` is now false, where it was true, since `9007199254740993` is the float `2^53`. In a formula a whole number beside a float takes the float nearest it, `?f + 9007199254740993` adding `2^53`; before, Dialog-DB refused it. A whole number past 64 bits is still refused as it is read, so `2^128 - 1` cannot be written into a `float`.
- `/`, `math/quotient` in notation, is a float operation whatever its inputs are (the maintainer, 2026-12-15: "I think it probably should be inferred as float even if it's / 2"): `?x / 2` of a natural `3` is `1.5`, and so is `?x / 2.0` of an `any` holding `3`; before, a quotient of naturals or integers divided as whole numbers (`?x / 2` of `3` was `1`), and `?x / 2.0` of an `any` holding `3` was refused as arithmetic of two kinds. Its result is a float: a quotient concluded or sent into a natural or an integer field is `Error::Mistyped` naming the field's type and `float`, and nothing is written; a quotient into a text field names `float`, where it named "a number". Its size is the widest float type an operand is read as, and of operands of no float type, as of numbers or an `any` read, the size of the float field it flows into: into a `float32` field it is the nearest `float32` of the quotient, `1 / 3` concluding `0.3333333432674408`, while a quotient of a `float` read into a `float32` field is `Error::Mistyped`. An operand read as text, an entity or a layer's name, `(?p :x/n* ?x :in ?l) (?l / 2)`, is `Error::Mistyped`; before, Dialog-DB refused either ("Type inference failed"), and an unreleased build accepted it and divided nothing. Whole-number division is the floor, rounding or truncation of the quotient, `({:of ?q} math/floor ?r)` concluding `-4` of `-7 / 2` into an integer field. `?n / ?i` of a natural and an integer, and `?n / 2.5` of a natural, are now accepted, where they were refused as arithmetic of two kinds. Division by zero is unchanged (#1042): a quotient by a whole zero answers nothing, a zero written out (`0`, `0.0` or `-0.0`) among them and a whole zero read from data whatever it divides, `3.5 / 0` too; a float zero read from data divides as a float, `3.5 / 0.0` an infinity (in an unreleased build it answered nothing). A quotient under `unless` divides as it does outside it, `(unless ({:of ?x :by 2} math/quotient 1))` keeping a natural `3`, since `3 / 2` is `1.5` (in an unreleased build it divided whole numbers there, `1`, and left the row out); one by a divisor a premise binds, of a result that is no number written out, `(unless ({:of ?x :by ?d} math/quotient _))`, is `Error::Unsupported`, as `unless` is one proposition and cannot say that a whole zero divides nothing (the maintainer, 2026-12-16: kept refused; negating several premises as one is for later). Its message suggests only what asks the same: of `_`, that the negation holds exactly where no quotient exists, a whole-zero divisor, a quotient that is no number or a dividend that holds none, which of a dividend and a divisor read as naturals or integers is `(?d = 0)`; of a variable, nothing, the form being unsupported. An unreleased build's message suggested binding the quotient where it must hold and saying what must not hold of it, which leaves out the rows of a whole zero that `unless` keeps. This is a rule of the notation; `math/quotient` called from Rust divides as before.
- An operand of arithmetic that holds no number is refused at the check, `Error::Mistyped` naming it, `float` of a quotient and `number` of `math/sum`, `math/difference`, `math/product`, `math/modulo`, `math/floor`, `math/round` and `math/truncate`: a fact's subject, a layer's name, a variable read as a type that holds no number, a value written out that is none (text, a boolean, a keyword, a list or a record) and a variable `=` binds to one or to an entity, `(?t = "a") ({:of ?t :by 2} math/quotient ?r)`. Before, a quotient of any of them was accepted and divided nothing; of the others, one written out or read through a claim was refused by Dialog-DB, `Error::Refused` ("Type inference failed", "Expected binding … whose kind meets UnsignedInt|SignedInt|Float"), and one `=` binds was accepted and computed nothing.
- A variable read by facts of claims of different types holds a value of each, and is checked against a field by every one of them: `(deduce (?p :dst/f32 ?x) (?p :src/any ?x) (?p :src/f ?x))` with `:src/f` a `float` is `Error::Mistyped` naming `float32` and `float`, as is a `float` also read as `float32` written into a `float32` field; a read of `any` beside a read of another type is of that type. Before, such a variable was of no type told and every write of it was accepted; text also read as `any` written into a natural field was refused by Dialog-DB ("Type inference failed") and is now `Error::Mistyped` naming `text`.
- A number read as `-0.0` is the number zero in every comparison: a `float32` read of a peer's negative value too small for `float32`, which reads as `-0.0`, is `= 0.0` and not `!= 0.0`, as a pattern of `0.0` already found it, and it joins a `0.0` read elsewhere. In an unreleased build it was both `= 0.0` and `!= 0.0`. For an embedder: `Value::same_number` is the one equality of numbers, and `Equality::holds`, `Value::reads_as` (so a join of a variable), a formula's output against its constant and a resolver's constant decide by it; `-0.0` and `0.0` are one number to each, where before two floats compared by their bits.
- Arithmetic computes on each operand as its claim reads it, where it must hold and under `unless` alike, whichever way it is written: infix `+ - * /`, the engine's `math/*` names, and `!=` of infix. Before, Dialog-DB's type inference read a formula's operands and its result through one scheme where the formula must hold, but not under `unless`, so a sum of an `any` holding `0.5` and a natural `1` read the `any` as the natural `0` and made `1`, and a difference of a `float` and a `float32` was computed in `float32`, while the same formula under `unless` computed on what the claims hold: a row could be answered by a formula and kept by its `unless`, or by neither. A formula's value is compared with a number the row already holds as one number (`same_number`), not through that number's type: a `float32` read of `0.1` is not the `0.1` a sum of floats makes, whether the sum must hold or must not (before, it was where the sum must hold). `!=` of infix arithmetic, `(?r != (+ ?x : 1))`, asks what `(unless ({:of ?x :with 1} math/sum ?r))` asks, a quotient by a number written out among them; before, `(?r != (/ ?x : 2))` was `Error::Unsupported` for every divisor. So does `unless` of an `=` of infix arithmetic, `(unless (?r = (+ ?x : 1)))`, and a `!=` of infix in a rule (`deduce`, `assert`) as in a select; before, each was `Error::Unsupported` ("(+ …) inside what must not hold"). By a divisor a premise binds, `(?r != (/ ?x : ?y))` stays `Error::Unsupported`, as the `unless` form is. A stored rule shown back as a primitive form (`phase::engine::shown`) shows arithmetic as written, the variables the compile reads it through left out, so it compiles to the same rule.
- Arithmetic is checked wherever it stands as it is where it must hold: under `unless`, in `!=`, infix and nested infix. An infix operand that holds no number is `Error::Mistyped` naming it, `(?r = (+ ?o : 1))` and `(?r = (/ ?o : 2))` with `?o` text, a record or an entity, as the formula by name already was; before, it was accepted and computed nothing. Under `unless`, operands of no one kind of number are `Error::Mistyped` as they are outside it; before, `(unless ({:of ?n :with ?i} math/sum ?r))` of a natural and an integer was accepted while the formula outside it was refused.
- Two variables read by claims of other types are compared by `=`, `!=` and `unless` as the join of their reads compares them: `(?x != ?y)` of an `any` read of a peer's unrounded `0.1` and a `float32` read of `0.1` does not hold, as `(?x = ?y)` does; before, both held. For an embedder: `Equality` compares two bound variables of declared types through the meet of their types, and the planner types an equality under `unless` as one where it must hold.
- A concept's field carries every type the clauses reading its variable give it, the one of them that holds every other: a field read as `any` and as `float` is a `float`, and concluded into a `float32` field it is `Error::Mistyped`; before, it took the type of the first clause, `any`, and was accepted.
- A number written out tied by `=` to a variable read by claims of two number types, `any` counted as one, is `Error::Unsupported` at the check, naming the equality, in a select, a rule and a concept, directly or through a chain of `=`: `(?p :x/any ?x) (?p :x/f32 ?x) (?x = 0.1)`, and so of `float` and `float32`, a natural and a `float`, `any` and a natural. The constant becomes the value of every read of the variable, each read matching it as its own claim holds it, while the reads joined through the variable compare in the type they share, so the two need not agree: before, the select above answered a `float32` `0.1` stored beside an `any` `0.10000000149011612` and left out the one stored beside an `any` `0.1`, which the join of the two reads answers. The same comparison under `unless`, `!=`, `<=` and `>=`, and the join itself, compare through the join and are accepted. Exact typing of a number across number types is for a later milestone (`design/notation-requirements.md`).
- A whole number written with a point and compared by `=` with a natural or an integer read is the number it is: `(?n = -0.0)` finds a stored natural `0`, `(?n = 1.0)` a `1` and `(?i = -1.0)` an integer `-1`, as the read's pattern `(?p :x/n -0.0)` already did; before, the check refused each, `Error::Refused` ("-0.0 is not natural").
- Arithmetic whose inputs are no one kind of number is now refused at the check, `Error::Mistyped`, naming the types the author wrote: two inputs read as two kinds (`?n + ?i` with `?n` a natural and `?i` an integer, a natural and a float), and a number written out that the inputs' kind cannot hold exactly (`?n + 1.5`, `?n + -1`, `?n * -1` with `?n` a natural, `?i * 0.5` with `?i` an integer), written in the formula or reaching it through a variable bound to numbers written out alone: `(?k = 1.5)`, renamed by `=` as many times as there are, or what a formula of numbers alone makes, typed by its numbers as Dialog-DB types it, so `({:of 0.5 :with 0.5} math/sum ?k)` is a float (in an unreleased build `(?k = 1.5) (?n + ?k)` was accepted and concluded `4` of `3`, and `0.5 + 0.5` was refused by Dialog-DB, "Type inference failed"). Before, Dialog-DB refused each with "variable with has conflicting kinds … Primitive { bits: 4 }", `Error::Refused`.
- For an embedder calling Dialog-DB directly: a float literal with no fraction in a formula or a comparison, `1.0`, is the whole number it is, `Numeric::instantiate` adapting it to a natural or an integer that holds it exactly, and `Numeric::admissible` of it is every number type. So `({:of ?x :with 1.0} math/sum ?r)` over natural data infers and runs as `?x + 1`, where before it failed type inference; `?x > 1.0` over natural data answers as before, its bound now pushed to the scan as the natural 1. A float with a fraction, `1.5`, still pins a formula to floats, and a negative number is still no natural. `Numeric::adapt` is new: what a formula's literal adapts to in a row, as `instantiate` but a whole number into a float its nearest float (`?f + 9007199254740993` over floats runs, where before it failed type inference); `Numeric::admissible` now reads it. `instantiate`, which a comparison adapts a literal by, stays exact into a float.
- A number written out has no annotation: it is accepted where the field's lens holds it exactly, `5` and `5.0` (one number) into a natural, an integer, a float or a `natural8`, and is stored as the one number it is; `4` written into a float field reads back `4.0`, and `5.0` into an integer field reads back `5`. One the lens does not hold exactly is now a compile error, `Error::Refused` ("-3 is no natural"), and nothing is stored: `(assert (x:1 :board/num* -3))`, `2.5` into a natural or an integer, `300` into a `natural8`; before, it was accepted and the lens saw nothing (`-3`, `300`) or saw it rounded down (`2.5` read `2`).
- A rule's head is typed by its premises as a send is: `(deduce (?p :board/num* ?r) … ({:of ?x :subtract 1} math/difference ?r))` is refused; before, a negative difference concluded nothing.
- A read of `any` sent or written into a field of type T reads only values the engine reads as T: `(view/html (?p :app/page [:button {:onclick (:app/t! {:v ?v})} "go"]) (?p :got/v ?v))` draws a button only for the subjects whose value is text, and a rule `(assert (?p :board/txt ?v) (?p :got/v ?v))` stores only text. A number is read as the engine reads it under a number type: `2.5` read for a natural field is `2`. One variable asked to be text and a natural, or a natural and a float, is `Error::Mistyped` naming both. The read is narrowed through the variables `=` renames it to, `(?p :got/v ?v) (?w = ?v)` with `?w` sent or written, as through as many renamings as there are; before, the renamed read was untyped, every value was drawn or concluded, and the post of a value of another type was refused.
- A list or a record written out with a variable in it, `(?n = [:b ?t])`, is typed as a list or a record when it is sent: into a text field it is `Error::Mistyped`; before, it was accepted and its post refused.
- An `assert` or a `retract` with premises whose list holds itself is refused, `Error::BoundTwice`, as a `deduce` is. A record holding the variable it is tied to, `(?h = {:a ?t}) (?h = ?t)`, two values that are no one value on one variable, `(?h = [:h1 ?t]) (?h = [:h2 ?t])`, and a list tied to a constant, `([:h1 ?t] = ?h) (?h = 5)`, are `Error::BoundTwice`; `(?h = [:a ?h])` is `Error::Circular`, not `Error::Undetermined`; a read of a concept, of the same document or of one checked before it by the same analyzer while a rule of the concept stands, whose bindings would make a list hold itself is `Error::Circular`, the reading document refused and the concept left standing; once every rule of the concept is retracted, `(retract rule:…)`, its bindings refuse nothing (in an unreleased build they kept refusing the read). What counts is the rules standing once the whole document is applied, whatever order it retracts and defines them in: a document that retracts a concept's rule and defines the concept again keeps its bindings refusing while the rule stands (in an unreleased build they were forgotten). Before, each was accepted and answered nothing. Two lists or records on one variable that differ only by how a number is written, `(?h = [:a 1]) (?h = [:a 1.0])`, are one value (one band) and no conflict; before, `Error::BoundTwice`. So is one variable tied to one number written two ways, `(?h = 1) (?h = 1.0)`, directly or through a chain of variables; before, `Error::Refused` ("tied to both 1 and 1.0"). A concept closes such ties to the number written without a point, whichever order they are written in. `[:a 1]` and `[:a 2]` are still bound twice.
- An inductive rule may assert a command into a named channel, `(assert (?i :mail/relay {:to ?t} :in channel:outbox) (?i :mail/send {:to ?t}))`, and a rule read it there during the tick (the command contract of 2026-12-14); before, both were refused ("needs a layer compatible with its declaration"). So may `assert*` among its heads, and a `deduce` may read a command in a named channel, concluding of it during the tick. A command is still kept in no layer but a channel, and a handler's send still names none. A retract of a command in a named channel, `retract` or `retract*`, is `Error::Unsupported`, as one in the default channel is: what retracting a command means is not decided (in an unreleased build it was accepted and retracted nothing).
- `dialog_repository::Subscription::report`, `LevelSubscription::left_out`, `dialog_notation::live::Standing::left_out`, `view::leveled::Leveled::left_out` and `view::shape::Subscription::answer_reported` are new. `answer` reads what a subscription's select left out from the evaluation that answered it; its level queries are no longer read a second time. A rule left out that is retracted is no longer said once the subscription evaluates again.
- With default features, `Asked::asked_values` is gone; the `inspect` feature keeps it.

Why: what the check accepts must be read and drawn as its claim says (the maintainer, 2026-12-14: "We share one number band but if two type annotations disagree that should be a compile error", and "inference should narrow down any to a type it will be sent to"), a form that can hold of nothing is refused where it is written, and what a read left out is said wherever the read is, live or not.

#### Compatibility and migration

- A rule whose premise reads a relation typed `any` into a variable it writes into a typed field, directly or through variables `=` renames it to, compiles to a rule reading that variable typed, so it has a new identity: storing the document again adds the new rule beside the one an unreleased build stored, which keeps concluding what it did. Nothing stored is rewritten, an older build reads what this one writes, and v0.5.0 has no notation, so no released replica holds such a rule; nothing need be run.
- A rule with a quotient, `/` or `math/quotient`, compiles to a rule that reads its inputs as floats, so its identity moves; storing the document again adds the new rule beside the one an unreleased build stored, which keeps dividing as before. An unreleased build's rule dividing into a natural or an integer field stays stored and keeps concluding; the same document is now refused. A rule with a quotient moved its identity again in this release, the quotient now naming its operands' floats beside the quotient where it must hold, its own under `unless`, and asking `1` divided by the divisor where it asked the remainder of `1` by it; an unreleased build's rule stays stored beside it, as above. Nothing stored is rewritten, an older build reads what this one writes, and no released replica holds such a rule (v0.5.0 has no notation); nothing need be run.
- Every rule with arithmetic, `+ - * /` or a `math/*` name, compiles to a rule reading each variable operand through a variable of its own and, where the arithmetic must hold, binding its result through one, so its identity moves, a quotient's again; a rule with `!=` of infix arithmetic compiles to the `unless` of the formula, so its identity moves too. Storing the document again adds the new rule beside the one an unreleased build stored, which keeps computing as before. Comparing two variables through the meet of their types is planning alone and moves no identity. Nothing stored is rewritten, an older build reads what this one writes, and no released replica holds such a rule (v0.5.0 has no notation); nothing need be run.
- A rule that writes or concludes into a sized float field now declares the field's type in its head (`as float:32`), so its identity moves: before, a head of a variable declared none and a head of a number written out declared the number's own type (`float`, or `natural` for `1`), and that number is now its nearest value of the field's type, `(deduce (?p :x/f32 16777217) …)` the rule `(deduce (?p :x/f32 16777216.0) …)`. A rule reading a number written out under a sized float claim in its `:when` or `:unless`, `(?p :x/f32 0.1)`, spells the read as a variable of the type ranging over the one value, so its identity moves too. So does a rule writing a variable into a sized float member of a record, the member now typed by it, and one reading a number written in such a member or a keyed collection's sized float entry, now a pin of the value. A comparison of a sized float read with a number written out, `(?v <= 0.1)`, keeps the identity a build of this release before this change gave it, the rule comparing with the nearest value, `0.10000000149011612`; a `!=` is now spelled so too, so a rule with `(?v != 0.1)` moves to the rule of `(?v != 0.10000000149011612)`. A rule whose numbers the type holds as written and that writes no sized float keeps its identity, and so does every rule with no float. A concept tying one variable to `1` and `1.0` has the identity of the concept tying it to `1`. An unreleased build's rule concluding a number written out into a `float32` field declared `float`; standing beside this release's rules concluding into the same field, which declare `float32`, whichever was installed later is set aside as typing the relation otherwise (`dialog.rule/quarantined`): retract the older rule, `(retract rule:…)`, and store the document again. Facts an unreleased build or a peer wrote into a sized float field unrounded are kept as written, and every read through the claim reads them as their nearest value of its type (above). Nothing stored is rewritten, an older build reads what this one writes, and no released replica holds such a rule or fact (v0.5.0 has no notation); nothing need be run.

### A subscription's select reports what its reads left out; an optional member reads through a gathering concept; a subjectless `deduce` runs

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), review of C35 (items 1, 5 and 6).

Three fixes to the notation. A select answered by the subscription of a rule kept as a shape (one gathering `distinct`, or a view) reports the rules its reads left out, as any other select does. A record member read optionally, `{:due (option ?due)}`, of a concept kept as a shape answers the subjects with no such member, in a select and in a concept or view that reads it. A `deduce` whose head has no subject and whose value a formula computes, `(deduce (:n/up ?u) (?e :n/text ?t) (?t text/upper-case ?u))`, is accepted and derives.

What this changes for you:

- `Answers` and `FormAnswer::left_out` carry what a subscription's select left out, and `apply` says it as a warning at the form; before, such a select said nothing. `Subscription::queries` is new. It is read from the evaluation that answered the select (see the entry above).
- `(select (?t :todo/card {:title ?title :due (option ?due)}))` of a gathering concept answers every card, the member left out where there is none; before, it answered nothing, and a concept or a view reading it was refused as a call it could not make.
- A subjectless `deduce` whose value a formula computes, or a premise reads of any subject, is accepted, and each value is concluded once; before, it was refused as a value a subject has several of.

Why: what a read left out is reported wherever the read is, and an accepted form must answer what it says.

### Breaking: a document writes no rule as a fact

[#1025](https://github.com/dialog-db/dialog-db/pull/1025). The maintainer's ruling of 2026-12-16 on review R8 of the notation's port.

A document that writes `dialog.rule/source`, the relation a rule's body is stored under, is refused at the check, whatever value it writes: a rule is written with `deduce` or `induce`. A commit that writes a value other than bytes there is refused as a write into what Dialog-DB keeps.

What this changes for you:

- The notation's check refuses every write of `dialog.rule/source` from a document, `Error::DialogOwned("dialog.rule/source")`: an assert or a retract, a rule's head (`assert`, `induce`, `deduce`) and a write into a channel, valid rule text or not. The message says to write the rule with `deduce`. Nothing of the document is written. Before, the check took it and the commit refused it with `CommitError::InvalidRule` (#903). A claim over the relation and a read of it are taken as before.
- A commit writing a value that is not bytes under `dialog.rule/source` (through `Branch::transaction().integrate`, for example) is refused with `CommitError::Fact(DialogCorpusError::ReservedRelation)` and writes nothing. Before, it was `CommitError::InvalidRule` with `RuleError::Undecodable` ("not bytes"). Bytes that are no rule's body are still refused with `CommitError::InvalidRule`, and a rule installed through the API is unaffected.
- A rule whose firing would derive a non-bytes `dialog.rule/source` has that firing set aside with the `ReservedRelation` reason instead of the `InvalidRule` one.

Why: what the check accepts must commit. The check took a hand-written rule body that the commit then refused, and the commit refused a non-body with an error that said it was a broken rule rather than a write into Dialog-DB's own relation.

### Breaking: no stored rule concludes a relation only the notation lays

[#1025](https://github.com/dialog-db/dialog-db/pull/1025). Review F2 of the notation's port.

A select of several relations, and any select the notation answers through a rule, reports through a relation of the notation's own, `dialog.n.report.q<site>/c0…`, concluded by a rule it lays over that one query. Its name is a function of the select, so a rule stored on the branch, a writer's or a peer's, could conclude it and change what the select answers. Such a rule is now no rule where it is stored.

What this changes for you:

- `dialog_query::notation` (new) names every relation the notation names for itself under `dialog.n` (`REPORTED`, `ROW`, `DERIVED`, `FOLDED`, …), and the notation names none of its own, and it lists their families: `STORED`, the ones a stored rule concludes (`c`, a concept's derived fields; `f`, a fold's count), and `LAID`, the ones only a laid rule concludes or no rule does (a select's report and row, a view layer's rows, what `Live` writes on the overlay, the words of its expansions). `is_laid_only(attribute)` tells them apart; a family not in `STORED` is laid.
- A commit writing a deductive rule that concludes a laid-only relation is refused, `CommitError::InvalidRule` with `RuleError::Reserved`, and nothing is written. One a peer stored is set aside and reported under `dialog.rule/invalid` and `dialog.rule/error` (`reserved`) and answers nothing; every other rule answers as before. A read that reaches such a rule says it left it out (`Entry::RuleSkipped`, `reserved`), a read of the laid-only relation itself included.
- `Branch::upgrade_rules` sets such a rule aside as it does a deduction into a layer: moved or rewritten as machinery, listed in `RulesUpgraded::set_aside`, reported, and retractable. It no longer fails the upgrade of every other rule.
- A notation read that leaves out such a rule says so in its author's terms: `LeftOut::Rule` has a new field, `laid`, true when the rule was left out because it concludes a relation the notation keeps for itself, and the warning then names the relation the read asked for and says the rule also concludes one the notation keeps. No warning the notation gives names a relation under `dialog.n`. Code that builds `LeftOut::Rule` or matches it without `..` must add the field.
- No stored fact answers a query's read of a laid-only relation either: a read through a branch, a stack or a query, the relation named or not (an entity's every fact, a prefix, a range), answers none. `Branch::claims()`, the raw index, still returns what is stored there, a peer's fact included. A commit writing one, into the primary, a durable or session layer or a channel, through a branch or a stack, is refused, `CommitError::Fact(ReservedRelation)`, and writes nothing; so is an inductive rule whose head writes one into any layer, and a firing that would land one is set aside. A read of a laid-only relation answers what the rules laid over it derive and no stored fact, so one a peer wrote changes nothing a select answers.
- A rule laid over a query (`query().with(rule)`) or on a session overlay may conclude one, as the notation's own report rules do.

Why: no stored data, a rule or a fact, a writer's or a peer's, may change what a select answers through the notation's internal relations.

#### Compatibility and migration

- A rule an earlier replica stored concluding a relation under `dialog.n` other than a concept's derived field or a fold's count is set aside on upgrade to this release and reported, and every other rule answers as before; `Branch::upgrade_rules` moves it as it moves any rule and lists it in `RulesUpgraded::set_aside`. A fact a replica holds under such a relation is kept, and no read answers it. No release stored such a rule of its own: the notation lays its report rules and never commits them. An older release reads what this one writes as before.

### A host names the commands it serves, and a send only the host reads is not warned of

[#1025](https://github.com/dialog-db/dialog-db/pull/1025). The maintainer's decision of 2026-12-16 on the R10 warning and commands a host serves.

A host that handles commands itself, a send a page posts and the host acts on, names them to the analyzer. The check says "no rule reads this command" only of a send that neither a rule nor the host reads.

What this changes for you:

- `Analyzer::serving(attributes)` (new): the command attributes the host serves, each by the attribute its claim stores it under (`xyz.counter/reset`). A send of one is not warned of.
- A command the host does not name is warned of as before, one whose claim misspells the attribute the host serves included.

Why: the warning said of a command the host serves that nothing reads it, which was not true, and a host had no way to say otherwise.

### Breaking: a select answers the facts an author could write back

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` ("How a select's answer is printed"), `design/notation-handoff/track-legacy-spellings.md` (A5, F10).

A select of a fact answers each match as that fact, its relation as the select wrote it: `(select (?t :todo/item ?v))` answers `(todo:1 :todo/item {:list list:home :state :open :text "Buy milk"})`, where it answered `(app.todo todo:1 item: {…})`. A record a relation is applied to, a send in a handler included, prints as the record it was written as, `(:todo/add! {:list list:home})`, never by labels.

What this changes for you:

- `form.answered` rows of a select of the agreed spelling are `(subject :domain/name value)`: an `Application` whose operator is the subject and whose items are the relation's keyword and the value. A select of several relations answers each with the value that relation matched, `(item:1 :grocery/name "milk" :grocery/done false)`, where it answered the first alone by label: a relation written with a pattern or `_`, at any depth and a keyed entry's value included, with the whole value the pattern matched, `(select (?x :t/name ?a :t/rec {:a 1}))` answering `(x:1 :t/name "A" :t/rec {:a 1 :b "b"})`, and one read where it may be missing, `(option ?n)`, and found absent with no relation at all. A record's keys print in the order of their words; a keyed entry prints `{key value}`. Code that read the value from the row's `terms` by the field's label reads `items[1]`.
- A select of the older spelling, `(select (xyz.todo ?t text: ?x))`, answers as it did until the older pipeline is removed.
- `Display` of a relation applied to a record (`(:todo/add! {…})`) prints the record, where it printed `(:todo/add! list: …)`; both read back to the same tree.
- `view::shape::Subscription` has a new public field, `said`, the relation a select was written with; code that builds one by a struct literal sets it (`None` keeps the older rows).

Why: an answer an author cannot write back is a second spelling of the same fact, and a client that copies an answer into a document wrote something the notation does not read as the fact it saw.

### Breaking: a deduction says nowhere its conclusion goes

[#1025](https://github.com/dialog-db/dialog-db/pull/1025). The maintainer: "Who may say where a write goes: inductive rules may; a UI handler may not; a concept may not, since a deduced fact is in no layer".

A deduced fact holds while its premises hold and is in no layer. A deduction, `deduce` or a concept, that says where its conclusion goes is refused where its author can act, and one that arrives already written is set aside and reported.

What this changes for you:

- A deduction whose head names a layer, `:in session:draft`, `:in :session`, `:in :memory` or `:in ?l`, or concludes a claim declared in a layer other than the channel, is refused at the check, `Error::Placed` (new), nothing installed. One concluding into a channel stays `Error::Concluded`. Write `(assert …)`, an inductive rule, where a write goes into a layer; an inductive rule's `:in`, `channel:outbox` included, is accepted as before.
- Dialog-DB refuses the same deductions past the notation: a deductive rule whose head names a layer other than a channel, a constant (`session:x`, `memory:`) or a variable a premise binds, is no rule, `RuleError::Placed` (new, kind `placed`); one naming a channel stays `RuleError::ChannelConclusion`. A refusal of a stored or laid rule names a variable layer as the stored rule spells it, `?~1`, since a stored rule keeps no name its author wrote; the notation's check names it as written, `?layer`. A local commit writing one is refused, `CommitError::InvalidRule`, and nothing is written; one a peer wrote is set aside and reported under `dialog.rule/invalid` and `dialog.rule/error`, and answers nothing, while every other rule answers as before.
- A rule laid over a query by its caller, `query().with(rule)`, that is no rule here because it concludes into a layer (a channel or any other) or concludes an attribute Dialog-DB keeps, fails the query, `EvaluationError::RefusedRule` (new), where it answered rows or none. A rule a peer synced is set aside and reported, never refused.
- `RulesUpgraded::set_aside` (new) lists the rules `Branch::upgrade_rules` renamed and wrote that the branch sets aside.

Why: what is accepted runs; a deduction into a layer was accepted and then answered nothing, or answered as though the fact were stored.

#### Compatibility and migration

- v0.5.0 let a deductive rule conclude into its loopback, `control:`, and stored it. `Branch::upgrade_rules` renames `control:` to `channel:` in every rule, so such a deduction now concludes into the channel, which a deduction may not. The upgrade still renames it and writes the renamed rule under its identity (as machinery, past the commit's check), retracting the old body as for every renamed rule; the branch sets it aside, reports it under `dialog.rule/invalid` and `dialog.rule/error` (`channel-conclusion`), and every other rule answers as before. It is listed in `RulesUpgraded::set_aside`. An embedder that wants what it derived writes it again as an inductive rule, `(assert … :in channel:)`, and may retract the set-aside rule. A deduction a v0.5.0 replica stored concluding into another layer, `session:`, `memory:` or one a variable binds, is no rule on this release either: the branch sets it aside and reports it (`placed`), and every other rule answers as before. The upgrade does not rewrite it unless it also names `control:`, in which case it is renamed, written and set aside as above, and listed in `RulesUpgraded::set_aside`. An older release reads what this one writes as before; this one writes no such rule.

### Breaking: "no rule reads this command" is said only where it is known; a refusal says what was written; a printed record orders its keys by name

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-handoff/track-legacy-spellings.md` (review items R9 to R11).

The warning on a send no rule reads fired for no send of the agreed spelling, since a send writes through `claim/one`. It is said now, and only where the notation can know it. Refusals of a relation's name, of a forged handler and of an unlisted write say the part as its author wrote it. A select's answer prints a record's keys in the order of their words.

What this changes for you:

- A send, the fact of an invocation its relation and payload derive, of a command no rule reads warns "no rule reads this command" at the send (`diagnostic::UNREAD`). It is judged against the rules kept through the analyzer, a retracted one no longer counted, and, on `apply`, against the rules the branch holds, so a fresh analyzer over a branch that already holds the reading rule says nothing. A channel fact a rule writes of a subject it names (a receipt) is no send, and a command a view's handler sends is never said unread: a page posts it and its host may serve it.
- `Diagnostic` has a new field, `unread: Option<String>`, the attribute of the unread command, and a constructor `Diagnostic::unread`. Code building a `Diagnostic` by its fields adds `unread: None`.
- `Diagnostic::place` places a path into a part a rule about syntax made, which nothing written is, at the nearest part of it that is written: a command whose attribute is refused, `(command (:t/go! {:page entity}) :xyz.t/Go)`, is `Error::InvalidRelation` at `:xyz.t/Go`, where it had no span.
- A claim whose attribute is `:xyz.t/9name` or `:xyz.t/café` is `Error::InvalidRelation` with Dialog-DB's reason, where it was `Error::Refused` from the reader. So is a concept whose inferred relation Dialog-DB refuses, `:todo/Card`.
- `Error::Forged` says the handler as the record its markup holds, `{:in :memory :claim :one …}`, where it said the primitive write, `(:memory claim/one …)`. `Error::Unlisted`'s `write` is the form its author wrote, where a send's said `(?invocation :k/set! …)`.
- A printed record's keys are in the order of their words, `{:list list:home :state :open :text "Buy milk"}`. A key that is a type word (`text`, `entity`) printed first, `{:text "Buy milk" :list list:home :state :open}`.
- A concept's declaration gives a field a read may find missing, `(?t :t/due (option ?d))`, as a line whose `is` is `?d`, `optional` true, named by its head field (`due`). Its `is` was `(option ?d)` and it was named by no field.

Why: what is accepted runs and what is said is true (`.claude/rules/design-principles.md`); a warning that fires falsely, or never, says nothing an author can act on.

### A rule about syntax concludes several `(syntax …)` for several forms; `(all …)` is no form

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (calls table, 2026-12-13, maintainer, "A rule about syntax that stands for several forms").

A rule about syntax that stands for several forms writes each as its own `(syntax T)` in its `:assert` set, one form each, in the order written: `:assert #{(syntax (claim …)) (syntax (deduce …))}`. The prelude's `concept` and its `(max …)` and `(min …)` fields are written so.

What this changes for you:

- A rule about syntax written `:assert #{(syntax (all A B))}` is written `:assert #{(syntax A) (syntax B)}`.
- A document writing `(all …)`, at the top level, as a write's head or as a premise, is refused as a name nothing defines is (`Error::Unknown` where it stands for a form, the premise refusal where it stands for a premise). At the top level it was refused as "a call", and as a head as "several heads".
- `Rules::steps` gives a step of several forms as `phase::expand::SEVERAL` applied to them, which a document cannot name (`Error::Reserved`), where it gave `(all …)`.
- A rule concluding several `(syntax …)`, one of which is no core form, `(syntax (assert ?a)) (syntax (frobnicate ?a))`, `(syntax 42)` or `(syntax (select …))`, is refused, `Error::Refused`, as the single conclusion is, said as that form; nothing of its use is written. The member was dropped and the others applied.

Why: a rule concludes one fact a conclusion everywhere else; `all` was a form a document could write and the notation read in a way of its own.

### The check refuses what the commit would: writes into `dialog.`, invalid attribute names, channel deductions, unlisted cases through a variable

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (calls table, 2026-12-13, "The check refuses a write into `dialog.`" and the rows after it).

The agreed spelling now refuses at the check what the older pipeline refused and the agreed one let through to the commit or past it. Which attributes under `dialog.` an application may write is one predicate, the engine's (`dialog_corpus::tree::is_reserved`), which the commit's gate and the notation's check both ask. Under `dialog.rule/` it admits only what a rule is stored as (`source`, `conclusion`, `derives`, `reads`, `induces`, `on`).

What this changes for you:

- A write, asserted or retracted, at the top level or in an `induce`'s head, of an attribute Dialog-DB keeps for itself, `(claim (:m/x text) :dialog.meta/x) (assert (x:1 :m/x "v"))`, is refused at the check, `Error::DialogOwned`, and nothing of the document is written. It was accepted and then failed at the commit (`ReservedRelation`), or, for an installed rule, when it fired. A claim over one, and a read of it, are taken.
- A commit writing `dialog.rule/x`, or a report a branch answers of its rules (`dialog.rule/invalid`, `quarantined`, `error`, `set-aside`), is refused, `CommitError::Fact(DialogCorpusError::ReservedRelation)`, nothing written. Before, everything under `dialog.rule/` was admitted; `dialog_corpus::tree::is_reserved` now says so too, so a rule's head writing one is refused or set aside as the entry below says.
- A claim naming an attribute Dialog-DB cannot keep, `:Xyz.t/name`, `:xyz.t/Name`, `:xyz.t/na_me`, `:xyz.t/name-`, is refused, `Error::InvalidRelation`, with Dialog-DB's own reason (`invalid relation "xyz.t/Name": name must start with a lowercase letter`). `:xyz.t/Name` was accepted at the check and refused when compiled.
- A send with an explicit subject uses that entity. Two writes with different payloads to the same unstarred relation and subject in one document leave the later payload. For a subjectless send, the invocation is the entity derived by `({:relation :xyz.todo/add :payload {…}} entity/from ?c)`.
- Claims may share a stored attribute and retain the ordinary cardinality check. A deductive head targeting a channel is refused with `Error::Concluded`. A replica receiving such a rule reports `channel-conclusion` under both `dialog.rule/invalid` and `dialog.rule/error` and continues to answer.
- `(all …)` is a name nothing defines in every place it can be written, a `select`'s report or premise and an older `rule`'s head included: `Error::Unknown` with that name's words, path and span. It was refused there as "several heads" or "not a premise".
- A write into a listed type of a variable an equality ties to a wider read, `(assert (?t :k/lvl ?l) (?t :k/raw ?r) (?l = ?r))`, of a formula's output, or what a `deduce` concludes into one, is refused, `Error::Unlisted`; they were accepted and stored the unlisted case. The type mismatch says "no text is an entity" where it said "a entity".
- A `deduce` concluding an attribute Dialog-DB keeps, `dialog.rule/invalid` or `dialog.meta/x`, is refused, `Error::DialogOwned`, as a write is. A stored deductive rule concluding one is no rule, `RuleError::Reserved` (new): a peer's answers nothing and is reported under `dialog.rule/invalid`; this replica's is refused at the commit, `CommitError::InvalidRule`.
- A commit retracting a rule withdraws its storage and no longer tries to retract a `dialog.rule/x` beside it, which the gate refused, failing the commit.
- A `deduce` concluding a command, `(deduce (?t :todo/add! {…}) (?t :todo/list ?l))`, through the command's claim or another, is refused, `Error::Concluded` (new); it was accepted and held the command for as long as its premise.
- An `induce` writing into a listed type, `(claim (:k/lvl [:low :mid :high]) …)`, a variable its premises read only as a wider type, an `entity` field of a command, is refused, `Error::Unlisted`; it was installed and stored the unlisted case a command carried. Read the variable through a claim of the listing.
- A retraction of a value the claim's type does not hold, `(retract (x:1 :k/lvl :huge))`, is taken: what is stored is taken back whatever the claim says. It was refused, "`:huge` is no [:low :mid :high]". That refusal now puts the value in backticks.
- `Relations::fitting` takes a fourth argument, whether the use retracts.

Why: what is accepted runs, and data never breaks a working system (`.claude/rules/design-principles.md`).

#### Compatibility and migration

- Nothing stored changes shape and nothing is rewritten. v0.5.0 admitted the whole of `dialog.rule/` from an application, so a replica may hold `dialog.rule/x` or a stored report under `dialog.rule/` that an application or a peer wrote (v0.5.0 itself stored only `source`, `conclusion`, `derives`, `reads`, `induces` and `on`). It keeps it; it arrives by sync past the gate, is read as a fact, and breaks no rule. Only a local commit writing one is refused. `Branch::upgrade_rules` withdraws one under an entity it retires, as machinery; a v0.5.0 replica that stored a deductive rule concluding a reserved attribute finds it reported as invalid and answering nothing.
- A premise-less write written again in its place runs again: `(assert X) (retract X) (assert X)` in one document leaves `X` (90a316421). The check had kept one of two equal premise-less writes, so the last assert was lost.

### What a handler sends is typed by whatever binds it, a list may not hold the variable it is equated to, and `view` is no word of the notation

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `track-concept.md` C35 (third review of the view branch, items 1 to 4).

The check types a variable a view's handler sends by every premise that binds it, not only by the facts that read it, and it types what the core form a view expands to, a primitive `deduce` whose head holds markup, sends the same way. A field bound to a list and equated to a variable the list holds is refused. `view`, which the notation no longer defines, is a word like any other.

What this changes for you:

- A variable bound only by `(?n = "x")` or any other value written out (a keyword, an entity, a list, a set), by an `=` to a variable so typed, by an aggregator (`(count ?n)` a natural, `(distinct ?s)` a set) or an elector (`(max ?n)`, what its fact reads), or as the result of a formula (`text/length` a natural, `text/like` text, `math/floor` an integer, `math/sum` the kind of its inputs, `entity/from` an entity, ...), sent where the command's field holds none of its type, is refused at the check, `Error::Mistyped`, and nothing of the document is kept; before, the page drew it and its post was refused. A list or a set fits only a field typed `any`. A primitive `deduce` sending a variable its `:when` reads as another type is refused the same way; before, it was not typed at all.
- `(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?t]) (?h = ?t))` is refused, `Error::BoundTwice`, and so is the same tie made through another variable, `(?t = ?x) (?x = ?h)`, in a view, a concept, a `select` or a `deduce`; before, it was accepted and answered nothing.
- `Error::Circular` is new, coded `circular`: a list that holds itself through another list, `(?h = [:h1 ?x]) (?x = [:b ?h])`, is refused naming the bindings; it was refused as `Error::Undetermined`.
- A list written left of `=`, `([:h1 ?t] = ?h)`, binds as one written right; it was refused as `Error::Unbuilt`.
- A document may define a macro named `view`, as it may one named `query`. `(view …)` or `{:view …}` in a template is read as any other word there: the refusals that named the old spelling in their remedy are gone.

Why: an accepted view must draw buttons whose posts are accepted, a definition that can hold of nothing is refused where it is written, and a word the notation no longer defines must not be reserved.

### Breaking: a command is a claim in the channel holding one value an invocation, and any claim may be written or read with no subject

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (calls table, C34 of 2026-12-14).

`(command (:todo/create {:title text}) :app.todo/create)` now expands to `(claim (:todo/create {:title text} :in :channel) :app.todo/create)`: its layer in its head, and no `:cardinality :many`, so it holds one value a subject as every claim with no star does. Each send is still the fact of the invocation its relation and payload derive, so two sends of other payloads are two invocations and two identical sends are one. Nothing marks a claim as a command any more: a page's handler may post a claim kept in the channel. A fact of any claim may be written with no subject, the fact of the entity its relation and value derive, and a premise of any claim may be read with no subject, of any subject.

What this changes for you:

- A command is written and read through `claim/one`, not `claim/many`; a handler record that writes through `claim/many` is refused as `Error::Forged`. The rules that read or write a command have new identities, since the selector a rule reads through is part of its identity: in the test fixtures (`tests/rule_identities.rs`), every rule of the grocery, haiku-todo, todo, table and notebook documents that reads or writes a command, deductions included (the notebook's `:block/next*` and `:block/inserted-at*`).
- `Claim::command`, `Claim::marks_command` and `Claim::read_as` are removed; `Claim::in_channel` says whether a claim is kept in the channel. A document may write a command's claim out in full; it was refused as `Error::Cardinality`.
- A view's handler posting a command kept `:in :memory` is refused at the check, `Error::Refused`.
- `(:todo/title "x")` as data or in a rule's head writes the fact of the entity `({:relation :app.todo/title :payload "x"} entity/from ?e)` derives; it was refused as `Error::Subjectless`. A premise `(:todo/title ?t)` reads any subject's title; it was refused unless the relation was a command's. A retract with no subject is still refused, `Error::Subjectless`.
- Two payloads sent under one explicit subject in one document leave the later, as any unstarred relation does; before, the command kept both.

Why: the maintainer's call that a command must not be many with no star (the star rule), and that the subjectless spelling belongs to every claim.

#### Compatibility and migration

- A command's facts in the channel hold for one tick and are not kept, so nothing stored is rewritten. A rule an unreleased build stored that reads or writes a command through `claim/many` keeps its identity and is left as it is; this release compiles the same definition to a rule of another identity, so storing the document again adds the new rule beside the old one. v0.5.0 has no notation, so no released replica holds such a rule, and nothing need be run.

### Breaking: a set is a value Dialog-DB keeps, and a `distinct` gives one wherever it is read

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (§3 "Electors and aggregators"; calls table, review A4 of 2026-12-14).

A composite is a map, a list or now a set, `Composite::set`: its members each once, kept in the order a key's values are, `{"set": [...]}` in JSON. What `distinct` folds, `Aggregator::Distinct`, is a set, and the notation keeps a set literal, `#{1 3}`, as one. So a premise's `(distinct ?s)` reads as `#{1 3}` wherever its value goes: the concept that folds it, a concept or a `deduce` copying it, a view drawing it, and a replica that pulled the facts and only claims the relation. Before, a set was kept as a list, and only an analyzer that had read the defining document answered it as a set; the others answered `[1 3]`.

What this changes for you:

- `Composite::set`, `Composite::is_set` and `CompositeKind::Set` are new. A set's identity is the merkle `set` of its members' references under a type of its own, `composite-set:` (`dialog_corpus::identity::SET`), so a set held under a key is not the key holding each member.
- A set is typed as a list: `ValueDataType::List` (`composite:list`) holds lists and sets, and a set's `data_type()` is `List`.
- `Aggregator::Distinct` gives a set, the empty set for a group with no present input; before, a list.
- In the notation, `(?b :p/body {:all #{3 1}})` finds the set `#{1 3}`, and a list, `[1 3]`, no longer finds it. `(assert (x s:1 :v #{5 1}))` stores a set, answered `#{1 5}`; before, the list `[1 5]`. A set with a variable member is still refused, `Error::Unsupported`.
- `Relations::answer_set` and the answer-time rewriting of lists into sets are gone.

Why: what `distinct` gives is a set, and a reader that never saw the definition must read it as one (review of 831eceb43..8bf75dd29, finding A4).

#### Compatibility and migration

- A set is a composite of a new kind, its body's head kind `3`, in layout 0. No release holds a composite: v0.5.0 writes no map, list or set and does not know their types. It can still meet one: a peer on this release can sync a fact holding a set to a v0.5.0 replica. v0.5.0's key parser rejects a value type it does not know (`value_payload_len` in `dialog-corpus/src/key/varkey.rs`), and its scan turns a key that does not parse into `InvalidKey` ("scanned entry's key does not parse", `dialog-corpus/src/tree.rs`) rather than skipping it, so a v0.5.0 read whose scan ranges over that fact fails, while reads that range over none answer as before. This is read from v0.5.0's source, not run against a v0.5.0 build; how its sync handles the blocks that hold such a fact was not traced. This is a breaking change for mixed-version branches: once a branch holds a set, keep v0.5.0 replicas off it. A v0.5.x release that sets such facts aside instead of failing is tracked in #1072. Nothing stored is rewritten. Facts that a `distinct` fold derives are derived again by this release, so they are sets once its rules run; nothing need be run.

### Breaking: a rule may need a relation derived, and a branch with no rule deriving it sets the rule aside and says so

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (§3 "Electors and aggregators"; calls table, C33 item 1).

A deductive rule may name the relations it reads that only a rule derives, `DeductiveRule::needing(vec!["dialog.n.f.<hash>/count".into()])`. What a rule needs is part of its body (`needs`, in format 6) and of its identity. A branch on which no rule derives one of them sets the rule aside, as it sets aside a rule that does not compile: a query reaching it reports `Entry::RuleSkipped` with `RuleError::Needs { relation }`, `dialog.rule/error` answers it as `needs: …`, and it answers nothing. Once a rule deriving the relation is installed again it answers. The notation's definitions reading a fold in a premise need the fold's relation, so where a peer removed the rule the notation stored for the fold, the definition is reported set aside instead of answering nothing silently.

What this changes for you:

- `DeductiveRule::needing`, `DeductiveRule::needs`, `InductiveRule::needing` and `InductiveRule::needs` are new; `Deduce` and `Induce` (the stored descriptors) have a `needs` field.
- `RuleError::Needs` is new, coded `needs`; it depends on the other rules, `RuleError::depends_on_other_rules`.
- An inductive rule's needs are asked as a deductive rule's are: a commit that would fire an inductive rule needing a relation no rule derives sets the firing aside, `dialog.rule/set-aside` of the rule saying `needs: …`, and lands; `dialog.rule/error` answers it too. The notation's premised writes reading a fold, `(assert (?b :p/flag "empty") (?b :board/name _) (?b :board/score* (count ?n)) (?n = 0))`, need the fold's relation, so where a peer removed the fold's rule they no longer fire as if every group were empty.
- A select reading a definition whose fold rule a peer removed reports the definition's rule as left out (`LeftOut::Rule`, `needs: … dialog.n.f.<hash>/count …`), and `(select (dialog.rule/error of: ?r is: ?v))` answers it; before, it answered nothing and said nothing. A stored definition no longer reads the `dialog.rule/derives` index to tell (the guard premise is gone).

Why: data a replica cannot use is set aside and reported, and setting it aside is visible (`.claude/rules/design-principles.md`).

#### Compatibility and migration

- A rule needing nothing is stored byte for byte as before, under the same identity. A rule needing a relation is a body format 6 with a `needs` key, which only this release writes; v0.5.0 reads up to format 3 and reports such a body `newer`, so it is inert there. The notation's definitions reading a fold in a premise store a rule of another identity than the previous unreleased build did (it carried a guard premise instead); no release stored notation rules, so nothing is rewritten and nothing need be run.

### Aggregators and electors are a read's term in a premise, as well as a head's field

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (§3, "Electors and aggregators").

Two groups of words stand in a head's field and as a read's term in a premise of a select, a concept, a `deduce` or a view: the electors `(max ?x)` and `(min ?x)`, which choose one value, and the aggregators `(count ?n)` and `(distinct ?s)`, which fold many into one. `(?b :board/score* (count ?n))` binds `?n` to how many scores `?b` has, and `(distinct ?s)` binds the set of their distinct values, `#{1 3}`. Where another premise binds the subject, a subject with no value is a group of none: `0` and `#{}`, and the subject stays. Each fold is a stored rule the notation derives for the read, laid over a select's read alone, so a subscription keeps it current as any derived value. The rule's relation is named by a hash of the attribute the read's claim resolves to (with its star, key and layer), not of the name as written, so two replicas that claim one name for two attributes fold two relations; and every form of a document reading one fold is given its rule.

What this changes for you:

- `(select (?b :board/name ?m) (?b :board/score* (count ?n)) (?n > 1))`, and the same premises in a concept, a `deduce` or a view, are accepted and answer; before, an aggregator outside a concept's head field was refused at check.
- A `deduce` may fold its head's value by `(distinct ?x)`, as by `(count ?x)` or `(list ?x by: ?p)`.
- One variable folded by two reads is refused at check, `Error::Twofold` (new); a fold of a record's member, `Error::Unsupported`, naming the read of the whole value; a keyed collection folded without its key, naming `{_ (distinct ?b)}`.
- `Query::laid` and `Query::rules()` are new: the fold rules a select lays beside its report rule.
- A fold of a record's member, `(?b :board/pick* {:v (count ?n)})`, is accepted (it was `Error::Unsupported`); a premised `assert` or `retract` may fold; two folds on one subject with no other binder, or beside a formula like `(?b != b:2)`, answer instead of being refused; an author's `?held` or `?none` is the author's own.
- A premise's `distinct` binds a set, `#{1 3}`, `#{}` for a group of none, as a head's does; a `deduce` whose head folds by `distinct` gives a set too. Before, both answered a list, `[1 3]`, `[]`.
- A select reporting a fold before what binds its subject answers every subject, a group of none with `0` or `#{}`, as the swapped order does; `(select (b:2 :board/score* (count ?n)))` answers `0`.
- `(retract rule:…)` of a rule the notation stored for a fold is refused when applied, `ApplyError::Generated` (new). A stored definition reading a fold answers nothing where a peer removed the fold's rule, instead of `0` or `[]` for each subject.
- A count joined with a value read at another kind of number, `(?b :board/limit ?n) (?b :board/score* (count ?n))` with `:board/limit` an `integer`, is refused at check (`Error::Refused`), as a variable read at two kinds of number is; a count is a `natural`.
- A fold inside `unless`, `(?b :board/limit ?l) (unless (?b :board/score* (count ?l)))`, is accepted and answers: the board whose count is its limit is left out, a board with no score counting `0`. Before, it was refused at check.
- A fold in the map form of `deduce` or `induce`, `(deduce {:when #{(?b :board/name _) (?b :board/score* (count ?n))} :assert #{(?b :p/n ?n)}})`, answers as the short form does; before, it was refused `ShapeError::Undetermined`.
- A concept whose claim types a member `any` derives into that claim whatever its body types the member as: two folds on one subject with no other binder, `{:n any :s any}`, are accepted as a group's are. Before, such a claim was refused as declaring no record of the concept's.

Why: the maintainer (2026-12-13), "electors min/max and aggregators like distinct/count … aren't just head related stuff either and can be used in body just as well".

### Breaking: only the stack moves a durable layer's pointer; a layer stands at its newest claim, and a pull follows its download

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` §2 L0 ("What a rule's firing can meet", "A pointer a replica cannot read") and §6 (calls table, 2026-12-14).

A durable layer `memory:<name>` stands where the primary's `dialog.branch/revision` and `dialog.branch/tree` facts of its entity point it. Those two attributes were exempt from the reserved `dialog.` namespace, so an application's commit or a rule could write them. Through a stack a rule writing them failed every commit ("the tree … holds no record of the revision …"); on a branch with no stack it landed a pointer after which `Branch::stack` could not open. The exemption is gone: the stack writes the pointers itself, as machinery past the commit gate, and nothing an application or a rule writes may name them. A peer can still sync the two facts as plain data, so the read side tolerates them: a claim whose revision or tree this replica cannot read is reported, the stack opens with every other layer answering, and a layer whose newest claim is one stands at it, with no fallback to an older claim: a read or a write that takes that layer fails, naming the layer, the tree and the block. A pull follows its `Download` for the primary and for every tree the head it adopts points a layer at, and a push carries every tree it newly points a layer at, or fails.

What this changes for you:

- A commit staging `dialog.branch/revision` or `dialog.branch/tree` (asserted or retracted, `placement::Pointer` among them) is refused with `CommitError::Fact(DialogCorpusError::ReservedRelation)`, and writes nothing. A sync's merge, and a write into a durable layer, still move its pointer.
- A rule this replica writes whose head names either attribute into the primary is refused at the commit writing it, `ReservedRelation`; a peer's such rule is set aside per match and reported under `dialog.rule/set-aside`. The notation's check refuses the write too ("`dialog.branch/tree` is Dialog-DB's own").
- `dialog_corpus::tree::is_reserved` returns `true` for `dialog.branch/revision` and `dialog.branch/tree`.
- A stack whose primary points a durable layer at a revision or a tree it cannot read opens. Each such claim is listed by `Stack::set_aside` (a `SetAsideLayer` whose reason says what could not be read). The layer stands at its newest claim, the one `last` elects, whether or not that claim reads. When it reads, the layer reads and takes writes there, and an older claim that does not read is listed as left as it is. When it does not, the layer stands at it all the same, and at no older claim: a read that takes the layer fails with the new `EvaluationError::UnreadLayer { layer, tree, reason }` (`DialogCorpusError::UnreadLayer` below the query layer), and a write into it, alone or with primary facts, with the new `CommitError::LayerUnread { layer, tree, reason }`, each naming the layer and the tree, and in `reason` what could not be read (the block, where the read names one); the refused write writes nothing. A commit whose rule reads that layer fails the same way, `CommitError::Fact(DialogCorpusError::UnreadLayer { .. })`, where an evaluation error would set the firing aside. A read and a commit that do not take the layer answer as before, and every other layer reads and takes writes. A read naming no layer takes every layer, so it fails too: scope it (`with_layer`) to read the others. The claims stay in the primary, and stay listed, until this replica reads them or their author retracts them. `EvaluationError`, `DialogCorpusError` and `CommitError` are not `#[non_exhaustive]`, so an exhaustive `match` on them needs an arm for each new variant. Before, such a stack did not open.
- A claim reads when every read the stack makes of its tree on its own account reads: the record of the revision, the layer's `dialog.layer/type` range, the ranges of the rule triggers a dispatch probes (`dialog.rule/on`, `dialog.rule/reads`), what a write into the layer settles against and mints along, and what a merge reads. A claim whose root a remote serves while a block under it is on no store it reaches is listed from the first of those reads that does not read, until the stack's next sync or open, which read every claim again; when it is the layer's newest, the layer stands at it as above. The commit-time probe of such a tree no longer fails the commit: a commit into the primary lands. Before, the probe of such a tree failed every sync and every commit of that replica with "Commit-time induction failed: committed probe: … Block not found in storage". A commit whose rule reads a range of such a tree that the stack reads nowhere itself is refused with `CommitError::Fact(DialogCorpusError::UnreadLayer { .. })` on its first run and every run after it while the claim is the layer's newest, writing nothing; an assertion or a retraction into the layer that meets such a range, or whose rule, fired by the write, meets it first, is refused with `CommitError::LayerUnread`, the same on its first run as after, whatever ran before it. When the tree is an older claim's, the rule's commit is refused once with `PublishError::VersionMismatch`, and run again it reads the layer without that claim. A query that reads such a range fails with that range's error. The `reason` of either error says what the read met, not the commit it was made for.
- A retraction written into a durable layer whose newest claim reads, minted beside an older claim (one that does not read through, or a side a merge could not read through) that may hold the fact the tree it builds on does not, fails with the new `CommitError::RetractionUnread { layer, tree, reason }` when it has to read a block of that claim's tree this replica does not hold and no remote it reaches serves, naming the layer, the tree and, in `reason`, the block. It fails every time it is run until the block reads, and writes nothing (the rest of the commit included, assertions in the same commit too). It is not `PublishError::VersionMismatch`: an invocation (`Stack::assert`, `Stack::transact`) does not run it again, and neither does a sync. A tree built beside another holds no retraction of what that one holds: landed there, the retraction would take nothing out and the fact would be back at the next merge. Once the block reads, the same retraction lands and the fact stays gone through every merge. A retraction that has to read a block of the tree the layer stands at, its newest claim, is refused as an assertion is, with `CommitError::LayerUnread`, and holds that tree as one that does not read through, so the layer stands at it, listed, until the next sync. A retraction of a fact the tree it builds on holds is made there and merged with any claim beside it, as before. `CommitError` is not `#[non_exhaustive]`, so an exhaustive `match` on it needs an arm for the new variant.
- A sync does not merge or point again a layer whose newest claim does not read: it stands at that claim until the claim reads, and what this replica wrote under an older claim is read again once it does, or once a sync merges the claims.
- `Branch::push` carries, before the head, every tree the head newly points a durable layer at, each against a tree a claim it replaces named that the remote holds (one existence probe of that tree's root), or whole when the remote holds none of them, so a head is never published without the blocks the trees it points at need, whether a stack's sync pushes it or a plain push of its primary does. The claims are found in the walk of the head's difference the push makes anyway: a push that moves no pointer reads nothing and asks the remote nothing more than before, and one that moves a pointer asks the remote once, for each claim it replaces, whether it holds the tree that claim names. Before, a plain push published a head naming a tree no remote held, and the sync after it uploaded what the next tree added over that one, which left the remote with a root and not the blocks under it; and a push uploaded a tree as a delta against the tree of the claim it replaced even when the remote did not hold that tree, which left the same hole.
- A push no longer publishes a head to an upstream when a tree it newly points a durable layer at there has content no store it can ask holds (not this replica, not that upstream, not any other tracked remote): the push to that upstream fails with the new `PushError::Uncarried { layer, tree, reason }`, before any block of the tree above that content lands, and pushes to other upstreams go on (`PushError::Partial`). This arises with more than one remote, when this replica relays a claim to a remote that has not seen it and the claim's author never uploaded its tree, and with a sole remote too, when this replica lost from its store a block it minted inside the tree: the probes of a push that refuse a head above lost content with `PushError::Unheld` (see "A push refuses to publish a head above content no store holds") run on each tree the push carries as well, and what they find missing there is reported as `Uncarried`, its `reason` naming the block, blob or spilled value. `PushError` is not `#[non_exhaustive]`, so an exhaustive `match` on it needs an arm for the new variant. Before, the push published the head naming the tree there all the same, and the next push to that upstream uploaded a later tree of the layer as a delta against it, leaving a root on the remote without blocks under it.
- A `Stack::sync` whose pull lands some upstreams and not others still fails with `PullError::Partial`, and leaves the stack reading the layers where the head the pull left points them, so the next commit lands. Before, that commit was refused once with `PublishError::VersionMismatch` ("found an unknown state"). When reading the layers there fails as well, the sync still fails with the pull's `PullError::Partial`, not with that failure: it is logged as a `tracing` warning, and the next dispatch reads the layers again before it reads them, failing then with that error if it stands.
- A block this replica holds that does not verify fails the open, the sync or the commit that reads it, with the verification failure (`CommitError::Fact(DialogCorpusError::Tree(_))` saying the bytes did not match the hash, or `CommitError::Tree(DialogSearchTreeError::Storage(DialogStorageError::Verification(_)))`), whoever wrote the claim that names it; nothing is set aside in its place and nothing is written. A block it does not hold makes a claim it cannot read, whatever a remote answers for it, and that holds for the replica's own claim too: when it is the layer's newest, a write into the layer is refused with `LayerUnread` naming the block, where it failed with "Block not found in storage" before.
- When the primary holds several claims of one layer's pointer and one names a tree this replica cannot read, the newest claim stands, the one `last` elects: when it is the unreadable one, a read or a write that takes the layer fails naming it (see above), and the layer never falls back to an older claim; when it reads, the layer reads and takes writes there, and the unreadable claim is listed. A peer's claim that replaces yours and is then withdrawn leaves the layer at no claim; your older writes are not re-pointed. Before, an unreadable claim `last` elected set the whole layer aside, and a readable older claim beside it did not stand either.
- A replica never retracts or supersedes a claim whose tree it has not read. A write into a layer whose newest claim reads and an older one does not builds on the newest, merged with every other claim it can read; its pointer is written beside the unreadable claim (the two pointer facts asserted as many-valued, with the claims the new revision descends from retracted by name) instead of under `last`, which would retire it. The claim stays in the primary, stays listed by `Stack::set_aside` across writes, syncs and a reopen, and travels with the primary, so whichever replica can read it merges it. A write into the layer reads again the claims the stack could not read, as a sync does, and merges those that read now: once this replica can read a claim, its next sync or its next write into that layer merges it, and every write of both sides is kept. While such a claim stands, the layer's revisions are minted under an origin of their own, derived from the claims left unmerged, since the unreadable claim may hold this replica's own latest revisions of the layer's usual origin. Before, the write's pointer superseded the claim: it was gone from the primary, the report of it with it, and what it named was lost to every replica that took that primary.
- A replica that is offline opens its stack while its primary holds a claim at a tree it has not fetched. A read of a claim that could not be made is asked again of the local archive alone: when the archive answers that it does not hold the tree, the claim could not be fetched now (the remote is unreachable, or refuses), and it is listed by `Stack::set_aside` for this resolve; when it is the layer's newest, the layer stands at it and a read or a write that takes the layer fails as above until the next sync, which reaches the remote again, reads the claim. A commit into the primary lands. When the local archive itself fails to answer, the failure is this replica's storage: the open, the read or the write fails with that error (`CommitError::Fact(DialogCorpusError::Storage(_))` or `CommitError::Tree(_)`), and nothing is set aside. Before, any read that could not be made failed, so an offline replica holding a peer's claim it had not fetched could not open its stack at all ("block … is not in the local archive and the tracked remote … is unavailable").
- A merge of a layer's claims leaves out a side it cannot read through (a claim whose revision reads from the root of its tree while blocks under the root are neither held nor fetchable now), by the same test: the side's claim is left as it is, the pointer is written beside it, and the layer is listed by `Stack::set_aside` as waiting on a merge. The side left out is the one whose tree names the block that did not read, whether it is the side being merged in or one merged in before it. The revision the layer stood at before a sync's pull, which joins the merge when the pull retired it, is read by the same test: one the merge cannot read through (a peer's tree, or this replica's built on one) is left out, and the claim that retired it stands beside the merge. Before, the merge failed and so did every write into that layer; and a sync failed with "the revision the layer stood at does not read", or with the error of the read of that revision's history.
- A layer whose readable claims name more than one revision is listed by `Stack::set_aside`, with a reason saying which revision it reads and which wait on a merge. It read the elected claim alone before too, and nothing said so. `Stack::set_aside` being empty no longer follows from every layer being readable: check the reason, or sync.
- A sync merges a layer whose claims name more than one revision whether or not its pull brought anything. Before, it merged only when the pull moved the primary, so the two claims a plain `Branch::pull` (or a sync that failed after its pull) left stood until some peer wrote again.
- A sync reads the claims again once it has resolved its routes, and the stack holds what that read finds even when the pull brings nothing: a claim listed because its tree could not be fetched is read, and its report is gone, on the first sync that reaches the remote. Before, the stack went on holding the layer as it read it offline until its primary moved or it was opened again.
- A pull follows its `Download` for the primary and for every tree the head it would adopt points a durable layer at, in every mode: under `QueriedRanges`, `Operational`, `Ranges` and `Everything` it brings each such tree as it brings the primary, and one it cannot bring (blocks or blobs no store it reaches holds) fails the pull with the new `PullError::Unbrought { layer, tree, reason }`, naming the layer and the tree, and nothing moves; under `MinimalRanges` it brings nothing and adopts the head by reference, and the stack reports the claim as above. `QueriedRanges` walks a tree in step with the tree of the layer the replica holds, and brings nothing of a layer it holds no tree of, as for a branch with no head. `PullError` is not `#[non_exhaustive]`, so an exhaustive `match` on it needs an arm for the new variant. Before, such a pull failed too, with the download's error, which named neither the layer nor the tree.
- When a `Stack::sync`'s pull lands and its push is refused (`PushError::Uncarried`, say, for a claim whose tree no store holds), the sync returns the push's error, `SyncError::Push`, with the pulled head and the merge in place.
- A filesystem remote (`dialog-remote-fs`) no longer answers a block read with what an earlier, abandoned read of the same block found. Its shared block reads were held strongly, so a read every caller dropped after it had found the block absent (a pull that fails on one node drops its reads of the others) answered that absence to the next read of the block, after a peer had uploaded it, and kept the connection it held. A pull retried after the upload now brings the tree.
- `DialogCorpusError::Storage` now carries a search-tree storage error that is not a verification failure, which was `DialogCorpusError::Tree`. This is observable through the API: a caller that matched `DialogCorpusError::Tree(DialogSearchTreeError::Storage(_))` (or `CommitError::Fact` of it) for a storage that failed to answer no longer matches, and has to match `DialogCorpusError::Storage(_)`. `DialogSearchTreeError::unavailable` says whether an error is one.

Why: layers are written under the `dialog.` namespace, which nothing an application or a rule writes may name, so rules cannot move pointers; and data a peer wrote must not stop a replica opening (`.claude/rules/design-principles.md`).

#### Compatibility and migration

- Nothing stored changes, and nothing is rewritten. Pointers the stack wrote before stay as they are and read as before. A pointer an application or a rule wrote earlier that names a tree this replica can read is used as before; one naming a tree it cannot read is now reported, and when it is the layer's newest the layer stands at it and refuses reads and writes that take it, where the stack failed to open. A stored rule whose head writes a pointer stays stored and its firings are set aside. An older release reads what this one writes; it would still accept an application's pointer write. A peer's pointer at a tree no replica holds still fails a pull that follows a download asking for it (`PullError::Unbrought`), as an older release's pull failed; a `MinimalRanges` pull lands it by reference, and the layer then stands at it when it is the newest. A pointer written beside a claim this replica cannot read is the same two facts an older release reads, and the revisions minted while such a claim stands carry an origin an older release reads as any other writer's; an older release that takes such a primary elects one claim under `last` and, on its next write into the layer, supersedes the other, as it did before. A head an older release published with a plain `Branch::push`, naming a tree it never uploaded, stays as it is: no command of this release uploads that tree by itself. Replicas of this release that adopt that claim stand the layer at it and refuse writes into the layer, `LayerUnread`, while their commits into the primary land, where an older release failed every commit. Once the replica that holds the tree upgrades and writes into the layer again, its push carries the new tree whole, since the remote does not hold the tree of the claim it replaces, and the layer reads whole from there. A remote an older release left holding a tree's root without blocks under it is not repaired: a push of this release takes a root the remote holds to stand for the whole tree.

### Breaking: a view is written `(view/html …)`, a display macro that expands to a concept

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (the notation paragraph, §6 calls table, 2026-12-13).

A view is written with the display macro of its display, `(view/html (?p :todo/page ?h) premise… (?h = [:main …]))` or `(view/html (?p :todo/page [:main …]) premise…)`: its head holds the markup itself, and the macro puts it under `:html`, which a select reads, `(select (?p :todo/page {:html ?h}))`. The macro checks the markup and the handlers at check time, with the same refusals as before (`Error::EventKey`, `EventRead`, `Handler`, `Inert`, `EventType`, `Unfilled`, `StarredView`), and expands to a `concept`; nothing after expansion treats a view as a kind of its own. A built-in macro is Rust behind the interface a rule about syntax has, `phase::Macro`, registered by the word it expands, so a host can supply the macro of another display.

What this changes for you:

- Write `(view/html (?p :todo/page [:main …]) …)` where you wrote `(view (?p :todo/page {:html [:main …]}) …)`: the head holds the markup, or a variable a premise binds to it, with no record. A head written with a record, `{:html …}`, with or without other fields, is no markup and is refused at check, `Error::Refused`, showing the direct form; a head variable no premise binds to markup (bound by nothing, to a value, to another variable, or only under `unless`) is refused, `Error::Unmarked` (new). Selects are unchanged. `(view …)` now fails as any form nothing defines does, `(frobnicate …)`; so does the older `(view ?x template)`. `Error::Retired` is removed.
- A view's claim is of cardinality one, as any unstarred concept's: a view written with its relation in full, `(view/html (?p :demo.app/page […]) …)`, declares `{:cardinality :one}` where it declared `:many`.
- New: `phase::Macro`, `Rules::with_macro`, `Rules::builtin`, `Analyzer::with_macro`. `Rules::prelude()` returns the rules by value, the `view/html` macro among them; the prelude's `view` rules, its `:markup` rule for views and the formula `syntax/view` are gone; a `:bound` rule for `concept` (formula `syntax/bound`) takes its place.
- A document may write no rule about syntax for a built-in macro's word, `view/html`, nor name one by it, nor name one by a prelude rule's name (`:command`, `:concept`, `:bound`, …) or `:all`: each is refused, `Error::Builtin` (new). A claim an expansion writes many with no star is a command's whatever rule wrote it; nothing is decided by the name `command`.
- `Analyzer::with_macro` and `Rules::with_macro` return `Result`: a macro for a word a rule about syntax or a registered macro already expands, or a word the notation itself gives meaning (`claim`, `select`, `all`, `unless`, `=`, `max`, `count`, `distinct`, …), is refused, `Error::Builtin`, where it replaced the earlier one.
- A concept whose head field is a variable an `=` among its premises binds to a list written out, `(concept (?p :app/page {:html ?h}) … (?h = [:h1 ?t]))`, holds the list in its head, whatever the field is named, and the list is put wherever else the variable is written (a fact's value, another `=`, `unless`), so such premises still constrain; with `:html` it is drawn as the same `view/html` is (it was a query answering the markup as a value). A premise reading the variable where the list cannot stand, a fact's subject or a formula, is refused, `Error::Unsubstituted` (new); the field bound twice, `Error::BoundTwice` (new), in a concept and a view.
- What a view's handler sends is typed against the command's field at check: a variable the view's premises read as another type is refused, `Error::Mistyped`, and a value written in the send of another type, `Error::EventType`; both were accepted, drawn, and the post refused.
- A rule about syntax whose template writes a concept holding a handler is accepted as a template; a form using it is refused, `Error::Handler` (the rule itself was refused with the generic attribute message).
- The claim a concept's or a view's relation is suggested to declare when the declared one differs no longer says `:cardinality :many`, which an unstarred name may not write.
- A display macro reached through a document's rule about syntax, as one of the several `(syntax …)` it concludes or not, refuses with its own variant (`EventRead`, `Inert`, `EventKey`, …) where it said `Error::Handler`; a valid handler written that way is accepted and drawn. A handler in a form a rule writes beside a view is refused, `Error::Handler`. A command a rule about syntax declares beside a view may be posted by its handlers. `Expansion` has a new field, `builtin`.
- The example host draws the select of its own display, the view whose value holds `{:html …}`, and leaves a select of another display's view to that display's host.

Why: the maintainer decided a view is a macro for a concept that refuses the star, and that the macro keeps the compile-time checks of its display, so a second display is a second macro (2026-12-13).

#### Compatibility and migration

- A view's claim written in full changes from cardinality many to one. Nothing stored is rewritten: a view's value is kept as a shape and stores no facts, and dialog-notation did not exist in v0.5.0, so no released replica holds such a claim.

### Breaking: `query` is removed; `concept` is the one definition of a derived relation

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (§6, calls table, 2026-12-13).

`query` is no longer a built-in form. `concept` is the one definition of a derived relation and accepts the aggregators `(distinct ?x)`, `(count ?x)`, `(max ?x)` and `(min ?x)` in a field; a `select` asks it. `(query …)` now fails as any undefined form does, `(frobnicate …)`, and the name is free for a document's own macro.

What this changes for you:

- Write `(concept (?t :todo/card {:title ?x :tags (distinct ?g)}) (?t :todo/title ?x) (?t :todo/tag* ?g))` and `(select (?t :todo/card ?c))` where you wrote `(query (todo/card ?t is: ?c) … (is ?c {…}))`.
- Gone with `query`: head parameters only the asker gives (a concept's premises bind every field; a read narrows by giving fields, `(select (?t :todo/card {:title "a" :tags ?g}))`); choosing a definition by its signature or field set, `Error::Several`, and a later definition superseding an earlier (two definitions of one concept are two sources of one relation, A1); `(str …)`; the in-read map gather `(distinct {?k ?b})` (a keyed spread gives the entries in the order of their keys); and `(?n count ?t)` among premises (a count is a field, `{:n (count ?t)}`).
- `Declaration::Query`, `Kind::Query`, `Selection`, `Folded`, `Step::Select` and `Kept::Selection` are removed; `Live::select` and `Live::standing` take the `Query` a select compiles to, and `Query::optional()` names the fields a select's answer may hold absent.
- `is`, `rows`, `call` and `required`, words only the query machinery read, are no longer the notation's own words, and a document may declare them.

Why: concepts, claims and rules are defined relations, and `query` belonged to the design before they were (maintainer, 2026-12-13).

#### Compatibility and migration

- Nothing stored changes. A query was never stored (it was answered when asked), so no replica holds one; v0.5.0 had no `dialog-notation`.

### A concept reads a gathering concept by its fields; one concept's definitions give one record in every document

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (§3 A1; calls table, 2026-12-13).

A concept or a view reads a concept that gathers, `{:tags (distinct ?t)}`, by its other fields, by a field given as a constant, and with a variable another premise compares. Two definitions of a concept that infers its claim give one record: a later document defining it with other members, or a member of another type, is refused at its check. A concept of the agreed spelling is closed over its equalities as the older spelling was.

What this changes for you:

- `(concept (?t :todo/heading ?x) (?t :todo/card {:title ?x}))` over a gathering `:todo/card` answers every todo; it answered only those with a gathered row, or nothing.
- A definition whose head gives a member another type than an earlier document's definition of the same concept is refused, `Error::Unlike`; it was accepted and replaced the record the earlier rows were read by. In one document it is `Error::Unlike` too, where it was the "fits more than one definition" refusal.
- `{:display ?d}` with `(?d = :tui)` in a concept is the rule `{:display :tui}`, of one identity.
- A concept read giving a keyed entry's key a value of another type, `{:key :N1}` where a key is a position, is refused at the check; it answered nothing.
- Same-name definitions of an unstarred concept elect one whole record, then a read narrows it (maintainer, 2026-12-13): an older draft and a newer published card answer nothing to `{:kind :draft}`.

Why: what is accepted runs, and data written earlier keeps answering.

#### Compatibility and migration

- Nothing stored changes shape. A concept written in the agreed spelling with a head term its equalities tie to a constant stores a rule of another identity than before; no release stored notation rules (v0.5.0 had no `dialog-notation`), so nothing is rewritten.

### `Live` keeps a select of facts or a concept standing; a fold no field takes is `Error::Unfolded`

Pull request: https://github.com/dialog-db/dialog-db/pull/1025 (branch `feat/m1-legacy-removal`).

`Live::standing` and `Live::select` take a `live::Kept`: the `Query` a select of facts or of a concept compiles to. A standing select of a concept lays nothing (the concept's rule is stored); a select of two reads or more lays its own report rule on the session overlay and holds it as a `Selection` did. A concept whose head gathers, `{:tags (distinct ?t)}`, is now read by fewer fields, `{:title ?x}`, and a member that may be missing beside a gathered one is left out where absent.

What this changes for you:

- `Live::standing` and `Live::select` take a `Query` or `&Query` (`Step::Query`). `Standing::selection()` is replaced by `Standing::kept()`.
- `(sum ?x)`, `(avg ?x)`, `(count-distinct ?x)`, `(list ?x)` and `(collect ?x)` where a value stands are refused as `Error::Unfolded`, which names what a field takes, instead of `Error::Refused`.
- `(count ?x)` or `(distinct ?x)` in a select's read is refused naming the concept to write instead.
- A select of a gathering concept by some of its fields answers each subject with those fields; it answered nothing.

Why: keeping a select standing is a kept capability, and `Selection` goes with `query`; a refusal names what to write.

### A synced rule typing a relation otherwise than the rule standing before it is set aside

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` §6 (calls table, 2026-12-13, coordinator, to confirm).

Two rules deriving one relation and typing it differently (a `{:v integer}` head and a `{:v text}` head, say) could both reach a replica from peers, where the notation's check, which refuses a local author with `Error::Unlike`, never ran. Both were installed and a read of the relation met values of two types. The program analysis now keeps the rule standing first, by when it was installed (lower edition, then lower version hash) and then by rule id, and sets aside each later one that types the relation otherwise. Every replica holding both keeps the same one.

What this changes for you:

- `dialog_query::session::Quarantine` holds its reason in a new `reason: QuarantineReason` field, `Cycle { cycle, tested }` or `Unlike { relation, kept, expected, found }`; its `cycle` and `tested` fields are gone (`Quarantine::tested()` reads the latter).
- `RuleError::Unlike` is new: such a rule is answered under `dialog.rule/error` as `unlike: …`, naming the relation, the rule kept and both types, and listed under `dialog.rule/quarantined`. It depends on the other rules (`depends_on_other_rules`), and lifts once the rule standing before it is retracted.
- The rule answers nothing for that relation; its heads into other relations, and every other rule and fact, answer as before.

Why: data a replica did not write must never break it, and replicas holding the same rules must answer alike (`.claude/rules/design-principles.md`).

#### Compatibility and migration

- Nothing stored changes, and nothing is rewritten. A replica already holding two such rules sets the later one aside when it next reads the relation; an older release still evaluates both.

### A snapshot commit lands what it writes into `session:`, and refuses a write into a layer it does not hold

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` §2 L0 ("What an unknown name does, by operation").

A snapshot commit accepted a write staged `.at(session:)` or `.at(session:<name>)`, and a rule head into `session:`, returned `Ok`, and landed the facts nowhere: neither in the snapshot's overlay nor in its tree. A snapshot commit now mints its link as a bare branch's commit does, with the snapshot's overlay as its `session:`.

What this changes for you:

- A write a snapshot transaction stages into `session:`, and what a rule derives into `session:` through it, land in the snapshot's overlay (`Snapshot::overlay`) once the commit lands, read by `Snapshot::query`. A retraction it stages of a fact the overlay holds retracts it there.
- A write a snapshot transaction stages into `session:<name>`, `channel:<name>` or an undeclared `memory:<name>` is refused with `CommitError::UnboundLayer`, and nothing is written, as on a bare branch. A write into the loopback `channel:` is a dispatched command, as on a branch.
- `Transaction<&Snapshot>::query` reads a staged `session:` write over the snapshot's overlay, as the commit lands it.

Why: what a commit accepts must run (`.claude/rules/design-principles.md`).

### A rule's bad match is set aside alone; a rule writing a reserved `dialog.` attribute is refused where it is written

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` §2 L0 ("What a rule's firing can meet") and §6 (calls table, 2026-12-13).

A synced rule whose head writes a reserved attribute, `dialog.asset/size` say, into the primary made every local commit fail, since the commit minted what the rule derived and the mint refuses the attribute (`DialogCorpusError::ReservedRelation`). What a rule's firing can meet between derivation and the commit landing is now a closed list, and each entry either sets aside the least it stopped and reports it under `dialog.rule/set-aside`, or, where it is the store's failure, fails the commit. A match is judged by itself: a match deriving a cell the commit would refuse (a reserved attribute, a layer the commit does not hold, a body that is no rule, a declaration no stack can build), or one whose head the data binds to no layer or to a key that names no attribute, is set aside, and the rule's other matches land. Before, the whole firing went for the round. A rule this replica writes whose head names a reserved attribute into the primary or a durable layer is refused at the commit writing it.

What this changes for you:

- A commit staging an inductive rule whose head writes a reserved `dialog.` attribute (outside the prefixes a commit may write, the very test `Mint` applies, now `dialog_corpus::tree::is_reserved`) into the primary or a constant `memory:<name>` is refused with `CommitError::Fact(DialogCorpusError::ReservedRelation)`, naming the attribute and the rule, and writes nothing. Into a session layer such a head lands, as a commit's own write there does.
- A peer's rule deriving a reserved attribute, or anything else on the list, no longer fails this replica's commits: the match is set aside and reported, and unrelated data answers as before.
- One row a rule reads that makes a match unwritable costs that match, not every derivation of the rule in the round. Two set-aside reasons that read alike are reported once.
- A seeded firing whose evaluation raises an error the rule or the data made (a read binding the layer of a deduction that cites two session layers, which have no order, say) sets aside that seed, its group retried row by row; a firing in full sets aside the firing, since the engine's stream ends at its first error. `EvaluationError::Store` still fails the commit with `CommitError::Induction`.
- A succession that reads a rule deriving the cell raises `CommitError::Read` (was `CommitError::Succession`, now the store's failure alone) when that rule's evaluation fails: a firing sets that match aside; a commit's own write is refused, as before. `CommitError::Read`'s message reads "A read the transaction made failed: …".
- Firings that do not settle within the round bound set aside the rules the commit does not install that derived in the last half of the rounds before refusing it; only a rule the commit installs left deriving refuses it, `InductionDivergence`. A peer's rule ping-ponging with one being installed no longer refuses the install.
- On a branch with no stack and through a snapshot, a discovery record a rule derives into `session:` is set aside at the commit. Before, it passed the commit and failed its publish.

Why: data a replica did not write must not stop it committing, and what is accepted must run (`.claude/rules/design-principles.md`).

#### Compatibility and migration

- Nothing stored changes, and nothing is rewritten. A rule already stored whose head writes a reserved attribute stays stored; its firings are set aside and reported. Such a rule can no longer be written again by this release, which refuses it at the commit.

### A read does not bind its own layer, and an optional value binds none

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` §3 (a single-valued read `:in` a variable).

A single-valued read `:in ?layer` must have its layer produced by another premise. A read is now checked against what the other premises produce, so it no longer counts as binding its own layer, and a value read as `(option ?r)`, which may be absent, produces nothing.

What this changes for you:

- `(?t :todo/route ?layer :in ?layer)` and `(?t :todo/route ?r :in ?layer) (?r = ?layer)` are refused at the check with `Error::EveryLayer`, as a free layer is. Both were accepted and read the route in every layer.
- `(?t :todo/route (option ?r)) (?t :todo/status ?s :in ?r)` is refused with `Error::EveryLayer`; with a required read of `?r` beside it, it is accepted as before.

Why: the layer is free until the read has run in it, so each of these ranged over every layer, one row a layer, the reading of an unstarred claim the check refuses.

#### Compatibility and migration

- Nothing stored changes. A document holding one of these reads is refused at its next check and has to bind the layer by another premise.

### Replicas that write a durable layer apart converge on it as they converge on the primary

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` §2 L0 ("Two replicas that write one memory layer apart").

When a sync's pull leaves the primary pointing a durable layer, `memory:<name>`, at two revisions (two replicas each wrote it before either saw the other), the two are now merged as a branch pull merges two heads: through the same integrate and the same two-parent merge record (`pull.rs` `integrate`, `record_merge`), from the empty tree, since a layer keeps no sync base. Before, this replica's writes since the two met were replayed onto the other's tree as new writes. Every claim now keeps the version that wrote it, so a contested single-valued cell elects what the cardinality-one election picks of the claims written, by edition and then the tie-break, on every replica and whatever the sync order; and the merged revision descends from both sides, so a later round leaves it as it is.

What this changes for you:

- The value a layer's single-valued cell holds after two replicas wrote it apart is the one `last` elects of the two claims, not the one of the replica that synced second. `it_merges_a_durable_layer_two_replicas_moved` now expects the elected value.
- Two or three replicas that sync in any order, one at a time or all pulling each other at once round after round, end with the layer at one revision (one revision entity, one tree) reading the same values, and stay there. Before, replicas that pulled each other at once each replayed their own writes and ended on different trees electing different values each round, and three replicas syncing in turn could lose a replica's writes (a note `a` wrote was gone from every replica after `a, b, c, a, b`).
- A pull that leaves the pointer naming one revision through two claims (two replicas that both moved it there) writes nothing. Before, it retracted both and wrote the pointer again, which made each round of a mutual sync commit to the primary.
- Revisions that are rival merges of one history (every revision one holds that another has not seen is a merge) are not merged again: the greatest version stands, which every replica chooses alike. This is the branch pull's rival-merge rule for any number of sides and merges.
- A replica merging three or more sides builds its merges on the side that holds its own latest revision of the layer (the greatest it minted on its own line), whichever revision it pointed the layer at before the pull; when no side holds it, the revision it pointed at joins as a side. Before, the first merge could be built on a side that never held the replica's latest revision while being minted on the replica's own line; the next merge then screened that revision's writes out as seen and removed, and they were gone on every replica (four replicas each writing once, one merging the four, two writing again, the first syncing: its first note vanished; and a replica whose primary held two claims when it wrote). `merge_history_tests.rs` pins these schedules on fixed seeds, a property over 200 seeds, and a wider property (more replicas, retracts and re-asserts, a single-valued cell, pulls beside syncs), on both providers.
- A write into a layer a pull left pointed at more than one revision first merges them, then writes on the merged revision, in the same commit. Before, it wrote on the elected revision's tree under a context that claimed the replica's own earlier revisions, which that tree did not hold, and the next merge dropped those writes (`it_keeps_a_replicas_own_writes_when_it_writes_over_two_claims`).
- A range read of a dialog search tree being edited (`TransientTree::stream_range`) sees the changes buffered in its index nodes. Before, it read the entries stored beneath them, so a key written again or removed in a buffer read at its older value. A pull's merge read the cells it repairs this way and removed a claim that stood: when a replica moved a layer's pointer onto a revision already claimed, the pointer change retracted and re-asserted that claim in one commit, and the peer that pulled it dropped the claim (seed 10627 of the wide property). `hitchhiker.rs` pins the read.

Why: a layer the maintainer declares durable is synced data, and data two replicas wrote must converge as the primary's does: "layers should converge or we have a problem that declaration doesn't solve".

#### Compatibility and migration

- Nothing new is stored. A merged layer revision is the shape the primary's merges have always had: a revision record naming two parents, in the layer's tree, with the context region beside it. This release and v0.5.0 read a pointer to one with the same read (`durable.rs` `revision_of`, which takes any verified record whatever its parents). A layer an older release merged by replay holds ordinary single-parent revisions and is read and merged as before; its earlier replayed claims keep the versions the replay gave them. A v0.5.0 replica that meets a merged revision merges by replay as it did, so a replica of each release syncing one layer agree on the facts but may elect another value in a cell both wrote until the older one upgrades. Nothing has to be run.

### A reorderable set keeps each member's place as an attribute of the member; a keyed spread orders by it

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (§3, "Lists and reorderable sets"; calls table, 2026-12-13, maintainer).

A positional relation, `:rel* {position entity}`, is an ordered list: a member may stand at several positions and nothing dedupes. A small set a person reorders is an ordinary starred relation of its members, each holding its position as an unstarred attribute, so a move is one write of that attribute and two replicas that move one member at once leave it at one position, the one the ordinary election keeps. A view orders such a set with the keyed spread: `[:ul ... {?at ROW}]` over `(?l :todo/item* ?t) (?t :todo/position ?at)`.

What this changes for you:

- A keyed spread whose rows no entry introduces may be keyed by a value one a subject the row's entity holds, an unstarred claim's value or a concept's one record; its rows stand in that value's order, and a write of it alone is a `move`. Where an entry introduces the rows its key is still the only one accepted. `ShapeError::Unkeyed` is raised for the rest (the row's entity itself, a value of a row above, a value the entity holds several of), and its message names the new remedy. Ordering by a title, `... {?title ROW}` over `(?t :todo/title ?title)`, was refused and is now accepted.
- The layered todo fixture keeps its layers as `(claim (:sidebar/layer* entity :in :memory) :app.sidebar/layer)` with `:layer/position`, and its todos as `:todo/item*` with `:todo/position`, in place of the positional relations `:app.sidebar.layer` and `:app.todo.item`. Raising, lowering and a drop write the layer's position only; the `{:at (min ?at)}` rank and the rules that retracted every old position are gone, and `:layer/rank` is the position the layer holds. `(min ?x)` and `(max ?x)` stay, with their own tests.
- A layer or a todo moved on two replicas at once shows once after sync, at the elected position, on both, whichever pulls first; it no longer stands at two positions shown at the lesser.
- The todo list gains a drag to reorder (a todo dropped on another goes just above it; `:todo/drag-todo!`, `:todo/drop-todo!`, `:todo/drag-todo-end!`) and a Remove button (`:todo/remove!`, which takes the todo off the list and leaves what each layer holds of it).

Why: a move that leaves a set's member at two positions is a defect of the set, and the election every read already applies gives one position without special handling in the engine.

#### Compatibility and migration

- Nothing dialog stores changes: this is a notation check that accepts more, and a fixture. A layered todo notebook kept by an earlier run of the example holds its layers' and todos' places in the old positional relations, which the fixture no longer reads, so its sidebar shows Base alone and its list is empty; start it with `TODO_FRESH=1`. No release shipped the example.

### A rule on a branch with no stack never fails the commit; a rule keeps one set-aside report per reason, readable where the commit went

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` §2 L0 ("Where a set-aside is read") and §6 (calls table, 2026-12-13).

On a branch with no stack, and through a snapshot, a rule whose head
writes into `session:<name>`, `channel:<name>` or an undeclared
`memory:<name>` no longer fails the commit that fires it. A bare branch
holds the primary, its overlay as `session:` and the loopback
`channel:`, and creates no other layer, so the firing is set aside whole
and reported, as it is through a stack, and the commit lands. Every
set-aside report is now read by a query of what the commit went through
(a stack, a branch or a snapshot) in `session:`, and a rule keeps one
report per reason instead of gaining one a commit.

What this changes for you:

- `CommitError::UnboundLayer` is no longer raised on a branch with no
  stack for a rule's head into `session:<name>` or `channel:<name>`. The
  commit lands, and `Branch::overlay()` (read as `session:` by
  `Branch::query`) holds `dialog.rule/set-aside` of the rule. A write the
  commit stages itself into such a layer, or into an undeclared
  `memory:<name>`, is still refused with `UnboundLayer`.
- A snapshot commit's rule head into any layer but the primary and
  `session:` is set aside and reported in `Snapshot::overlay()`. Before,
  it was dropped with no report.
- A commit that sets a rule aside replaces that rule's earlier reports
  with its own: the same bad rule firing over many commits leaves one
  row per reason, not one a commit. A later commit in which the rule
  lands leaves the report as it was. A report lives as long as the
  session store holding it and is never synced.
- A snapshot commit no longer returns an error after it landed because
  its report could not be applied: the report is applied once the
  commit has landed, and a failure (none is possible today) is logged.

Why: what a rule derives never fails the commit that fires it, and a
rule a peer wrote must not stop a bare branch committing
(`.claude/rules/design-principles.md`). Setting data aside is visible
only if the report can be read, and a report that grows with every
commit is a leak.

#### Compatibility and migration

- Nothing stored or synced changes: the report lives in a session store
  only, as before, and nothing is rewritten on upgrade.

### A batch can undo the merges it noted, and a commit no longer copies its writes for a round-bound restart

[#1025](https://github.com/dialog-db/dialog-db/pull/1025).

A commit whose rules do not settle within the round bound runs its
rules again from its own writes. It used to copy those writes, the first
round's stimulus and its transients at the start of every commit that
had any, which cost every commit, rules or none, a copy of its batch.
Now the first round's stimulus and transients are kept only once a
second round is about to run, and each round's fold into the batch
notes what it replaced, so a restart undoes the folds instead.

What this changes for you:

- New: `dialog_corpus::Changes::merge_noting`, a `merge` that notes in
  a `dialog_corpus::Undo` what it replaced, and `Changes::undo`, which
  puts the batch back as it was before the noted merges.
- Nothing a commit writes or derives changes.

Why: the copies added about 4% of the allocator calls to a commit of a
large batch (`commit-batch`) and 1 to 2% to the other commit scenarios
of the perf gate, for a restart that most commits can never reach.

### Rules run from the session and memory layers, and from no channel

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), as
`design/notation-integration.md` §2 L0 says ("Where rules run from").

Rules, deductive and inductive, run from the local session layers,
`session:` and `session:<name>`, and the memory layers, the primary
`memory:` and a declared `memory:<name>`, and from nowhere else. An
inductive rule body held in a session layer or a durable layer now
fires, in the commit that writes it and in every later commit while the
layer holds it, as one in the primary always did; before, only the
primary's inductive rules fired. A rule body written into a channel,
`channel:` or `channel:<name>`, is the channel's data for its tick: it
is not checked as a rule, never runs, and is no error.

What this changes for you:

- An inductive rule written `.at(session:<name>)`, `.at(session:)` or
  `.at(memory:<name>)` fires. Before, it was held there and never fired.
- A rule a peer brings into a durable layer fires on the next local
  commit that touches what it watches, and derives as a deductive one
  there already did. A body there that is no rule is inert and is
  reported under `dialog.rule/invalid`, as one in the primary is.
- A body that is no rule, written into a channel, is no longer refused
  with `CommitError::InvalidRule`: the write lands as the channel's
  data. One written into the primary, a session layer or a durable
  layer is still refused.
- `dialog.rule/invalid` also reports a body that is no rule held in a
  session layer (one the host put there past any commit).

Why: the maintainer, 2026-12-13: rules run only from the local session
and memory layers. A rule a stack holds should run whichever of those
layers holds it, and a channel carries one tick's messages, which must
never install behaviour.

#### Compatibility and migration

- Nothing stored is rewritten. A v0.5.0 replica stored rules in the
  primary alone, and they run as before. An inductive rule this release
  holds in a durable layer is invisible to an older release, which
  never fired one there.

### A handler's event read must fit the field it fills

[#1025](https://github.com/dialog-db/dialog-db/pull/1025),
`design/notation-integration.md` (calls table, 2026-12-13).

What a page reads off an event is text, a number or a boolean, and the
check now types each read against the command field it fills. A read
the field's type holds none of, `:sheet .detail.sheet` where `:sheet`
is an entity, is refused at check with the new
`dialog_notation::Error::EventType`, naming the handler, the field and
the read. Before, it was accepted and the send was refused when the
event fired.

What this changes for you:

- New: `dialog_notation::Error::EventType`.
- A handler that needs an entity sends one from the view's premises,
  `:item ?todo`, never from page text.
- `table-views.clj`'s handlers that act on a sheet, a cell, a column or
  a row now stand on that entity's row and send its subject.

Why: what the check accepts must run.

### A rule may not write a value its claim's type holds none of

[#1025](https://github.com/dialog-db/dialog-db/pull/1025).

A rule or `assert` whose head writes a variable its premises read as one
type, where the claim's type holds no value of it, `(assert (?m
:message/t ?n) (?m :message/n ?n))` with `:message/t` text and
`:message/n` an integer, is refused at check with the new
`dialog_notation::Error::Mistyped`, naming the write, the variable and
both types. A collection's key read as anything but text is refused the
same way. Nothing of the document is installed.

What this changes for you:

- New: `dialog_notation::Error::Mistyped` and `dialog_notation::Mistyped`.
- Such a rule was accepted and concluded nothing; a collection's key
  was refused as `Error::Refused` by the engine, and is now
  `Error::Mistyped`.
- A field typed `any`, a type the check does not know, and a number
  read as a number of another kind or size (`integer` into `float`,
  `integer` into `integer64`) are accepted as before: the engine
  converts the value, and one that does not fit (`300` into `integer8`)
  concludes nothing for that entity without failing the commit.
- A retract is checked as an assert is.

Why: what the check accepts must run. A rule that can never conclude
anything was a silent mistake.

#### Compatibility and migration

- Nothing a replica stores changes, and nothing is rewritten: the
  refusal is made at the check of a document. A rule of this kind that
  a replica already holds, installed by an earlier build or synced from
  a peer, is not checked again by it, and concludes nothing, as before.
  An embedder has nothing to run.

### Two claims of one attribute must agree on its cardinality

[#1025](https://github.com/dialog-db/dialog-db/pull/1025),
`design/notation-integration.md` (§5, "Claims of one attribute that
differ in cardinality").

A claim whose attribute another claim already declares with the other
cardinality, `(claim (:todo/tag text) :app.todo/tag)` and then
`(claim (:todo/tags* text) :app.todo/tag)`, is refused at check with the
new `dialog_notation::Error::Uncardinal`, naming both claims. Nothing of
the document is installed. The same claim written twice, and a claim of
another attribute, are accepted as before.

What this changes for you:

- New: `dialog_notation::Error::Uncardinal(claim, known)`.
- A document that declared one attribute both ways is refused; give
  each name its own attribute.

Why: the engine keeps one cardinality an attribute. With two, a read
through the unstarred name elected among values written through the
starred one, and a subscription met two values a subject it had been
told were one (a debug build panicked there until the assertion was
removed).

#### Compatibility and migration

- Nothing a replica stores changes, and nothing is rewritten: the
  refusal is made at the check of a document, against the claims the
  analyzer has read. Facts a replica holds under an attribute declared
  both ways are read as before. An embedder has nothing to run.

### A read elects one value where it is read, `(?t :todo/label* (min ?label))`

[#1025](https://github.com/dialog-db/dialog-db/pull/1025),
`design/notation-integration.md` §3 ("What a read elects, and what it
determines").

A read whose value is `(min ?x)` or `(max ?x)` reads the least or the
greatest of the relation's values of its subject: one value a subject,
whatever the claim holds. A view, a rule or a concept may show it bare.

What this changes for you:

- `(?t :todo/label* (min ?label))` in a view's premises was refused as
  `ShapeError::Undetermined`: the read kept the election as a fold
  inside its term instead of electing. It now elects, and a subscription keeps the
  elected value as the facts change.
- Outside a view the same read was refused at the check, as
  `Error::Refused` ("(max …) is a fold, and stands only in a field of
  a head that derives"): `(select (?b :board/score* (max ?x)))`, the
  subject a constant or in the answer, and a rule's or a concept's
  premise `(?b :board/score* (max ?x))`. Each now answers one row a
  subject, `(app.board b:1 score: 3)` for scores 1 and 3. No query the
  check accepted before answers otherwise. A read of no subject,
  `(select (_ :board/score* (max ?x)))`, is still refused, as the same
  read with no election is (`election.rs`
  `a_read_electing_in_its_term_answers_one_value_a_subject_outside_a_view`).
- The `ShapeError::Undetermined` message names this remedy first.

Why: an election in a read term is how an author conforms a relation
of many values to one value a subject, and what the check accepts must
run.

#### Compatibility and migration

- Nothing a replica holds is rewritten. A view electing in a read stores
  nothing of itself. A rule or a concept whose premise elects in a read
  is stored with the read selector a concept electing by `(max ?rank)`
  uses, so an older release reading it is where that entry ("A concept
  head may elect a whole record by the greatest value of one field")
  says. An embedder has nothing to run.

### Breaking: a handler may post nothing, `{:prevent-default true}`; the layered todo's layers are dragged

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (Milestone 1.5; calls table, 2026-12-13).

A handler's options may leave out `:assert` where they say what the page does with the event: `:ondragover {:prevent-default true}` lets a drop land without posting a command each time the pointer moves. The layered todo's sidebar rows are dragged and dropped through six such bindings, and the drag's state, kept in `session:`, is cleared when it ends, when it lands, and when the host sends a page its stream from `Begin`.

What this changes for you:

- `dialog_notation::view::Event::command` is `Option<String>`: `None` for a handler that posts nothing.
- `dialog_html::Binding` has a new field, `posts`; the applier and `browser.rs` send a `Fired` only where it is `true`. The wire contract is version 4 (`dialog_html::wire::VERSION`, `applier.js`'s `VERSION`): a version 3 applier refuses a version 4 stream whole at its `Begin`, and a version 4 applier a version 3 one, so a page holding the old applier is told rather than sending back every event.
- New: `dialog_html::Refused::Silent`, for a `Fired` of a binding that posts nothing.
- Options that post nothing and set no flag, `{}` or `{:prevent-default false}`, are refused at check with the new `dialog_notation::Error::Inert`, which holds the handler as written.
- The layered todo example's host posts `(:page/begun! {})`, where the notebook declares it, before it sends a page the stream from `Begin` (`Host::begin`).

Why: a native drag needs `preventDefault` on `dragover`, which fires many times a second; posting a command each time would commit each time. Nothing a replica stores changes.

#### Compatibility and migration

- Wire version 3 to 4: nothing a replica stores changes. A page must load the applier served with this release (`dialog_html::wire::APPLIER`); one that kept the version 3 applier refuses the stream at its `Begin` and draws nothing until it loads the new one.

### The layered todo orders its layers and todos on positional relations

Superseded by "A reorderable set keeps each member's place as an attribute of the member" above: the fixture now keeps both as reorderable sets.

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` (Milestone 1.5, item 7; calls table, 2026-12-13).

The layered todo fixture (`tests/fixtures/layered-todo.clj`) keeps the sidebar's layers in `(claim (:sidebar/layer* {position entity} :in :memory) :app.sidebar.layer)` and the todo list in `:todo/item*`, in place of an integer `:layer/rank` and the `:sidebar/at` keyed collection. Creating a layer places it after the top at a position `dialog/position` makes; lowering and raising place it between its new neighbours and take it off every old position.

What this changes for you:

- `:layer/rank` is now a concept, `{:at (min ?at)}`, the layer's least position, where the sidebar shows it; the claims `:layer/rank` and `:sidebar/at` are gone from the fixture.
- New: a concept's head field may elect its record by `(min ?x)`, as by `(max ?x)` (A3 extended); a record electing by two fields is refused, and `ShapeError::Undetermined` names both remedies.
- Two replicas that create or reorder layers at once converge to one order once they sync, whichever pulls first; a layer two replicas moved to two places shows once, at the lesser, and ranks there, so the title that wins and Up/Down follow the order shown, until its next move.
- Lowering or raising a layer is one `move` of its row: the page gets one `Place`, and the row keeps its nodes.

Why: positions converge across replicas where integer ranks collide, and order through an entry's position makes a reorder a move rather than a trade of two rows' contents. Nothing a replica stores elsewhere changes; this is a fixture and its tests.

### Breaking: a value holds rows as a spread, `... {?at ROW}` or `... #{ROW}`; `(... ROW)` is refused

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/views/differential-subscriptions.md` §3.11, `design/notation-integration.md` §6 (calls table, 2026-12-13).

A view's markup, or any rule head kept as a shape, repeats a row by spreading a collection, as the notation already spreads a map, `{... ?entries}`, a set and a sequence: `[:ul ... {?at [:li ?title]}]` holds the rows of a keyed collection or positional relation in the order of the key `?at` of the entry that introduces each row, and `[:ul ... #{[:li ?title]}]` holds a set of rows in the order of their identity. A field holds its rows as a vector with a spread alone, `{:items [... {?k {:text ?t}}]}`. A row's identity is natural, as before.

What this changes for you:

- `(... ROW)` is refused at check, `ShapeError::Malformed`. Write `... {?k ROW}` where an entry orders the rows, `... #{ROW}` elsewhere. Entries below that spell a repeat `(... ROW)` describe what was built before this change.
- New: `ShapeError::Unkeyed`, for a keyed spread whose key is not the key of the entry that introduces its rows.
- New: `ShapeError::Unelemented`, for a spread in a view's markup whose row is no element, `[:p ... #{?title}]`: refused at check, where before it was accepted and a page of it failed to mount (`PlaceError::Unplaced`). Put the text in an element, `[:p ... #{[:span ?title]}]`. `...` among an element's children before what is no spread of rows, `[:ul ... ?rows]`, is `ShapeError::Malformed`, where it was a generic refusal.
- A set, `... #{ROW}`, stands in the order of its rows' identity even where an entry introduces them; before, `(... ROW)` took the entry's order.
- A `query` whose value repeats markup as the retired repeat did,
  `(?view = [:ul (... [:li ?title])])` or `(is ?view [:ul (... [:li
  ?title])])`, is refused at the check, `Error::Refused`, naming a view
  whose rows are a spread. Before, the first was accepted and every
  select of it refused, and the second was rewritten into a read the
  select asked. A query's value repeats nothing; markup that repeats
  is a view's.
- The change notation's path steps, `[:items (... item:a)]`, are unchanged.

Why: `...` keeps one meaning, spreading what follows it (the maintainer's leaning, 2026-12-13, to confirm). Nothing a replica stores changes: a value kept as a shape stores no rule.

### A stack records each session layer and channel it creates in its own `session:`

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), as
`design/notation-integration.md` §2 L0 says ("Discovery").

When a session layer or a channel comes to exist, by its first write
(a retraction included) or when the host opens it from Rust, the stack
writes its record into its own layer in the same step:
`(session:<name> dialog.layer/type session:)`, and likewise `channel:`.
A query can then enumerate the layers that exist, and a subscription on
the records reacts when one comes to exist. Opening a layer the stack
holds writes nothing. The record lives as long as the layer: closing
the stack discards both, a backup that keeps a session layer keeps its
record, and one that leaves an empty layer out leaves its record out.
The three every stack has, `memory:`, `session:` and `channel:`, are not
recorded.

What this changes for you:

- New `Stack::session(name)`, the session-layer twin of
  `Stack::channel`: it creates `session:<name>` if the stack holds none
  of that name and returns its store, and refuses any other name with
  `CommitError::InvalidPlacement`, creating nothing.
- `Stack::channel`, `Stack::arrivals` and `Stack::arrivals_rows` creating
  a channel now write its record into `session:` and schedule a poll;
  before, creating one wrote nothing.
- A commit through a stack may assert a session layer's or a channel's
  record into `session:` itself: it opens that layer, as a write into it
  would. So may a rule, including one whose head names `session:` and
  whose body binds the subject. Still refused with
  `CommitError::InvalidPlacement`, nothing written: the record of a
  durable name in `session:`, a record of the wrong type, one written
  into the primary or another layer, and the retraction of a record
  (nothing removes a layer from a live stack). A firing deriving one of
  these is set aside and reported under `dialog.rule/set-aside`.
- A session layer's or a channel's `dialog.layer/type` found in durable
  data (the primary's tree or overlay, or a durable layer's tree), such
  as v0.5.0 stored for a declared session layer, creates nothing and is
  now reported by `Stack::set_aside`; before, one named under its own
  scheme was ignored without a report.
- A subscription no longer re-evaluates when a session layer or a
  channel is created: a record is a fact like any other, not a
  declaration, so the read is maintained.

Why: the maintainer, 2026-12-13: "Opening channel or session from rust
side also creates (if it doesn't exist already) writing layer record so
subscription engine can react." Without a record, nothing could list the
layers a stack holds or react to one appearing.

#### Compatibility and migration

- Nothing stored or synced changes: the records live in a stack's own
  `session:`, which is in memory and never synced. An older release
  never reads them. A v0.5.0 replica's stored `dialog.layer/type
  session:` and `channel:` declarations are now listed by
  `Stack::set_aside` (see the entry below); nothing is rewritten and
  nothing needs running.

### Breaking: a handler is written under the key HTML gives its event, and only in a view

[#1025](https://github.com/dialog-db/dialog-db/pull/1025),
[`design/views/event-bindings.md`](./design/views/event-bindings.md)
§1 and §2, `design/notation-integration.md` §6 (calls table,
2026-12-13).

A handler is a send under the event's HTML key, `[:input {:onchange
(:todo/rename! {:item ?t :title .target.value})}]`, in a view's markup,
and the page binds it. Every other spelling, and a handler anywhere a
page would never bind it, is refused where it is written, with a
variant that says what to write.

What this changes for you:

- `:on/click`, `:on-click` and `:onClick` are refused at check with the
  new `Error::EventKey`, naming the key to write, `:onclick`. A select
  of a view answers each handler as it prints a send, `:onclick
  (:todo/pick! item: t:1)`, not as the `on/<kind>` event the view is
  kept as. A field the row holds no value of is left out of it.
- An element of a view that mentions an optional field read `(option
  ?x)` is drawn once where the field has a value and not at all where
  it has none, on the page and in what a select answers alike (the
  maintainer's rule of 2026-12-03). It was drawn empty, `<small></small>`.
  Nothing else is left out: where a handler of the same row sends the
  field too, the row stays and the handler sends the command without
  the field, which the command must declare optional (else
  `Error::Unfilled` at check); where the row's own element shows it,
  `[:li ?t [:small ?t]]`, that row is the element and is left out.
  The same holds for an optional member of a record read, `(?t
  :todo/dated {:title ?title :due (option ?due)})`: the row stands
  where the member is absent, and only the element showing `?due` is
  left out. Before, that row was lost.
- A refusal of a handler whose command is undeclared, or whose fields
  differ from the command's, is said at the handler as written, not at
  the whole markup.
- A handler anywhere but a view's markup, in any spelling, in a rule's
  or a concept's premises or head (`{:html [...]}` written in it), is
  refused at check with the new `Error::Handler`, and nothing is
  installed. Nothing binds such a handler, so it was accepted and never
  fired. Move the markup into a `view`. A view may write its markup in
  its head, `(view (app:main :app/page {:html [:button {:onclick …}
  "x"]}))`, and its handlers are checked and bound as any view's. The
  primitive `deduce` a view expands to holds its handlers as events,
  `:on/click (todo/pick! item: ?t)`, and they are checked as a view's:
  a command no document declares is refused.
- A field that reads past what a page gives of an event, `.clientX`, a
  bare `.`, `.target.files`, is refused with the new `Error::EventRead`,
  which names the set. A `dataset` read is told to write the row's
  variable the view wrote there, `title: ?item`, or the element's
  `.detail.item`.
- An options map with a key other than `:assert`, `:prevent-default`
  and `:stop-propagation` is refused with `Error::Handler` (it was
  `Error::Refused`); one that posts nothing and sets no flag, with
  `Error::Inert` (see "a handler may post nothing").

Why: what the check accepts must run. A page fires no `Click` event and
draws no handler in a value, so accepting either bound nothing, without
a word.

### Breaking: one rendering path: the legacy view plan is gone

[#1025](https://github.com/dialog-db/dialog-db/pull/1025),
[`design/views/differential-subscriptions.md`](./design/views/differential-subscriptions.md)
§2 and §6, `design/notation-integration.md` §6 (calls table, 2026-12-12).

A view is a rule whose head holds a tree, kept as a shape, and a select
of it is the fold of its subscription (the entry on shapes below). That
is the one way a view is drawn, once or kept current: `Live::watch`
keeps its subscription, a `Mount` turns each frame into edits, and
`HtmlMount` applies them to a page. The second path, which lowered a
query's `(view …)` to a plan of its own and drew the markup it gave, is
removed, with everything only it used.

What this changes for you:

- The query-view spelling, `(query (todo/row ?t is: ?row) … (view ?row
  [:li ?title]))`, is refused where it is written with the new
  `Error::Retired`, which says what to write instead: the view `(view
  (?t :todo/row {:html ?row}) (?t :todo/title ?title) (?row = [:li
  ?title]))`, its relation declared `(claim (:todo/row {:html any})
  :app.todo/row)`, and selected `(select (?t :todo/row {:html ?row}))`.
  A query with no `(view …)` in its body is unchanged.
- A view is read under the page renderer's policy, `ui`. The
  `display:` term of a query view's head, which chose the renderer whose
  policy read it, goes with the query view.
- A select of a view is the fold of its subscription's edits from
  nothing, and `Live::watch`, `Mount` and `HtmlMount` keep it.
  `Live::once(&subscription, &policies, env)` draws one once: the places
  of its shape and the first frame of its subscription, which
  `dialog_html::render` writes as HTML text.
- `FormAnswer::answered` is a `Result<Vec<Syntax>, LiveError>`: the
  rows a form answers, a view's as much as a select's, each a value.
- Removed from `dialog-notation`: `Plan` and `Step::View`;
  `Live::watch_plan` and the plan's `Watched`, with its `poll`, `Patch`
  and `Maintainer`; `Rendered` and the `view::tree` types (`Address`,
  `Content`, `Given`, `Posted`, `Shown`); `Answer`; `compile_with` (use
  `compile`); `Places::of` (use `Places::shaped`); `lower::lines`;
  `LowerError::Counted`; the `:html/render` relation; and the `serde`
  feature.
- Removed from `dialog-html`: `markup::Markup`, which drew a whole
  markup value, and `HtmlError::Unchecked`, which no view could reach:
  every view is read under the `ui` policy where it is defined. Removed
  from `dialog-notation`: `Places::displays`.
- An aggregate in a view's markup, `[:p (count ?t) " open"]`, is
  refused as `Error::Unsupported`, saying to count it in a query of its
  own and select that beside the view (it was `Error::Refused`, saying
  only what a template holds).
- A view whose root shows what one entry of a keyed collection with no
  star reaches, its key a constant, `(?s :site/param {:list ?l}) (?l
  :item/title ?t)`, is accepted: the entry holds one member a subject.
  It was refused as `ShapeError::Undetermined`.
- A page reading the view of the entity its subject points at, `(?s
  :site/at ?d) (?d :doc/ui …)`, sets that view's holes in place when the
  subject points elsewhere: the elements are kept, and what a person
  typed into a focused input stays in it.
- A view whose repeat stands where no element of its markup does, a
  repeat of text, `[:ul (... ?t)]`, or the whole of a read put there,
  `[:ul ?all]`, is refused at check with the new `ShapeError::Unplaced`,
  naming the repeat: the check lays the page's places out as a page
  does. It was accepted and failed when the page was drawn
  (`PlaceError::Unplaced`). `PlaceError::Hanging` cannot be reached by
  a document (the reason is on the variant), so the check has no
  variant of its own for it: a crate bug there shows at check as
  `ShapeError::Unlowered`.
- A level of a view selected for one subject, `(select (list:home
  :list/card {:html ?card}))`, is kept from the change, as one selected
  for every subject is: a change of the subject's own facts no longer
  evaluates the level again whole.

Why: the maintainer's rule is one rendering path. Two paths drew one
view two ways, could disagree, and took every fix twice. The general
path carries every view the legacy one did.

### A layer is what its name says, and session layers and channels need no declaration

[#1012](https://github.com/dialog-db/dialog-db/pull/1012).

A stack reads what a layer is from the scheme of its name. `memory:` is
the primary, the branch itself. `session:` is the stack's own session
store, and `session:<name>` a named session layer. `channel:` is the
loopback every stack has, which was `control:`, and `channel:<name>` a
named channel. A session layer or a channel exists by its name: the
first write into it makes it, and before that it reads as empty, so a
name can never dangle. A durable layer, `memory:<name>`, is declared and
pointed at in the primary as before. A name under any other scheme is no
layer: a rule naming one is refused when it is installed, and named at
run time it reads nothing and takes no write. A write that names no
layer lands in the primary, since there is no selection any more. A
channel never contributes a rule.

Where a stack reads its rules from:

- Deductive rules: the primary's tree, the durable layers' trees, the
  primary's overlay, `session:` and every `session:<name>`, the
  per-query overlay, and what a transaction stages into any layer but a
  channel.
- Inductive rules: the same layers, the primary, the durable layers and
  the session layers, never a channel (see "Rules run from the session
  and memory layers, and from no channel" above).

What this changes for you:

- `control:` is now `channel:`, with no alias: `CONTROL` is `CHANNEL`,
  and `control_layer()` is `channel_layer()`. Rename `in: "control:"` in
  rule descriptors and `.at(control_layer())` in writes. A rule already
  stored naming `control:` is renamed by `Branch::upgrade_rules` (see
  Compatibility and migration).
- A channel is named `channel:<name>`. `Stack::channel` refuses any other
  name with `CommitError::InvalidPlacement`, and `Stack::arrivals` and
  `Stack::arrivals_rows` return `None` for one. Both create a channel of
  a `channel:<name>` name the stack does not hold yet.
- A session layer or a channel needs no declaration. A durable layer is
  declared in the primary, committed or in the branch's overlay, with
  `LayerDeclaration::new(name, LayerType::Branch)`.
- `OpenStack::declare` and `Stack::declare` are kept, for a durable
  layer, `memory:<name>`: the stack holds the layer though the primary
  does not declare it, and a retraction undeclares one the primary
  declares. The declaration is written nowhere. A declaration the
  primary commits or pulls while a stack is live builds the layer at
  once, as before. A commit declaring a `session:<name>` or
  `channel:<name>` durable is refused with
  `CommitError::InvalidPlacement`, as any durable layer not named
  `memory:<name>` is, and so is a commit declaring a layer `session:` or
  `channel:`: those types declare nothing now. The same declarations
  arriving from a peer or an earlier release do not stop a stack
  opening: an unbuildable one is set aside (`Stack::set_aside`), and a
  `session:`/`channel:` one is listed (`Stack::legacy_layers`).
- The `active:` alias (`ACTIVE`, `active_layer()`, `alias_attr()`,
  `LayerType::Alias`) is gone with the selection: a write naming no
  layer lands in the primary. The notation's `:active` layer is gone
  too: a short-form write that names no layer resolves to `:memory`, a
  command's layer `:control` is `:channel` (`(:channel ?x)`), and a
  document naming a layer under no scheme, read or written, is refused
  when it is checked with `dialog_notation::Error::UnknownLayer`
  (`dialog_notation::Error::AliasRead` and
  `DialogCorpusError::AliasRead` are gone).
- `LayerType::Session` and `LayerType::Channel` are gone; `LayerType`
  has `Branch` alone. A stack no longer writes `dialog.layer/type` rows
  for `memory:`, `session:` or `channel:` into `session:`; it records a
  session layer or a channel it creates (see the entry above).
- `Stack::select`, `Stack::selected` and `selection_attr()`
  (`dialog.session/layer`) are gone. A write or rule head that names no
  layer always lands in the primary. To write into a session layer, name
  it: `.at("session:<name>")`, or `in:` in the head's descriptor.
- `Stack::layers()` lists `memory:`, `session:` and `channel:`, then the
  durable layers, then the session layers and channels the stack has
  made, in the order it made them. A fresh stack lists the first three
  and its durable layers alone.
- New `CommitError::UnknownLayer { rule, layer }`: a rule that names a
  constant layer under no scheme of `memory:`, `session:` or `channel:`
  is refused when it is committed, through a branch or a stack, and
  nothing is stored. A rule names a layer in a head field's `in`, a
  concept premise's field's `in`, the `in` of a field of a concept
  either conforms to, an attribute premise's `in`, the term a premise
  binds a layer variable to, and a constant an equality (`==`), a
  `coalesce` or `dialog/revision-slot` sets equal to a layer variable (a
  `coalesce`'s `source` or `fallback` when its `is` is one, its `is` when
  its `source` or `fallback` is; `dialog/revision-slot`'s `of` when its
  `is` is one, which it passes through as it is, and its `is` when its
  `of` is), under `when` or `unless`. Of every formula `dialog-query`
  registers, `dialog/revision-slot` is the one whose output can be an
  entity input as it is. A bound an ordering comparison (`<`, `<=`, `>`,
  `>=`) orders a layer variable against is not a layer and is not
  refused, nor is a text constant an equality sets a layer variable to,
  which holds of no layer.
- A layer under no scheme, bound at run time, reads nothing, and a write
  into it, a `.at(..)` or a rule head whose layer a command binds, is
  dropped. Before, such a write was refused with
  `CommitError::UnboundLayer`, and so was a write into a `session:<name>`
  no schema declared, which now makes the layer when it goes through a
  stack.
- Still refused with `UnboundLayer`, and nothing of the commit written:
  a write the commit stages with `.at(..)` into a `memory:<name>` the
  schema does not declare, and, through a branch with no stack, into
  `session:<name>` or `channel:<name>`. A branch alone holds `session:`,
  its overlay, and the loopback `channel:`, and no other session layer
  or channel. A rule's head into one of these is set aside and
  reported instead, and the commit lands.
- A rule body written into a session layer or a channel is now judged as
  one written into the primary is: a body that is no rule is refused
  with `CommitError::InvalidRule`, and one naming a layer under no scheme
  with `CommitError::UnknownLayer`. Before, a body written into a layer
  was not judged at all, and an invalid one was stored.
- A rule body written into a channel is not loaded: it derives nothing
  for the stack's queries or a transaction's own query, and fires
  nothing.
- A session layer or channel once created is held for the stack's life.
  There is no way to drop one yet, so every name a stack ever writes, a
  mistyped one included, stays in `Stack::layers()`. A channel is also
  created by `Stack::channel`, `Stack::arrivals` and
  `Stack::arrivals_rows`.
- `Stack::backup` takes every session layer the stack made but those
  holding nothing (no fact and no tombstone), which it leaves out with
  their revision rows in `session:`, and `OpenStack::restore` makes each
  backed-up layer again by name.
- New `Stack::legacy_layers()` lists each layer an earlier release's
  schema declares a session layer or a channel under a name whose scheme
  does not say that type (`mail:box` declared `channel:`), as a
  `LegacyLayer { layer, declared: LegacyType }`. Opening does not fail
  on them and builds nothing for them.
- New `Stack::dropped_layers()` lists what a restore dropped from its
  backup, the same way: a backed-up session layer not named
  `session:<name>`, and a channel `session:` declares or records the
  revision of under a name other than `channel:<name>`, the earlier
  loopback `control:` among them.
- `Branch::upgrade_rules` renames `control:` to `channel:`, and
  `control:<name>` to `channel:<name>`, in every stored rule naming one
  as a layer, in each of the places above, and in a `starts-with`
  prefix testing a layer variable. It lists each in the new
  `RulesUpgraded::renamed`, by the entity its old body was stored under;
  it is also in `reinstalled`. A `control:` entity a rule
  reads as a value is left as it is, and so is a bound an ordering
  comparison orders a layer variable against.
- New `RulesUpgraded::ordered_layers`: each stored rule with an
  ordering comparison of a layer variable that holds of the loopback
  under one of its names, `control:` and `channel:`, and not the other,
  or of a `control:<name>` the rule names and not of `channel:<name>`,
  or the other way. Each comes as an `OrderedLayer { bound, was, is,
  held }`: the bound, a constant or one an equality, a `coalesce` or
  `dialog/revision-slot` sets the bound's variable to, both names, and
  whether it held of the old one. `Branch::upgrade_rules` renames no
  bound. A comparison whose truth does not change (`?at <= control:`
  holds of `channel:` too) is not listed. The loopback is weighed for
  every rule, so a rule written on this release ordering a layer against
  a bound whose truth does change (`?at <= channel:`) is listed on every
  run: the upgrade cannot tell it from a rule an earlier release wrote,
  which may order the loopback without naming `control:`.
- New `FormulaQuery::registered()` in `dialog-query`: every formula a
  rule can hold, by name, with its schema. New `holds(of, with)` on
  `LessThan`, `AtMost`, `GreaterThan` and `AtLeast`: whether the
  comparison holds of two values, as it judges a row.
- New `RulesUpgraded::unknown_layers`: `Branch::upgrade_rules` leaves a
  rule naming any other layer under no scheme (`mail:box`) as it is, and
  lists it with the layer it names, rather than failing the whole
  upgrade. Where it shares its entity with bodies that move, the entity
  keeps the rule, its body and its indexes, and only the bodies that
  move are withdrawn from it.

Why: a declaration for a layer that lives in memory added a place for
the name to go missing and nothing else: the name already said what the
layer is. Selecting a layer to take the writes that name none made the
destination of a write depend on state outside it; the embedder can name
the layer itself.

#### Compatibility and migration

- A replica that declared session layers or channels holds
  `dialog.layer/type` facts of `session:` or `channel:` in its primary,
  committed or in its overlay. Nothing is rewritten, and opening a stack
  does not fail on them. One whose name says the type it declares
  (`session:tab` declared `session:`, `channel:mail` declared
  `channel:`) declares nothing now: the layer is made by name on its
  first write, and the declaration is reported by `Stack::set_aside`. One whose name does not (`mail:box` declared `channel:`,
  `tab:1` declared `session:`) names no layer now: nothing is made for
  it, a write naming it lands nowhere, and a rule naming it is refused
  when installed. The stack reports each of these in
  `Stack::legacy_layers()`, with the type it was declared. To keep such
  a layer, write to it under a name of its scheme. A `dialog.layer/type
  branch:` declaration of `memory:<name>`, and the pointer facts of a
  durable layer, are read as before.
- An older replica holds rules naming its loopback, `control:`, or a
  channel it named `control:<name>`, as a layer in a head or a premise
  or a premise's term, in any body format, written there or arrived by
  sync. Until the upgrade runs, such a rule reads nothing from the
  loopback and writes nothing into it, and committing it again is
  refused with `CommitError::UnknownLayer`. Run `Branch::upgrade_rules`:
  it retracts each such body and asserts the rule naming `channel:` or
  `channel:<name>`, lists it in `RulesUpgraded::renamed`, and the rule
  reads and writes the loopback again. The layers a rule names are part
  of its identity (#974), so the renamed rule is another rule, and is
  re-installed under its identity and listed in
  `RulesUpgraded::reinstalled` too. A second run commits nothing. Sync
  can bring more such rules from a replica still on the older release;
  they stay inert until the upgrade runs again.
- A rule ordering a layer variable against a bound keeps the bound
  through the upgrade, since a bound need not be a layer and, renamed,
  would take in or leave out other names than its author bounded. Where
  the loopback, or a `control:<name>`, is on one side of the bound under
  its old name and on the other under its new one, the rule may match
  differently: `?at >= control:` held of the loopback and does not now,
  `?at < control:` did not and does now, and so for a bound between the
  two names (`?at >= cm:`), and for a bound a tie sets (`?b == control:`
  beside `?at >= ?b`). `Branch::upgrade_rules` lists each such rule in
  `RulesUpgraded::ordered_layers`, which way each comparison held, and
  its author rewrites the bound. `?at <= control:` holds of both names
  and is not listed.
- An older release that syncs a renamed rule installs it, but that
  release's loopback is `control:` and it holds no `channel:` unless
  declared. A rule whose head writes into `channel:` there makes every
  commit that fires it fail with `CommitError::UnboundLayer`, a plain
  transaction as well as an invocation or a dispatch, and nothing of
  that commit is written. Upgrade every replica sharing such rules.
- A stored rule naming a layer an earlier release declared under
  another name (`mail:box`) stays stored. It reads nothing from that
  layer and writes nothing into it until its author replaces it:
  committing it again is refused with `CommitError::UnknownLayer`, and
  `Branch::upgrade_rules` leaves it as it is and lists it in
  `RulesUpgraded::unknown_layers`, every run. An earlier release stored
  rules that differ only in the layer they name under one entity; where
  such a rule shares its entity with one the upgrade moves (naming
  `session:tab`, or `control:`, renamed), the entity keeps the rule, its
  body and indexes, and only the moving body is withdrawn from it. The
  rule its author writes again naming a layer by its scheme is another
  rule, since the layers a rule names are part of its identity (#974):
  it has an entity of its own and fires beside the old body. So does a
  `control:` rule an author wrote again naming another layer than
  `channel:` (`session:tab`) before the upgrade ran; the upgrade renames
  the old body to `channel:` and moves it under the identity of the rule
  naming `channel:`, and the two rules both stand. Retract the one not
  wanted.
- The upgrade renames rules alone. A `dialog.layer/type` of
  `control:<name>` an older release committed stays, declares nothing,
  and is listed in `Stack::legacy_layers()`. A fact whose value is the
  `control:` entity, such as one a rule binding a command's layer
  recorded, stays as written.
- The selection, `dialog.session/layer`, and the stack's type rows lived
  in `session:`, which is in memory and never stored or synced. A backup
  taken by an older release restores and the open does not fail. The
  selection rows are replayed as rows with no meaning. What the backup
  held under a name whose scheme does not say its type is dropped and
  reported in `Stack::dropped_layers()`: a backed-up session layer not
  named `session:<name>` with its rows, and the type and revision rows in
  `session:` of a channel not named `channel:<name>` (`mail:box`, and the
  older loopback `control:`). That includes a channel the older schema
  declared (`inbox:`), of which `session:` holds a revision row and no
  type row. Such a channel is reported with the type the schema declares
  it, or as a channel when the schema says nothing: the backup took
  every session layer, so a layer it recorded and did not take was a
  channel. Any other row of their entities in `session:` is replayed. A
  backup of the restored stack holds none of the dropped rows.
- An older release reads what this one writes: nothing stored or synced
  changes shape. But a rule this release accepts can fail there. On an
  older release a session layer or channel is a layer only once
  declared, and `channel:` is no loopback. So a synced rule whose head
  writes into an undeclared `session:<name>`, into `channel:`, or into an
  undeclared `channel:<name>` installs there, and then every commit on
  that replica that fires it fails with `CommitError::UnboundLayer`, not
  only an invocation or a dispatch. A rule shared with
  replicas still on an older release should write only into layers they
  declare.

### Breaking: what a rule derives never fails the commit that fires it; it is set aside and reported

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` §6 (calls table, 2026-12-13).

What a commit writes directly is refused at the commit, as before. What an inductive rule derives from it is now judged firing by firing. A firing a commit would refuse is set aside, and the commit lands with what it staged and what every other firing derived. The cases are a head written into a layer the stack does not hold, a head layer bound to no entity, a keyed head whose key is not text or has the wrong shape for its collection, a rule body under `dialog.rule/source` that is no rule here or that declares a layer into a layer, a `dialog.layer/type` of a layer no stack can build, and a `dialog.layer/type` written into a layer other than the primary. The firing is set aside whole, so no part of what it derived lands without the rest. The rule and why are written into `session:` under `dialog.rule/set-aside`, readable by a query as soon as the commit lands. Before, any of these failed the commit, so a rule a peer wrote, premised on something every commit stimulates, could make every local commit fail.

What this changes for you:

- A commit whose rules derive into a layer the stack does not hold no longer fails with `CommitError::UnboundLayer`. A commit naming such a layer itself still does.
- A commit whose rule binds a head layer to no entity no longer fails with `CommitError::HeadLayerNotEntity`, and one whose rule writes an entry keyed by a key of the wrong shape no longer fails with `CommitError::Key`. Each is now the reason the set-aside report gives.
- A rule whose firing derives a rule body that is no rule no longer fails the commit with `CommitError::InvalidRule`. That firing is set aside whole, so no body is written. A body the commit stages itself is still refused.
- A rule's derived declaration of a layer no stack can build, or one written into a layer, is no longer written. Before, the first landed in the primary and was set aside only by the next stack to open (`Stack::set_aside`), and the second landed in the layer, where nothing read or reported it. Now both are reported under `dialog.rule/set-aside` as soon as the commit lands.
- A rule body a commit writes into a layer through a stack (`.at(layer)`) is now judged as one written into the primary: one that is no rule is refused with `CommitError::InvalidRule`, and one declaring a layer into a layer with `CommitError::InvalidPlacement`. Before, it was routed before being judged, and so was never judged.
- New: `CommitError::HeadKeyNotText`, the reason given for an entry keyed by a value of no text type. It replaces a `CommitError::Induction` message.
- A commit whose rules do not settle within the round bound no longer fails with `CommitError::InductionDivergence` when the rules were installed by an earlier commit, this replica's or a peer's. The rules still deriving in the last round are set aside, their firings whole in every round, and the commit runs its rules again without them, so it lands with what it staged and what the other rules derived. A commit that installs a rule itself, and that rule does not settle, is still refused with `CommitError::InductionDivergence`.
- A `dialog.layer/type` a durable layer's tree holds as data, which a peer's pointer can bring, is now reported by `Stack::set_aside`, naming the layer it was found in. Before, nothing read or reported it. It is still read by nothing: a stack declares its layers in the primary alone.
- New: the attribute `dialog.rule/set-aside`, written into `session:` (the stack's own layer, or a bare branch's `Branch::overlay()`), of the rule, valued with why. It is not synced and does not outlive the session. A snapshot commit reports into the snapshot's own session overlay, `Snapshot::overlay()`. A rule keeps one report per reason, replaced by the next commit that sets it aside.

Why: data a replica did not write never makes its commits fail (`.claude/rules/design-principles.md`). Whether a derivation can be placed is the data's, not the rule's, so it cannot be refused where the rule is written. It is set aside and reported, following the rule-quarantine model.

### Breaking: a collection claim names the domain its entries are kept in

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/notation-integration.md` §6 (calls table, 2026-12-13).

A keyed collection's or positional relation's claim now names the domain its entries are kept in, `(claim (:list/item {text entity}) :app.list.item)`, since each entry is stored under `<domain>/<key>`, as `main` and Tonk keep them.

What this changes for you:

- A collection claim whose `:the` is an attribute is refused with the new `Error::CollectionAttribute`, which names the domain to write: replace `:app.list/item` with `:app.list.item`. What is stored is unchanged.
- A claim that is no collection and names a bare domain is refused with the new `Error::AttributeDomain`.
- A positional relation without a star is refused with the new `Error::UnstarredPosition`: a position holds every member written at it. A text- or keyword-keyed collection stays unstarred where a key holds one value.
- A domain may be shared with ordinary attributes: a keyed read returns the domain's attributes whose value fits the entry's type, a positional read only position names, and a text key equal to an attribute's name writes that attribute.

Why: the claim says the domain the entries are stored in, and the star keeps its one meaning, how many values one attribute holds.

### A claim declares a positional relation, `{position entity}`, and a rule places its members with `dialog/position`

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/views/differential-subscriptions.md` §3.1.

A keyed collection's key may now be typed `position`: `(claim (:list/item* {position entity}) :app.list.item)` declares a positional relation, the engine's ordered collection whose members stand at fractional positions (`dialog_corpus::position`). It is read `(?l :list/item* {?at ?t})` with any of its parts bound, and written at a position the engine's `dialog/position` formula makes, `({:member ?t :after ?lo :before ?hi} dialog/position ?at)`, `""` an open end. The same member inserted between the same neighbours gets the same position on every replica. A position holds every member written at it (an ordered bag, ties in the order of the member), so a positional relation is always starred.

What this changes for you:

- `position` is a key type of a claim, beside `text` and `keyword`; written bare as a map's key, `{position entity}`, it is a key type and never a record member `:position`.
- `dialog/position` is one of the formulas a rule of the notation may name, its inputs `:member`, `:after` and `:before`.
- A member of a positional relation keyed by what is no position, a keyword or text `dialog/position` would not make, is refused where it is written with the new `Error::Unpositioned`, and nothing is written.
- A shape over a positional relation orders its rows by position, and a change of position alone is a `move`, as over a keyed collection.

Why: the maintainer asked that order lean on positional relations, since their positions converge across replicas; the notation had no spelling for one.

### A stack sets aside a layer declaration that arrives already written and that it cannot build, and opens

[#1025](https://github.com/dialog-db/dialog-db/pull/1025).

A commit of this release refuses a layer declaration no stack can build
(see the entry below). A `dialog.layer/type` declaration that arrives
already written, by a pull from a peer, from another release, or from
another session into the primary's session store, no longer fails the
stack. Examples are a type this release does not know, an alias, a
layer under `active:`, a channel under `memory:`, and a durable layer
outside `memory:<name>`. The stack builds every other layer, and
`Stack::set_aside` reports the ones it skipped as `SetAsideLayer` (the
layer, the declared type and the reason). Before, the open failed with
`CommitError::InvalidPlacement`, and so did every later read through a
stack once a pull brought such a declaration.

What this changes for you:

- `branch.stack()` opens on a branch whose schema holds a declaration
  it cannot build. Before, it failed with `InvalidPlacement`.
- A write naming a set-aside layer is refused with
  `CommitError::UnboundLayer`, and nothing is written, as for any
  layer the stack does not hold.
- The session store outranks the tree for a layer both declare, even
  when the stack sets its declaration aside: that layer is not built.
- A session store that declares one layer two ways declares it no way:
  the layer is set aside and not built.
- A declaration the stack makes itself (`Stack::declare`) that it
  cannot build still fails the open with `InvalidPlacement`. That
  declaration comes from the program, not from data.
- A declaration set aside is the program's to take back: the branch
  retracts it by an ordinary commit, and the next stack sets nothing
  aside.
- Breaking: the branch's session store, `Branch::overlay()`, refuses a
  declaration no stack can build, as a commit does, with the new
  `DialogCorpusError::UnbuildableLayer`, and nothing of the batch
  lands.

Why: data that a peer, another release or another session wrote must
never stop a replica from opening, reading, committing or syncing. A
later release may add a type of layer, and a peer may not run the
commit's check.

### A view, and any rule whose value holds repeats, is kept as a shape, its value as a subscription's edits, and its handlers read the event inline

[#1025](https://github.com/dialog-db/dialog-db/pull/1025),
[`design/views/differential-subscriptions.md`](./design/views/differential-subscriptions.md),
[design/views/event-bindings.md, §1](./design/views/event-bindings.md#1-where-the-mapping-is-written-inline-in-the-handler-decided-built).

A rule whose head's value is a literal with repeats in it, nested to any
depth and side by side, `(rule (?b :board/view {:name ?bn :lists (...
{:name ?ln :cards (... {:title ?ct})})}) …)`, compiles to
`Step::Shaped`, the static shape its value is kept by. Each repeat is a
level of the engine's leveled subscriptions, its rows told apart by
their natural identity and ordered by the entry that introduces them,
and `ValueHost` folds the edits a `Mount` makes of its frames into the
value the rule means.

A `view`, `(view (?s :todo/list {:html ?h}) … (?h = MARKUP))`, is sugar
for a rule whose head holds the markup, `(rule (?s :todo/list {:html
MARKUP}) …)`, and is kept as a shape whether its markup repeats or not.
A `select` of it compiles to `Step::Subscribed`, and
`Subscription::leveled`, `view::Places::shaped` and `HtmlMount` keep it:
a change to the data gives the ops of what changed, a `Set`, a `Create`
and `Place` of a new row, a `Move` of a row whose order changed, a
`Remove`, and never the page drawn again. A view whose markup places
another such view's is a call: the callee's markup and premises are put
in where it stands.

A handler in its markup is keyed as HTML spells events, `:onclick`,
`:onchange`, `:onsubmit`, and is a send of a declared command or an
options map:

```clojure
[:input {:onchange (:todo/rename! {:item ?todo :title .target.value})}]
[:form {:onsubmit {:assert (:todo/add! {:title .currentTarget.elements.title.value
                                        :at .timeStamp})
                   :prevent-default true}} …]
```

A field is a row variable, a value, or a path into the event from a
closed set. Any other path, a field the command does not declare, one
it declares left out, and a string under an `on…` key are refused where
the view is defined. `dialog_html::Command::send` and `Command::text`
write the command a `Fired` builds as the send a person would type, for
the keeper to check and stage.

What this changes for you:

- A `deduce` or `rule` of one relation whose value holds a repeat, and
  every `view`, is kept as a shape. Staging it does nothing
  and says `Did::Shaped`: nothing of it is written to the branch.
- A select of its value, `(select (b:1 :board/view ?v))`, `(select (?b
  :board/view {:name ?n}))`, compiles to `Step::Subscribed`. It answers
  the fold of a new subscription's first frame, one row per subject whose
  value the pattern matches (a record pattern asks for the fields it
  names). `Live::watch(&subscription)` keeps the same select as a
  subscription and gives its `Leveled`, the one way a structured value
  is subscribed to; a `Leveled` has no public constructor of its own.
- A rule that reads another shaped rule's value and places it whole in
  its own, `(rule (?b :board/page {:lists ?l}) (?b :board/lists {:lists
  ?l}))`, is a call: the callee's shape and premises are put in. Where
  the callee has no answer, the caller has none. Any other read or write
  of a shaped relation is refused: nothing of a shaped rule is stored for
  it to read. Inside a shaped rule, a read for a filter is
  `ShapeError::Filtered` and a read of the rule's own value
  `ShapeError::Recursive`. Two rules of one document that keep one
  relation as a shape are `ShapeError::Redefined`. A rule of a later
  document supersedes the one kept, with a warning that says so; the
  same rule again is the one kept.
- A rule that reads a view's value, such as a list folded by hand,
  `(list ?line by: ?k)`, is refused: write the repeat in the view, `(...
  ?line)`, over the keyed collection the lines stand in.
- A shape that cannot be kept is refused as `Error::Shape`, holding the
  `ShapeError` that says why, so a caller tells the refusals apart by
  variant. A supplied diagnostic's code for them is `shape`.
- A repeat writes no key and no order, `(... {:title ?ct})`. A row is
  told apart by its natural identity: the variables of its repeat that
  nothing above it determines by what the engine enforces at read time.
  A read of a claim of cardinality one determines its value from its
  subject; a claim, a concept's included, is cardinality one unless its
  name is starred (a command's claim alone is many with no star). A
  formula determines its output once every input is determined,
  a record formula's fields and `coalesce` included, and an equality
  either side from the other. A read of a blank subject, a read `:in
  ?layer` over a layer nothing determines, an order or an inequality,
  and an entry determine nothing. So over `(?t :todo/title ?title)` a
  row is `?t`, and a rename is an `Edit::Set` in place. What each read form elects
  and determines is one table, `design/notation-integration.md` §3.
- What would fail when a shape is selected or subscribed to is refused
  at the check instead: its levels are laid out there
  (`ShapeError::Unlowered`, `Unbound`), and a view's markup is read
  under the page's renderer: markup that would let a row's values reach
  script (`[:script …]`, `{:href ?x}`, `{:style ?x}`) is `Error::Unsafe`,
  as it was before views were kept as shapes, and any other markup the
  renderer does not take is `ShapeError::Template`.
- An analyzer given no renderer for the page refuses every view's markup
  as `Error::Unchecked`, as it refuses any template read under no
  policy: accepting a view requires the renderer's policy,
  `Analyzer::new()?.with_policies(dialog_html::policies())`. No document
  is accepted with no renderer that one would refuse.
- A rule's premise asking a formula of the notation's is refused before
  a shape is laid out, as `Error::Unsupported`.
- A view that reads nothing,
  `(view (app:main :app/page {:html [:h1 "Hi"]}))`, is its constant root.
- An unstarred concept's claim is cardinality one: `Claim::inferred`
  gives `Cardinality::One` for it and its prelude rule declares
  `:cardinality :one`. Two definitions of one concept are two sources of
  one value a subject: a read elects one whole candidate by the engine's
  ordinary election, the newer, and retracting it reveals the other
  (A1 of `design/notation-integration.md` §3). A ranked sentinel in a
  concept head (A2) is not built and stays refused at check.
- Data never makes a subscription fail. A member of one collection at two
  keys, as two replicas can write it, stands once, at its least key, on
  every replica alike; no run-time error stands for it.
- A row introduced by the entry of a keyed collection, `(?l :list/item
  {?k ?t})`, stands in the order of the entry's key `?k`, and a change of
  the key alone is an `Edit::Move` of the same row and nothing else.
  Other rows stand in the order of their identity, their entity first. A
  row a moved row carries with it whose order changed too is moved where
  its order now puts it; a row moved to another parent is one
  `Edit::Move`. Rows two entries would order are refused as
  `ShapeError::Ordered`.
- A repeat that writes `key:` or `by:` after its row is refused as
  `ShapeError::Malformed`. Order a repeat by keeping its rows in a keyed
  collection, as the layered todo sidebar keeps its layers in
  `:sidebar/at {text entity}`.
- A repeat is the one way a view, a concept or a rule shows a value its
  premises give several of for one subject: a row of each, `[:li ?title
  (... [:span ?tag])]`. Nothing repeats that the markup does not write
  as a repeat.
- A claim a document writes says many with the star alone, for a record
  as for a scalar: `(claim (:board/label {:name text}) {:the
  :app.board/label :cardinality :many})` is refused at check,
  `Error::Cardinality`, naming `:board/label*`. A command's claim, which
  the notation's `command` writes many with no star, is not refused; the
  same claim written out in full by a document is. A record a document
  means as one a subject (a view's markup, a concept's record) says no
  cardinality, and a view's head writes through `claim/one`.
- A deduction's head of a relation holding one value a subject, a
  concept's or a plain rule's as much as a view's, that shows a value its
  body leaves several of for one subject, a starred relation's, a
  formula's over such a value, or a blank subject's, is refused at check
  as `ShapeError::Undetermined`, naming the remedies these heads accept:
  a read electing by `(max ?x)` or `(min ?x)` where ?x is read; a
  concept electing so in its head, read in its place; a read of a
  relation holding one value a subject; or a row of a spread, in markup
  an element a row, `[:ul ... #{[:li ?x]}]`, and elsewhere `[... #{?x}]`.
  `(distinct ?x)`, `(count ?x)` and `(list ?x by: ?k)` are not accepted
  in a concept's, a rule's or a view's head, and the message does not
  name them. An `induce`'s head is not refused for it:
  it writes, and two writes of one cell in one commit are settled by the
  commit's election, the same on every replica.
- New: `Error::Unbuilt`, refusing at check a spelling the design records
  and this release does not build: a ranked sentinel in a concept's
  head, `([:draft :published] ?state)` (A2), and a layer elected by a
  variant of its own, `:in (max ?layer)`.
- A starred concept whose head holds a tree, `(concept (?b :board/chips*
  {:tag ?g :html [:span ?g]}) …)`, with no repeat inside, is a tree a
  match, read by `select`. No shape is kept for it, so it is not
  subscribed.
- A read of a relation holding one value a subject `:in ?layer` with
  nothing else binding the layer is refused at check,
  `Error::EveryLayer`, whatever order the premises are in: a read
  without a star is single-valued. Only a premise that produces the
  layer binds it: a fact read naming it elsewhere than as its layer, a
  formula's output from produced inputs, or an equality whose other side
  is produced. A read's own `:in`, a starred read's included, a type
  premise `(entity ?layer)`, an equality between two free layers, an
  `unless` and the head bind nothing. So `(?t :todo/tag* _ :in ?layer)
  (?t :todo/status ?s :in ?layer)` is refused: the engine would answer
  the status of every layer holding a tag, one row a layer.
- A `view` whose relation is starred is refused at check,
  `Error::StarredView`: a page is one tree a subject. A tree a subject
  holds several of is a concept or rule whose head holds it.
- `mount::Chain::order` is the holes each level's rows are ordered by,
  empty for rows that stand in the order of their identity. `Part` has
  `order` and `identity`.
- A handler field filled by an optional read, `:note ?note` over
  `(?item :grocery/note (option ?note))`, is sent left out where the row
  holds no note, so the command must declare it optional, `:note (option
  text)`. One declared required is refused at check as `Error::Unfilled`,
  naming the event, the command, the field and the variable, and nothing
  of the document is installed. A variable a required read binds too has
  a value in every row and fills a required field.
- A handler names a command a document declares: a send of any other
  is refused where the view is defined, after every claim is read. A
  view's handler is the event a page posts, which `HtmlMount` turns into
  the command when it fires; a fact written as a handler, `:onchange
  (?item :grocery/toggle {:item ?item})`, is refused. A refused
  handler's command is said at the handler as written.
- An element of a view that shows an optional read with no value in
  the row is left out, on the page and in what a select answers; only
  that element, never the row around it.
- A repeat's row is a value: `(... {:text ?it :done ?id})` keeps its
  record's fields in the order written. A repeat holds its row alone;
  one written with terms, `(... text: ?it)`, is refused as `Malformed`.
- `phase::compile` knows of no relation, so a shape's read of a concept
  holds many values there; `phase::compile_declared` compiles over the
  claims a `Relations` declares.
- New: `view::shape` (`Shaped`, `Shape`, `Part`, `ValueHost`,
  `ShapeError`), and `Layered`, what a level's query is made of
  (`Shaped::layered`), which `keyed_level_query` takes.
- Each variable of a shape's premises is of the part whose shown
  variables it is nearest, the outer where a part and a repeat inside it
  are as near, and a premise is read by the innermost part of its
  variables (`design/views/differential-subscriptions.md`, "How premises
  are given out"). A repeat's rows are told apart by its own variables,
  never a repeat's inside it. A repeat may join on a variable a row above
  it reads and does not show. Two repeats beside each other over the
  same rows each read the premises.
- A shape whose premises cannot be given out among its repeats is
  refused: a repeat no premise reads (`Unread`), a premise that joins
  the rows of two repeats beside each other (`Crossed`), and a variable
  a row shows that no premise of it or above it binds (`Unbound`).
- A shape nests to any depth: `Nested` is `One` or `Deep`, over the
  engine's new `dialog_query::query::Deep`, folds nested to a depth set
  at run time, which `dialog_repository::DeepSubscription` keeps.
- A shape whose subject is a variable read only inside a repeat is
  refused as `ShapeError::Unrooted`: a subject with no rows would have
  no value, where its value is there with an empty repeat. Read the
  subject outside the repeat too, `(?list :list/name _)`.
- A shape whose head's subject is a constant, `(rule (app:1 :app/page
  {:html …}) …)`, is kept and selected for that subject alone.
- A callee's variables put in a caller are renamed to names no author
  writes (`?title[call1]`), so a caller's `?title-call1` stays its own.
- `view::Places::shaped(&shaped, &policies)` gives the places of a
  shaped `{:html …}` value, so `HtmlMount` keeps it.
- New: `Shaped::said` writes an edit in the change notation, `(set
  [:lists (... l:1) :name] "To do")`, `(add …)`, `(remove …)`, `(move
  …)`, for tests, logs and a person.
- What a form means does not depend on where it is written: a select
  or a rule that reads a relation kept as a shape reads the shape when
  it is written before the shaped rule in the document, as after it.
  A document that keeps a relation as a shape after an earlier one kept
  a rule on the branch reading or writing it as stored is refused with
  `ShapeError::Stored`: a shape stores nothing, and that rule would
  read nothing.
- The prelude's `view` rule calls `syntax/view`, which puts the markup
  in the rule's head; the expansion step that does so is named `markup`
  and applies to every view.
- `view::Event` and `dialog_html::Binding` carry `prevent_default` and
  `stop_propagation`, which the page applier honours. `view::Event` is
  `#[non_exhaustive]`.
- `dialog_html::Command::text` is for reading: it refuses, as
  `SendError::Unwritable`, a send with no text that reads back as it (an
  entity value holding `(` or `;`). A host checks `Command::send`, the
  tree, with `dialog_notation::check_trees`, never the text read again,
  so typed text can never become another command or another form.
- `dialog_html::wire::nonce` writes a stream's nonce as text: a page
  holds a JSON number exactly only up to 2^53.
- `HtmlMount::element_of(binding)` gives the node of the element a
  binding is bound on.
- `HtmlMount::restore` sets a fired control again as the data draws it;
  the page applier applies the first `Set` of an element after its event
  was sent whole, focused or not, while the control still holds what it
  sent, so a control does not keep what was typed or ticked when the
  event changed nothing it shows, and what was typed after the event
  stays. The event is forgotten once its answer was applied: the page's
  `fire` gives back a promise that settles then. A select's `value` is
  set as an input's is.
- The page applier gives `connect(root, transport, said)`, a page kept
  from a host's stream that sends one request at a time, each from where
  the last answer left it: two events of one turn are never refused as
  behind, and a page is never drawn again for them.
- `HtmlMount` stands a repeat's rows in the order the mount places them
  (`Place`'s `before`), and a `Move` stands the row and the lists in it
  again where it goes.

Why: a select's value and a subscription's changes to it are one thing,
and the change is derived from the rule's shape, never by diffing two
values. A view drawn whole on every change loses focus and caret in what
a person is typing into, and a handler must read what was typed; the
maintainer decided the inline form on 2026-12-02. A view is sugar for a
rule so that one path, the shape, keeps every value that repeats, and a
view gains nothing a rule lacks.

#### Compatibility and migration

- No release stored a view: v0.5.0 had no `dialog-notation`, and a view
  keeps nothing of itself on a branch, so nothing migrates. A branch
  written by an unreleased build of the notation may hold a view's rules
  or `:dialog.view/rows` facts; this release neither reads nor rewrites
  them, and keeps the view from its source as a shape. An embedder has
  nothing to run.

### A commit declaring a layer no stack can build is refused

[#1025](https://github.com/dialog-db/dialog-db/pull/1025).

A write of `dialog.layer/type` that no stack can build is refused at
the commit with `CommitError::InvalidPlacement`. That covers a type this
release does not know, an alias, a layer named `active:` or under it, a
channel under `memory:`, `session:` or `active:`, and a durable layer
whose name is not `memory:<name>` with `<name>` a branch name. Before,
it committed. Then every later open of a stack on that branch failed on
it, so one bad declaration bricked the branch. The check is the one the
open makes.

What this changes for you:

- A transaction that declares such a layer fails at the commit, and
  nothing is written. Through a stack or a bare branch, the result is
  the same.
- What a rule derives is not refused: the rule may be one a peer wrote,
  and data a replica did not write never makes its commits fail. A
  rule's declaration of a layer no stack can build, or into a layer, is
  set aside as the rule fires and reported under `dialog.rule/set-aside`
  (the entry above). One that arrives already written is set aside by
  the stack that opens it (`Stack::set_aside`).
- A `dialog.layer/type` asserted into a layer other than the primary by
  the commit itself, through a stack, is refused with
  `InvalidPlacement`: a stack reads declarations from the primary and
  its session store alone, so one in a layer would take no effect. Its
  retraction is not refused, so one already there can be taken back.
  Nothing released stored this.
- So is a rule the commit installs whose head asserts
  `dialog.layer/type` into such a layer, with `InvalidPlacement`, and
  nothing is written: what it would derive would take no effect. Only
  a constant layer is refused, what is knowable from the rule alone. A
  head that names its layer by a variable the body binds is installed:
  a firing that lands the declaration in the
  primary declares the layer, and one that lands it in another layer is
  set aside and reported under `dialog.rule/set-aside`. One that names
  no layer, or `memory:`, writes into the primary. The same rule
  arriving from a peer is not refused, and what it derives lands as
  above.

Why: the commit is where the mistake can be refused without leaving
anything behind. What arrives already written is set aside instead
(the entry above).

### A rule names the durable memory layer of a typed name, `layer/memory`

[#1025](https://github.com/dialog-db/dialog-db/pull/1025).

`({:name ?name} layer/memory ?layer)` binds `?layer` to `memory:<name>`
where `?name` is a name a durable layer can have: one path segment of
letters, digits, `.`, `_` and `-`, not empty and not starting with `.`.
Any other name, `../x`, `a/b`, `my list`, or the empty one, which is
Base's, is no row.

What this changes for you:

- A rule can create a layer whose name a person typed; the layered todo
  notebook does.
- What a replica stores and syncs is unchanged.

Why: a durable layer must be named `memory:<name>`, so an entity
`entity/from` derives, `id:…`, cannot be one; and a rule that declared a
layer under a name the stack refuses left a notebook that does not open
again.

### A subscription to a ranked read keeps electing by rank

[#1025](https://github.com/dialog-db/dialog-db/pull/1025).

A subscription derives a touched entity again by restricting the read
to it. The restriction rebuilt the attribute read without its ranking,
so a ranked read (`claim/max`) elected the newest claim instead of the
greatest.

What this changes for you:

- A view or a subscription over a ranked read shows what a fresh read
  elects, after a change as before it.
- What a replica stores and syncs is unchanged.

Why: a subscription must answer what a read of the same query answers.

### The page applier sends a number that is not finite as `Unreadable`

[#1025](https://github.com/dialog-db/dialog-db/pull/1025).

`wire::APPLIER` sends `NaN` and the infinities read off an event as
`Unreadable`, as it does any other value it cannot send.

What this changes for you:

- A command field `wire::APPLIER` reads off an event is never `NaN` or
  infinite. A host refuses an `Unreadable` read as before. `BrowserHost`,
  which only tests use, still reads `NaN` as a number.
- What a replica stores and syncs is unchanged.

Why: JSON writes such a number as `null`, which is no `Datum`, so the
whole event was refused as malformed instead of the one field.

### `dialog-html` ships a page-side applier of the wire contract, `wire::APPLIER`

`dialog_html::wire::APPLIER` is a JavaScript module an embedder serves
to a page. `mount(root, fire)` returns an applier whose `apply(ops)`
applies a stream of `WireOp`s, as serde writes them in JSON, to `root`.
It calls `fire({binding, data})` with the `Fired` of each bound event. It
keeps the version 4 contract and nothing else. A stream of another
version is refused before any op is applied.

What this changes for you:

- A host drawing on `WireHost` no longer needs its own applier. Serve
  `APPLIER` (as `text/javascript`) and post each `Fired` back.
- What a replica stores and syncs is unchanged.

Why: an applier written by each embedder is where application logic
creeps into a page. One that implements exactly the documented contract
keeps the page generic.

### A concept head may elect a whole record by the greatest value of one field, `(max ?rank)`

[design/notation-integration.md, A3](./design/notation-integration.md#a3-maximum-field-in-a-concept-head).

A field of a concept head may be written `(max ?rank)`:
`(concept (?todo :todo/visible-title {:rank (max ?rank) :layer ?layer :title ?title}) …)`.
Each match of each definition of the concept is a candidate record for
its subject. The concept answers, for each subject, the whole record
whose field is greatest by Dialog's `max` ordering, across all the
concept's definitions. Records tied at the greatest value are left to
the ordinary cardinality-one election, so the most recently written
candidate wins. Retracting the winner's support reveals the next
candidate. A subject with no candidate has no answer. The concept is
single-valued without a `*`, and the caller need not bind the field.
The prelude expands the form into a deduction that keeps every candidate
and a read that elects among them, so nothing new is stored beyond what
those two write.

What this changes for you:

- `(max ?var)` in a concept head's record is accepted where it was
  refused as a record field that is not a variable.
- A head with two `max` fields is refused: ":rank and :at both elect by
  `max`". A `max` over anything but one variable is refused too.
- A read that elects its claim by a ranking now keeps the ranking when a
  rule's variables are renamed (`rename_premises`) or a blank is named in
  it. Before, the ranking was dropped and the read fell back to the
  ordinary election.
- What a replica stores and syncs is unchanged for documents that do not
  use `max`.

Why: a layered notebook shows each field of a row from the highest
visible layer that supplies it. That is an election by a rank read off
data, across a definition per source. A ranked sentinel (A2) fixes the
ranks in the head, so it cannot express this.

#### Compatibility and migration

- Nothing a replica holds is rewritten. A document using `(max ?rank)`
  installs as a deduction and a concept in encodings older releases
  read. An older release loads such rules, but it drops the ranking when
  it renames the read, so it answers with the ordinary election and not
  the greatest rank. Read a notebook that uses `max` with this release or
  later. An older release refuses the `(max ?rank)` source itself, because
  it never expands it. An embedder has nothing to run.
### A push refuses to publish a head above content no store holds

Pull request to come (branch `fix/push-closure-sole-remote`).

A push reads its novelty from the local store and takes a block it does
not hold for one held by reference. When the branch synced with one
remote only, everything held by reference was attributed to that remote
at no request. A block, blob or spilled value the replica minted and then
lost from its store was taken for one too: the push uploaded the nodes
above it and published a head that no replica could download. A push
now asks the target about each subtree root it could not enter, and
about each blob and spilled value it does not hold, whatever the number
of remotes, unless the sync base names the root. Content that no store
holds fails the push with `PushError::Unheld` before the head is
published. Any node it uploaded before finding the hole, which can
happen with two remotes, has everything below it on the remote, so the
remote never holds a node above a hole.

What this changes for you:

- New: `PushError::Unheld { branch, missing }`, with `missing` an
  `Unheld::Node`, `Unheld::Blob` or `Unheld::SpilledValue` naming the
  content. A push that published a head with a hole now returns it, and
  the remote keeps its head. `PushError` is not `#[non_exhaustive]`, so
  an exhaustive `match` on it needs an arm for the new variant: a
  breaking change to the Rust API.
- A push with more than one remote that finds content in no store
  returns `PushError::Unheld` too. Before, it returned
  `PushError::Tree` (a node or a spilled value) or `PushError::Blob`
  (`BlobError::NotFound`), with the same condition in the message.
- A push whose check that its head holds the remote's head reads a
  block of the head that neither this replica nor the remote serving the
  head holds returns `PushError::Unheld` naming it when no store holds
  it, as the upload would. Before, it returned `PushError::Unreachable`
  ("could not confirm that branch … holds the head of …"), though every
  remote had answered. A read that could not be made still returns
  `Unreachable`.
- New: `TreeDifference::source_names` in `dialog-search-tree`, whether
  the source tree names a block.
- Requests: a push from a replica that holds its head, and from one that
  adopted the remote's head and wrote on it, asks the remote nothing, as
  before. A push of a head held by reference to a branch it has no sync
  base with (a new branch on the same remote) asks one existence check
  per subtree root it holds by reference; it asked none before.
- A replica whose push is refused this way cannot push that head until
  it gets the content back; resetting to the remote's head drops the
  writes that referenced it.

Why: a block present on a store the protocol writes implies everything
it references is there, and the push never checked the premise it took
for it ("a replica stores what it mints"). Nothing stored or synced
changes.

### A scan of an edited tree reads the writes its indexes buffer

[#1033](https://github.com/dialog-db/dialog-db/pull/1033).

A tree persisted without `canonicalize` holds writes in the buffers of
its index nodes. `TransientTree::stream_range`, the scan of a tree
being edited, skipped the buffers of the indexes the edit had loaded: a
key written to a buffer and not yet flushed was missing from the scan,
a key retracted there still appeared, and an overwritten key showed its
stored value, while `get` and the scan of the persisted tree answered
correctly. The scan now merges the buffered writes over the stored
entries, as `HitchhikerTree::stream_range` does, in the same walk that
plans the scan. The pruning of both scans also treats the first child
of an index as open below, as the walker does, so a key under every
separator is not skipped.

What this changes for you:

- `TransientTree::stream_range` over a tree opened from buffered
  writes returns what `get` and `PersistentTree::stream_range` return.
  Before, it returned the stored entries alone.
- A scan (`TransientTree::stream_range` and `HitchhikerTree::stream_range`)
  of a tree whose leftmost separator is not empty, as a peer may
  store, now returns the keys stored below that
  separator. Before, it skipped them, while `get` and
  `PersistentTree::stream_range` found them.
- A scan of a tree with no buffered writes in range returns the same
  entries as before and does no merge: the stored stream is returned
  as it is when no buffered write falls in range. A scan of an edited
  tree (`TransientTree::stream_range`) also walks its spine once, for
  the plan and the buffered writes together.

Why: a buffered write is part of the tree's content, and a scan that
leaves it out disagrees with the reads of the same tree. Nothing stored
or synced changes.

### A read of a derived concept no longer plans the rules it builds as rules to store

[#1027](https://github.com/dialog-db/dialog-db/pull/1027).

Since #974, compiling a rule planned its stored spelling to refuse a
body a reader could not load. That plan also ran for the rules the
engine builds while it reads, such as the covering rule a read of a
derived concept builds on each resolution, which no body stores. It
now runs only for a rule a writer compiles.

What this changes for you:

- A read of a derived concept allocates and computes less: about 210
  fewer allocations for a read that resolves five rule bundles.
- A rule a commit stores is still refused when its stored spelling
  does not plan. Answers are the same.

Why: the plan guards what a body stores, and a rule built for a read
is never stored.

#### Compatibility and migration

- Nothing stored changes, and nothing is rewritten.

### A derived concept read with a field held to a value reads by that value

[#967](https://github.com/dialog-db/dialog-db/pull/967).

A rule whose body reads several attributes of one entity, such as
`item{title, price}` from `stock/title` and `stock/price`, was read
with every premise merged on the entity, even when the caller held one
field to a value. The premise holding the value was looked up by it,
but the other was read in entity order until it passed the match, so
the read cost about half the entities. Now a premise whose value the
caller holds drives the read and the others are looked up by entity,
as a read of a stored concept already did.

What this changes for you:

- A read of a derived concept with a field held to a value streams
  what the same read of a stored concept streams: 3 facts for one match
  among 1,000 entities, where it streamed about 750.
- A read with no field held still merges its premises, at the same
  cost as before.
- The answers are the same; only the work to find them changed.

Why: the choice between merging the premises and driving from one of
them weighed only stored attribute scans. A premise that reads a
concept has no range to estimate before it runs, so with nothing to
weigh the premises counted as balanced and merged.

#### Compatibility and migration

- Nothing stored changes, and nothing is rewritten. Replicas on either
  side of this change read and write the same data.

### A value prefix holding a zero byte finds the strings beginning with it

[#999](https://github.com/dialog-db/dialog-db/pull/999). A selector or query
constraining a string value by a prefix that holds a zero byte, such as
`A\0`, now returns the strings beginning with it. It used to return none
of them, and to return a string the prefix extends: over `A`, `A\0` and
`A\0b`, the prefix `A\0` found only `A`, and `A\0b` found nothing.

What this changes for you:

- `is_starting_with` with a prefix holding `\0` returns the strings that
  begin with it, and no others. A prefix without a zero byte returns what
  it did.
- Nothing stored changes, and no signature moves.

Why: a key holds a string with each zero byte escaped as `00 FF`, and the
scan bounded its range and matched each entry with the prefix's raw
bytes. The raw `A 00` sorts below the stored `A 00 FF`, so the strings
beginning with `A\0` lay above the range's upper edge, and `A 00` is the
whole encoding of `A`, so `A` matched.

### A value prefix on a named attribute finds every match

[#995](https://github.com/dialog-db/dialog-db/pull/995). A selector that
names an attribute and constrains the value by a string prefix, such as
`person/name` beginning with `Al`, now returns every value of that
attribute with the prefix. It used to miss the value equal to the prefix
and every value whose next byte sorts below the attribute's first: over
`Al`, `Alice` and `Alzbeta` it returned only `Alzbeta`.

What this changes for you:

- A query or a `Selector` with `the` set and `is_starting_with` returns
  rows it used to drop. A prefix with no attribute named was not affected.
- A subscription whose query reads an attribute of cardinality many with
  a `starts-with` on its value now emits a later write of a matching
  value. It used to skip a write of `Alice` or `Al` to `person/name`
  under the prefix `Al`, since the range it watched began past them.
- Nothing stored changes, and no signature moves.

Why: the scan's lower edge wrote the attribute after the prefix, which is
an unterminated fragment of the value, so the edge sorted above values it
should have included and the scan began past them. A subscription
watches the same range for changes, so it missed writes there too.

### The notation's `(:id …)` derives its entity as the engine's `entity/from` does

[#1024](https://github.com/dialog-db/dialog-db/pull/1024).

`(:id domain label: term …)` names the entity `entity/derive` makes of
the domain, as text, and the record of its parts, each value under its
parameter name, in one derivation. It was a chain: the domain and the
sorted parameter names as a seed, then each value in turn. Of the
domain `entity.from` it is now the engine's `entity/from` of the same
record (`dialog_query::formula::entity::record`), so the notation and
the engine have one derivation, and a command the host sends and a
rule that reads it name the same entity.

What this changes for you:

- An entity a document names with `(:id …)`, and the invocation of a
  command a notation rule sends, differ from the ones the chain gave.
- A rule that makes an entity with `(:id …)` has another body, and so
  another identity.

Why: the chain and `entity/from` named one record two ways, and the
chain let two records whose parts split the same words differently
name one entity, which `entity/from` was fixed not to (#989).

#### Compatibility and migration

- Nothing stored is rewritten. A fact written of an entity named by
  `(:id …)` before stays under that entity; a document applied again
  writes under the new one, and installs its rules that use `(:id …)`
  under their new identities beside the ones stored before. Retract
  those, or apply to a fresh branch.

### A layer declared on a live stack is built, and what a layer name stands for is in a subscription's demand cover

[#1004](https://github.com/dialog-db/dialog-db/pull/1004).

A stack built its layers once, when it opened. A layer declared after
that, by `Stack::declare`, by a dispatch, in the primary's session store,
through another handle or by a pull, was not built: a write naming it was
refused with `CommitError::UnboundLayer` until the stack was opened
again, and a subscription naming it never saw it. A declaration retracted
or replaced left the old layer standing. Now the stack resolves what each
layer name stands for again whenever one of the three places that declare
layers moved (the primary's tree, its session store, the stack's own
declarations), and builds what changed: a layer declared is built empty,
one undeclared is no longer held, and one whose type changed is both.
Each evaluation of a subscription through a stack records what decided
the names it read: the `dialog.layer/type` cell and pointer cells of a
layer it names, or the `dialog.layer/type` cell of every layer when it
names none, in the class of facts that invalidate the whole result. A
name that stands for no layer still reads empty, and is recorded all the
same, so its declaration arriving re-evaluates the read.

What this changes for you:

- A write into a layer declared after the stack opened succeeds where it
  was `CommitError::UnboundLayer`, from the next dispatch on (at once for
  `Stack::declare`). A write naming a layer nothing declares is still
  refused with `CommitError::UnboundLayer`, and writes nothing.
- A subscription naming a layer, naming none, or reading one through a
  variable picks up a layer declared after it was created.
- Retracting a layer's declaration drops the layer: its rows are
  retracted from subscriptions, a write into it is refused with
  `CommitError::UnboundLayer`, and `Stack::layers` no longer lists it.
  Before, the stack went on holding it until it was opened again.
- A declaration that changes a layer's type replaces the layer.
- A declaration that names a channel or durable layer under a name its
  type does not take still fails `OpenStack::perform`; declared on a live
  stack it is not built, and the name stands for no layer.
- What a replica stores and syncs is unchanged.

Why: a write into a layer that does not exist has nowhere to go, so it
is refused, and resolving the name is what tells the stack so. Reading a
name through the resolution makes the resolution a dependency of every
evaluation that names it, so a change to it re-evaluates the reads it
decided. A dispatch that declares nothing carries the resolution to the
head it publishes with no read; only a move of the primary by something
other than the stack's own dispatch reads the declarations again, one
range of the attribute index.

### A durable layer moved by another stack or another handle is observed

[#1004](https://github.com/dialog-db/dialog-db/pull/1004).

A stack used to re-read where the primary points a durable layer only
when it dispatched. A layer moved by another stack on the same branch
handle, or through another handle that the embedder then refreshed,
stayed unseen by the stack's polls and reads until its next dispatch.
That dispatch then scheduled no poll. Now a subscription records each
durable layer's pointer facts it read in its demand cover. They sit in
the cover's class for facts that decide what was read, the class rule
facts were already in. When a poll sees the head moved and the diff
touches a pointer, it re-reads the pointers and evaluates again. A
one-shot read through the stack reads the pointers at the primary head
it reads.

What this changes for you:

- The first poll after another writer moved a durable layer delivers its
  rows, and a direct read finds them before any dispatch.
- A dispatch that finds a pointer moved under it schedules a poll.
- A read through the stack never pairs a primary head with pointers
  read at an older head.
- What a replica stores and syncs is unchanged.

Why: the pointer decided what the evaluation read, so its change has to
invalidate the result, as a rule's does. A poll whose diff touches no
pointer pays nothing more than before. A read at the head the pointers
were read at pays a comparison of two trees.

### A dispatch that rewrites a durable layer's pointer leaves the stack reading the layer where it points

[#1001](https://github.com/dialog-db/dialog-db/pull/1001).

A durable layer, `memory:<name>`, stands where the primary's pointer facts
of it name. A dispatch through a stack that wrote those facts without
writing into the layer, as a sync's merge does, left the stack holding the
layer at its old revision while it recorded that it had read the new head:
reads and subscriptions through the stack went on seeing the old layer,
and the stack's next dispatch built on it, until something forced a fresh
read. A dispatch now reads back, from the tree it commits, where the
pointers it wrote leave each layer, and the stack holds the layer there.

What this changes for you:

- A read or a subscription through the stack after such a dispatch sees
  the layer where the primary now points it, and the stack's next write
  into the layer builds on that revision.
- `Stack::sync` no longer re-reads every durable layer after its merge
  dispatch: the dispatch reads back the layers it repointed.
- `dialog_corpus::Changes::writes_cell` tells whether a batch writes a
  given cell bound for the primary.
- Nothing in what a replica stores or syncs.

Why: the stack's record of the head it read the layers at was moved
forward for every layer, but the layers' revisions only for those the
dispatch wrote into, so the stack had no way to see it was stale. A
dispatch that writes no pointer fact pays one lookup of two cells per
durable layer and reads nothing; polls pay nothing.

### A selection, a view and a document's answers read through a stack, its layers included

[#1000](https://github.com/dialog-db/dialog-db/pull/1000)

The notation's live driver (`Live`) and `answer` read only the bare branch.
A document that wrote into a stack's layer could not read that layer back
with a `select`, and a selection or view kept live never saw it.
`Live::over(stack)` now keeps selections and views through the stack's
subscriptions and reads, and `answer` takes a stack as well as a branch.

What this changes for you:

- `dialog_notation::answer(&stack, …)` answers through the stack. A
  `select` that names a layer the stack holds reads that layer. Passing
  `&branch` works as before.
- `Live::over(stack)` keeps selections and views on a stack. A write
  into a layer they read is delivered, and a write into another layer
  is not. `Live::new(branch)` is unchanged.
- `Standing::poll` gives `None`, not the same answers again, when the
  only change since the last poll was a re-evaluation that found the
  rows it had.

Why: through the bare branch, a select or view naming a layer the
document had declared and written into answered nothing, and said
nothing about why.

### A query asks what a form expands to, `syntax/expand`

[#997](https://github.com/dialog-db/dialog-db/pull/997). The engine
declares a third formula whose code the notation supplies:
`syntax/expand`, a form as data in, what the rules about syntax of the
prelude expand it to out. It is the expand phase as a relation a query
asks, after `syntax/read`: a text in, its forms, and each form's
expansion, in one query.

What this changes for you:

- New: `(syntax/expand tree: ?t expanded: ?e said: ?r)`. `tree` is the
  form as data, as `syntax/read` gives it. Each tree gives one row:
  `expanded`, a list of the forms it expands to, each as data, the claim
  it declares beside its rule (a `concept` written in full) and then its
  core form, `(deduce {…})` or `(induce {…})`; and `said`, a list of what
  is refused of it, each a record of `code`, `message` and `path`.
- A refusal is a row, not a failure of the query: `expanded` is empty
  and `said` holds it, its `path` the way into the form to the part
  refused. A value that is no form is said to be one, code `read`. A
  form no rule of the prelude applies to and that is no core form, a
  `select` or a `query`, expands to nothing, with nothing said.
- It expands by the prelude alone. A rule about syntax a document
  defines is not read, so a form only such a rule expands gives nothing.
- New in `dialog_query::supplied`: the constant `EXPAND`, the trait
  `SyntaxExpand`, the premise `SyntaxExpandQuery`
  (`FormulaQuery::SyntaxExpand`) and `supply_expand` (hidden from the
  docs, as `supply_read` is). `dialog_notation::supplied::supply` now
  supplies it beside the reader and the analyzer.
- As `syntax/read`: a document asks it in a `select`, or a `query` a
  select asks; a rule holding it is refused (`TypeError::SuppliedInRule`,
  and `Error::Refused` in a document); asked where nothing is supplied it
  fails with `EvaluationError::Unsupplied`; a row that breaks its cells
  fails with `MistypedOutput`, `MissingOutput` or `UndeclaredOutput`.
  `syntax/expand` is a word of the notation: no concept or query may be
  declared under it.
- `FormulaQuery` has a new variant, so an exhaustive `match` outside the
  crate needs the arm.

Why: the maintainer, 2026-12-08, asked for the phases as formulas a
query can ask, in the family of `syntax/read`. Expansion by the prelude
is a function of the form alone, so its rows are what its input says
and nothing held in memory. Resolving needs the claims in force, which
are not facts on a branch yet, and is not offered until they are.

#### Compatibility and migration

- Nothing a replica stores or syncs changes. No rule may hold the
  formula, so none is stored; an older release does not know the name.

### The phases a query asks are `syntax/read` and `syntax/analyze`

[#997](https://github.com/dialog-db/dialog-db/pull/997). The engine's
formula `notation/read` is renamed `syntax/read`, and its resolver
`notation/analyze` is renamed `syntax/analyze`: the same cells, the
same rows, the notation's code behind them. With `syntax/expand`, every
phase a query can ask is named in one family. `syntax/analyze` is still
temporary: it analyzes against the definitions held in memory by the
analyzer given to `supply`, not the branch's.

What this changes for you:

- A premise asking them is `{"assert": "syntax/read", "where": {…}}`
  and `{"assert": "syntax/analyze", "where": {…}}`; a document writes
  `(syntax/read text: ?s at: ?n tree: ?t)`. The names `notation/read`
  and `notation/analyze` are no longer the engine's: a premise of
  either does not deserialize, and a document writing `notation/read`
  is refused with `Error::Refused`: it names no concept and no
  attribute.
- Renamed in `dialog_query::supplied`: the traits `NotationRead` and
  `NotationAnalyze` are `SyntaxRead` and `SyntaxAnalyze`, the premises
  `NotationReadQuery` and `NotationAnalyzeQuery` are `SyntaxReadQuery`
  and `SyntaxAnalyzeQuery`, `FormulaQuery::NotationRead` is
  `FormulaQuery::SyntaxRead` and `ResolverQuery::NotationAnalyze` is
  `ResolverQuery::SyntaxAnalyze`. The constants `READ` and `ANALYZE`
  keep their names and hold the new ones. `EvaluationError::Unsupplied`,
  `TypeError::SuppliedInRule` and the output errors name the new ones.
- `syntax/read` and `syntax/analyze` are words of the notation, as the
  old names were: no concept or query may be declared under them.

Why: the maintainer, 2026-12-08: "Should be syntax/read not
notation/read." The phases of the notation are relations over syntax a
query asks; `notation/analyze` followed, by the supervising session's
call on his behalf the same day, so that no phase keeps the old prefix.

#### Compatibility and migration

- Nothing a replica stores or syncs holds either old name, so nothing
  is rewritten and no alias is kept. Neither name was ever in a
  release. A rule holding either was refused when compiled
  (`TypeError::SuppliedInRule`) and a transaction writing one refused
  with `CommitError::InvalidRule`, so no stored rule names them; a
  query asking them, a premise query or a document's `query`, is asked
  with no rule and kept in memory, never written. Text a branch holds
  as data that spells `(notation/read …)`, a notebook cell's source, is
  data: applied again, it is refused as naming no concept, and is fixed
  by writing `syntax/read`.

### A deduced field of no declared type that may be missing is read back where it is absent

[#993](https://github.com/dialog-db/dialog-db/pull/993)

A concept read can include an optional field that declares no type
(`{"the": ..., "optional": true}` with no `as`). When stored rules derive
that field, the read now answers an entity with no value for it, with
the field absent. Before, it left the entity out.

What this changes for you:

- A concept premise or query over such a field returns rows it used to
  drop. A field with a declared type was not affected.

Why: the read of a derived optional field widens the field's type to
admit `Nothing`. With no type to widen, the slot was inferred to demand a
value, so the entity's absent row was dropped.

### A deduction's head may fold: a list ordered by position, or a count

[#992](https://github.com/dialog-db/dialog-db/pull/992).

The primitive forms spell a folded write: `(?list :list/rows (list
?row by: ?position))` lists the rows in the order of the positions they
are read at, and `(?list :list/size (count ?todo))` counts. A deduction
so written is stored as the engine's fold (the entry below) and shown
back as written.

What this changes for you:

- `(list ?x by: ?p)` and `(count ?x)` are accepted in a `deduce`'s
  `:assert`; a fold in an `induce` or a retraction is refused.
  `primitive::Term::Fold` has `by`, and `primitive::LIST` is new.
- `phase::expand_all` and `phase::Expanded` give every core form a form
  expands to; `phase::expand` refuses a form that expands to more than
  one.
- A rule about syntax may ask a formula over syntax among its
  premises, `(input syntax/view output)`.
- The notation spells the engine's `coalesce` constraint,
  `({:source ?a :fallback ?b} coalesce ?c)`.
- `dialog-query`: a `coalesce` whose source has no type no longer
  narrows the source to a present value. Before, a rule reading a
  relation as optional into an untyped variable and coalescing it
  turned the optional read into a required one, so an entity with no
  value yielded no row and the fallback never applied; now it yields
  the fallback.
- `dialog-query`: a subscription keeping a rule up to date no longer
  binds a change of one relation into the rule's keyed read of another
  (`Cannot assign variable` while the rule's rows were recomputed); a
  keyed read is woken only by a change of a relation in its domain.

Why: a list or a count is derived data, a deduction whose head folds
(step 6 of the stored definitions plan); nothing collects rows at read
time.

#### Compatibility and migration

- Nothing stored is rewritten. A deduction that folds is stored as the
  engine's fold, which a build from before the fold leaves inert as the
  entry below says. A form that folds nothing is unaffected.

### A stored deduction may fold a write's value: a count, or a list ordered by position

[#991](https://github.com/dialog-db/dialog-db/pull/991).

A write of a deductive rule may hold its value folded over the
matches of its group: `{"is": ?entry, "fold": {"apply": "count"}}`
holds how many matches bind `?entry`, and `{"is": ?title, "fold":
{"apply": "list", "by": ?position}}` the titles in the order of the
positions read beside them. The group is the write's entity and the
values of the head's other writes. Positions order as the values they
are (texts as texts, numbers as numbers); two values at one position
come in the order of their identities, and a value held at one
position twice is listed once. A group with no match has no fold: the
fact is not there, and it goes when the group's last match does. A
subscription reading the folded relation through its concept
maintains the group a change touches and no other.

What this changes for you:

- `rule::Write` has `fold: Option<rule::Fold>` (`Fold::count()`,
  `Fold::list(by)`), and `Write::folded`. A write that folds nothing
  is spelled, stored and identified as before.
- `reduce::Aggregator::List` is new, and `ReduceSpec` and
  `ReduceEntry` take `by`, the position a `list` orders by.
- `TypeError::WriteFold` refuses a fold no write can make: in an
  induction, in a retraction, a `list` with no position, a `count`
  with one, into a keyed collection's entry, an optional write, a
  variable layer, or a head whose writes are about more than one
  entity.
- `DeductiveRule::with_reduce` still refuses a `reduce` clause
  (`ReduceInOpenRule`): a rule folds through its writes.

Why: a view shows a list, and a list a view shows is derived data
like any other, so it is a deduction whose head folds
(`design/stored-definitions/plan.md`, step 6). A computed value no
longer competes with stored claims: a read tells deduced facts from
written ones.

#### Compatibility and migration

- Format 6 is unreleased (0.5.0 writes format 3), so the fold extends
  it in place and no format number moves. A rule with no fold keeps
  its body and its identity, byte for byte. A build of format 6 from
  before this change refuses a body holding a fold (`fold` is an
  unknown key of a write), so such a rule is inert there. Nothing
  stored is rewritten.

### A rule's cell holds a pattern, a retraction may take a whole cell, and a read may name a collection's key

[#990](https://github.com/dialog-db/dialog-db/pull/990).

An attribute premise's value, a formula's cell and a write's value may
each hold a pattern (a map or a list of patterns, with variables,
constants, typed and optional members and a rest), as an equality's
sides already could. A rule stores the pattern in the cell it was
written in, and reads back with it there: `(?x :app/item {:title ?t
..._})` is one premise, not a read of a variable and an `==` beside it.
A retraction whose value is a blank retracts every value its cell
holds. An attribute premise over a keyed collection names the key of
the entry it reads, a variable, a text or a blank, as a write into one
does. The engine runs each as it ran the premises an author wrote for
it before: a read of a variable with the equality beside it, an
optional read of the cell a retraction takes, a read of the
collection's domain with `dialog/attribute-parts` splitting the key off.
A rule that holds none of these compiles, stores and runs as it did.

What this changes for you:

- `Proposition::Shaped` is new (`proposition::shaped::{Shaped, Read,
  Selected, Cells}`): an attribute read whose `is` is a pattern or that
  names a `key`, or a formula one of whose cells holds a pattern. A read
  of a relation holding a term in every cell is still
  `Proposition::Attribute`. A `match` over `Proposition` needs an arm
  for it.
- `rule::Write::is` is a `Pattern` (it was a `Term<Any>`); a term is
  `Pattern::Term`. `Write::value` gives the term a compiled rule writes,
  and `Write::retracts_cell` says whether a retraction's value is a
  blank. `Write::new` takes anything that is a `Pattern`.
- An attribute premise's spelling takes `"key"` beside `of` and `is`,
  and then `the` is a collection as a write's attribute spells one,
  `{"domain": "todo.list", "keyed": "dictionary"}`; `is` and a formula's
  cell take a pattern under `match`.
- A write's `is` may be a pattern whose every variable the body binds;
  one holding a blank is refused (`TypeError::WriteTerm`), as is an
  assertion of a blank. A retraction of a blank of a collection's entry
  names the entry by a text key.
- A shaped premise under `unless` is refused when the rule or the query
  is made: it runs as two premises, and a negation is of one.
- `DeductiveRule::definition` and `InductiveRule::descriptor` show the
  premises and writes as written; `writes()` answers the writes the
  rule makes, each value a term.
- A typed blank in a pattern, `{"done": {"?": {"type": …boolean…}}}`,
  takes only a value of its type, as a typed variable does; it took
  any. A body variable used once is stored as a blank of its type, so
  this is the check a typed member used once makes.
- A retraction of a blank in a layer a variable names reads the cell in
  that layer; it read every layer.
- An inductive rule reading a collection by a text key is woken by a
  write of that entry; it was woken by a write of any entry.

Why: the notation's primitive forms put a record where a value stands,
retract a cell by `_` and read a collection's entry by its key, and a
form compiles to one rule member for member. The engine said each as
several premises, so a rule read back held members its author never
wrote.

#### Compatibility and migration

- Format 6 is unreleased (0.5.0 writes format 3), so these forms extend
  it in place, and no format number moves. Nothing stored is rewritten:
  a rule that holds no pattern in a cell, no blank retraction and no
  keyed read has the body and identity it had.
- A build of format 6 from before this change refuses a body holding
  one of the new forms rather than misreading it: it reads a cell as a
  term, and `{"match": ..}` is no term; it reads a read strictly, and
  refuses `key`; and it refuses a write of a blank. Such a rule is inert
  there.

### A rule derives an entity from a record with `entity/from`

[#989](https://github.com/dialog-db/dialog-db/pull/989).

A formula, `entity/from`, gives the entity a record names: `{"assert":
"entity/from", "where": {"of": <record>, "is": ?entity}}`. The record
is a map whose keys are text, usually a map pattern the rule builds
from what it bound, `{"relation": "demo/toggle", "payload": {"item":
?item}}`. The entity is `entity::derive` of the text `entity.from` and
the record itself (`dialog_query::formula::entity::record`): `id:`
followed by the base58 of the reference of the list of the two values'
references, where the record's reference is the one a stored value
has, a map from each key's reference to its value's. So one record
names one entity on every replica, whatever order its entries were
written in, and two records whose keys split the same words
differently (`{"a b": 1, "c": 2}` and `{"a": 1, "b c": 2}`) name two.

What this changes for you:

- New: `entity/from` (`dialog_query::formula::entity::FromRecord`, also
  `formula::EntityFromFormula`), with `entity::record` and
  `entity::derive`. It gives no row for an `of` that is not a map, is
  empty, or has a key that is not text.
- A rule that names an entity it did not read (a command's invocation,
  a record it creates) can state it as one premise instead of a chain
  of derivations.

Why: the notation derives a command's invocation entity from its
relation and payload. A stored rule has to say that derivation as a
premise the engine runs, so that a rule reads back as the form it was
compiled from.

#### Compatibility and migration

- Nothing stored is rewritten: no rule stored before uses `entity/from`.
  A rule body that does names a formula the previous release does not
  know, which it refuses, so such a rule is inert there.

### A primitive form's record, `_` retraction and keyed read are each one member of its rule

[#987](https://github.com/dialog-db/dialog-db/pull/987), on the engine's
patterns in cells ([#990](https://github.com/dialog-db/dialog-db/pull/990)).
A record in a fact's value, in what `entity/from` is given, or in a
value a rule writes, compiles to the pattern in that cell, as written:
each member's type, `(boolean ?done)` or `(entity _)`, is in the
pattern and takes only a value of that type. A constraint building a record only a
write holds, `(?view = [:li …])`, stays the constraint it was. A
retraction of `_` is a write of a blank, which retracts whatever the
cell holds. A fact of a keyed collection's entry, `{:the {:domain
:app.list.item :name ?k} …}`, is read in a rule's body by its key. A
`select` of a fact that asks `:deduced` reads it through the engine's
attribute premise. A stored rule shows back as the form it was compiled
from, but for the names of its variables (`tests/round_trip.rs`
compares the two whole).

What this changes for you:

- A rule's body holds no `==` beside a record, no optional read of a
  cell a retraction takes back, and keeps a record-building constraint;
  its entity differs from the one it had.
- A typed member of a record a rule reads, `{:done (boolean ?done)}`,
  passes over a record whose member is of another type; the type was
  dropped and it matched.
- A record in a fact pattern is open by default: `{:title ?t}` takes a
  stored record holding more than `:title`, `{:title ?t ... _}` means
  the same, and `{:title ?t ... ?rest}` binds the rest. A record `==`
  compares with, one a rule builds, writes or gives `entity/from` is
  closed, and a write of `... _` is refused as `Error::Refused`. A
  stored rule shows an open record back with `... _`.
- A retraction of a variable no premise binds, `:retract #{(?item
  :grocery/done ?gone)}`, is refused as `Error::Refused`, naming `_`; it
  retracted whatever the cell holds, as `_` now does.
- A rule reading a keyed collection's entries by key compiles; it was
  refused as `Error::Unsupported`.
- `(select (_ claim/many {… :deduced true}))` reads only what a rule
  deduced, `false` only what was written, a variable both; it was
  refused as `Error::Unsupported`.
- New: `phase::engine::stated`, the facts a form with no fact premise
  writes, shown back from the statements it compiles to.

Why: a primitive form and the rule it compiles to say the same members.

#### Compatibility and migration

- Nothing stored is rewritten. A document applied again installs these
  rules under their new entities beside the ones stored before; retract
  those, or apply to a fresh branch. The rules are format 6 bodies
  holding the forms #990 adds, which an earlier build refuses, so they
  are inert there.

### A rule's fact premise is the engine's attribute premise, and asks `:deduced`

[#987](https://github.com/dialog-db/dialog-db/pull/987). A fact in a
primitive form's `:when` or `:unless`, `(layer claim/one {:the … :of …
:is … :deduced …})`, compiles to one attribute premise of its relation,
cardinality, layer, entity and value, where it compiled to a read of a
concept of one field. A command's invocation is derived by the engine's
`entity/from` (#989), one premise, where it was a chain of
derivations. A stored rule reads back as the form it was compiled from,
member for member (`phase::engine::shown`).

What this changes for you:

- A read written with `:deduced true` reads only what a rule deduced,
  `:deduced false` only what was written, and `:deduced ?d` both,
  binding which each is. Without it, both are read, as before. It was
  refused as `Error::Unsupported`.
- A read of the control layer names it (`in: control:`) as any other
  layer; it read every layer before.
- A rule's entity differs from the one it had: its body changed.
- New: `phase::engine::written` and `phase::engine::shown`, and
  `phase::The::form` is public.

Why: a primitive form and the rule it compiles to say the same members,
so that what a replica stores reads back as what was written.

#### Compatibility and migration

- Nothing stored is rewritten. A document applied again installs its
  rules under their new entities beside the ones stored before; retract
  those, or apply to a fresh branch. A command's invocation is the
  entity the engine's `entity/from` derives from its record, which the
  notation works out by the same function (pinned by
  `it_derives_one_entity_in_the_notation_and_the_engine`). The previous
  release does not know `entity/from` or `deduced`, so these rules are
  inert there.

### A primitive `deduce` or `induce` is one engine rule, its facts the rule's writes

Pull request: the draft joining the notation and the engine, stacked on
`feat/notation-macros`. A primitive form compiles to one Dialog-DB rule
in body format 6: every fact it asserts and retracts is a write of that
rule, each about its own entity, over the form's premises. A write lands in the layer its fact names: `:active`, the
layer the stack has selected, for a claim with no `:in`, `:control` for
a command.

What this changes for you:

- A toggle that retracts the value it reads and asserts the other is
  one stored rule (one `dialog.rule/source`), and a rule that writes two
  entities from one match is one rule. The todo list installs three
  engine rules, and the grocery list three.
- A rule's entity differs from the one the split made, and a rule that
  writes a claim of no layer names `in: active:`; a rule of the older
  spelling, which ties a constant in its head with an equality among its
  premises, is not the same entity as its agreed spelling.
- A head written `(option ?x)` is an optional write: the rule's other
  writes are made where `?x` has no value. A retraction of a value no
  premise binds retracts whatever the cell holds, so the rule's other
  writes do not wait on it.
- `phase::compile` no longer gives `Step::Transient` beside a rule that
  sends a command: the write names the control layer.

Why: the engine's rule is a body and a set of writes (#978), so the
split that copied a body per fact is no longer needed, and the layer a
fact names is where it lands.

#### Compatibility and migration

- Nothing stored is rewritten. A document applied again installs its
  rules under their new entities; the rules the split stored stay
  installed beside them, and keep firing, until retracted (`(retract
  rule:…)`). Retract the earlier rules, or apply to a fresh branch. The previous release reads no format 6 body, so these
  rules are inert there.

### A command is declared with `command`, sent by its name and payload, and received as a fact of its invocation

Pull request: the draft joining the notation and the engine, stacked on
`feat/notation-macros`. A command is declared `(command (:grocery/toggle
{:item entity}) {:the :demo.grocery/toggle})`, a written form of the
prelude that expands to an ordinary claim, `(claim (entity
:grocery/toggle {:item entity}) {:the :demo.grocery/toggle :cardinality
:many :in :control})`. A send, `(:grocery/toggle {:item ?item})`, is
written in a rule's conclusion, a handler or as data, and the expansion
writes it as the fact of its invocation, `(?invocation :grocery/toggle
{:item ?item})`, beside the derivation of that entity from the relation
and the payload, `({:relation :grocery/toggle :payload {:item ?item}}
entity/from ?invocation)`: the same command with the same payload is the
same invocation. A rule receives a command as any fact,
`(?invocation :grocery/toggle {:item ?item})` or `(_ :grocery/toggle
{…})`, and may work under the invocation it binds. The spelling lives in
the expansion alone: resolving, compiling and running see ordinary
claims, facts and formulas.

What this changes for you:

- A claim written with no subject, `(claim (:todo/create {…}) …)`, is
  refused; write `(command (:todo/create {…}) {:the …})`.
- A send where a rule reads, `(:todo/complete {:todo ?todo})` in `:when`
  or in `(unless …)`, is refused as `Error::Subjectless`, whose message
  shows the receive spelling; write `(_ :todo/complete {:todo ?todo})`.
  So is a relation whose claims have a subject written with none,
  `(:todo/title "x")`.
- A rule that wants the invocation writes the derivation and the fact
  itself, `(assert* [(?task :demo/ping {:n ?n}) (?task :demo/note "…")]
  … ({:relation :demo/ping :payload {:n ?n}} entity/from ?task))`, and
  may write more facts of it.
- A command's fact written under an entity named in full is an ordinary
  write; `Error::Forged` is a handler whose entity is not the one its
  payload derives.
- A payload may name any member, `:the`, `:is` and `:of` among them. A
  payload's member named as a type word, `(:chat/say {:text "hi"})`, is
  the member `:text` wherever a template puts it, never the keyed
  collection's key type the bare word is, `{text entity}`.
- A relation is named by a keyword; one named by a variable is refused.
  A command claimed after the rule that reads it works.
- A keyword key holding `/` or `.`, `{:todo/create …}` in a dictionary
  or in what `entity/from` derives from, is refused as
  `Error::Unsupported`.
- The variable a send's invocation is bound to is named apart,
  `?invocation[0]`, in the core and primitive forms printed.
- A rule about syntax's struct pattern, `(?op {... ?fields})`, takes a
  call's `of:` part beside named ones, as the reader reads `{:of …}`.
- `phase::invocation` is the one derivation of an invocation's entity.

Why: the maintainer decided commands on 2026-12-06
(`design/stored-definitions/journal.md`, "the check-in after the first
night", Commands): asking and the invocation work happens under are the
two ends of a channel, and the invocation's entity is derived from what
it says. The written spelling of commands may still move, and kept in
one place, the expansion, it moves without touching anything below it;
a command is an ordinary claim, received as any fact, with no kind of
subject of its own.

#### Compatibility and migration

- Nothing stored is rewritten. A command is on the control layer and is
  not kept, so no invocation is stored, and v0.5.0 had no notation, so
  no release stored a rule that sends one.

### The written forms of the agreed spelling are rules about syntax written in the notation

Pull request: the draft stacked on `feat/notation-pages`. Expanding a
written form, `assert`, `retract`, `assert*`, `retract*`, `deduce`,
`deduce*`, `concept`, `view`, `rule`, a fact on its own, `(unless …)`
and `!=`, is done by the rules about syntax of a prelude written in the
notation (`rust/dialog-notation/src/phase/prelude.clj`), each a `deduce`
whose premise is `(expand pattern)` and whose conclusion is `(syntax
template)`, applied one a step. A document may write rules of its own in
the same spelling, and they expand through the same steps. A fact of
several relations is read as one fact a relation before any rule
applies.

What this changes for you:

- `phase::Expansion::step` is `rule`: the name of the rule about syntax
  that applied. A concept of a relation written in full gives `(all
  (claim …) (deduce …))` as its form; `Expansion::forms` gives the two.
- New: `phase::Rules` (`prelude`, `of`, `define`, `expand_once`,
  `steps`, `expand`, `declared`), `phase::Rule`, `phase::steps`,
  `phase::read::facts`, and the short `deduce` and `deduce*` forms.
- In a rule about syntax, a pattern's `... {?key ?value}` takes the
  attributes after a head, each a keyword and its value, and a
  template's map gives them back as keys; `(:fact ?f)` and
  `(:relation ?r)` test what a part is; `(refusal ?part "why")` refuses
  a form at a part. `refusal` is one of the notation's own words.
- Refusals that moved from expanding to resolving, said at the same
  part: a part after a head that is neither an attribute nor a premise
  (`is no fact, formula or constraint`), a fact whose last relation has
  no value (`is no fact of one relation`), and a head of `assert*` or
  `retract*` that is no fact (`is no fact`).
- In `:unless`, the members `!=` makes come after those of `(unless …)`,
  not in the order the premises were written.
- The older spelling's `concept` rules no longer take a head whose name
  is a variable or a keyword: such a head is the agreed spelling's.

Why: the design defines the written forms as macros over the two core
forms (`guide/src/definitions.md`, "Expanding"); they were a Rust step.

#### Compatibility and migration

- Nothing a replica stores or syncs changes: every core form expanding
  gives is the one it gave before, and so is every rule compiled from
  it.

### A rule may read one field that may be missing, and a read names fewer members than a record holds

Pull request: the draft stacked on `feat/notation-views-2`. A rule may
read one field that may be missing on its own, `(?t :todo/due (option
?due))`: it is Dialog-DB's optional attribute read. A read of a record
names the members it asks for, and a member that may be missing is left
out where it is absent.

What this changes for you:

- `(select (?t :todo/card {:title ?x}))` answers each row with the
  members asked, where the record holds more. A member asked `(option
  ?d)` binds where the record holds it.
- A query whose row has a column that may be missing beside required
  ones answers the row, its record holding the column as a member that
  may be missing.
- A send whose payload is one variable bound to a record, and a send
  with an `(option ?x)` member, are sent, the absent member left out of
  the payload.
- `(str "/todos/" ?todo)` in markup is the text of its parts.

Why: the haiku todo list's card reads a due date that a todo may not
have (`design/relations/haiku/guide.md`, "Pages").

#### Compatibility and migration

- Nothing stored is rewritten.

### The agreed spelling writes a handler in markup as a send, and a query counts, gathers and answers a member that may be missing

Pull request: the draft stacked on `feat/notation-commands`. In markup a
rule builds as a value, a handler is a send,
`[:li [:input {:onchange (:grocery/toggle {:item ?item})}] ?name]`: it
resolves through its claim to the write, `(:control claim/many {:the
:demo.grocery/toggle :of ?invocation :is {:item ?item}})`, with the
derivation of its entity in `:when`, and the uses record it at its place
in the markup. Dialog-DB holds no fact inside a value, so such markup
keeps a handler as the record of its write, `{:in :control :claim :many
:the :demo.grocery/toggle :of id:… :is {:item item:1}}`
(`phase::handler`), and `phase::handler::send` turns one taken from
markup back into the send. A view's handler is the event a page posts
(the entry on shapes above). Queries in the agreed spelling count, `(?n
count ?todo)`, gather, `(distinct ?tags)`, and answer a member that may
be missing; a page reads its path's captures with `(?site :site/param
{:todo ?t})`.

What this changes for you:

- New: `phase::handler` (`data`, `fact`, `encoded`, `handlers`, `send`);
  `phase::Use::inside`, the place in markup a handler's use produced,
  printed after the set and the member, `[:when 1 2 1 1 :onchange]`.
- A deduce or induce whose `:when` binds a variable with `(?v =
  [record or list])`, written in a head and nowhere else, concludes the
  value built in place of the variable.
- `(?count count ?todo)` in a query is asked, a group with nothing
  counted giving 0.
- A fact of `dialog.site.param/*` may be written by an application
  (`dialog-corpus`).

Why: handlers and pages were parts of the design the notation could
not say in the agreed spelling (`guide/src/definitions.md`, "What Bob
wrote", and the warts, "a handler is a fact inside a value").

### The notation's agreed spelling goes through the designed phases: read, expand, resolve, compile

Pull request: the draft stacked on `feat/notation-forms`. The agreed
spelling goes through the phases of `guide/src/definitions.md`, each a public
function in `dialog_notation::phase` whose output is a form that prints
and reads back: `read` (the comment above a form as its
`:description`), `expand` and `expand_once` (to `deduce` or `induce` in
short names), `resolve` (to the primitive form,
`(layer claim/one {:the … :of … :is …})`, and the uses), and `compile`
(to Dialog-DB's rules).

What this changes for you:

- `(deduce {…})` and `(induce {…})` are the notation's own words, and a
  document may write a rule in primitive form: it compiles to the rules
  the written form it stands for does. A document can no longer define
  a rule about syntax named `deduce` or `induce`.
- A claim is its name and its signature: two claims of one name and
  different value types are both kept, and a use resolves to the one its
  terms fit. A use that fits several is refused as `Error::Several`, one
  that fits none as the new `Error::Unfitting`. A claim declared twice
  with one signature is one claim.
- Every attribute's `:the` is `domain/name` with a dotted domain; a
  collection claim's names the domain its entries are kept in.
- A concept's record is one value, `(?item :grocery/item {…})` read as
  one composite under the claim's attribute. A concept of a short name
  derives into the claim declared for it; a concept whose head writes
  its relation in full, `:demo.grocery/item`, expands to that claim and
  a `deduce`; any other is refused. A rule that derives may build a
  record in its head.
- `:name` after a head is kept out of the rule and given by
  `phase::compile` (`Compiled::name`); `:description` after a head is
  what the comment above it says.
- A record member may be `(option …)` in a claim, a read and a head; a
  head written `(option ?x)` writes when `?x` has a value.
- `{:text entity}` is a record with the member `text`; `{text entity}`
  a dictionary keyed by text.
- A type check standing alone, `(:text ?x)`, is given to Dialog-DB in
  the spelling it reads.

Why: the maintainer agreed the phases and the primitive forms
(`design/stored-definitions/journal.md`, 2026-12-05 and 2026-12-06), and
the notation is to be those phases, not another route to the same rules.

### The notation writes rules, formulas, concepts, queries and keyed collections in the fact spelling, and keeps a command's record whole

Step 10 of `design/stored-definitions/plan.md`: the haiku todo list
(`rust/dialog-notation/tests/fixtures/haiku-todo.clj`) reads and runs as
far as the engine allows. A claim whose value is a record keeps each
fact's record as one composite value under the claim's attribute, so two
commands issued in one commit each keep their record whole.

What this changes for you:

- A record value of a claim is one composite value under `:the`, not an
  attribute a member: `(:invoke! :todo/create {:title "x"})` is the fact
  `app.todo/create` of `:invoke!` holding `{:title "x"}`. A read names
  the members it wants and matches a record holding more; a variable
  binds the record whole.
- `(assert* [head…] premise…)` and `(retract* [head…] premise…)`: several
  heads over one body, a rule each. `retract` with premises is a rule.
- Formulas `(input name output)`: one input bare, `(?d boolean/not ?f)`,
  several as a record, `({:of ?a :with ?b} math/sum ?c)`; Dialog-DB's
  math, text and boolean formulas by name; `({:k ?v} entity/from ?e)`.
  Constraints `(?a = ?b)`, `(?a != ?b)`, `(?a < ?b)`, `<=`, `>`, `>=`.
  In the older spelling, `(:boolean/not ?d is: ?f)` and the other
  formulas by name compile too.
- `(concept (?s :rel {:m ?m …}) premise…)` and `(query (?s :rel {…})
  premise…)` (or `(?s :rel ?v)`), read back as `(?s :rel {:m v})`.
- A keyed collection, `{text entity}` or `{keyword any}`, is an entry a
  key in the domain its claim names (`app.list.item/a`).
- A rule's head may build a record from what its premises bind.

Why: a record kept as an attribute a member made a command of more than
one member unusable: two in one commit crossed their members.

#### Compatibility and migration

- Nothing a release stored is rewritten: v0.5.0 had no notation, and a
  command's facts, on `:control`, are not kept.

### The notation reads a fact as `(subject :relation value)` and declares a relation with `claim`

Step 9 of `design/stored-definitions/plan.md`. A `claim` declares a
qualified relation, its short name applied to its value's type, the
shape of a `command`'s head: `(claim (:grocery/done boolean) {:the
:demo.grocery/done :cardinality :one})`, with `:in` for a layer and a
record value type `(:todo/card {:title text :due (option text)})`. The
older head, `(claim (entity :grocery/done boolean) {…})`, is still read
and means the same; a claim is shown in the new one. A claim names a
short relation: one named in full, `(claim (:demo.grocery/done boolean)
{…})`, is refused, the attribute being what `:the` says. A fact written
with the short name is read or written as a fact of the claim's
attribute, with its type, cardinality and layer.

What this changes for you:

- `claim` is a form. A fact `(?item :grocery/done false)` stands in a
  premise, in a head, inside `assert` or on its own (asserted as data).
  A fact of several relations, `(?t :todo/title ?x :todo/status :todo)`,
  is one fact a relation; as a head it is a rule a relation.
- A record value is one composite value under the claim's attribute
  (the entry above). A read names the members it wants; a write
  names every member not typed `(option …)`. `(option ?x)` reads a value
  that may be missing.
- `(assert head premise…)` whose head is in the agreed spelling is a rule,
  as the haiku guide has it. In the older spelling it stays a write made
  once.
- A relation no claim declares is refused with the new
  `Error::Undeclared`, at the relation as written.
- The older spelling, `(domain/name of: … is: … as: … cardinality: …)`,
  reads as before.

Why: the agreed notation (`design/relations/haiku/guide.md`) writes every
fact this way and declares relations with `claim`.

### A rule about syntax takes sets apart and builds them, matches a key left out, and tests what a part is

The maintainer's decision of 2026-12-04 ("We need sets"), so that the
core form `(do {:effect #{…} :when #{…} …})` and the forms over it,
`assert*`, `retract*`, `deduce` and `deduce*`, can be defined by rules
about syntax over the primitive `rule` (`rust/dialog-notation/tests/core_form.rs`).

What this changes for you:

- A set in a pattern matches a set: each member pattern takes a member
  of its own, in any order, and `#{... ?r}` takes every member, none
  included. `#{?p ?q}` used to bind both variables to the first member
  and lose the second without saying so; it now binds two members.
- A set in a template is filled as a run, `#{?a ... ?r}`, and is the set
  of what it is filled with, each member once, in the order of the
  members' encoding, which is the order a stored set is kept in.
- A key a map leaves out, or a named part a call leaves out, matches a
  set or a vector that is a rest alone, `:when #{... ?w}` or
  `:when [... ?w]`, as the empty one. One definition covers
  `(do {:effect …})` and `(do {:effect … :when …})`.
- `... ?rest` among a map's entries takes the entries the pattern does
  not name, and a template's map or call is given them back. A pattern
  written as a call of one struct, `(do {:effect ?e ... ?rest})`,
  matches the call the reader makes of `(do {:effect … :when …})`, and
  a template that fills a call of one struct of field names makes that
  call. A key a template fills with a keyword, `{?k ?v}`, is the key the
  keyword is written as.
- A template's run may splice more than one rest:
  `(all ... (assert ?a) ... (retract ?r))`.
- A rule about syntax may test what a part is beside `(expand …)`:
  `(:keyword ?k)`, `(:application ?a)`, `(:vector ?v)`, `(:set ?s)`,
  `(:map ?m)` and `(:variable ?x)`, as it tests `(:name ?x)`.
- A macro's name may end with one `*`, `assert*`. A concept's, a
  command's and a query's name still may not.

Why: the core form and its sugar need sets of effects and premises,
keys that may be left out or carried through, keyword pairs peeled off
by what they are, and starred variants of the notation's own words.

Nothing a replica stores changes: a set was already kept in the order
of its members' encoding, so a definition's entity is the same for a
set written in any order, before and after; and a macro is not stored,
so a name ending with `*` reaches no replica.

### A query has one body, and a later definition of its signature supersedes it

`design/macros/definitions-on-the-branch.md`, section 10 ("What is
stored", "The signature is computed in one place") and section 14; the
maintainer's decision of 2026-12-02. A `(query …)` is one definition,
kept under its signature: its name, its parameter names and its head's constants,
taken after its body's equalities are closed into its head, so
`display: ?d … (== ?d is: :tui)` has the signature of `display: :tui`.
Definitions of one name and other signatures, `display: :ui` and
`display: :tui`, are two queries, side by side; a later definition of
the same signature supersedes the earlier.

What this changes for you:

- A second `(query …)` of a name and the same signature replaces the
  first. In one document the
  later form is the query, and the earlier one gets a warning saying it
  is superseded and is not answered; a later document's definition
  replaces an earlier document's silently.
- A call, asked or in a query's body, is answered by the one definition
  its labels and constants fit. One that fits several, because it leaves
  the constant that tells them apart a variable, `_` or out, is refused
  when it is asked as `Error::Several(call, heads, what to write)`. A
  call in a body that leaves that constant to a
  parameter of its own query is kept, and is answered once the ask gives
  the parameter a constant. The ask's constants are put into every query
  it reaches, call by call, and each call is resolved by what its own
  path gave it.
- A call that writes `display: :tui` where one definition's head holds
  `:tui` and another's a variable fits both and is refused as
  `Error::Several`; no definition wins for being more specific.
- A call that fits none of several definitions of a name is
  `Error::Unknown`.
- A comparison of what a call binds, `(?k > "a")` or `(?k != "a")`
  beside `(?c :chat/entry {:key ?k})`, is checked of each row the call
  joins by Dialog-DB's own constraint (`LessThan::holds`,
  `Equality::holds` and the rest, new in `dialog-query`); Dialog-DB
  refused it when asked, its premises binding nothing it compares. A
  check of an answer that is no scalar, bytes or a list, is refused when
  asked, and a formula computed from what only a call binds is refused
  when the query is defined, each saying which and why.
- New: `Signature::constants` (each head constant by its parameter name,
  the entity's under `syntax::OF`), `Signature::fits(call)`,
  `definition::signed(form)`, which gives a definition closed over its
  equalities and its signature, and `Definition::signature`. A signature
  with no constants keeps its entity.

Why: a definition will be bound on the branch under its name and
signature, one definition to a binding, and a binding of the same name
and signature supersedes the earlier one ("it should be more like last
write wins"), and the signature has to be taken of the form the
definition's entity is made from, so that two spellings of one head
constant bind one key. A concept, by contrast, may have several
definitions, each a source of its one record a subject (A1, the entry on
shapes above).

#### Compatibility and migration

- Nothing a replica stores changes: queries are not stored, no rule's
  identity moves, and a concept's signature and its `name:` entity are
  as they were. Where rows of several definitions are wanted together,
  derive them with rules, which may have several bodies, and read them
  from one query.

### A concept or a query is one definition, under one entity, whatever its spelling

`design/macros/definitions-on-the-branch.md`, section 10, piece 1, and
section 14. `dialog_notation::definition::Definition::of(form)` gives a
`(concept …)` or `(query …)` form its kind and a `definition:<hash>`
entity made of its canonical form: its own name, its head's labels and
its variables' names left out, its lines or conditions taken as a set,
a map's entries in any order, its description dropped, and its
equalities closed into its head as the rule or query compiled from it
is. Nothing is stored under the entity yet.

What this changes for you:

- New: `dialog_notation::definition::{Definition, Kind, canonical}`.
- New in `dialog-query`: `rule::canonical::{labelling, Atom}`, the
  labelling that names a rule's variables apart from their spelling,
  over a caller's own atoms. Among slots of one atom under one key it
  orders their colours by colour, not by their names; a rule's atoms
  never repeat a key, so no rule's identity changes.
- A query whose body ties a head parameter to a constant, directly or
  through a chain of `==`, has the entity of the query that writes the
  constant in its head. One whose chain ties two constants is refused
  as `Error::Refused`, naming both.
- A map whose keys are variables, `{?a 1 ?b 2}`, has one entity in
  either order of its entries.

Why: a definition will be stored under its entity and bound under a
name, so two spellings of one definition have to be one entity, and the
entity has to agree with the rule the definition compiles to.

#### Compatibility and migration

- Nothing is stored under a definition's entity yet, and no stored
  rule's identity changes: a rule's atoms never hold two slots under one
  key, and the captured-release migration tests pass unchanged.

### A stored rule is retracted by its entity

`design/macros/definitions-on-the-branch.md`, section 10, piece 0. A
rule installed on a branch could not be taken off it from a document.
`(retract rule:<hash>)` now retracts the rule stored under that entity:
every `dialog.rule/*` fact it is stored as (its `source` body, its
`conclusion` or `induces`, and its `reads`, `derives` or `on` index
rows), each as stored. The spelling is provisional.

What this changes for you:

- A deductive rule retracted derives nothing, and an inductive one fires
  no more, from the next commit, and on a branch that pulls the
  retraction. What an inductive rule wrote stays.
- A rule whose body is stored in an earlier format is retracted whole.
  Retracting the rule through the engine, which encodes it again, leaves
  such a body behind.
- An entity no rule is stored under is refused as the new
  `ApplyError::NotARule`, and nothing of the document is written.
- A form's report says `Did::Uninstalled(entity)`.
- `Step::Unrule(Entity)` is a new step.

Why: a rule left by a superseded definition keeps concluding until it is
retracted, so a rule has to be retractable by the entity it is stored
under.

### A definition's equalities close into its head

The maintainer's decision of 2026-12-02. A head parameter that the body
ties to a constant, `(== ?display is: :tui)`, `(== :tui is: ?display)`,
or through a chain of variables, `(== ?d1 is: :tui) (== ?d2 is: ?d1)
(== ?display is: ?d2)`, is that constant in the head, as if written
`display: :tui`. Variables of the body tied to one another are one. So a
rule or a query written any of these ways is one definition, of one
signature and one rule identity.

What this changes for you:

- The spellings above install one rule, where they installed one each.
- A head parameter tied to two different constants is refused, naming
  both and the variables between them: the definition would hold of
  nothing.
- A constant tied to a variable that a line or a read types as another
  kind of value (`"three"` for a size `as: :integer`) is refused.
- Nothing is tied through a formula, a comparison, `!=`, or an equality
  under `unless`; a variable only an optional field binds is never tied.
- A rule written by hand in the engine's descriptor form is not closed
  (gaps row 64).

Why: two spellings of one definition were two rules, and with a
definition superseding another of its signature, the spelling decided
which one stood.

#### Compatibility and migration

- A rule an earlier release stored from a spelling with a body equality
  has another identity than the closed rule this release writes for it:
  rewritten from its text, it installs as a new rule beside the old one,
  which stays until it is retracted. Nothing stored is rewritten.

### A page is given an event's binding, not its command, and the mount builds the command

[#909](https://github.com/dialog-db/dialog-db/pull/909), argued in
`design/views/event-bindings.md`. A page used to be given each event
whole: the command, its fields and the row's values. A literal was
printed as text and an absent value written as `""`, and nothing tied a
post to an element still drawn. The page is now given a `Binding`: an
id the mount issued and what to read off the event. When the event
fires, the page gives back a `Fired`, and the mount builds the command.

What this changes for you:

- `HtmlNode::Element.events` is `Vec<dialog_html::Binding>` (`kind`,
  `binding`, `reads`, `prevent_default`, `stop_propagation`). A `Read` is one of the closed set: `Target(p)`,
  `Current(p)`, `Key`, `Time`, `Submitter`, `Control(name)`,
  `Detail(steps)`.
- `HtmlMount::fired(&Fired) -> Result<Command, Refused>` builds a
  `Command`:
  - a row value as it is now;
  - a literal as its `Value` (a number stays a number, an entity an
    entity);
  - what the page read as a `Field::Read(Datum)`;
  - a field whose row value is absent left out.
- A binding's id stays the same across a `Set`, so a command is built
  from the row as it is when the event lands. It ends with its element.
  An ended id is refused as `Refused::Stale`, one never issued as
  `Refused::Unknown`, and reads that don't match the binding as
  `Refused::Shape`.
- `BrowserHost::new(root, wake)` takes a `wake` called when an event
  fires.
  `BrowserHost` listens itself; `take_fired()` hands out what fired, for
  `HtmlMount::fired`, as a page's `Fired` over a wire is.
- `wire::VERSION` is 3.

Why: over a wire, a page given the command and the row's values is
trusted to send them back unaltered. Given only an id and what to read,
it can say nothing the binding did not ask, and only of an element still
drawn.

#### Compatibility and migration

- A page applier of version 2 refuses a version 3 stream whole, by the
  version check: an embedder updates its applier with this release.
  Nothing a replica stores changes.

### An event field reads only what a page gives of the event

[#909](https://github.com/dialog-db/dialog-db/pull/909), argued in
`design/views/event-bindings.md`. A path in a handler's field,
`.detail.notebook`, reads the event the page gives. What it reads is posted back as a command's field, and may be written
and synced. So `.view.localStorage.token` (the page's window) or
`.target.ownerDocument.cookie` let a shared view's author post what each
viewer's page holds. A path is now one of a closed set, checked when the
view is defined.

What this changes for you:

- A field reads `.target.value`, `.currentTarget.value`,
  `.target.checked`, `.currentTarget.checked`, `.key`, `.timeStamp`,
  `.submitter.value`, `.currentTarget.elements.<name>.value`, or
  `.detail` and any path under it. Any other path is refused as
  `Error::Refused`, naming the path and the set.
- `.currentTarget.dataset.<name>` is refused with what to write instead.
  Where the view wrote `data-<name>`, say the row's variable it wrote
  there. Where the element sets it, have the element carry the value in
  its event's `detail`.
- A bare `.`, the event itself, is refused.

Why: the fields an event posts are the page's word, and a view's author
is not the person whose page reads them. A read that leaves the event
reaches what that person's page holds.

### A query keeps the row an optional field is absent from

A variable only optional fields bind is a column a row may have absent. A query's head may say one: the row is answered with that term left out, as a select of the concept leaves an absent field out. A view leaves out the element that shows such a field where it is absent (the entry on shapes above).

What this changes for you:

- A query's `is` shapes read the variables they say, so a variable only a shape shows is not refused as bound once.
- A query whose head says a variable only optional fields bind is answered, the row kept. A stored rule's head saying one is refused, and so is a row keyed by one, naming the field.
- A query is optional in a parameter where any of its definitions binds it only optionally, and a call of it reads that parameter as an optional field, worked out from every definition when asked. New: `Selection::optional`.
- A call that says a value, a constant or a variable it has bound, of a parameter the callee answers absent is not answered by that row, as a read of the field is not. Only `_` or a variable not yet bound takes the absent value.
- In a report row, an optional column is a field beside the row's record, not a member of it.
- An answer that would hold a variable no row binds, and no optional field leaves out, is refused, `Error::Refused`. No query is known to reach it.
- Nothing stored changes.

Why: an optional field is present or absent, and dropping or refusing the row of an absent one is the wrong answer (an embedder's library views read eleven such fields).

### A concept's field may be optional, `optional: true` on its line

A line says `optional: true` to make its field optional, as the engine has it since #932 (the maintainer's decision of 2026-12-01): binding an optional field to a variable means present or absent. It lowers to `"optional": true` on the concept's field, so the concept has the identity the engine gives the same JSON descriptor.

What this changes for you:

- New: `optional: true` on a concept's line, and `Line::optional`. Anything else after `optional:` is refused; a required field says nothing.
- A write may leave an optional field out, and nothing is written for it. A required field left out is refused as before.
- A read may leave an optional field out without `...`: it is the read that does not say the field.
- A select reports an entity without the field, the field left out of its row: `(xyz.account account:bob label: "x" name: "bob")`.
- An absent variable read again does what the engine does with it: it equals only another absent, so two optional fields bound to one variable hold where both are absent or both are equal; a required field read into it, or `(== ?r is: v)`, never holds; `(!= ?r is: v)` always holds.
- Refused, in the author's terms: a variable the author wrote that only an optional field binds and nothing else reads (it tests nothing, and the engine drops it); and a head, of a rule or a query, that says a variable only optional fields bind (the engine refuses that rule with `RequiredHeadFromOptional`, naming the rule's identity).
- Nothing stored changes.

Why: a concept with an optional field could be written in JSON and not in the notation, so the notation could not name that concept.

### A number type may be sized, `as: :float64`

A type word names the engine's sized number types: `:natural8` to `:natural128`, `:integer8` to `:integer128`, `:float32` and `:float64`, written wherever a type is (`as:`, `(:float64 ?x)`). Each lowers to the type's entity, `float:64`, so an attribute declared `as: :float64` is the attribute the engine reads from `{"as": "float:64"}`, with the same identity. A number written under a sized type is read as its base type, and the engine fits it to the size or refuses it.

What this changes for you:

- New: the twelve sized type words. A size the engine has no type for, `:float16`, is refused as not a type, and the refusal lists the sizes.
- `:natural`, `:integer` and `:float` are unchanged: the engine's unsized types, `natural:` and so on.
- A refusal that names a value's type names a sized one by its word, `float64`.
- Nothing stored changes: an attribute declared with a sized word has the identity the same JSON descriptor already had.

Why: a definition written in JSON could declare a sized attribute and one written in the notation could not, so the two could not name the same attribute.

### A call may be written as one struct, `(todo {:of ?t :state :done})`

The maintainer's decision of 2026-12-01. A call whose one part is a struct of field names reads as the call it says: `(todo {:of ?t :state :done})` is `(todo ?t state: :done)`, one tree and one stored value. `:of` is the entity, and every other field name a parameter name. The struct form is only for input: the document printer writes the call, and a refusal inside the struct is said where it was written there.

What this changes for you:

- A lone struct of field names as a call's part is no longer that part: `(expand {:note ?n})` is `(expand note: ?n)`. A struct beside another part, `(f ?t {:k 1})`, a map whose keys are not all field names (`(distinct {?k ?v})`, `(f {"N1" 1})`), a set, and a struct with a `...` stay the part they are.
- A field name said twice is refused as a parameter name said twice, `Error::Refused`.
- New: `Note::restated`, set on a call written as a struct, which the document printer lays out anew as the call.
- Nothing stored changes.

Why: the call is sugar for the struct, as the reader's docs have said since 2026-11-11; now either spelling means the one tree.

### A label is what edn calls a keyword; a parameter name names a part of a call

The maintainer's vocabulary of 2026-12-01: `:done` is a label (an entity), the `state:` of a call is a parameter name, and the `:title` of `{:title "x"}` a field name. The notation's docs and messages say so, and its public names follow.

What this changes for you:

- Renamed, with no alias, so a caller fails to compile rather than mean something else: `Form::Keyword` is `Form::Label`, `Part::Labelled` is `Part::Named`, `Form::label()` is `Form::field_name()`, `Form::labelled()` is `Form::named()`, `Syntax::keyword()` is `Syntax::as_label()`, `Line.label` and `Key.label` are `parameter_name`, and `Slot::Term { label, .. }` is `Slot::Term { name, .. }`.
- Messages say "parameter name" where they said "label", and "label" where they said "keyword". A test that matches a message's words may need the new ones.
- Nothing a document writes or a replica stores changes.

Why: one word for each thing, and the word edn readers know for `:x` is not the one the notation used for `k:`.

### A set is written as edn writes one, `#{1 2}`

The maintainer's decision of 2026-12-01: "adopt set spelling from edn instead of our cute one". A set is `#{1 2}` and the empty set `#{}`, read and printed so by the reader, a tree's and a value's printer and the document printer. `#{` opens a set and nothing else does with a `#`.

What this changes for you:

- `{: 1 : 2}` is `#{1 2}` and `{:}` is `#{}`. The old spelling, a map with no names, is refused by the reader (`Error::Read`), naming the new one. It is not read beside it.
- A `#` anywhere else is refused (`Error::Read`), saying only `#{…}` is read: edn's other dispatches (`#_` discard, tagged elements such as `#inst`), `#(`, `#"`, `#[`, a `#` apart from its brace, and a word beginning with `#`. A `#` inside text is text, as before.
- Answers that hold a set print it `#{…}`, and the empty set `#{}`.
- Nothing stored changes: a set is the same value, however it is spelled.

Why: one spelling a reader of edn knows, and the empty label that spelled a set's keys is gone from the notation.

### A key that is not text is refused, in a rule and at commit

A rule that binds a keyed collection's key to a value of no text type, an integer from a line `as: :integer`, concluded nothing and said nothing; an assert of one was already refused. Such a rule is now refused when it is defined, where its premises give the key's type, and a key a fact gives as a value of no text type at commit, where the rule left its type open, fails the commit.

What this changes for you:

- A deducing rule, `(rule (list/item ?l key: ?at item: ?i) (list/indexed ?l at: ?at item: ?i))` with `at` an integer, and the same head under `assert`, are refused as `Error::Refused`, naming `?at`, the collection and the type. Dialog-DB refuses it as `TypeError::HeadField` on the key's operand, `item/key`.
- An inductive rule whose key's type is open fails the commit that binds it to a number, `CommitError::Induction`, naming the head field and the value; nothing of that commit is written. It was skipped.

Why: a key is the name half of the attribute an entry is written under, and a number names none; a rule that can conclude nothing is a mistake to say, not to keep silently.

### A collection's key is a field of the concept's head

A keyed collection's key is an ordinary labelled field of the concept's head, made the key by the variable in its line's attribute name: `(concept (notebook/blocks ?n key: ?k block: ?b) (xyz.example.notebook/?k of: ?n is: ?b as: :entity cardinality: :one by: :position))`. The maintainer's decision of 2026-12-01; notes in `design/macros/design-row-identity.md`. A variant that tells rows of one entity apart is written as a key, so two rules for one entity under two keys are two rows, never crossed.

What this changes for you:

- The entry form in a concept's head, `block: {?k ?b}`, is refused; write `key: ?k block: ?b`. Reads, asserts and retracts name the key as a field: `(assert (notebook/blocks notebook:1 key: "N1" block: block:a))`.
- A key is text, `"N1"` or `"tui"`. A keyword where a key goes, `key: :N1`, is refused naming the field; a keyword is an entity value.
- New: `Error::Unkeyed(form, label)`, a write of a keyed concept that binds no key.
- A concept's keyed lines share one key and are read together at it; two different keys in one concept stay refused. A line with no key is one value of the entity, beside each of its rows.
- The whole of a keyed collection is collected by naming its read in a shape: `(is ?o {:blocks (distinct {?k ?b} (notebook/blocks ?n key: ?k block: ?b))})` is a map of key to block, `{}` for none; `(distinct ?b (…))` is the set. Dialog-DB folds it. The old in-read `(notebook/blocks ?n block: (distinct ?blocks))` leaves the key out and is refused, pointing at the named read.
- A head term, or the entity, that only a collecting read names is a parameter the ask gives: the query is defined, and asked without it is refused naming it.
- The crate builds without its `repository` feature with no warnings.

Why: the key is part of what a keyed collection's row is, and written as a field it is read, written, threaded and collected as every other field is.

### A view is read under its renderer's policy; the HTML lists live in `dialog-html`

[Design note](design/views/facets.md). A view's tags and attributes are
data. The renderer says which names it accepts, through a policy the
analyzer is given. The HTML lists the notation applies to every view
(the elements made, the shapes that reach script) are the HTML
renderer's policy, in `dialog-html`. The maintainer: "I would imagine
renderrer chooses what to accept and what to reject".

**What an embedder that renders HTML writes:**

```rust
let analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
```

Without it, every view is refused where it is defined, with
`Error::Unchecked("ui")`:

    a `ui` view is read only under its renderer's policy, and the analyzer was given none
    for `ui`: give it the renderer's, `Analyzer::new()?.with_policies(dialog_html::policies())`

What this changes for you:

- **`Analyzer::new()` reads views under no policy.** A view is refused
  as `Error::Unchecked`, never accepted unchecked.
  `Analyzer::with_policies` gives it the renderer's.
- **A view is read under the page's policy, `ui`.** `Places::displays`
  says which displays a shape's templates were read under, and
  `HtmlMount::new` refuses places any of whose templates was read under
  another policy than `ui`: a page draws only what its own policy read.
- **New in the notation:**
  - `view::policy::{Policy, Policies, UI}`;
  - `view::attribute`;
  - `view::template(tree, display, &Policies)`, a template read under a
    display's policy.
- **New in `dialog-html`:** `dialog_html::{Html, policies}`.

Why: a page and a terminal draw different elements, and only the
renderer knows which of its names a row's values could abuse. The
notation keeps no HTML.

### A renderer turns a view's per-level changes into edits, and finds where each lands

[Plan](design/views/plan.md), step 4. A shape's changes arrive per
chain and level. The mount layer turns them into edits addressed by
key path, and `Places` says where in the markup each chain's levels
and each row's holes stand. Both are renderer-neutral, so every
applier reads the same mapping.

What this changes for you:

- `dialog_notation::view::mount::Mount` applies a frame of
  `LevelBatch`es and `LevelSnapshot`s and gives back `Edit`s (`Insert`,
  `Set`, `Move`, `Remove`). A frame that does not apply is refused
  whole, with a `MountError`.
- `dialog_notation::view::places::Places::shaped(&shaped, &policies)`
  gives the chains `Mount::new` takes. It also gives each `(ChainId,
  level)`'s `Repeat`: its slot in the enclosing row, the markup of one
  row, and where each `Hole` lands. A shape it cannot place is a
  `PlaceError`.
- A row moved out of a row removed in the same frame is moved before
  that row is removed.
- The `markup` feature, which needs no repository, makes the checked
  template tree public (`Element`, `Node`, `Attribute`, `Piece`,
  `Event`, `Input`, `view::template`) along with `view::places`.
  `repository` and `inspect` imply it.

Why: a renderer for HTML and one for a terminal should not each work
out, separately, where a row of a view stands.

### A page applies a view's changes through the `dialog-html` crate

[#909](https://github.com/dialog-db/dialog-db/pull/909).
[Design note](design/views.md). The HTML applier is a crate of its own,
`dialog-html`. It takes from `dialog-notation` only the mount layer's
edits, a view's `Places` and the checked template tree (its `markup`
feature). Nothing in the notation depends on it, and `dialog-notation`
depends on no `js-sys`, `wasm-bindgen` or `web-sys`.

What this changes for you:

- **`dialog_html::HtmlMount`** applies the mount layer's `Edit`s to an
  `HtmlHost`, `BrowserHost` in Wasm. `HtmlMount::new` takes the view's
  `Places`, and refuses places not read under the `ui` policy alone.
  `apply` takes `&[Edit]`. It draws each row from its repeat's markup
  and places it where that repeat stands in the row above it, in key
  order; a move places the node the host already holds.
  - A value written after a URL attribute's fixed start is
    percent-encoded as one component: `["/" ?p]` with `?p` the text
    `/evil.example/x` is `/%2Fevil.example%2Fx`, never another origin,
    and a `?` or `#` in a value starts no query or fragment.
- **A view kept in a worker and drawn on a page**: with the `wire`
  feature, `dialog_html::wire::WireHost` is an `HtmlHost` whose nodes are
  numbers and whose operations are `WireOp`s (`Begin`, `Create`, `Set`,
  `Place`, `Remove`), serializable with serde, for a page's applier to
  apply as the contract in `dialog_html::wire` says. A stream begins with
  its contract's version, `wire::VERSION`, which an applier refuses when
  it keeps another; a `Remove` names every id under the node, for the
  page to forget.
- **A view drawn once** is `Live::once(&subscription, &policies, env)`,
  its places and the first frame of its chains, given to
  `dialog_html::render(places, frame)`, which writes it as escaped HTML
  text through `HtmlMount` and a `StringHost`: the policy and the URL
  encoding a page gets. Nothing is laid on the branch, and nothing of it
  stands after.
- **An attribute a variable writes whole stands as its value says**:
  `true` present with no value, as `:draft true` is; `false`, or no
  value, not there, so `:checked ?done` with `?done` false is not
  checked. An attribute is boolean by its value, not its name, but for
  an `aria-` or `data-` attribute, which reads the text: a boolean is
  written into one as `true` or `false` (`aria-pressed="false"` is a
  toggle that is off), and only no value leaves it out.
  - `HtmlNode::Element`'s `attributes` is `Vec<(String, Option<String>)>`:
    `None` is an attribute not there.
- **A Set removes only an attribute the view says is not there.** The
  view's attribute names are its template's, the same at every Set; one
  given no value is removed, and one the element or the page set on
  itself (a custom element's `class`) is theirs and stays.
- **On the wire an attribute not there crosses as `null`**, left out by
  a `Create` and removed by a `Set`, and an applier sets the `checked`
  and `selected` properties as `BrowserHost` does.
- **A void element is written with no end tag** by `StringHost`
  (`render`): `<br>`, not `<br></br>`, which a page parses as two. A
  void element written holding something, `[:br "x"]`, is refused where
  the view is defined.
- **An edit of a node the page took out is refused**, as
  `HtmlError::Detached`: an element that replaced what it held moved the
  mount's nodes out of the page, and the edit would go to a node no one
  sees. `BrowserHost` says it; it repairs nothing.
- **Errors are `dialog_html::HtmlError`**, not text: a missing or
  duplicate row, an unknown chain or repeat, a view read under another
  policy (`Unchecked`), the page refusing an operation (`Dom`), a host
  asked what it cannot do (`Host`). `HtmlHost`'s methods return it.
- **A `value` the view sets reaches what an input or a text area
  shows**, its `checked` whether an input is ticked, there or not, and
  its `selected` whether an option is chosen, through the property as
  well as the attribute, unless the control (or an option's select) has
  the focus: what someone is typing stays until they leave it.
- **An attribute's name is taken by its shape** (`Html`'s policy):
  lowercase letters and digits joined by single hyphens; not a handler,
  a first segment starting `on` or a later segment `on` itself
  (`onclick`, Datastar's `data-on-click`, htmx's `data-hx-on`), where
  `data-online` is taken; a hyphenated name only `data-…`, `aria-…` or
  `accept-charset`. `hx-get`, `x-data`, `x-init`, `v-bind`, `ng-click`,
  `hx-on--click`, an uppercase or namespaced name are refused as
  `Error::Unsafe`, whatever the value. A library that reads `data-…`
  names as code (htmx's `data-hx-…`) is the page's to not load: no
  name list can tell.
- **`BrowserHost`** moves a node with `moveBefore` where the page has
  it, so the node keeps its state as far as the page does. Elsewhere it
  takes the node out and puts it back. On either path it gives back
  what the move lost of what a person was doing inside the node:
  - the focus, on any focusable element;
  - a focused text field's selection;
  - a focused `<textarea>`'s scroll;
  - the selection in a focused `contenteditable`, by its two ends.

  Chromium 144 loses a field's selection through `moveBefore`, and
  Chrome 158 a `contenteditable`'s. An unfocused field's selection and
  an IME composition in progress are not given back.
  `BrowserHost::without_move_before` takes the second path on any page.
- **`dialog_notation::view::text`** (with `markup`) is a value as a
  view shows it.

Why: a renderer keeps its nodes, and the state they hold, when a view
changes. A second renderer, a terminal's, takes the same mount layer
without HTML.

### A description keeps its comment lines as written, the marker and one space taken off

What the comment lines right above a form say is its description, kept as rustdoc keeps a `///` comment. Each line's `;` marker and at most one space after it are taken off, and the rest is kept exactly, further indentation included, so a bulleted list or an indented code block survives. The lines are joined by line breaks, an empty comment line is an empty line, and empty lines at the ends of the block are dropped. The text is Markdown where it is shown. The maintainer's decision of 2026-11-30.

What this changes for you:

- A line written with two or more spaces after its `;` keeps all but one of them, where every leading space was taken off before. A description holding indentation, or a code block, now holds it.
- An empty comment line between two lines is an empty line in the description, where it was dropped before.
- A rule's, a concept's and a line's descriptions are made alike.

Why: a doc comment is prose with structure, which joining or trimming at storage destroys; a description is a claim of its own and no part of what identifies a rule or a concept.

### A document's read says what it left out, and a write is applied with what its read gave

A rule a branch holds that a read reaches and does not take part, one that does not compile here or one program analysis sets aside, used to be dropped from what the notation said: a write read fewer rows than the document says and wrote fewer statements with no word. Now the read says so (`design/macros/design-partial-writes.md`; the maintainer's decision of 2026-11-26, "Write partial and report").

What this changes for you:

- `store::Read::read` returns `store::Rows { rows, left_out }` in place of the rows alone.
- New: `LeftOut` (also `store::LeftOut`), `Rule { rule, concludes, reason }` or `Other(text)`, the notation's own record of what was left out, converted from the repository's report.
- New: `Did::LeftOut(Vec<LeftOut>)`, after a write's `Did::Read`. The write is applied with the rows its read gave; it is not refused. `DocumentReport::diagnostics` holds a warning for it.
- New: `FormAnswer::left_out`, each rule once per form, and `Answers::diagnostics`.
- New: `Diagnostic::left_out`, and `Diagnostic::left_out(..)` to make one: a warning at the form, saying the relation the rule concludes as the author wrote it, never its `on:` index. `Applied::diagnostics` gathers the checked document's diagnostics with these.
- A document with a refusal still applies nothing, whatever its reads would have left out.
- `Did`, `Diagnostic` and `FormAnswer` are not `non_exhaustive`: a `match` over `Did` with no wildcard arm needs the new arm, and a struct literal of either struct needs the new field.
- Not yet: a standing select or view (`Live::standing`, `Live::watch`) says nothing of what its subscriptions left out; the engine's subscriptions report nothing yet.

Why: a write that writes less than its document says, silently, is a wrong answer nobody can see.

### The notation reads through `Read`, which a branch, a stack and both transactions implement

A step toward the notation naming no branch (`design/macros/design-boundary.md`): what a document reads, its queries' rows, a write's premises read through what is staged, and a select's or a view's one-shot answer, now goes through one trait, `dialog_notation::store::Read`. It is implemented for `Branch`, `Stack`, `Transaction<&Branch>` and `StackTransaction<&Branch>`, and `Stage` no longer reads.

What this changes for you:

- New: `dialog_notation::store::Read<E>`, `read(query, rules, env)`, the rows of `query` with each of `rules` laid over that read alone. It returns a boxed future (`dialog_capability::Pending`), `Send` on native, so `stage` and `answer` can run inside a spawned task.
- Removed: `Stage::query`. A transaction's read of what it stages is `Read::read` on the transaction. `stage` now asks `T: Stage + Read<E>`, which both transactions are.
- What a document answers and writes does not change.

Why: the notation is to reach storage only through traits the repository implements, so that the repository may depend on the notation and the notation need not depend on the repository.

### A quoted form is the form as data, and `[ ]` is the only list

[#773](https://github.com/dialog-db/dialog-db/pull/773). Where a value
stands, `'(todo ?t title: "x")` is the form as data: the value
`syntax/read` gives as the tree of that text, equal to it by content.
It was the list of what the parentheses held.

What this changes for you:

- `'(1 2 3)` is the form applying `1` to `2 3`, no longer the list
  `[1 2 3]`, and the two do not match each other. Write every list
  `[ ]`.
- A variable in a quoted form is a literal, matched as the form holds it:
  `'(todo ?t)` is not `'(todo ?u)`, and a pattern does not bind it.
- `'(a ?x)` with a label, `'(a then: ?x)`, which was refused as a list
  with a label, is a form.
- A quote of more than one form is refused with `Error::Refused`.

Why: the maintainer, 2026-11-26: both quotes as a Lisp user expects them,
and `[ ]` the only spelling of a list (`design/macros/design-quote.md`).

### The notation supplies its reader to `syntax/read`, and a document asks it in a `select`

[#773](https://github.com/dialog-db/dialog-db/pull/773). The engine declares
`syntax/read` and `syntax/analyze` (#900); the notation now supplies
their code. `dialog_notation::supplied::supply(env, analyzer)` holds, in the
environment queries run in, the crate's reader, and an analyzer over the
definitions `analyzer` holds now.

What this changes for you:

- `syntax/read` of a text answers a row a form the parser reads: `at`,
  `tree` (the form as data) and its range, a line and a character from
  zero, the character in UTF-16 units, as an editor speaking LSP counts it.
- A document asks it in a `select`, or a `query` a select asks:
  `(syntax/read text: ?s at: ?n start-line: ?l)`. A select kept standing
  answers again as the texts change. A rule, a view's included, and a
  write's premises holding it are refused with `Error::Refused`, saying
  it is asked in a `select` alone.
- `syntax/analyze` answers what the notation says of a document's forms,
  read together, a row a thing said, `at` naming the form. It is
  temporary: it analyzes against the definitions the analyzer given to
  `supply` held, in memory, not the branch's, and reads nothing through
  the engine's `Facts`. A document asking it is refused with
  `Error::Unsupported`: nothing a document writes can build its `forms`.
- `syntax/read` and `syntax/analyze` are words of the notation: no
  concept or query may be declared under them.

Why: a notebook cell reads its own text and what is said of it with an
ordinary `select`, the maintainer's requirement (2026-11-26), with the
names and cells the engine's.

### A rule concluding a keyed entry binds its key as it binds its fields

[#773](https://github.com/dialog-db/dialog-db/pull/773). A rule whose head
writes an entry of a keyed collection, `(notebook/blocks ?n key: ?k block: ?b)`
over a line `(xyz.example.notebook/?k of: ?n is: ?b as: :entity cardinality: :one
by: :position)`, or
a value in a layer a variable names, `in: ?l`, bound the key's operand,
`block/key`, or the layer's, `v/in`, with an equality premise,
`(== ?block/key ?k)`. It now names the variable after the operand, as a
head's entity and fields already were, and holds no equality.

What this changes for you:

- Such a rule's body has one premise fewer, and its identity changes. A
  rule written two ways that differ only in that variable's name is one
  rule.
- A head's layer variable that no premise binds is refused by the
  notation, `Error::Refused`, naming the variable. Before, the
  equality's refusal by Dialog-DB stood in for it; without it, Dialog-DB
  would take the layer as the primary.
- A head's key that no premise binds is refused naming the variable as
  written, `?k`, not the operand.

Why: a rule of one meaning should be one rule, whichever spelling wrote
it. An embedder binds the operand directly; by its tally of its notebook's
seventeen rules (2026-11-26), seven differed from the notation's by this
equality.

#### Compatibility and migration

- A rule an earlier build of the notation installed for such a head keeps
  its old identity on a replica. Applying the same text with this build
  installs the new rule beside it; both conclude the same rows. Nothing
  is rewritten. Retract the old rule's facts to drop it.

### A line names any layer: `in: :session`, and `in: ?layer`

[#773](https://github.com/dialog-db/dialog-db/pull/773). `in:` on a line
takes any layer a stack declares, by its keyword, and a variable. A
write `in: :session` lands in that layer and not in the primary. A read
`in: ?layer` binds `?layer` to the layer each row is in: `:memory` for
the primary, `:session` for the stack's own. A read of a relation
holding one value a subject reads in the one layer another premise
binds; with nothing else binding it, it is refused, `Error::EveryLayer`
(the entry on shapes above). The layer is compiled into the
attribute's descriptor, `"in"`, as the engine reads it.

What this changes for you:

- `in: :session`, or a layer a schema declares, is accepted on a
  concept's line as on a premise's or a write's.
- `in: ?layer` on a write is refused with `Error::Refused`, naming the
  variable, when nothing the write reads binds it: a write with no
  premise, a write whose premises do not read it, a rule likewise.
- A layer written as anything but a keyword or a variable, `in: "draft"`,
  is refused, saying a layer is one of the two.
- A derived attribute is concluded and read on the default layer only;
  `in:` on one is refused (the entry on derived attributes below).
- `primitive::IN` names the layer's wrapper, and
  `primitive::Field::layer` is a `Term` (the layer's entity, or a
  variable). `Line::layer` keeps a keyword's name and gives a variable
  as written, `?layer`.

Why: the maintainer, reviewing #773, expected a line to name any layer
and a variable to name one. The engine reads and writes layers by a
descriptor's `in` (`design/macros/journal.md`, 2026-11-26).

### A write at the top level reads its premises as a rule does: `when` is gone

[#773](https://github.com/dialog-db/dialog-db/pull/773). A write at the
top level with premises writes them after its head, as a rule does:
`(assert (xyz.todo/state of: ?t is: :done) (todo ?t text: "Call mom" ...))`.
It runs once, in its document, over what its premises read then, and is
never installed. `(rule (assert …) premise…)` is the write that stays.

What this changes for you:

- `(assert head (when premise…))` and `(retract head (when premise…))` are
  refused with `Error::Refused`, naming the same write with its premises
  after its head. Move the premises out of `(when …)`.
- Premises after a top-level write, which were refused, now run it once.
- A command at the top level with premises is still unsupported; its
  message now says whether it takes premises is not decided.

Why: the maintainer, 2026-11-26: "I think we either keep `when` or drop it
not flip flop around". `when` was dropped from rules on 2026-11-13 by his
decision; 2026-11-18 put it back for a top-level write on the agent's.

### A document writes no wrapper: a line says a value's type, cardinality and layer

[#773](https://github.com/dialog-db/dialog-db/pull/773). A value wrapped as the
primitive forms read it, in a type `(:integer ?n)`, a pick `(:last ?x)`, a
cardinality `(:one ?x)`, a listed type's cases `(:among ?s cases: [:a :b])`
or a layer `(:control ?x)`, is refused wherever a document writes it, as
`Error::Refused` naming the line to write in its place. The walker still
writes these for a line, and the primitive forms still read them.

What this changes for you:

- A wrapped field of a domain read is written as a line:
  `(xyz.n ?x v: (:one (:integer 3)))` is
  `(xyz.n/v of: ?x is: 3 as: :integer cardinality: :one)`, `(:last ?x)` is
  `cardinality: :one`, `(:all ?x)` is `cardinality: :many`, `(:max ?x)` is
  `is: (max ?x)`, `(:control …)` is `in: :control`, and
  `(:among (:entity ?s) cases: [:open :done])` is `as: [:open :done]`. This
  holds in a write, a `when`, a rule's head and premises, a select's head
  and premises, `unless` and a concept's body. The refusal writes the line
  out.
- A write of several fields of one domain under `:one`, which was one
  read with each field wrapped, is a line a form, or a write through a
  concept: a write's head is one application.
- A derived attribute types its labelled fields with `as:` a map of a
  label to its type, `(list/tally ?l status: ?s as: {:status :text})`, and
  takes a listed type's cases as a line does, `as: [:open :done]`, where
  `(:text ?s)` and `(:among …)` were written. An elector on its value in a
  read is written as on a line, `(list/size of: ?l is: (max ?n))`, where
  `(:max ?n)` was; in a head that derives, `(max ?n)` is still a fold.
- A cardinality on a derived attribute's field, `(:one ?n)`, is refused
  saying its cardinality is what its rules conclude, and a wrapped field
  of a concept read saying to read the field as it is: the concept's lines
  say it.
- A primitive tree built through the Rust API and passed to `compile` is no
  document, and compiles with its wrappers as before. Rules a branch
  holds are unchanged. A document text kept and checked again is refused
  where it writes a wrapper, and is mended by writing the line the
  refusal names.

Why: the maintainer's word, "more forms add things to keep in
mind/context": a line already says each of these, so the wrapper was a
second spelling of one thing.

### A document is applied by the notation's own driver, its forms a sequence

[#773](https://github.com/dialog-db/dialog-db/pull/773). `dialog_notation::apply`
takes what `check` gave and runs it on a branch as one transaction, its
forms a sequence for what they read as for what they write: each write
with a `when` reads what the forms before it wrote, through the
transaction, and the document commits once. Commands land at commit,
and queries and selects are answered after it.

What this changes for you:

- New, with the `repository` feature: `stage(transaction, &checked,
  &env) -> Result<(T, DocumentReport), ApplyError>` stages a document
  into a transaction the caller holds, a `Transaction<&Branch>` or a
  `StackTransaction<&Branch>` (the sealed trait `Stage`), and never
  commits; its `DocumentReport` says per form whether it was refused
  and what it did (`Did`: asserted, retracted, issued, installed, a
  `when` read and then each match it wrote, asked, or the same as an
  earlier form). `answer(&branch, &checked, &env) -> Answers` answers
  the queries, selects and views after the caller's commit, form by form:
  each `FormAnswer` names its form as the report does and holds its own
  `answered`, a `Result<Vec<Syntax>, LiveError>`, the rows it answers, a
  view's as much as a select's, so a form that fails hides no other. `apply(&branch, &checked, &env) ->
  Result<Applied, ApplyError>` is the two on a branch, with the `Writer`
  bound it takes. `Applied` holds the revision, the answers, the
  warnings and the report.
- `ApplyError` is what writes nothing: `Refused` (the first refusal),
  `Notation` and `Evaluation` (a write's `when` failed as it ran), and
  `Commit`. Once the document has committed, a form not answered is its
  own entry's error.
- `Did::Installed` says what was installed, an `Installation`:
  `Deduction`, `Induction` or `Transient`. A rule, concept or query
  written again is `Did::Repeats(earlier)`.
- `Checked` is read through methods: `analyzed()`, `steps()`,
  `step_forms()`, `declarations()`, `declaration_forms()`,
  `diagnostics()` and `refusals()`, where its fields were public. What a
  form repeats is in the report, `Did::Repeats`.
- Not public, as no embedder reads them: `Checked.written`,
  `Analyzer::analyze_forms` (`check_forms` is) and the fields of
  `Selection` and `Folded`. The `inspect` feature, for the tests, shows
  them. What stays public that `stage` and `answer` cover is marked as
  plumbing in its docs.
- A write's `when` reads the forms before it in its document: an assert
  and then a retract by the entity alone retracts what the assert wrote,
  and a `when` matches a claim an earlier form asserted. It read the
  branch as it stood before the document. A `when` of several premises
  reads through a rule laid over that read alone
  (`TransactionQuery::with_rule`).
- A command a form issues, and what the rules it fires write, land at
  commit: a later `when` reads the command through its relations, but
  not what a rule makes of it. Under `cardinality: :one` a claim a rule
  writes succeeds the newest, one a form of the same document wrote too
  (#872).
- The document is built again over the head that won when another
  writer moves the branch first (`Branch::transact`), its `when`s read
  again.
- An embedder that drives `Step`s itself keeps none of this unless it
  does what `apply` does. Call `apply` instead.

Why: what a document means is the notation's, not each embedder's. A
driver in the test support read each `when` from the branch before the
document, so a document's forms were a sequence for writes and not for
reads, and an embedder had to rediscover the rule to get it right.

### A concept read that leaves fields out says `...`

[#773](https://github.com/dialog-db/dialog-db/pull/773). A read of a concept names every field, or ends with `...`. One that
leaves fields out without it is refused, naming the fields it leaves out
and the read written with `...`:

```clj
(concept (todo ?t list: ?l title: ?title state: ?s) …)
(select (todo ?t title: ?title))      ; refused: leaves out list: state:
(select (todo ?t title: ?title ...))  ; reads every to-do's title
```

What this changes for you:

- A read in a select, a rule's or a query's premise, or under `unless`
  that leaves fields out is `Error::Refused` until it ends with `...`.
- Of several concepts of one name, a read without `...` fits the one
  whose fields are those it says; with `...` it is read through every one
  whose fields include its own, as every fitting one was read before.
- A write is not a read and is unchanged: an assert says every field,
  and a retract every field or the entity alone.
- A retract at the top level by a variable entity and no field,
  `(retract (todo ?t))`, is refused as `a write with no premise needs
  its entity`, as one naming fields was. It retracted every to-do.
  `(retract (todo todo:1))`, and the same in a rule with premises, are
  unchanged. One field is retracted through its relation,
  `(retract (xyz.todo/state of: todo:1 is: :open))`.

Why: a read that leaves fields out by mistake read nothing about them
and said nothing; `...` says it is meant.

### A name is checked where it is written

[#773](https://github.com/dialog-db/dialog-db/pull/773). A name decides which relation a form reads or writes, and which definition it applies. One the notation or Dialog-DB would read otherwise than it is written is refused at the form that writes it, naming the name and why.

What this changes for you:

- A name that is no name is refused wherever it is applied or labels
  a part: empty, with space in it, beginning or ending with a `/` or
  with two together, `a/`, `/a`, `a//b`, `a/b/`, or an attribute whose
  name holds a `/`, `a.b/c/d`, which was read as a stored attribute
  `c/d`. Words with a single `/` between each two, `notebook/blocks`
  and `nb/blocks/count`, are names as before.
- No concept, query, command or derived attribute is named with a `.`
  anywhere: `xyz.memo/note`, `a.b/c`, `a/b.c` and `my/list.count` are
  refused as `xyz.memo` was. A name with a `.` is stored, read directly.
- No concept, command or query is declared under an entity, `(concept
  (a:b ?x …) …)`, which was kept as a rule about syntax nothing read, or
  under one of the notation's own words, `concept`, `select`, `query`,
  `rule`, `assert`, `retract`, `report`, `unless`, `once`, `is`, `this`,
  `all`, `when`, `view`, `rows`, `expand`, `syntax`, `warning`,
  `quote`, `collect`, `distinct`, the words of a query's plan `call`, `required` and
  `missing`, `dialog/position` and the folds `count`, `count-distinct`, `sum`,
  `min`, `max`, `avg` (`syntax::FORMS`), which it would shadow, and nor
  is a document's macro, whatever its template. The refusal names the
  name and why.
- A declared name is strict kebab-case in each part between `/`:
  lowercase words of letters and digits joined by one `-`, starting with
  a lowercase letter, `[a-z][a-z0-9]*(-[a-z0-9]+)*`. A concept, query,
  command, document macro or derived attribute named otherwise, `café`,
  `Todo`, `to_do`, `to--do`, `a#b`, a name with a zero-width space, is
  refused naming
  the part and the character, where it was declared and read under
  exactly what was written. So is a field a declaration declares: a
  concept's, a command's or a query's head label, and a derived
  attribute's head label, which Dialog-DB refused at compile in its own
  terms. A select head's labels, a value's map keys and variables are
  free.
- A name of words joined by `/` with no `.` is never read as a stored
  attribute: `(foo/x ?x ?n)` under no concept `foo/x` or `foo` is refused,
  saying neither is declared above what reads it, in a rule's head, its
  premises, `unless` and a select, where it was read as a relation `foo`
  and refused as `?x applies no relation` or `(foo ?x x: ?n) is not a
  primitive premise`. `(xyz.t/name ?x ?n)` reads the stored attribute as
  before.
- A name Dialog-DB cannot keep is refused naming it, its length and the
  limit, where it was refused as `not a symbol: Invalid attribute:
  Relation "/<name>" …` or `invalid relation ".a/name"`: a name of no
  `.` is at most 63 bytes, or 64 with a `/` in it; a domain or an
  attribute at most 64, and a domain's read `(xyz.t ?x label: …)` at most
  64 for `xyz.t/label`; no name holds a NUL; and no domain has an empty
  part between its dots, `.a`, `a.`, `x..y`. A derived attribute's
  written name, `nb/blocks/count`, is kept under a hash and may be longer.
- A label under the notation's namespace, `dialog.n.c.<hash>/is:` or
  `dialog.n/x:`, is `Error::Reserved` wherever it is written, so no
  document concludes or reads a derived attribute by its hash. A label
  with a `/`, `io.contact/email:`, is refused: a label is a field of the
  read's own domain, and another domain is read by itself.
- A name is a concept or a derived attribute of one, never both: with
  `list` and `list/open` both declared concepts, `(list/open ?l ?n)` or
  `(list/open ?l is: ?n)` is refused naming the declaration of
  `list/open`, where it was `nothing says what (list/open ?l ?n) is`.
  `check_forms` quotes the author's form in what the compiler refuses,
  as `check` does, where it quoted the rule it expanded to.
- A concept whose body reads another concept, `(concept (doc/plain ?d
  part: ?v) (alt ?d v: ?v))`, is declared as a concept whatever its name.
  Under a name whose first part was a declared concept it was read as a
  derived attribute that nothing concludes, and answered nothing.
- A read above the use of a macro that declares the concept it reads
  is read once the use has declared it, as a read above a `(concept …)`
  is, where it was refused, saying to declare the concept above.

Why: a misspelled or misplaced name read silently as another relation answers nothing and says nothing; refused where it is written, it is mended where it is written.

### A derived attribute is named by what was written and read as a line reads

[#773](https://github.com/dialog-db/dialog-db/pull/773). A derived attribute, `list/label`, is the author's relation: a tree names it by what was written, it is read with `of:`, `is:` and `as:` as a line is, and it lives on the default layer.

What this changes for you:

- An analyzed tree names a derived attribute by what was written,
  `dialog.n.c/list/count-open`, and no longer by the hash Dialog-DB
  knows it by, which `compile` makes from that name: a tree analyzed in
  one process compiles in any other. `compile` refuses as
  `Error::Reserved` any `dialog.n.c.<hash>` text, a malformed derived
  name, and a tree that asserts, retracts or issues into the notation's
  namespace. A tree analyzed by an earlier release holds hashes and is
  refused: analyze its document again. `nb/blocks/count` is the field
  `count` of the concept `nb/blocks`, split at the last `/`.
- A derived attribute read with its entity under `of:`,
  `(list/label of: ?l is: ?n)`, is read as `(list/label ?l ?n)`, of which
  it is the spelling, where it was refused as needing its entity. `as:`
  on it is the type of the value under `is:`, as on a line,
  `(list/label of: ?l is: ?n as: :text)`, where it was read as a field
  named `as` and answered nothing. `cardinality:` on one is refused, its
  cardinality being what its rules conclude, and so is `as:` with no
  `is:` to type.
- A read of a derived attribute's label that no rule the analyzer knows
  concludes of it, `(select (list/label ?l wat: ?q))` beside a rule
  concluding `is:` and `other:`, is a warning naming what they conclude,
  never a refusal: a rule on the branch may conclude it. With no
  conclusion of the attribute known nothing is said, so a read before
  the document that concludes it is accepted as before.
- A derived attribute is concluded and read on the default layer only:
  `in: :control` on one, `(list/label of: ?l is: ?n in: :control)`, in a
  rule's head, where it issued a command into the attribute every round,
  and in a read, where it answered nothing, is refused naming the
  attribute and the layer, where it was kept as a field named `in`. A
  command is a concept of its own.
- A line of a concept or a command is a stored attribute: one that names
  a derived attribute, `(concept (list/go label: ?x) (list/label of: ?c
  is: ?x in: :control cardinality: :many))`, is refused at the
  declaration naming the line, where the concept was left undeclared and
  its use refused as an attribute of `list`. A line is told by
  `cardinality:`, `as:`, `in:` or `by:`.

Why: a derived attribute should read as a stored one does, and a tree should compile in any process that reads it.

### A write does what it says

[#773](https://github.com/dialog-db/dialog-db/pull/773). Each write below wrote something other than what its form says, or failed only at the commit. Each now writes what it says, or is refused when it is checked.

What this changes for you:

- A write under `dialog.` that Dialog-DB refuses to commit, `(assert
  (dialog.meta x:1 description: "z"))`, is refused when it is checked, in
  the author's terms, once per form, where it was accepted and the commit
  failed with Dialog-DB's text. The facts of rules, concepts, layers,
  commands and providers and a branch's revision and tree are written as
  Dialog-DB writes them, and every read stays allowed.
- A write written again in a document is a step again, in its place:
  `(assert X) (retract X) (assert X)` leaves `X`, and a write with a
  `when` written twice runs twice. The second was dropped as a copy of
  the first, as a rule or a concept written again is, which installs
  nothing new and is still kept once.
- A formula in the head of a write with a `when`,
  `(assert (n ?t v: (+ ?v : 1)) (when (n ?t v: ?v)))`, is computed from
  each match, as the same head in a rule is, where it was refused saying
  the write had no premise.
- A case a listed type does not list, written as a constant, is
  refused naming the listing: `(assert (k x:1 lvl: :huge))` under
  `as: [:low :mid :high]`, the same in a write with a `when`, in a rule's
  head and in a command, where it was stored. A retract of such a case
  is not refused, so a claim stored before can be taken back. A case a
  variable carries is still written as it is bound (gaps row 55).
- A retract through a concept by its entity alone, `(retract (p x:1))`
  or a rule's `(retract (p ?t))`, retracts every claim of each of the
  concept's fields on that entity, where it retracted only the claim a
  read under `cardinality: :one` or an elector picked, so an older claim,
  another replica's, was left and read again. Each field is retracted
  apart from the others, so an entity that holds nothing of one field
  loses every claim of the rest, where it lost nothing. It compiles to a
  step for each field, a `Step::Write` at the top level and a
  `Step::Induce` in a rule, where it was one.

Why: a write that silently writes something else is the costliest kind of mistake: nothing says it happened.

### A refusal is said in the author's terms

[#773](https://github.com/dialog-db/dialog-db/pull/773). What the crate refuses names what the author wrote and says what to write instead, never the compiler's own names for it.

What this changes for you:

- Every error the crate gives is in the author's terms: `compile`
  called directly, and `LiveError`'s `Notation` and `Rule`, as `check`
  was. `LiveError::Evaluation` shows Dialog-DB's own text, which may
  name a derived attribute by its hash; `Standing::told` says it in the
  author's terms. A head variable no
  premise binds is named as written, `?z`. `Error::Clash` no longer
  shows the relation; it names the two sites, and from `Live` "a
  selection another document laid on this branch" for the one it has
  no form of.
- Refusals say what the author can act on. One that offers the stored
  attribute to write instead offers one that is accepted, its domain
  dotted, `xyz.foo.bar/baz` for `foo/bar/baz`. A word with a `:` that is
  no entity is refused saying so, not in the URI parser's text. A read of a concept with a field wrapped in a type, a
  cardinality or a pick, `(a ?t n: (:one ?v))`, is refused saying that
  the concept's lines say the field's type and cardinality, and to read
  the field as it is, `n: ?v`. A select whose only premise must not hold is told
  that its first part is its head and is not read. `check` says a
  compile refusal once per form. An element a view does not make,
  `[:svg]`, is `Error::Refused` saying so, and `Error::Unsafe` only where
  it would let a row's values reach script.
- A refusal names what the author wrote: the author's form where it
  quoted the compiled rule, `?t` for the notation's `?t[0]`, and `_`
  for a variable the notation made for none. Dialog-DB's "Required
  bindings ?[2], part" is said as the head concluding under `part:` what
  its premises do not bind.

Why: an author mends what they can read, and the compiler's names are not theirs.

### What a read gathers is `(distinct ?x)`, a set

[#773](https://github.com/dialog-db/dialog-db/pull/773). What a read gathers is marked `(distinct ?x)` and is a set; `(count ?x)` counts it.

What this changes for you:

- What a read gathers is marked `(distinct ?x)`, Datomic's word for the
  set of a variable's distinct values, where it was `(collect ?x)`.
  `(collect ?x)` is refused saying to write `(distinct ?x)`. What is
  gathered, and what `(count ?x)` of it counts, is unchanged: a set.
- A count asked of what was not gathered says that count counts what
  was gathered, a set of distinct values, and how to count entities:
  gather a record that holds each, then count it. A fold not there yet
  names the one that is, `(count ?x)`. The crate's documentation says
  what a collection holds and what is counted, against Datomic.

Why: it is Datomic's word for what it is, a set of distinct values, confirmed by the maintainer on 2026-11-25.

### A view refuses what a page would read otherwise

[#773](https://github.com/dialog-db/dialog-db/pull/773). A view's attribute names and event bindings are refused where a page would read them otherwise than written, and a listed case renders by its name.

What this changes for you:

- A view's attribute name is one a page can set, a letter or `_`, then
  letters, digits, `-`, `_`, `.`, with at most one `/` between two such
  parts: `{:a//b …}`, `{:a/ …}` and `{:-a …}` are refused naming the
  attribute, where they were given to the back end. An event's path has
  a step between each two `.`: `..x`, `.a..b` and `.a.` are refused,
  where empty steps were dropped.
- A view shows a case of a listing by its name: `:open` renders as
  `open`, where it rendered as `open:`, its entity. An entity with more
  after its colon, `todo:1`, renders as before.

Why: a back end hands what a view says to a page as is; what the page would drop or misread is refused before it gets there.

### The older spelling elects by `min` and `max`, and refuses `top`

[#773](https://github.com/dialog-db/dialog-db/pull/773).

In the older spelling, a concept field's elector is `min` or `max`,
written in the concept's head, `status: (max ?s)`, or on a line's value,
`is: (max ?s)`. Over a listed `as:` they rank by the listing, written
least first: `min` elects the case listed first and `max` the case
listed last.

```clj
(concept (account ?a status: (max ?s))
  (xyz.account/status of: ?a is: ?s
    as: [:registered :active :suspended] cardinality: :many))
```

In the agreed spelling, many is said with the star, and a concept's
head elects a whole record by `(max ?x)` alone (the entries on shapes
and on `(max ?rank)` above).

What this changes for you:

- A document that writes `top`, `(top ?s)` or `(:top ?s)`, is refused
  with `Error::Refused`, naming the replacement: `top` over a list is
  `max` over the list reversed, or `min` over the same list.
- A concept that elected by `top` is rewritten with `max` over its list
  reversed; its identity changes, as any concept's does when its
  descriptor does.

Why: #858 ranks `max` and `min` over a listed type by the listing and
deprecates `top`; the notation does not keep a spelling the engine is
taking away.

### A subscription reading a deduced relation by attribute moves with the rules' inputs

[#993](https://github.com/dialog-db/dialog-db/pull/993)

A subscription whose body reads a relation that stored rules derive through
an attribute premise is now maintained through those rules. It is
maintained as a read of the relation's concept already was.

What this changes for you:

- A commit of a fact a deriving rule reads moves the rows of such a
  subscription. Before, the rows stood until the subscription was
  evaluated again.

Why: the maintenance followed concept premises to the rules behind them,
but took an attribute premise to read only what is written under its
relation.

### A read sees written and deduced facts alike, and a deduced fact has a layer

[#981](https://github.com/dialog-db/dialog-db/pull/981), absorbing
[#968](https://github.com/dialog-db/dialog-db/pull/968).

A read of an attribute sees what is written under it and what rules
deduce into it, whichever premise spells the read: an attribute premise
(and a query of the attribute) now gives the rows a concept premise over
the attribute gives, elected under its cardinality from the written and
the deduced candidates alike. A deduced fact lies in a layer: the one its
write names (`in:`), and when the write names none, the topmost layer
among every fact it was deduced from: a deduction holds only where every
fact it cites is visible, and the primary lies beneath every other layer
of a stack, so one citing a fact of the primary and one of `session:`
lies in `session:`, whichever is newer. A read narrowed to a layer keeps
to it for deduced facts as for written ones, so a read narrowed to the
primary returns no deduction citing a fact above it, and `in: ?where`
binds a deduced row's layer. An attribute premise may ask whether a fact was deduced,
with `deduced` beside `cause` and `in`. There are no priorities: an
election is still by standing, then by value.

What this changes for you:

- An attribute premise over a relation some rule deduces into answers
  the deduced facts too: in a query, in an inductive rule's body and in
  a deductive rule's body. Before, it answered the written facts alone.
  Its `cause` binds the cause of the fact a deduced row stands as: the
  newest fact it cites. A query of an attribute answers a deduced fact
  as a `Claim` spelled from its bindings.
- An attribute premise holds `deduced`: `true` reads deduced facts only,
  `false` written facts only, a variable both, binding which each row
  is; left out, both. A read binding it elects within each kind, as a
  read binding its layer elects within each layer. New:
  `AttributeQuery::{deduced, with_deduced}`, and the same on
  `AttributeQueryAll`, `AttributeQueryOnly` and `OptionalAttributeQuery`.
- A read narrowed to a layer (`in: memory:`) no longer returns a deduced
  row of another layer, and a variable layer is bound for a deduced row
  where it was left unbound. A deduction from facts written only in a
  session layer lies in that layer, and a read of the branch, which
  holds no session layer, does not see it. A deduction from a fact of
  the primary and one of a session layer lies in the session layer,
  whichever is newer and whichever its value is drawn from; a premise
  under `unless` and a formula cite no layer, and a premise that is
  itself deduced cites the layer inferred for it. Two layers above the
  primary (two session layers, a session layer and a channel) have no
  order: a read that binds or narrows the layer of a deduction citing
  both fails with the new `EvaluationError::UnorderedLayers`; a read
  that asks no layer reads it.
- A relation derived on a cycle of rules is read by its fixpoint, whose
  rows keep no layer or deduction: an attribute read of one that names a
  layer, a cause, a pick or `deduced` is refused with an evaluation
  error.
- The program analysis counts an attribute premise as a dependency on
  the relation it reads, so a cycle closed through one is found and
  stratified as one closed through a concept premise is.
- A retraction placed in a session layer of a fact that no layer holds
  written and a rule deduces is dropped: it does nothing to the
  deduction, and kept as a tombstone it hid a fact of the same value
  written beneath it later.
- New in `dialog-corpus`: `Standing::layer` (a `LayerId`, the layer's
  place in the process's table of layers, so a standing keeps its size)
  with `Standing::within` and `Standing::layer()`, and
  `FactView::{in_layer, layer}`: a row of a layer other than the primary
  says which it came from.
- A read of a relation no rule derives asks for no rules: it costs what
  a read of its written facts costs, on a partial replica too. A branch
  keeps the relations its rules derive beside its rule sets, gathered
  once for the rule facts its layers hold, by one read of the `derives`
  index, and again when they change. `Scope` requires a new command,
  `dialog_query::source::DerivesRelation`, which an environment answers
  from that set; `RuleRegistry::derives_relation` answers it for the
  in-memory registry.
- Learning that set has a cost on a cold replica: the first read of
  any relation after a replica adopts a head (or its rule facts change)
  also reads the `derives` index, and on a partial replica that can
  fetch the index's leaf when no range the read walks holds it. Later
  reads of the same head pay nothing more. A read of written facts
  only (`deduced: false`) never asks about rules and never pays it.
- A query of an attribute with a blank entity or value (`Term::blank()`)
  on a relation a rule derives returns the deduced and written facts,
  as it does with a named variable; it failed with `Unbound variable
  "_"`.
- From #968: an attribute premise naming its relation by a constant
  files its rule under the relation, so an inductive rule reading it
  fires on a write of it, and on it coming to hold by deduction;
  `TypeError::UnnamedRelation` refuses an inductive rule whose direct
  read names no relation.

Why: one pattern reads a fact however it came to hold, so a rule written
against an attribute and one written against a concept agree, and a
what-if through a session layer reaches what is deduced from it. The
layer a deduction lies in is where what it was deduced from lies, which
is the same rule its standing already follows.

#### Compatibility and migration

- Nothing stored is rewritten. A body leaves `deduced` out when a read
  does not ask, so every body stored before keeps its bytes and its
  identity, and format 6 reads it as it did. Formats 4 and 5 read as
  before. A body that asks writes `deduced` in format 6; the previous
  release refuses it as holding a key it does not know, so such a rule
  is inert there. Format 6 is unreleased.
- A stored rule whose body reads a deduced relation through an attribute
  premise now sees the deduced facts: its conclusions, and what an
  inductive one fires on, can differ from what the previous release
  gave. Nothing has to be run.
- A tombstone an earlier release placed in a session layer for a
  deduced fact is not removed (a session layer is not kept across a
  process).

### A rule's head is a set of writes

[#978](https://github.com/dialog-db/dialog-db/pull/978).

A rule is one body and a set of writes. Each write is a fact pattern
over the body's variables: its attribute (with its type, cardinality and
the layer it lands in), the entity it is about (any variable the body
binds, or an entity), its value (a variable or a constant) and, for a
keyed collection, the key of its entry. A deductive rule concludes its
writes; an inductive rule asserts some and retracts others, every write
of one match in one commit, the retractions first, so a fact one match
retracts and asserts stands. A rule written against a concept is the set
of writes of its fields about one entity, `this`.

What this changes for you:

- A rule is stored in body format 6, `{"deduce": writes, "when",
  "unless"?}` or `{"induce": {"assert"?: writes, "retract"?: writes},
  "when", "unless"?}`. A list of writes about `this`, each holding a
  variable of its own, is spelled as the concept's fields it is, a map
  from each value's variable to its attribute (`{"status": {"the":
  "account/status", "as": "text:"}}`), so the entity, the value and the
  key are said once, by the name, and a concept's rule is stored in
  fewer bytes than in format 4. Any other list is a list of writes, each
  `{"attribute", "of", "is", "key"?, "optional"?}`. It is read strictly,
  as formats 4 and 5 are. `DeduceDescriptor` and `InduceDescriptor` are
  read and written in this shape, in JSON as in a stored body.
- A rule's identity hashes its kind, its body and its writes as a set:
  writes given in another order, or under other variable names, are one
  rule. Every rule has a new identity. The slot a premise binds a
  variable layer under (`in: ?slot`) is no longer part of it.
- New: `rule::{Write, Writes, DeduceDescriptor, InduceDescriptor}`,
  `DeductiveRule::deduce(writes, premises)`,
  `InductiveRule::induce(writes, premises)`, `writes()` on both kinds,
  `DeductiveRule::is_shaped`, `DeductiveRule::definition`,
  `InductiveRule::concept_descriptor`, and the errors
  `TypeError::{NoWrites, RetractInDeduction, WriteTerm, WriteKey}`.
- Changed: `InductiveRule::polarity` answers `Option<Polarity>`, `None`
  for a rule that asserts and retracts; `with_polarity` is gone (build
  the writes instead). `InductiveRule::descriptor` and both kinds'
  `canonical_descriptor` answer the format 6 descriptors;
  `DeductiveRule::descriptor` still answers the concept's descriptor.
  `Origin` names the head's entity, value and key as terms and the
  write it concludes (`at`); `Recall` and `Memo` take the entity a head
  is about.
- `dialog.rule/induces` holds one `on:` entity per relation a rule
  writes, where it held the concept it concluded.
- A head field's `conforms` and `pick` are no part of a write: neither
  changed what a head wrote, and a rule that differs from another only
  in them is now the same rule.
- A deductive rule may conclude of several entities from one body. Each
  write is a head of its own, and every head shares one evaluation of
  the body per query.
- The planner breaks a tie between two premises estimated alike in
  favour of the one whose bindings let a comparison run.
- A head with two assertions of one cardinality-one cell (one relation,
  one entity term, one key and one layer) whose values are not one term
  is refused when the rule compiles, with
  `TypeError::ConflictingWrites`: one match would write two values where
  the cell holds one, and which stood was decided by the values' hashes.
  This includes a concept's head with two fields over one such
  attribute. Writes about two different entity variables, in two
  layers, or under cardinality many are accepted.
- A deduction that retracts is refused with the error
  `TypeError::RetractInDeduction` names, whether `retract` stands beside
  `deduce` or a `deduce` map holds `assert` or `retract`, in JSON as in
  a stored body. `DeduceDescriptor`, `InduceDescriptor` and `Write` read
  from JSON refuse a key they do not know, named, as a stored body does.
- A head of writes about one entity that make no concept is refused
  when the rule compiles, in JSON as in a stored body, with the error a
  concept of those fields gets: every write optional
  (`TypeError::EmptyConcept`), or an optional write into a collection
  (`TypeError::OptionalCollection`).
- `DeductiveRule::canonical_descriptor` answers
  `Option<DeduceDescriptor>`, `None` for a folding rule, as
  `DeductiveRule::definition` does.

Why: a rule that both retracts and asserts, or writes about two
entities, was stored as several rules over copies of one body, each
with its own identity, evaluated apart. The design has two forms,
`deduce` and `induce`, each a set of fact patterns.

#### Compatibility and migration

- Every stored rule gets a new identity in format 6, by design: the
  identity hashes the rule's set of writes, where it hashed its
  concept's head. A replica on the previous release holds every rule in
  format 4 (or 5) under the entity computed from its concept's head.
  This release reads such a body as the set of writes of its fields,
  and it means what it meant, but under an entity that is not its
  identity now, so the rule is inert (it neither derives nor fires)
  until `Branch::upgrade_rules` runs, and `dialog.rule/error` and
  `dialog.rule/invalid` answer it as `older` (`RuleError::Older`, with
  the format it is stored in), not `forged`: only a body in format 6
  under an entity that is not its identity is forged. The upgrade reinstalls
  every rule under its identity in format 6 and withdraws its rule facts
  from the earlier entity. An embedder runs it on each branch after
  upgrading, and again after pulling rules a replica on the previous
  release wrote.
- A stored rule of a concept whose head has two fields over one
  cardinality-one attribute no longer compiles: it is refused as
  `ConflictingWrites` when read, stays inert, and `upgrade_rules` leaves
  it where it is, listed under `RulesUpgraded::undecodable`. Nothing is
  rewritten; its author writes the rule again with one value per cell.
- The previous release does not read a format 6 body: it refuses it as
  a later format, so every rule this release writes is inert there.

### A stored rule names its types

[#976](https://github.com/dialog-db/dialog-db/pull/976).

A type in a rule, the type of a typed variable and the one a `type`
constraint demands, is now written by the names of its members, as a
`/query` request already wrote it: `{"type": {"boolean": {}}}`, with
its refinements in named slots beside it (`domain` or `starts-with`,
`name`, `views`, `as`, and the bounds `>=`, `>`, `<=`, `<`). Before, it
was written by the derived serde of the query's type lattice,
`{"primitive": {"bits": 2}}` or `{"refined": [...]}`, so a stored body,
and the identity hashed from it, held a bit mask: a stored toggle typed
its variables `{"primitive": {"bits": 2}}`.

What this changes for you:

- A rule that types a variable, or holds a `type` constraint, has
  another body and another entity than it had. A rule that types
  nothing keeps both. A rule holding a `boolean/not` moves too, since
  that formula types its slots. A comparison (`<`, `<=`, `>`, `>=`) or
  an `==` over variables no type constrains types nothing, and keeps
  its entity and its body.
- `type_system::Type` serializes as its named form everywhere (in a
  rule descriptor, a schema's `Field`, a formula's `Cell`). It reads the
  named form exactly as written and still reads the derived one.
  `Primitive`, `Refinement`, `Interval` and `IntervalBound` no longer
  implement `Serialize`: nothing writes the bits.
- The new `type_system::wire::read` reads a type in the named form
  exactly as written, each slot as the refinement it spells with
  nothing narrowed, so a type read and written again keeps its
  spelling; it is what `Type`'s `Deserialize` reads for that form, and
  it refuses a slot it does not know. It reads only what the writer
  writes: a `domain` naming more than one segment (`"a/b"`) or none, a
  `starts-with` that names a domain (`"todo.list/"`) or nothing, and an
  `as` entry naming two concepts are refused with `WireError::Malformed`;
  a prefix, name shape or `as` on a type with no member that carries one
  with `WireError::Uninhabited`; a bound no member of the type orders
  (`{text} >= {"symbol:": "a/b"}`, `{boolean} >= true`) with
  `WireError::Bound`. Within a rule body, a key beside a concept `as`
  lists refuses the body by name, as any unknown key does.
  `wire::decode` still reads
  a `/query` request's type in either form, each constraint narrowing
  the set.
- An interval bound is written as the literal it came from, tagged by
  its type where bare JSON would read back as another
  (`{"symbol:": "todo.list/name"}`, `{"integer:": 3}`); a `/query`
  request reads the tagged form too. A bare bound reads as it did. An
  integer bound past 64 bits, which no number in a body holds, is
  tagged with its decimal digits as text
  (`{"natural:": "1180591620717411303424"}`), so a `type` constraint
  `uint >= 2^70` keeps its bound and is not the rule demanding any
  `uint`; the digits of an integer within 64 bits are refused.
- An integer bound is written and read in the one integer type its
  values take, a natural where no bound of the type is negative and an
  integer where one is: a numeric comparison adapts its literal to each
  row, so the tag said nothing. `>=: 5` and `>=: {"integer:": 5}` are
  one rule with one body, written `>=: 5`, and so are a wide bound's
  digits tagged `natural:` and `integer:`. A `>=: -3` beside
  `<=: {"natural:": 5}`, refused before as bounds of two types, now
  reads. A known fault remains: a type of integers alone with a lower
  bound that is not negative (`{"int": {}}` at least 0 or at least 5)
  admits no value, the integer 7 included
  ([#1005](https://github.com/dialog-db/dialog-db/issues/1005)).
- A bound that does not read is refused naming the bound and what is
  wrong with it, with the new `WireError::Bound { slot, reason }`; a
  `type` premise that does not read reports the constraint's error, not
  that `type` names no formula.
- An infinity at the end of its side is no bound: a type bounded
  `<= inf`, `< inf`, `>= -inf` or `> -inf` is the type without that
  bound, built so by `Type::with_interval` and read so from a body the
  previous release stored. `{int} <= inf` is the rule `{int}` is, with
  its body and its identity, and `{int} >= 5 <= inf` is `{int} >= 5`.
  Every number lies on that side of such a bound; each of the 54 rules
  of the corpus below the previous release stored bounded so (all of
  them `<= inf` or `< inf`) derives here the rows it derived there. The
  strict bound on a float type (`{float} < inf`) is dropped too: it
  would hold back `inf` alone, and a type's interval is advisory, not a
  filter on the values a rule derives.
- An infinity at the far end of a side is a bound. A type whose every
  member is a number, admitting no absence, bounded past it (`> inf`,
  `< -inf`), or at it with no float member (`{int} >= inf`), is refused
  with `TypeError::EmptyInterval`: no number lies past an infinity, and
  no integer is one. A type with a float member bounded at it
  (`{float} >= inf`) admits that infinity alone, since infinities are
  values; it is not empty, and is not widened to every float either: no
  body spells the bound, and it is refused with
  `TypeError::UnencodableConstant`, as before. So is a type admitting
  absence (`{int?} >= inf`), which a bound never empties, and a type
  bounded by NaN.
- A rule whose type, every member of it a number, has integer bounds
  out of order (at least 5 and at most 3, or more than 3 and less than
  3), or is of naturals only and bounded below zero (at most -1, less
  than 0), is refused when it compiles, with the new
  `TypeError::EmptyInterval`. Before, it compiled, and since a type's
  interval is advisory, its `type` constraint admitted every `uint`. The
  bounds are checked as the body writes them, so a whole float bound is
  read as the integer it equals and an integer bound in the one integer
  type its values take: `{uint} < 0.0`, `{uint} <= -1.0`,
  `{int} >= 5.0 <= 3.0` and `{uint} < {"integer:": 0}` are refused as
  `{uint} < 0` is. Every rule that compiles stores a body that reads
  back as the same rule, and a rule whose body would not is refused
  when it compiles, not when a commit installs it. The bounds are
  checked as written too, so `{float} >= 5 <= 3`, refused before bounds
  had one spelling, still is. A
  type with members other than numbers (`uint` or `text`, at most -1)
  is not refused: the bounds hold back none of its texts. Nor is a type
  that admits absence (`uint` or `option`, at most -1): it still admits
  a missing value.
- That check is not a complete test of whether bounds leave a value.
  Bounds that leave none only for the type's step or range (a `uint`
  more than 5 and less than 6, or more than the greatest natural), a
  float bound on naturals (a `uint` less than -0.5), and float or text
  bounds out of order (a `float` at least 5.0 and at most 3.0, a `text`
  at least `"b"` and at most `"a"`) still compile, and their `type`
  constraint admits every value of its members, as before.
- A numeric bound written as a whole number and as its float (`>=: 5`,
  `>=: 5.0`) is one bound, as it already was in the rule's identity, and
  now has one body too: a type with an integer member writes a whole
  bound as an integer, and a type whose only number is the float writes
  an integer bound as a float. Before, the two spellings were one
  identity with two bodies, so installing both stored two bodies under
  one entity. A constant in a premise
  (`"other": 5` and `"other": 5.0`, or a `>=` premise `with` either)
  still has one identity and two bodies: the body writes the constant as
  given, and that is a change to how a term's constant is encoded, not
  to a type's, left for a later change
  ([#1006](https://github.com/dialog-db/dialog-db/issues/1006)).
  Installing both stores two bodies under the entity, and the rule
  derives; retracting either withdraws both, with every index, as a
  retraction withdraws every body stored for its rule.
- Bounds of two types say what is wrong with them: a float beside an
  integer (write both as floats), or integers no one integer type holds
  (`>= -3` beside a natural past the greatest integer). Before, both
  read as "malformed bounds of two types".
- Within a format 4 or 5 body, a slot of a named type this release does
  not know refuses the body, by name, as an unknown key anywhere else
  in it does.
- A rule the previous release stored with one of those refused types
  derived rows there, and derives none here: its body no longer
  decodes, so the rule is inert, and `Branch::upgrade_rules` lists it
  under `undecodable`. The shapes are a type bounded past an infinity,
  or at it (see above), integer bounds out of order
  (`{int} >= 5 <= 3`), and a type of naturals bounded below zero
  (`{uint} < 0`, `{uint} <= -5`, `{uint} < 0.0`). The bounds were
  advisory, so what such a rule derived there depended on where the
  type sat. In a `type` constraint it derived the values of the type's
  numbers, every one of them (`{float} >= inf` every float,
  `{uint} < 0` every natural), except its signed integers wherever the
  type had a lower bound, which the scan held back
  ([#1005](https://github.com/dialog-db/dialog-db/issues/1005)):
  `{int} >= inf` and `{int} >= 5 <= 3` derived nothing, and
  `{int | float} >= inf` its floats alone. As the type of a variable
  an attribute premise reads, it held back nothing: the rule derived
  every value the attribute held. Under `unless` it derived every
  value of the attribute outside the type's numbers. The author
  rewrites the rule: drops the bound, makes it finite, or puts it in
  order. A rule bounded by the infinity at the end of its side is not
  one of them: it is the rule without the bound, and derives what it
  derived. Of a corpus of 2039 rules typed every way the previous
  release typed a value, 144 are such rules (54 bounded at or past an
  infinity, 90 by bounds that leave no value), and 132 of them derived
  rows there; the 12 that derived none are `type` constraints whose
  only numbers are signed integers, bounded below. Such a rule is answered under
  `dialog.rule/error` with a diagnostic that begins `ill-typed:` and
  says which bounds are refused, and under `dialog.rule/invalid` with
  the same reason, begun `undecodable:`.
- `Branch::upgrade_rules` never fails a branch over one body. A body
  that decodes as a rule whose body, as this release writes it, a
  commit would refuse is listed under `undecodable` and left in place,
  with its indexes, and every other rule is upgraded. Before, such a
  body made the upgrade fail and nothing on the branch was upgraded.
- `Branch::upgrade_rules` also keeps a body it does not move, with
  every index under its entity, where that entity holds other bodies
  that do move: bytes that decode as no rule or as a refused rule
  (listed under `undecodable`), or a body no rewriting reads with its
  meaning (listed under `unmapped`). The bodies that move are withdrawn
  from the entity, and nothing else is. Before, the upgrade withdrew
  every fact under such an entity, the kept body and its indexes
  included, so the bytes it listed were gone from the branch.

Why: a bit mask means something else once the lattice's bits are
reordered or extended, and a rule's identity must not depend on them.

#### Compatibility and migration

- A replica on the previous release holds every rule that types a
  variable with its types as bit masks, under the entity computed from
  that spelling. This release reads such a body as the rule it was, but
  its identity is now computed from the names, so it is not the entity
  the body is under, and the rule is inert (no read finds it, no commit
  fires it) until `Branch::upgrade_rules` runs. The upgrade reinstalls
  it under its identity, in the bytes this release writes, every bound
  included (one past 64 bits as its digits), and withdraws its rule
  facts from the earlier entity. The body format
  number does not change (4, or 5 for a rule holding a pattern). An
  embedder runs `Branch::upgrade_rules` on each branch after upgrading,
  and again after pulling rules a replica on the previous release
  wrote. A rule retracted on this release before the upgrade runs stays
  retracted: the retraction withdraws the earlier body, found through
  the index of what the rule concludes, with its indexes, so the
  upgrade does not install it again.
- The previous release does not read a body this one writes for a rule
  that types a variable: it refuses the named type, so the rule is
  inert there.
- A body the previous release stored whose type is bounded by the
  infinity at the end of its side (`<= inf`, `< inf`, which it wrote)
  is read as the rule without that bound. `Branch::upgrade_rules`
  reinstalls it under that rule's identity, in that rule's body, lists
  it under `reinstalled`, and it derives the rows it derived there. The
  identity of `{int} <= inf` is now the identity of `{int}`, so a branch
  holding both as the previous release stored them, under two entities,
  has both moved to the one identity, each listed under `reinstalled`,
  with one body stored there and no row lost or doubled; one moved onto
  `{int}` already installed by this release leaves one body there too.
- A body the previous release stored whose type is bounded at or past
  an infinity (`>= inf`, `> inf`, which it wrote) no longer decodes:
  the rule it holds is refused when it compiles, as above.
  `Branch::upgrade_rules` lists its entity under `undecodable` and
  leaves the body and its indexes in place, and upgrades every other
  rule. On the previous release the rule derived by where its type
  sat, as above (`{float} >= inf`
  in a `type` constraint every float, `{int} >= inf` there nothing,
  either in a typed premise every value the attribute held), and
  derives none here: its rows vanish on upgrade. Its author drops the
  bound.
- A body the previous release stored with a bounded type is reinstalled
  by `Branch::upgrade_rules` as every other body it stored is, in the
  one spelling of its bounds this release writes, whatever integer type
  the previous release recorded for a bound. No release stored a named
  bound in another spelling: only a build of this change before its
  bounds had one spelling did, writing an integer bound tagged by
  another integer type than its value takes, a whole bound as a float
  on a type with an integer member, or an integer bound on a type whose
  only number is the float. Such a body is under the rule's identity
  already, and `Branch::upgrade_rules` rewrites it in place, listing its
  entity under `rewritten`.
- A body the previous release stored whose type is refused as above
  (integer bounds out of order, or naturals bounded below zero, whole
  or as a float, with no member but numbers and no absence) no longer
  decodes: the rule it holds is refused when it compiles.
  `Branch::upgrade_rules` lists its entity under `undecodable` and
  leaves the body and its indexes in place, inert, and upgrades every
  other rule. Under the previous release it derived by where its type
  sat, as above (`{uint} < 0` in a `type` constraint every natural,
  `{int} >= 5 <= 3` there nothing, either in a typed premise every
  value the attribute held); here it derives none, so its rows vanish
  on upgrade. Its author drops or fixes the bounds. A
  body whose bounds leave no value in a way the check does not see is
  read, moved and derives as before.
- A replica on the previous release may hold, under one entity, a body
  that moves on upgrade (one typed with bit masks, or one of the bodies
  rules that differ only in the layer they read shared there) beside
  one that does not: bytes that decode as no
  rule, a body this release refuses, or one no rewriting reads.
  `Branch::upgrade_rules` installs each body that moves under its own
  identity and withdraws it, alone, from that entity; the other body
  stays there with every index under the entity, listed under
  `undecodable` or `unmapped`, and a second upgrade writes nothing.
  The release before emptied such an entity. To clear what is left, a
  user retracts its bytes (the entity's `dialog.rule/source` fact) and
  the indexes beside them.
- Of a corpus of 2039 rules the previous release stored (every way it
  types a value, the comparisons and equalities it reads untyped, and a
  `boolean/not`), the upgrade moves 1858 under their identity (the 54
  bounded by the infinity at the end of their side among them) and keeps
  37 where they are (the untyped comparisons and `==`), each deriving
  the rows it derived there, and lists 144 under `undecodable`, 132 of
  which derived rows there. No body fails the upgrade. This was measured
  against bodies `main` stored at 625cb31, after v0.5.0, in body format
  4, which v0.5.0 cannot store; no test pins it.

### A fact is its relation, entity and value, with no per-fact cause

[#1018](https://github.com/dialog-db/dialog-db/pull/1018).

A fact carried an optional `cause`, a hash reference to a predecessor
fact, from the first facts crate. It predates the history model. No
repository writer set it (a `Branch` transaction, a pull, a rule's
conclusion), and every read took an absent one as 32 zero bytes. A caller
of `dialog_corpus` could set it through the public `Fact::cause`, as a
CSV import of a filled `cause` column did, for example in
`dialog-diagnose`'s explore. It is now gone from the Rust API, and
nothing reads the content of the slot an entry stored it in. A
cardinality-one election between rows that stand equal (both
unversioned, or written by one revision) now falls straight to the hash
of the value. Before, it compared the causes first; for claims no
repository writer stored they always tied. The cause of a history claim
or revision (`dialog_corpus::history::Cause`) is a different thing and
is unchanged; it is now the only type named `Cause`.

What this changes for you:

- `dialog_corpus::Cause` (`model::Cause`) is removed, with its
  `From<&Fact>`, `TryFrom<Value>` and `From<Cause> for Value`
  conversions. There is no replacement; a claim's history lives in
  `dialog_corpus::history`.
- `Fact::cause` is removed: build a fact from `the`, `of` and `is`. A
  `Fact` serializes with no `"cause"` key. It still deserializes from a
  form that has one, which it ignores.
- `Datum::cause` is no longer public. A stored entry keeps the slot
  (see below); `Datum::default()` builds an empty entry.
- `FactView::cause` and `CheckedRow::cause` are removed, and
  `FactView::scanned` (a test helper) takes no cause.
- `Standing::cause` is removed and `Standing::new` takes only the
  version: `Standing::new(version)`.
- `dialog_query::Claim::cause` (the field and the method) is removed,
  and with it the zero hash a fact without a cause read as. A `Claim`
  serializes with no `"cause"` key. An older build, for which the key
  was required, cannot deserialize a `Claim` this release serializes;
  this release reads an older one and ignores its cause.
- The `Cause` re-exports `dialog_query::Cause`,
  `dialog_query::corpus::Cause`, `dialog_query::attribute::Cause`,
  `dialog_query::claim::Cause` and `dialog_query::types::Cause` are
  removed, with `Cause`'s `Typed` and `Scalar` implementations.
- The `.cause(...)` setters on `StaticAttributeExpression` and
  `DynamicAttributeExpression`, the `ExpressionCause` trait,
  `DynamicAttributeExpression::cause` and the fourth (`Because`) type
  parameter of `StaticAttributeExpression` are removed;
  `StaticAttributeExpression::into_parts` returns `(of, is)`.
- The `cause` term of an attribute query stays, because the stored
  spelling of an attribute premise names it (`"where": {"cause": ...}`)
  and a rule stored with one must read back and hash as it was stored.
  It is now a `Term<Vec<u8>>` rather than a `Term<Cause>`, and binds
  32 zero bytes for every claim, as it did for every claim a repository
  writer stored. A claim stored with a cause no longer binds it.
- `dialog_corpus::inspect::EntrySummary::cause` is renamed `reserved`;
  the `tree/entry` resolver still answers it as `cause`.
- CSV export (`CsvExporter`) writes the columns `the,of,as,is`, with no
  `cause` column. `CsvImporter` still reads a file an earlier export
  wrote: the `cause` column, filled or empty, is ignored, and a cell
  that is not base58, which the import refused before, is ignored too.
- The diagnose fact table has no `Cause` column.
- Data a `dialog_corpus` caller stored with a cause reads differently.
  A cardinality-one election between such a claim and another of equal
  standing (both unversioned, or written by one revision) can now elect
  the other claim: the value hash decides, where the higher cause did.

Why: the field cost a slot in every fact, row and claim and a tier in
every election. No repository writer filled it, and it invited a reader to
take it for the causal history that `dialog_corpus::history` keeps.

#### Compatibility and migration

- Nothing stored is rewritten, and every stored byte stays as it was: the
  `Datum` slot the cause took stays, first, private, with its archived and
  serde layout, so a tree this release writes has the same nodes and root
  as the previous release writes for the same facts.
- An older release reads what this release writes, and this release reads
  what an older one wrote.
- A stored entry whose slot holds a cause keeps its bytes when a clone,
  a version fold or a retirement carries it, and when a write lands beside
  it. A merge of two entries at one key keeps the winner's slot, and a
  write that builds the entry anew (an assertion of its claim, except a
  cardinality-one assertion of the value a read already returns) empties
  it, as before for a fact written without a cause. A retraction of its
  claim, or a cardinality-one write that replaces it, deletes the entry,
  slot included. Nothing reads the slot's content: it orders no election
  and binds no query `cause` term. Only whether it is filled is looked
  at, to size the entry (`payload_weight`) and in `inspect`.
- There is nothing for an embedder to run.

### A retraction a commit stages reads, mid-transaction, as the commit applies it to its layer

[#1016](https://github.com/dialog-db/dialog-db/pull/1016), fixing
[#1014](https://github.com/dialog-db/dialog-db/issues/1014).

A read through a stack in the middle of a transaction, and every rule the
commit evaluates, took each retraction the commit staged as hiding the
fact in every layer: a retraction of `x` from the primary hid
`session:a`'s and `memory:notes`'s `x` too, and one from `session:a` hid
the primary's and `session:b`'s. The commit removes the fact from the
layer it names. A staged retraction now reads exactly as the commit
applies it to that layer: one from the primary hides the row in the
primary's tree and the branch's session overlay, one from a durable
layer in that layer's tree, and one from a memory layer (a session
layer included) removes the row the layer holds or, for a fact the layer
does not hold, leaves a tombstone that hides the row beneath the layer,
the primary tree's among them. A claim a write of cardinality one
succeeds is hidden from the layer the write is bound for alone, and a
write into a durable layer succeeds that layer's own claim. A
transaction's own read through a stack reads a share of a memory layer
the stack holds as the layer with the share applied, as a round of
induction already did and as the publish lands it. Over no stack, a
share of `session:` is read the same way, as the branch's session
overlay with the share applied, both in a transaction's own read and in
a round of induction.

What this changes for you:

- A rule premised on a layer (`in: session:a`) that a commit evaluates
  reads that layer's row of a fact the same commit retracts from the
  primary, and derives from it. Before, it matched nothing: a commit
  installing a rule that copies `session:a`'s `doc/title` into `doc/copy`
  and retracting the primary's `doc/title` copied nothing.
- A rule premise that names no layer matches a fact the commit retracts
  from the primary while another layer holds it, as a read after the
  commit does. Before, it matched nothing.
- `StackTransaction::query` reads each layer as the commit leaves it: a
  fact retracted from one layer is still read in every other layer that
  holds it, and a read naming no layer finds it while any layer does.
- A write of cardinality one into a session layer through a stack reads,
  in the middle of the transaction, as that layer's only value: `w`,
  where it read `w` and the layer's earlier `x` before. The same holds
  for a durable layer such as `memory:notes`, where the write succeeds
  that layer's claim, not another layer's.
- A retraction from a memory layer of a fact the layer does not hold
  hides the fact beneath the layer in the middle of the transaction, as
  it already did once the publish landed.
- On a branch with no stack, `Transaction::query` and the rules a commit
  evaluates read a retraction from `session:` as the commit leaves the
  session overlay: a row the overlay holds is gone, and a fact it does
  not hold is hidden beneath it, the tree's row among them. Before, with
  the tree and the overlay both holding the fact, the tree's row was
  hidden too, though the commit leaves it, and a rule premised on the
  primary missed it.
- A retraction from a session layer is not idempotent, as on `main`:
  with the tree and the overlay both holding `x`, one commit retracting
  `x` from `session:` leaves `memory:` reading `[x]`, and an identical
  second commit, finding the overlay no longer holds `x`, leaves a
  tombstone and `memory:` reading `[]`.
- A retraction dispatched into `channel:` hides only `channel:`'s rows.

Why: a read over a transaction reads what its commit will leave, and a
rule the commit evaluates reads the same, so that what it derives is
what a read after the commit derives.

#### Compatibility and migration

- Which facts a commit stores, and so which a replica syncs, changes, so
  this is a breaking change: the same commit now stores a different
  fact. A commit whose rules read a layer's row of a fact the commit
  retracts from another layer writes what those rules derive from it,
  where it wrote nothing before: the commit above, installing the rule
  that copies `session:a`'s `doc/title` into `doc/copy` and retracting
  the primary's `doc/title`, now stores the copy. No format changes and
  nothing already stored is rewritten; an older release reads what this
  one writes.

### The layer a rule reads or writes is part of its identity

[#974](https://github.com/dialog-db/dialog-db/pull/974).

A rule whose premise reads a field in a layer (`in: "control:"`), or
whose head writes a field into one, is now a different rule from the
same rule reading or writing another layer, or any layer. Before, the
layer was left out of a rule's identity, as it is left out of an
attribute's and a concept's: a toggle reading its command in
`control:`, the same toggle reading it in `memory:` and one reading it
in any layer had one entity. Installing two of them on one branch
stored two bodies under that entity, and the rule stopped firing.

What this changes for you:

- A rule that names a layer, in a concept premise's field or a head
  field, has another entity than it had.
- So may a rule that names no layer but has a premise reading two or
  more fields of one attribute (`a` and `b`, both `p/c`). The release
  before read such fields by their names, so its entity could depend on
  what they were called, and two spellings of one rule could be two
  entities; this one reads them by what they bind, which is a fix. So
  may a rule whose labelling the release before cut off at 1024 leaves
  (seven or more branches alike, as "`this` knows seven people, each at
  a school in one city"), whose entity was the best of the leaves it
  reached, which the rule's names decided. Every other rule naming no
  layer keeps its entity: tests pin some to what they were, and one
  rule of two `p/c` fields to its entity before and after.
- A variable layer (`in: ?at`) is part of the identity as the variable
  the premise binds it to, labelled like any other, so which field reads
  in which layer tells two rules apart. A slot the premise leaves
  unbound still joins the fields that read in it, and is part of the
  identity as its place among the premise's unbound slots, ordered by
  the fields that read in each: a premise reading two fields in one
  unbound layer is not the one reading them in two. A slot bound to a
  blank, or to a variable nothing else reads, is an unbound slot, in
  the identity, in the stored body and in what the rule runs: two slots
  bound to one such variable read their fields in one layer, as the
  rule read back from its body does.
- What a premise's fields and layer slots are called is part of neither
  the identity nor the stored body: the canonical spelling names the
  fields `#0`, `#1`, … and the slots `#n`, … after them, each in an
  order set by what it reads and binds, so two spellings of one rule
  store one body, however fields alike in all but their names are
  named.
- A layer slot named like one of the premise's fields, or like a
  collection field's key, is a slot the premise leaves unbound: what the
  premise binds under the field's name is the field's value, so the
  field read in that slot reads in any layer, whatever the field is
  bound to (nothing, a blank, a variable, a constant). Only a slot
  bound to the field's variable reads in the layer that is its value
  (`in: ?s` with `s: ?w` and the field bound to `?w`). The premise is
  read as reading in a slot of its own left unbound, and two slots bound
  to one variable or constant as one slot, so every way of writing one
  rule has one identity and one body, however its fields and slots are
  named. This changes results: the release before found such a field's
  claims in the primary but not one held only in another layer (in
  `session:`, say), so a rule reading a field in a slot named like a
  field now derives more, the things whose field is held only in a
  layer too. A slot named `this` reads in any layer too: the premise
  binds `this` to its thing, not to a layer, so a field read
  `in: ?this` reads in any layer, as the release before reads it.
- A concept premise's field read in a constant layer (`in: "session:"`,
  `in: "control:"`) reads that layer alone. This changes results: the
  release before read such a field in any layer, so a rule laid over a
  stack with `.with(rule)`, or installed, reading a field
  `in: "session:"` derived things whose field was held only in the
  primary, and now derives only those holding it in `session:`. A field
  read in a slot the premise binds to a constant layer (`in: ?c` with
  `c: "session:"`) is that field read in that layer: the same identity
  and the same stored body.
- A field read in a layer, bound to a blank, is the field left unbound:
  one identity and one body. Two spellings of one rule store one body,
  but for a constant written as a whole number and as a float (`5`,
  `5.0`), which have one identity and two bodies
  ([#1006](https://github.com/dialog-db/dialog-db/issues/1006)).
- A premise's optional field that is dropped because it reads nothing
  (bound to nothing, a blank or a variable read nowhere else) takes with
  it the binding of a layer slot no other field reads in. A variable is
  read nowhere else once a premise written twice is read once, so a
  premise repeated beside an optional field drops the field too, and the
  rule is stored and installs. So does an absence test (`unless`)
  written twice beside an optional field bound to a variable each copy
  uses once, which the release before refused as it compiled
  (`TypeError::RequiredBindings`, the variable counted as a join) while
  it compiled the test written once. Before, such a
  rule compiled, but the body it stored kept the binding, and reading
  the body back failed with "unknown field", so the commit installing it
  was refused with `InvalidRule`. Every rule that compiles now has a
  body that reads back as it: the same identity, the same body, and the
  premises the rule runs, which a property test checks over the identity
  test's random rules, optional fields and repeated premises among them,
  and a grid over layer slots, `unless` and optional fields; a commit
  refuses a body that reads back as another identity
  (`RuleError::Forged`), so a rule that passes installs. Compiling also plans the spelling the body stores, so a rule
  whose stored spelling a reader would refuse (a variable only a
  negation reads, say) is refused as it compiles, with the error the
  reader gives (`TypeError::RequiredBindings`), rather than installed.
- The labelling keeps every symmetry it finds, two leaves of its search
  spelled alike, and tries a member of a class only when no symmetry
  found so far takes a member already tried to it. Branches of
  variables that swap together are tried once each: a rule of sixteen
  alike branches of three variables labels in milliseconds, where the
  release before cut its search off.
- A rule whose search leaves spell more than 1024 ways is refused as it
  compiles with `TypeError::Unlabellable`. The search finds every one of
  those spellings whichever leaves its symmetries let it skip, so a
  rule is refused for every way of writing it or for none. What counts
  is not a rule's size but how many ways its parts that refinement
  cannot tell apart can be spelled, multiplied over its alike parts: a
  part whose variables only fixing one of them tells apart, and that no
  permutation but the identity keeps, spells once per choice of that
  variable, and alike parts multiply. Four rings of six variables, each
  joined by a successor attribute and a permuting one (24 variables, 49
  premises), spell `6^4 = 1296` ways and are refused; three rings
  compile. So is a Steiner triple system on 15 points (35 premises of
  three fields alike). A search is also cut off past 65536 leaves, a
  guard no measured rule comes near. Before, such a rule was given the
  smallest of the spellings tried, which the names it was written with
  could decide. `rule::canonical::labelling` returns `Ok(None)` for such
  atoms, and `Ok(Some(names))` otherwise.
- A premise written more than once is the premise once: a rule with a
  premise repeated, or with two premises that differ only in variables
  each uses once, in the names they give their concept's fields or
  layer slots, or in their descriptions, has the identity and the stored
  body of the rule with it once. So `p(x, ?y1), p(x, ?y2)`, with `y1` and
  `y2` read nowhere else, is the rule `p(x, _)`, where before it was
  stored with that premise twice. An attribute premise (`the`, `of`,
  `is`) written twice is the premise once too, under `when` or `unless`.
  Before, a repeated premise that linked two head fields of one
  attribute could change the rule's identity, and a repeat written with
  its fields named otherwise was a different rule.
- An inductive head field writing into a variable layer (`in: ?at`)
  writes into the layer its body binds `at` to, whichever premise binds
  it, and a head field naming its own value as its layer (`at in: ?at`)
  writes into the layer its value names. Before, the body's `at` was
  renamed or dropped when the rule compiled, so the head wrote into the
  primary layer, and two rules writing into layers
  their bodies bound from different fields had one identity. The head's
  layer variable is now labelled with the body's.
- A deductive head field naming a variable layer the body binds
  compiles, installs and derives, laid over a read or installed. A
  deduction is stored nowhere, so its head's layer places nothing: a
  read of the field in any layer sees what the rule derives, as the
  release before reads every deductive head, a constant layer too.
- A layer is an entity. An inductive head field written in a blank
  layer (`in: {"?": {}}`), or in a variable its body binds only to
  values none of which is an entity (a `text:` field, say), is refused
  as the rule compiles with the new `TypeError::HeadLayer`. One written
  in a variable its body may bind to anything compiles, and a firing
  that binds it to something other than an entity (text naming a
  layer, a number) is refused with the new
  `CommitError::HeadLayerNotEntity`, before anything is written. The
  release before wrote such a head into the primary layer. A firing
  that binds it to an entity the stack holds no layer for fails with
  `CommitError::UnboundLayer`, where the release before wrote the
  primary too; one binding it to `memory:`, the primary's own name,
  writes the primary. A deductive head's layer places nothing, and is
  not checked.
- A deductive head with two fields of one attribute (`x` and `u`, both
  `log/x`) is refused when a read reaches the concept it concludes,
  with the error the release before gives (`covering rule: … does not
  bind variable`), whatever layer its fields name. A head field naming
  a layer had let the read fall back to the rule's heads, which read
  the two fields as one and answered rows with `x` and `u` equal. In a
  review's random corpus one such rule, whose body matches nothing,
  answered no rows on the release before and is refused here.
- A head field writing into a variable layer the body binds nowhere, or
  binds only under `unless`, is refused as the rule compiles with
  `TypeError::RequiredBindings` naming the variable. Before, such a rule
  compiled: an inductive one wrote into the primary layer, and a
  deductive one derived as if its head named no layer. Of 3554 rules of
  a review's random corpus the release before compiles, 317 are such rules and
  are refused here; at run time on the release before, 103 of them
  derived rows, 85 derived none and 129 failed in the query with errors
  of that release's own. The only rules the release before refused that
  compile here are those with an absence test written twice beside an
  optional field (above).
- An attribute premise's `in` was already part of its rule's identity;
  nothing changes for it.
- An attribute's and a concept's identities do not change.
- `Branch::upgrade_rules` reinstalls each body stored under an entity
  that is not its identity under its own, and no longer drops a second
  body stored under the same entity. It withdraws every rule fact it
  moves before it installs anything, so a rule moved onto an entity the
  upgrade empties keeps its indexes whichever entity it reaches first.
  A body stored under its identity, in other bytes, is rewritten with
  the rule's indexes, whatever else the entity holds: the upgrade never
  deletes a body that reads as the rule belonging under its entity.
- Retracting a rule withdraws every body stored for it that reads as
  that rule, in an earlier format or spelling as well as in the bytes
  this release writes, unless the same commit installs the rule again:
  under its entity, and under each entity indexed as concluding what it
  concludes, where an earlier release stored a rule whose identity has
  since moved (a body stored there without its indexes is not found;
  see below). Wherever a commit, by a statement or by a `retract!`
  rule's firing, retracts or withdraws a body, so goes every index fact
  under that entity that no body left there writes, once every write
  of the commit is in: retracting any one body of a rule leaves nothing
  of it, and retracting the last body under an entity leaves no index
  there. A body there that reads as another rule (one the release
  before stored under that entity, which `Branch::upgrade_rules` moves)
  is left, with the index facts it writes, which rules that conclude
  alike share, whatever the commit retracts. Under an entity that also
  holds a body this release cannot read, only the index facts the
  commit retracts are withdrawn. A rule a stack's layer holds is retracted there with its
  indexes; another body of it in that layer is left, inert without an
  index, as nothing upgrades a layer.

Why: two rules that fire on different facts must not share the entity
their body is stored under, or one replaces the other and neither fires.

#### Compatibility and migration

- A rule naming a layer that an earlier release stored is under its
  previous entity, which is not its identity now, so it is inert (no
  read finds it, no commit fires it) until `Branch::upgrade_rules` runs.
  The upgrade retracts its rule facts from the previous entity and
  asserts it under its identity. Two or more bodies under one entity are
  each moved; where one of them is the rule reading in any layer, which
  belongs there, it keeps its body and indexes, and every body of a rule
  that moves is withdrawn from it in the one run, however many there
  are. A rule moved onto an entity whose bodies all move away is
  installed there with every index, whichever the upgrade reaches
  first. No format changes. A rule reading or writing constant layers
  alone is stored in the bytes the earlier release wrote, unless one of
  its premises reads two or more fields of one attribute or is written
  more than once (with its fields named otherwise, say): such a rule is
  stored in its new canonical spelling, as a rule naming no layer is
  (below). Of the 148 random rules reading constant layers alone that the
  identity property test compiles, 90 are. A rule naming a variable layer
  is stored in its new canonical spelling, its slots renamed. Every rule
  the earlier release compiled compiles here but one whose head writes
  into a variable layer its body binds nowhere, or an inductive one
  whose head writes into a blank or a variable bound to no entity
  (above), and none it refused does (the same 1789 of the property
  test's 2000 random rules, whose heads name no layer).
- A rule can keep its entity and still be stored in another body: of
  those 1789 rules, 64 keep the entity the earlier release gave them
  with a body it did not write (58 naming no layer, 2 naming constant
  layers alone and 4 naming a variable one). (Before rules named their
  types, above, it was 70: six more now have another entity, which the
  names of their types give them, and `Branch::upgrade_rules`
  reinstalls them there.) An older replica holds the
  earlier body under that entity, and this release reads it as the
  rule, which fires. `Branch::upgrade_rules` lists such an entity under
  `rewritten`, withdraws the earlier body and leaves the one this
  release writes, with its indexes; a second run finds nothing.
  Installing the rule again before the upgrade adds this release's body
  beside the earlier one, and the rule fires. Retracting the rule on
  this release, with or without installing it again first, withdraws
  both bodies and every index, so the upgrade finds nothing there and
  the rule stays retracted. So does retracting a rule whose identity
  moved before the upgrade runs: the body the earlier release stored
  under its previous entity is found through its indexes and withdrawn
  with them, and the upgrade does not install it again. A body that
  arrived without its indexes (a sync cut short) is indexed nowhere, so
  a retraction made before the upgrade does not find it, and the
  upgrade installs the retracted rule again. Run `Branch::upgrade_rules`
  before retracting a rule whose identity moved, or retract it again
  after the upgrade. A rule retracted on the earlier release
  left that release's body of any rule stored beside it under its
  entity, without the indexes the two shared (two rules differing only
  in a layer, say): the upgrade reinstalls that rule with its indexes,
  as it did before.
- A rule naming no layer whose premise reads two fields of one
  attribute, or whose labelling the earlier release cut off, may be
  under an entity that is not its identity now: it is inert in the same
  way until `Branch::upgrade_rules` moves it, in its new canonical body.
  So may a rule with a premise written more than once, including two
  premises that differ only in variables each uses once, in the names
  they give their concept's fields or layer slots, or in their
  descriptions. Run
  `Branch::upgrade_rules` after upgrading whether or not your rules name
  a layer. Other rules naming no layer are left as they are; tests pin
  the entities and body bytes of rules naming no layer, or only
  constant ones.
- A stored rule whose head writes into a variable layer its body binds
  nowhere no longer compiles, nor does a stored inductive rule whose
  head writes into a blank layer or a variable its body binds to no
  entity (39 of a review's corpus of 3000 rules): `Branch::upgrade_rules` lists it under
  `undecodable` and leaves it in place, where it stays inert. So does a
  stored rule too symmetric to name within the labelling's bound
  (`TypeError::Unlabellable`), such as one of four or more alike parts
  each spelled six ways, which the earlier release compiled by cutting
  its search off and whose stored entity it could have computed
  differently from another spelling of it.
- An earlier release reads what this one writes, but finds a rule that
  moved under an entity it does not compute, so the rule is inert there:
  a rule naming a layer, and a rule naming none that moved (a premise
  reading two fields of one attribute, a labelling the earlier release
  cut off, a premise written more than once).
- A replica on the earlier release must not run `Branch::upgrade_rules`
  once a replica on this release has written a rule that moved, whether
  it names a layer or not. The earlier release decodes those bodies,
  finds them under an entity that is not the identity it computes, and
  moves each back under that identity: for a rule naming a layer, the
  entity of the rule reading in any layer, so two rules that differ
  only in their layer are again two bodies under one entity and neither
  fires; for a rule naming none, the entity it gave the rule, where this
  release does not look. Sync carries that state to replicas on this
  release, where `Branch::upgrade_rules` has to run again.

### A commit's writes on one force-split run of the tree re-shape it once

[#986](https://github.com/dialog-db/dialog-db/pull/986).

A force-split run is a stretch of the dialog search tree too heavy for one
leaf that no natural cut may split, stored as several pieces. A commit
whose writes landed on one re-checked, merged and re-shaped the whole run
for each write, and grew the merged run one entry at a time at exact
capacity. A commit now merges the run once, applies every write that lands
strictly inside it, and re-shapes it once, with the merged run sized for
the entries the writes add. The tree it produces is the same, byte for
byte.

What this changes for you:

- Nothing in the API, the stored tree or what a commit returns.
- A commit whose writes land on such a run allocates much less, and
  whether they do no longer moves its cost: `commit-succeed` allocates
  25% fewer times and asks for 89% fewer bytes, and `commit-derived`
  with its facts on a run copies 2.5 MB through `realloc` instead of
  17.9 MB.

Why: which commits paid this depended only on where their facts happened
to land in the tree.

#### Compatibility and migration

- Nothing stored or synced changes.

### A stitch keeps a buffered write when its range takes no stored entry from the node holding it

[#988](https://github.com/dialog-db/dialog-db/pull/988).

A tree persisted without `canonicalize` holds writes in the buffers of
its index nodes. An index node covers the keys past its last stored
entry up to the next node's first, and can buffer a write for one of
them. When a range handed to `TransientTree::stitch` started in that
gap, or ended before the node's first stored entry, the carve took no
stored entry from the node, dropped it, and dropped the writes buffered
in it for keys inside the range. The carve now hands those writes to
the nearest node it keeps. When the range holds no stored entry at all,
the stitch seats them in the buffer of the part beside the range. They
stay buffered either way: a stitch does not flush. Only a stitch with
no stored entry in any of its ranges, which has no node to buffer in,
writes them as entries.

What this changes for you:

- A key written to a buffered tree reads back from a stitch of a range
  that contains it. Before, a stitch, and so a `Branch::pull` over
  trees committed without `canonicalize`, could lose such a write.
- A stitch of sources that hold no buffered writes is unchanged.

Why: a buffered write is part of the tree's content, and a range of the
tree includes every write to a key inside it.

### A stitch, and so a pull, leaves the tree its entries make from scratch

[#988](https://github.com/dialog-db/dialog-db/pull/988).

`TransientTree::stitch` builds a tree from key ranges carved out of
other trees, and `Branch::pull` writes the merged tree with it. Under
byte pacing some cuts depend on more than the seam they sit on. The
frame ceiling splits an index or leaf frame heavier than the ceiling at
cuts placed from the frame's first child, the backstop splits a vetoed
stretch over `max_segment` at cuts elected over the whole stretch, and
the leaf cut that closes a vetoed stretch is decided with the weight of
the whole stretch. The stitch re-cut only the nodes on its seams, so
where a range bound or a seam between two ranges fell inside such a
frame or stretch, it kept cuts placed for the source's frame, not the
stitched one. A range that started after the last key of a node also
kept its source's separator on its leftmost links. The tree that
resulted was one no order of inserts makes, so two replicas that pulled
the same entries could hold different roots.

The stitch now merges each node on a seam with the other pieces of its
split frame or stretch and re-cuts them whole, does the same at a
trimmed outer edge, re-decides the cut that closes a stretch a seam cuts
into, and gives a trimmed left edge the empty separator all the way
down.

What this changes for you:

- A stitch, and the tree `Branch::pull` writes, has the root a tree
  built from the same entries has. Before, it could differ.
- Where a split frame or stretch touches a seam or a trimmed edge, the
  stitch also reads that frame's other pieces, and writes them again
  when their cuts move. Elsewhere it reads what it read before.
- A stitch whose single range covers its whole source still returns the
  source's root and writes nothing.

Why: the dialog search tree must be a function of its entries alone, so
replicas that hold the same facts have the same root.

#### Compatibility and migration

- Nothing stored is rewritten, and the node format is unchanged. A
  tree an older release's stitch or pull wrote in the old shape reads
  as before, and the next edit or pull that re-cuts those frames writes
  the canonical shape. A replica on an older release still writes the
  old shape when it pulls, which this release reads, so the two can
  hold the same entries under different roots until one of them re-cuts
  the frame. A diff or pull between them descends into the differing
  nodes and compares entries; no answer changes.
- Under the default format the ceiling splits a leaf frame heavier
  than three times `max_segment`, which the leaf coin leaves in trees
  of ordinary size, so a pull whose seam fell in one reached the leaf
  case. Split index frames and vetoed stretches need far larger trees
  or keys that share more than 511 bytes.

### An edit that dissolves an index cut leaves the tree its entries make from scratch

[#988](https://github.com/dialog-db/dialog-db/pull/988).

Under byte pacing, an index frame (the children between two coin cuts at
one level) heavier than the frame ceiling is split at cuts placed left
to right from the frame's first child. A delete of an index node's
first key can lower the rank of the seam at the node's left edge so it
no longer cuts, and the node then fuses into its left sibling. (An
insert at a leaf's start re-derives the same separator, so it never
does.) The fusion re-cut only the first piece of the split frame after
the seam and kept the later pieces' cuts, which had been placed from the
frame's old start. The tree that resulted was one no order of inserts
makes, so two replicas holding the same entries could hold different
roots, depending on which keys they had once held. The fusion now
re-cuts every piece of that frame.

What this changes for you:

- After such an edit the root is the one a tree built from the same
  entries has. Before, the root could depend on the order in which
  the same edits were applied, and differ from a fresh build of the
  same entries.
- An edit that did not reach this fusion writes the same nodes as
  before.

Why: the dialog search tree must be a function of its entries alone, so
replicas that hold the same facts have the same root.

#### Compatibility and migration

- Nothing stored is rewritten, and the node format is unchanged. An
  older replica may hold a tree such a fusion left in the old shape; it
  reads as before, and the next edit that re-cuts that frame writes the
  canonical one. A replica on an older release that applies such an edit
  still writes the old shape, which this release reads, so the two can
  hold the same entries under different roots until one of them re-cuts
  the frame. A diff or pull between them descends into the differing
  nodes and compares entries; no answer changes.
- Under the default format an index frame is split only where about
  three thousand children of one level sit between two coin cuts, which
  takes some 200 MB of leaves. Smaller trees never reached this.

### A peer over iroh can be watched

[#877](https://github.com/dialog-db/dialog-db/pull/877).

`memory::Watch` against an `Iroh` site was refused as `Unsupported`, so a
replica following a peer's branch had to resolve the cell again on a
timer. The watch now runs on a QUIC stream of its own: the peer answers
with the cell as it stands, then with each new state, coalesced to the
newest, so a reader that keeps reading never misses the last state the
cell takes. The peer verifies the watch's chain again before each
delivery, and every `Responder::recheck_interval` (30 s by default) while
the cell is idle. A revoked or lapsed grant ends the watch with
`MemoryError::Authorization`.

What this changes for you:

- `Responder` serves through `changes::Announcing`, a store wrapper
  that announces every successful publish and retract made through it to
  the watches following those cells. `Responder::store()` now returns
  that wrapper (`inner()` reaches the store beneath). An embedder that
  writes the same store locally writes through `Responder::store()` to be
  heard; writes made to the store beneath reach no watcher until the next
  announced one.
- `serve::Answer` has a new variant, `Watching`. A `match` over it needs
  an arm for it.
- A peer that does not know the watch command, or a channel that cannot
  stream, answers `Rejection::Unsupported`, so replication fetches
  instead.
- Each watch holds a QUIC stream open on the one connection to its peer,
  and QUIC allows 100 at once by default: a client can follow at most
  about 100 cells on one peer before its other exchanges with that peer
  wait.
- A store failure while watching is the watch's last answer: the peer
  sends it and ends the stream, and the watcher begins again.

Why: replacing polling with a live follow over the same peer-to-peer
link that already carries the blocks, without giving up the UCAN check
that every other exchange gets.

#### Compatibility and migration

- A peer over iroh can be watched: nothing stored changes and nothing is
  rewritten. The watch is a new command on the wire, on a QUIC stream of
  its own. An older peer does not know it and answers
  `Rejection::Unsupported`, and a newer replica then fetches the cell as
  before; an older replica never sends it. An embedder runs nothing, but
  writes it makes to the store a `Responder` serves go through
  `Responder::store()` to reach watchers.

### `dialog-peer-iroh` builds on iroh 1.6.0

[#963](https://github.com/dialog-db/dialog-db/pull/963). The workspace
moves `iroh` and `iroh-base` from 1.2.0 to 1.6.0, still pinned to the
exact version.

What this changes for you:

- Move your own `iroh` and `iroh-base` dependencies to `=1.6.0`. An
  `Endpoint` built with iroh 1.2 no longer fits `Channel::new`, and the
  build fails until both sides agree.
- No dialog signature changes.
- `url` moves to 2.5.9, which iroh 1.6 brings in and which follows the
  URL standard more closely. An entity with a `^` in its path is now
  written with `%5E` (`https://h/a^b` is `https://h/a%5Eb`), and
  `file://host/C:/x` keeps its host.

Why: dialog's exact pin held every embedder on iroh 1.2.0 until dialog
moved. This picks up iroh's fixes since then, security fixes included;
see [iroh's release notes](https://github.com/n0-computer/iroh/releases).

#### Compatibility and migration

- Nothing stored is rewritten. An entity an earlier release stored with a
  raw `^` in its path no longer reads, and its claims are passed over;
  assert them again to store them under the `%5E` form. An older release
  reads the `%5E` form, but passes over a claim of an entity such as
  `file://host/C:/x`, whose host it drops. `did:key:` entities, labels and other URIs with
  no `/` path are not affected.

### A rule wakes on an attribute its premise reads directly

[#968](https://github.com/dialog-db/dialog-db/pull/968), fixing [#965](https://github.com/dialog-db/dialog-db/issues/965).

A premise that reads an attribute directly (an attribute read, not a
concept premise) with a constant relation now files its rule under that
relation, as a concept premise's fields do: an inductive rule gets a
`dialog.rule/on` entry for it and a deductive rule a `dialog.rule/reads`
entry. A commit that asserts or retracts the relation wakes an inductive
rule reading it, under `when` or `unless`, and an inductive rule reading
the conclusion of a deductive rule that reads it. Before, such a rule was
stored and never woke on that relation. An inductive rule whose direct
read names its relation by a variable is refused as it compiles.

What this changes for you:

- An inductive rule with a direct read whose relation is a variable, or a
  constant that is no relation (a string), no longer compiles: it fails
  with the new `TypeError::UnnamedRelation { premise }`, which names the
  premise. It could never wake on what that read reads. A body holding
  one, written as a plain fact, is refused at commit with
  `CommitError::InvalidRule` and an `ill-typed` reason. Before, a free
  variable relation failed the install commit with `Commit-time
  induction failed: rule body: Empty selector`.
- A deductive rule may still read a relation through a variable; that
  read has no `dialog.rule/reads` entry, so a write to the relation it
  binds does not wake an inductive rule reading its conclusion.
- A commit touching a relation an inductive rule reads directly
  evaluates that rule in full rather than seeded by the commit's rows.
- New in `dialog-query`: `rule::statement::direct_reach`.

Why: a rule that is stored and silently never fires on one of its
premises looks installed and is not; and a refusal should say which
premise it refuses and why.

#### Compatibility and migration

- Nothing is rewritten, and no format or identity moves: an older
  release reads what this one writes. The entries are written when a
  rule is asserted and never recomputed, and `Branch::upgrade_rules`
  leaves a current-format body as it is. A rule an earlier release
  stored with a constant direct read therefore still has no entry for
  that relation after the upgrade, and still does not wake on it. To fix
  one, assert the rule again: its identity is the same, the commit
  writes the missing entries and evaluates the rule in full once, and
  from then on it wakes on the relation.
- An inductive rule an earlier release stored with a direct read through
  a variable relation (possible when another premise bound it) reads as
  `ill-typed` here, is not evaluated, and is answered under
  `dialog.rule/error`. Before, it fired on its other premises only.

### A leaf holding a key that does not parse is stored with its keys whole

[#970](https://github.com/dialog-db/dialog-db/pull/970).

A search tree leaf, and a novelty buffer, whose keys all share one
ordering is stored with each key split into that ordering's columns. A
claim of a value type this release does not know has a key that does
not split, and a write that built such a leaf with it failed with
`Key split into 1 components for a schema of 5`. Whether a leaf held it
beside keys of its own ordering alone depended on where the tree's
leaves split, so a pull or commit over such a claim failed on some
replicas and not others. Such a leaf is now stored with its keys whole,
as a leaf holding keys of more than one ordering already is.

What this changes for you:

- A commit, a pull and a merge over a claim whose key does not parse
  land wherever the claim sits in the tree. Before, they failed with
  `Problem accessing node: Key split into 1 components for a schema of
  5` when the claim shared a leaf or a novelty buffer with keys of its
  ordering alone.
- `PersistentSegment::from_entries` and `NoveltyBuffer::from_entries`
  encode keys that do not split into their layout's columns whole,
  under `MIXED_LAYOUT`, instead of failing. A key that splits into
  slices that do not cover its bytes still fails.

Why: #962 made every read pass over such a claim, but the write that
stores the node holding it still split every key, so a replica could
still fail to pull, depending on its tree's shape.

#### Compatibility and migration

- Nothing stored is rewritten. A leaf that could be written before is
  written byte for byte as before; only a leaf that failed to be written
  is now written, under `MIXED_LAYOUT`, which every earlier release
  reads. A newer release that reads the claim's type stores the same
  leaf split, so the two may hold the same entries under different node
  hashes until one of them rewrites the leaf.
  The difference costs reads, never an answer: a diff or a pull between
  the two descends into that leaf and compares its entries, both
  encodings of it are stored, and a merge that reproduces the other
  side's entries may record a revision of its own where it would have
  adopted theirs. Two such replicas pulling from each other with no new
  writes settle on one head.
- On the older release, a leaf that holds such a key keeps every key in
  it whole, the ones it can parse too. That costs the leaf its column
  compression and nothing else, and stays within that leaf.

### A claim whose key this replica cannot parse is passed over, and a merge reads a record's cell off its key

[#962](https://github.com/dialog-db/dialog-db/pull/962).

A claim of a value type this release does not know, which a newer
release or another implementation can write, has a key that does not
parse: the type byte says how long the value is, so nothing after it
reads. A scan, a query, a subscription poll and the induction lag
failed on such a claim, and through the lag every later commit of the
branch did too. A merge failed on a retraction or replace record whose
entity is not a URI. Each now proceeds as if the claim were absent, as
it already did for a claim whose value does not read (#884), and none
of them deletes or rewrites it.

What this changes for you:

- A scan (forward, reverse or owned), a query, a subscription poll, an
  export, a stack's read of a layer's pointers and the induction lag
  pass over a claim whose key does not parse, through
  `dialog_corpus::pass_over`. A commit after pulling one lands, and the
  lag advances past it.
- `Fact::from_key_datum_with_value` and `tree::fetch_spilled` fail with
  `DialogCorpusError::CorruptEntry`, not `InvalidKey`, on a stored key
  that does not parse, so a caller that passes over `CorruptEntry`
  passes over such a key too. A caller that matched `InvalidKey` from
  them matches `CorruptEntry`.
- A cardinality-one write to such a claim's cell still lands and leaves
  it in place, and a read of the cell now answers the written claim.
- A merge names the cell a retraction or replace record covers by the
  entity and attribute bytes of the record's key, which are the bytes
  the cell's claims are keyed by, instead of reading them as an entity
  and an attribute. A record whose entity this release does not read is
  carried, and retires the claims its writer named in that cell.
  `merge::coverage_range` answers an `Option`: `None` for a key that
  names no cell, whose record is carried and retires nothing.
- A merge leaves in place a covered claim whose key does not parse: its
  other orderings cannot be read off its key. Before, it removed the
  claim's entity-ordered key and left the other two. New:
  `merge::covered_keys`.
- A rewrite of a tree under another value encoding (`tree::rekey::rekey`)
  carries a key that does not parse as it is.

Why: a replica must not fail, or stop committing, because another writer
stored something it cannot read yet, and a newer release can add a value
type.

#### Compatibility and migration

- Nothing stored is rewritten or removed, and no format moves. A claim
  whose key does not parse stays in the tree as it was written, travels
  with pulls and merges, and reads on a release that knows its type. An
  older release still fails on it as before.

### The labelling that names a rule's variables is public

[#961](https://github.com/dialog-db/dialog-db/pull/961).

A rule's identity names its variables apart from their spelling, by
colour refinement and individualisation. That labelling is now public
over a caller's own atoms, so another crate can give its own forms an
identity the same way.

What this changes for you:

- New in `dialog-query`: `rule::canonical::{labelling, Atom}`.
- Among slots of one atom under one key, the labelling orders their
  colours by colour, not by the names of what they hold. A rule's atoms
  never hold two slots under one key, so no rule's identity changes.

Why: the notation gives a concept or a query an entity from its
canonical form, and should not carry a second labelling that could
disagree with the engine's.

#### Compatibility and migration

- Nothing stored changes. No stored rule's entity moves: a test pins
  the entities of rules with a dotted field beside a list, the one shape
  that could have repeated a key, to what they were before.

### A record built in a rule leaves out an absent optional member

[#957](https://github.com/dialog-db/dialog-db/pull/957).

A rule that builds a record of a variable an optional field binds, such
as `card == {name: ?name, retired: ?retired}` over a concept whose
`retired-at` is optional, concludes for an entity without that field a
record that does not hold the member, as tonk omits an optional field
that is missing. It concluded nothing for that entity before: the row
was filtered at the record.

What this changes for you:

- Building a map pattern leaves out a member whose variable is absent and
  of a kind that admits `Nothing`. Absent anywhere else (a required or
  untyped member, a list item, a rest), a variable still makes no value
  and the row is filtered.
- Taking a map apart binds such a member `Absent` where the map does not
  hold its key. A map missing a required member, or holding a key the
  pattern does not name, still does not match.
- A record's member keeps the optionality a premise declared for its
  variable (an optional concept field, an optional attribute's value)
  and introduces none: a variable a record alone binds is required, as
  before.
- `{name: "bob"}` and `{name: "bob", retired: "2030"}` are two values,
  and neither supersedes the other.

Why: an optional field is present or absent, and a record of it was
dropped where it was absent. Views of a list whose rows have an optional
field (a notebook's blocks) are built on such records.

#### Compatibility and migration

- Nothing stored changes, and no format moves. A record without a member
  is an ordinary map with fewer keys, which an older release reads as
  data.
- A stored rule whose body builds a record of an optional field's
  variable concludes more after the upgrade: the rows of entities without
  the field, which it dropped before. Nothing is rewritten; derived facts
  are recomputed when the rule runs.
- An older release does not match a pattern naming the optional member
  against a record without it.

### A rule that files an entry under a key its collection cannot hold is refused with `CommitError::Key`

[#955](https://github.com/dialog-db/dialog-db/pull/955).

An inductive rule whose head writes an entry of a keyed collection under
a key of the wrong shape (an uppercase name into a dictionary, a
lowercase name or text that is no base62 position into a sequence) was
refused with `CommitError::Induction`, a message. It is now refused with
`CommitError::Key { rule, error }`: `rule` is the rule's identity, and
`error` is the `FieldTypeError::KeyShape` naming the collection's domain,
the key and the collection's kind. The commit still writes nothing.

What this changes for you:

- New variant `CommitError::Key`. Matching `CommitError` exhaustively
  needs the new arm, and a caller that matched `CommitError::Induction`
  for this refusal matches `CommitError::Key`.

Why: a caller can tell a key it should fix from an induction that
failed, without reading a message.

### The greatest keys of a collection are read from its end

[#954](https://github.com/dialog-db/dialog-db/pull/954).

A reader that pages a keyed collection from its end (a chat log keyed by
position, shown a window at a time) can ask for the greatest keys of
one entity's collection, below a key it has already shown, and the read
costs what it answers rather than the collection's length.
`QueryLayer::keys` (on a branch's, a snapshot's or a stack's query) and
`TransactionQuery::keys` read what a select of the same layer reads in
reverse and stop after the count of keys. Underneath, a search tree
walks a range from its end and a corpus scans a selector in reverse,
bounded below a key by the selector's `the_less_than`.

What this changes for you:

- New: `QueryLayer::keys(of, domain, keyed, below, count)` and
  `TransactionQuery::keys(..)`, answering `CollectionKeys { keys, rows }`:
  at most `count` keys, the greatest first, each once. A `below` of the
  other kind of key than `keyed` fails with
  `DialogCorpusError::InvalidRelation`.
- A read of 50 keys from a committed line takes 50 rows and about one
  path of the tree, for a collection of 100,000 entries as of 1,000. A
  collection held in a memory store (a session overlay, a memory layer,
  a staged write) is given whole, as a forward read of it is.
- It records no demand and is no subscription: read again after a
  write.
- New: `PersistentTree::stream_range_reverse` and
  `stream_range_handles_reverse`; `CorpusExt::scan_reverse`; and
  `PersistentNode::keys_by_position`.

Why: a renderer deciding where its next window starts read every entry
of a log to find its last few.

### A poll of a subscription whose rows share one entity compares them in linear time

[#951](https://github.com/dialog-db/dialog-db/pull/951).

A poll compares the rows it derived with the rows it kept, one entity's
rows at a time, and asked of each row whether the other side held one
equal to it by scanning that side. When the rows spread over entities
that is cheap, but a subscription whose rows all share one entity (a
sequence kept under one entity's field) paid the rows squared on every
poll: a row added to 512 took 263,168 comparisons, and now takes about
1,024, in whatever order the poll answers the rows. A conclusion can now
give a fingerprint, a hash that equal conclusions share, and a row is
compared only with the rows of its fingerprint. A concept's rows give
one.

What this changes for you:

- A poll is faster. The rows it asserts and retracts, their order and
  how duplicate rows are reported do not change.
- `Conclusion` has a new method, `fingerprint`, which returns `None`
  unless a conclusion gives one. A type that implements `Conclusion` by
  hand needs no change. One that gives a fingerprint must give equal
  conclusions the same one, or a poll misses rows.
- A typed concept (`#[derive(Concept)]`) gives no fingerprint. Its rows
  of one entity are compared in linear time when a poll answers them in
  the order they were kept, apart from one change, and as before
  otherwise.

Why: saying that one block was added to a notebook should cost a poll
its blocks, not their square.

### A comparison of a keyed collection's key with a constant reads only the entries in its range

An entry of a keyed collection is a fact whose attribute is the
collection's domain, a `/`, and the key, so the entries of one entity's
collection sit side by side in the entity index in key order. A rule
that compares the key with a constant now restates that range as a range
of the attribute, and the scan reads the entries in it alone. Before, it
read every entry of the collection and the comparison dropped the rest.
The rows a query answers do not change.

What this changes for you:

- A window of 50 keys with constant bounds over a keyed collection, each
  entry joined to its message, reads 200 rows over 512 entries and over
  10,000, with its list named or free. Before, it read 1,124 and 20,100.
  It reads two rows per entry more than the window holds, because its
  rule's body runs once for each field of its head.
- A collection whose key a comparison with a constant narrows costs a
  range scan, so the planner leads with it whatever order the rule lists
  its premises in. Before, with its holder free, it cost more than a
  concept beside it and was planned after it.
- `Selector` gains an attribute range: `the_at_least`,
  `the_greater_than`, `the_at_most` and `the_less_than`, read back with
  `attribute_lower` and `attribute_upper`. Under an entity it ranges over
  the entity index, and with no entity over the attribute index.
- A window whose bounds are held as facts still reads every entry: a
  range comes only from a constant.

Why: a list kept as a keyed collection, such as a channel's log, is paged
by windows of its keys, and a window should cost its rows and not its
list.

### A commit no command reaches does not evaluate a command's rule

[#943](https://github.com/dialog-db/dialog-db/pull/943), argued in
[research/commit-side-gaps.md](research/commit-side-gaps.md), section (a).

An inductive rule is evaluated whole, not seeded, in a round where a
premise it reads changed through a deductive rule. A rule that reads a
command (a transient concept) beside such a premise was evaluated whole on
every commit that moved the derived relation, though the command had no
row and the rule could conclude nothing. A round now evaluates alone each
of such a rule's premises over a transient concept, to its first row, and
skips the whole evaluation when one has none.

What this changes for you:

- A commit that writes what a derived relation reads, and dispatches no
  command, no longer reads that relation for a rule premised on a
  command. In a notebook kept as a linked list with a recursive position
  relation, a move read 513 rows at 512 blocks and reads none.
- An insert by command reads the relation once instead of twice: the
  round after the command, whose stimulus is the rule's own write, finds
  the command gone. 1029 rows at 512 blocks, now 515.
- Rules conclude what they concluded before: the skipped evaluations had
  no row to conclude from.

Why: a structural commit in an app keeping a recursive relation over its
documents read the whole relation for nothing.

### A label is an entity, read as written

A label is what edn calls a keyword. An entity whose text is `name:` or
`ns/name:`, exactly one `:` and that `:` last, is a label. It is read and
stored as written, never through `url::Url`: its case is kept, and no URL
scheme rule rewrites or refuses it. Its bytes are what a scheme-only
URI's were, so `done:` stored by 0.5 is the label `done`, with no new
type or variant.

What this changes for you:

- New: `Entity::label(name)` builds `name:`; `Entity::is_label()` and
  `Entity::as_label()` (the name without its `:`), also on `Uri`.
- A name is one or two parts split by one `/`, each of ASCII
  alphanumerics and `* + ! - _ ' ? < > = .`, not starting with a digit
  (edn's keyword grammar, with no `:` inside). Text in a label's shape
  that breaks this (`1st:`, `/x:`, `x/:`, `a/b/c:`) is refused with the
  new `IdentityError::InvalidLabel` (`DialogCorpusError::InvalidLabel`
  through the corpus), and read back from storage as a corrupt entry
  that scans skip. Matching `IdentityError` or `DialogCorpusError`
  exhaustively needs the new arm.
- Results that differ: `Foo:` is `Foo:`, where it was lowercased to
  `foo:`; `file:` is `file:`, where it became `file:///`; `http:`,
  `https:` and the other special schemes alone are labels, where they
  were refused; `on/click:` and `a_b:` are entities, where they were
  refused. Text with two or more colons is a URI as before (`a:b:`).
- Untagged deserialization of a `Value` still tries an entity first, so
  JSON text in a label's shape decodes as a label entity: `"Note:"` is
  the label `Note`, where it was the URI `note:`. Pinned by
  `it_deserializes_label_shaped_text_as_a_label_entity`; this release
  does not change which way such text decodes.

Why: 0.6 uses labels as entities (names, `on/click`), and reading them
through browser URL rules lowercased some and refused others.

#### Compatibility and migration

- Nothing is rewritten. A label 0.5 could store (lowercase, no `/`, not
  a special scheme, such as `done:`) is stored and read with the same
  bytes by both releases.
- 0.5 reads a label outside that subset (`Foo:`, `on/click:`, `file:`,
  `http:`) as a corrupt entry and skips it in scans: a replica on 0.5
  does not see facts about, or holding, such labels that this release
  wrote.

### A rule body in format 4 or 5 holding a key this release does not know is undecodable

[#936](https://github.com/dialog-db/dialog-db/pull/936), fixes [#918](https://github.com/dialog-db/dialog-db/issues/918)

A stored rule body was read by decoders that skip a key they do not
know, so a body holding one ran as the rule without the key, under the
same entity: a key a later release or another implementation gave a
meaning was dropped, and the rule answered something else with nothing
said. A body in a format this release writes, 4 or 5, is now read
strictly. A key anywhere in it that this release does not know refuses
it as `Undecodable`, the key named: beside the rule, in its head, in a
head field, in a premise, in a concept premise's concept or field, in a
binding of a field the concept does not have, or in a term. A body in
an earlier format is read as the release that wrote it read it.

What this changes for you:

- `DeductiveRule::read`, `InductiveRule::read` and every path that
  reads a stored body (a branch's rules, a commit's judgment, the rule
  cache) refuse a format 4 or 5 body holding an unknown key with
  `BodyError::Undecodable`, whose reason names the key, the format and
  the path to the key. Such a body is inert where it is read, answered
  under `dialog.rule/error`, and refused at commit.
- A format 3 or earlier body reads as it did: a key in a struct is
  dropped, and a binding of a name its concept does not have is read
  as absent, as #932 reads it.
- A rule written through the notation or the API is not affected: only
  stored bodies are read strictly.
- New dependency: `serde_ignored`, which reports the keys a decode
  skipped.

Why: a body whose meaning this release cannot read in full should not
run as another rule. The format number guards a change a writer stamps;
this guards one it did not.

### A comparison with a constant narrows a concept's scan whatever order the rule lists its premises in

Fixes what [#924](https://github.com/dialog-db/dialog-db/pull/924)
shipped.

#924's narrowing took effect only when the rule's stored premise order
happened to put the ranged concept first. With nothing bound, the ranged
concept and the one beside it both cost a scan of a whole attribute, and
the planner took whichever the canonical spelling listed first; that
order follows the rule's whole encoding, its attribute names and its
constants included. Listed second, the ranged concept was looked up once
for each row of the other's whole scan, and its range was never read. A
concept whose field takes a range that a comparison with a constant
proves now costs a range scan, so it is planned first. The rows a query
answers do not change.

What this changes for you:

- A window of 50 positions with constant bounds, over messages that
  each hold a position and a body, reads 150 rows under every
  namespace. Before, it read 150 or 1,024 rows over 512 messages, and
  150 or 20,000 over 10,000, depending on the names of its attributes.
- A rule that compares nothing with a constant plans as before.
- The planner cannot see that a rule derives a concept, so a derived
  field costs as narrowed though no range reaches its rows, as every
  concept estimate already prices a scan a derived concept lacks; its
  answers do not change.

Why: whether a window paid for 50 rows or for its whole list should not
follow the names of its attributes.

### A credential, site secret or certificate read while another opener saves it is absent or whole

[#929](https://github.com/dialog-db/dialog-db/pull/929)

On the filesystem, a key credential, a site secret and a delegation's
certificate were saved with a plain write: the file was created, or
truncated, then written. A second opener of the same directory reading
it in between found the file empty. A credential then failed to load
with `unrecognized credential format: length=0`, a site secret loaded as
zero bytes, and a certificate already held vanished from a listing while
the same delegation was saved again. Each is now staged beside its file
and renamed into place, as archive blocks and memory cells already were.
A certificate file that already holds its certificate whole is left as
it is when its delegation is saved again. An atomic rename was not
enough for a listing: btrfs gives a name renamed over a new directory
index, so a listing running meanwhile can miss it (ext4 rewrites the
entry in place).

What this changes for you:

- Loading a credential or a site secret while another process saves it
  finds it absent, the old value or the new one. It no longer fails as
  corrupted or reads as empty.
- Listing or exporting certificates while a delegation the store
  already holds is saved again lists each certificate once. A
  certificate saved for the first time is absent until its save lands,
  and a listing running during that save may or may not include it;
  every other certificate lists. A save's staging file, named `*.tmp`,
  is not read as a certificate.
- A `Prove` racing the first save of the delegation it needs may not
  find it, as if it ran before the save; one after `save` returns does.
  A re-save of a delegation already held never hides it from a `Prove`.

Why: two processes open one profile directory (tonk's tests did, in
parallel), and a save that a reader can see half done fails that reader
for no reason it can act on.

### A standing nested fold can report each change at the level it happened

[#939](https://github.com/dialog-db/dialog-db/pull/939)

`Branch::subscribe_levels` and `Stack::levels_subscription` keep a nested
fold of any depth standing, as `subscribe_nested_fold` does, and report
a change as rows of the level it is at: one tag of one card in a
notebook of 512 cards is one changed hole of one card row, not the
notebook's record retracted and asserted again. A receiver holds the
rows in a `LevelReplica` and applies each batch to them.

What this changes for you:

- `LevelSubscription::poll` broadcasts a `LevelSnapshot` of every row
  first, and after a poll that failed, and a `LevelBatch` of
  `LevelChange`s otherwise: a row `Asserted` with its holes and the
  rows below it, `Retracted` with every row below it, or `Changed` with
  the holes whose values changed. Each is addressed by the `RowKey`s of
  its parents, outermost first. A row that moves between parents in one
  commit is a retract and an assert in one batch, with one key.
- A level whose aggregates only collect the level below or carry a
  scalar its groups query binds does not fold a group again when only
  the rows below it changed.
- Each broadcast carries a generation, counted from 0, and a `Lineage`,
  a value that names one history of the rows: a snapshot the
  subscription broadcasts begins one from its rows and the
  subscription's `QueryHash`, and a batch names the lineage it continues
  and the one its changes make. `LevelSubscription::state` gives the
  rows at the producer's current generation and lineage, so a consumer
  that joins continues the stream.
- `LevelReplica::apply` takes a batch only where it continues the
  generation and the lineage the replica holds and its changes make the
  lineage it names, and refuses it otherwise with `LevelRefused`
  (`OtherHistory`, `Unverified` or `Misplaced`), changing nothing. Two
  producers that begin with equal rows and make equal batches are at one
  lineage, and a replica takes a batch from either.
- `LevelSubscription::counts()` gives each level's refolds and recomputes
  (`LevelCounts`), outermost first. The standing fold itself is not
  handed out: a level that leaves a group unfolded holds a record whose
  collections are out of date.
- `LevelSubscription::with(statement)` lays a statement over every
  level, as `FoldSubscription::with` does. What is laid is part of the
  subscription's name (`QueryHash::laid` of the fold's hash and the
  writes laid), so two level subscriptions of one fold with different
  rules laid begin different lineages, and a batch of one does not apply
  to a replica of the other. Laid after the first poll, the next
  broadcast is a snapshot beginning a lineage under the new name.
- `PremiseQuery` stands as a plain query (implements `Standing`), so a
  rule joining a card to another entity can be a level.
- `Fold::row_key`, `Fold::projection_field` and the `GroupValues` alias
  are new, and `Fold` and `PremiseQuery` implement `Serialize`, which
  `QueryHash::of` reads.

Why: a nested fold's subscription reports a change below an outer row
as that whole row again, so a renderer diffs the notebook to find one
tag. Reporting at the level the change happened makes the batch, and
the renderer's work, the size of the change. The lineage lets a
receiver that joins late, or holds a batch from another producer, know
whether the batch applies to what it holds.

### A dictionary's entries are elected per key whatever derives them

[#937](https://github.com/dialog-db/dialog-db/pull/937)

A keyed collection holds one relation per key, and a stored read elects
each cell on its own. Once any rule concluded into a keyed attribute
under cardinality one, every entity kept one entry of it: the read
elected the stored and derived candidates of the whole collection per
entity, so two entries of one entity under two keys became one, the
greater value, stored entries of entities no rule concluded for
included. The read now elects per entity and key, as a stored read
does, whether rules stand beside stored entries, one rule derives alone,
or a rule reads the dictionary it concludes.

What this changes for you:

- A cardinality-one dictionary read with a rule concluding into it
  answers every key's entry, where it answered one per entity.
- At one key, a stored entry and a derived one compete as two stored
  claims of the cell do: the newer stands.
- Under cardinality many nothing changes: every (key, value) stays.
- A field's `max` or `min` over a keyed collection stays refused, as it
  was; now pinned by a test.

Why: a derived entry must read as the same entry asserted does, and a
dictionary's key is part of what its entry is.

### A subscription over a premise query is maintained as the rule its body is

[#935](https://github.com/dialog-db/dialog-db/pull/935)

A `PremiseQuery` that names its entity (`.this(...)`) was evaluated again
whole on every commit that touched anything its premises read: it was
never restricted to one entity. It is now maintained as a concept derived
by the same body would be. A change re-derives only the entities it
reaches, found by the delta join a rule's affected entities are found by,
over the premise query's own premises with its `this` variable as the
head. Each entity is re-derived by the query restricted to it, planned
with `this` bound.

What this changes for you:

- `Subscription::recomputes` stays at 1 for such a query across commits
  that add, change or retract its rows, through a branch and through a
  stack, its `session:` layer included. Its rows are the ones a fresh
  select gives, as before.
- New: `dialog_query::query::Body` and `Application::body`, the premises
  a query evaluates read as a rule's body, and
  `concept::query::affected::affected_by_body` and
  `elected_attributes_of_body`, the discovery over one. `body` defaults to
  `None`, so no other query changes.
- A premise query that names no entity, or holds a resolver premise
  (`syntax/analyze` and the `tree/*` resolvers read through the
  environment), is still evaluated again whole.

Why: a premise query is how a view asks `syntax/read` and
`syntax/analyze`, which no rule may hold, so a view over parsed text
paid a whole evaluation on every commit that touched what it read, where
the same body as a rule paid for the entities that changed.

### A read of an in-memory layer answers what a read of the tree answers

[#934](https://github.com/dialog-db/dialog-db/pull/934); argued in
[research/commit-side-gaps.md](research/commit-side-gaps.md), section (c).

The session overlay, a stack's memory layers and a transaction's staged
writes returned every entry in a selector's key range, where a scan of a
tree checks each entry against the selector. For a selector whose range
holds entries it excludes, such as an exact entity and an exact value under
an attribute prefix (one entry of a keyed collection), those entries reached
the query. A rule probing `{ this: ?notebook, block: { ?key: ?this } }` with
both bound answered once over committed facts and failed over the same
facts in the overlay.

What this changes for you:

- That read, and any other whose range can hold entries the selector
  excludes (a prefix or name shape beside an exact component, a value
  after a free attribute), now answers over an in-memory layer as it does
  over the tree. The keyed probe used to fail with `Cannot assign
  variable` (`EvaluationError`). Reads with value bounds were checked
  already (#924); they keep the check.

Why: a query's answer must not depend on whether its facts are committed
yet.

### An optional field a premise leaves blank, or binds to a variable used once, is left out of the rule

[#932](https://github.com/dialog-db/dialog-db/pull/932), fixes [#922](https://github.com/dialog-db/dialog-db/issues/922)

A premise that left an optional field blank read the concept without
the field, but kept the field's binding under its authored name. The
stored body bound a field its concept did not have, and the name was
hashed into the rule's identity, so two rules that differed only in
what they called that field were two rules. A premise now drops the
binding with the field. And since binding an optional field means
present or absent, a variable nothing else reads binds nothing there:
such a field is left out as a blank is.

What this changes for you:

- A premise binding an optional field to a variable used once, to a
  blank, or not at all is one rule, under one identity: the rule that
  does not read the field. Such rules move to that identity.
- A stored body binds only its concept's entity, its fields and the
  variable layers they read. A body an earlier release stored with
  another binding is read without it.
- New: `TypeError::UnknownField`. A premise an author writes that binds
  a name its concept does not have (a misspelled field) is refused with
  it, where it compiled before with the binding carried and reading
  nothing. One whose misspelled variable the head reads is refused as
  before, with `TypeError::UnboundVariable`.
- Under `unless`, an optional field bound to a variable used once
  compiles, as a blank there does, and tests what the concept without
  the field tests: its required fields. On a required field it is still
  refused (`TypeError::RequiredBindings`).

Why: a field name, or a name nothing reads, should not make another
rule.

#### Compatibility and migration

- 0.5.0 stored such rules with the field's binding, under entities this
  release does not give them. `Branch::upgrade_rules` reinstalls each
  as the rule with the field left out, under its identity here.

### A comparison with a constant narrows the scan of a concept's field

[#924](https://github.com/dialog-db/dialog-db/pull/924)

A rule that reads a concept and compares one of its fields with a
constant, such as `segment { number }` over `message` with
`?number >= 150` and `?number < 170`, read every row of every attribute
of the concept and let the comparison drop nearly all of them. The scan
of that field now reads the range of the value index the comparison
keeps, and the rest of the concept is read for the rows it finds. The
comparison still filters each row, so the rows a query answers do not
change.

What this changes for you:

- A field of one type takes the range: `natural:`, `text:` (a window of
  fractional position keys from `"a0"` to `"b0"` too), `entity:`, and
  `integer:` compared with negative literals. A window of 50 positions
  over 200 messages, each with a position and a body, reads 150 rows
  where it read 400, and 150 over 512 or 10,000 messages.
- Only a comparison with a constant narrows. A window whose bounds a rule
  reads from the facts of a window entity, as a display moved by a
  command does, reads every row of the list as before: 1,026 rows of 512
  messages, 20,002 of 10,000.
- A live query of such a rule wakes for a write inside the range and not
  for one outside it.
- A field takes the range only when the range cannot change its rows: a
  required field with no pick or `last`. A field under `max`, `min` or
  `top`, an optional field, a collection, a field a rule derives, and a
  field of `float:32`, `float:` or `natural:16`, which can round or narrow
  a stored number, are read as before.
- A field of `integer:` compared with a non-negative literal is read as
  before, all 400 rows of that window: the literal types as natural, its
  kind has no meet with the field's, and an integer field also reads
  values stored under other number types, so a signed range alone would
  drop rows.
- `dialog_corpus::ValueBound` has a new field, `narrowing`, and
  `dialog_query::Header` a new field, `proved`. Code that builds either
  with a struct literal sets them: `narrowing: false` and `proved: None`
  keep what it did before.

Why: a window of a sorted list paid for every row of the list to show the
rows of one window. A window over an `integer:` position with bounds of
zero or more still does, until a range can span number types.

### Two attribute scans with a value range join every entity they share

[#924](https://github.com/dialog-db/dialog-db/pull/924)

A query of two attribute premises under cardinality many, each with a
value term whose kind holds an interval, was planned as a merge join on
the entity. A scan with a value range reads the value index, so its rows
come in value order, not entity order, and the merge lost rows: 200
entities that each hold both attributes answered 1 row. Such a scan now
says it comes in value order, and it stays out of a merge join.

What this changes for you:

- A query of two such scans answers each entity that holds both, where
  it could answer fewer rows before.
  `it_keeps_a_scan_that_reads_a_value_range_out_of_a_merge_join` answers
  1 row of 200 without this change.

Why: a merge join is correct only over inputs in the order it joins on.

### A subscription takes a rule laid over it, as a query does

A rule laid over one query (`branch.query().with(rule)`) is resolved by
that query and stored nowhere, but a subscription had no such form: a
standing query whose rule was not committed had to lay it on the
branch's session overlay, where every other read of the branch saw it
and whoever laid it had to count its holders to take it off. A
subscription now takes the rule itself: `branch.subscribe(query)
.with(rule)`, `branch.subscribe_fold(fold).with(rule)` and the stack's
`subscription` and `fold_subscription` alike, and a nested fold's
subscription at every level. Each poll resolves the rule as a query
resolves one laid over it, and a change to a fact the rule reads
arrives as a delta.

What this changes for you:

- New: `Subscription::with(statement)` and `FoldSubscription::with(statement)`,
  chainable. Laid after a poll, the next poll evaluates afresh rather
  than maintain what was kept without it, and answers what the statement
  adds and takes away. On a `NestedFoldSubscription`
  it is laid over every level, so a rule laid once derives what any
  level reads. What is laid is read beside the branch on every
  evaluation, as a query layer's changes are; it is not committed, not
  written to the session overlay, and a subscription or a query that
  does not lay it does not see it.
- A subscription is identified by its query and what is laid over it:
  `Subscription::identity()` is the query's `QueryHash` with nothing laid,
  as the shared stack subscription names it, and `QueryHash::laid` of the
  statements with some laid. Two subscriptions of one query with
  different rules laid are named apart.
- `Delta` is defined in `dialog_query::query` and re-exported from
  `dialog_repository` at the path it had, so code naming
  `dialog_repository::Delta` is unchanged.
- The shared stack subscription, `Stack::subscribe`, which hands one
  evaluation to every reader of the same query, takes no rule: readers
  share it by the query's identity alone.

Why: what a standing query needs of a rule is the query's, as it is for a
one-shot query; laying it on the shared overlay made it everyone's.

### A rule binding an optional field to a variable used once is stored as the rule it is

[#921](https://github.com/dialog-db/dialog-db/pull/921)

#893 spelled a body variable used once as a blank in a rule's identity,
and the body stores that spelling. A concept premise drops an optional
field it binds to a blank, so a premise binding an optional field to a
variable nothing else reads was stored as a body that decoded to another
rule: the rule without the field, under another identity. A commit
refused such a rule as forged (#903), and `Branch::upgrade_rules`
refused to reinstall one an earlier release stored. Such a variable now
keeps its name in the identity and the body, as it did before #893, so
the body decodes to the rule it was stored as.

What this changes for you:

- A rule whose premise binds an optional field to a variable used once
  can be asserted in a transaction again, and `upgrade_rules`
  reinstalls the 0.5.0 bodies of such rules instead of failing.
- Such a rule has the identity it had before #893, and moves from the
  one #893 gave it. A variable used once on a required field, or on no
  field of a concept, is still a blank.
- What such a premise means is unchanged, and is now decided: binding an
  optional field to a variable means present or absent, as in 0.5.0.
  A rule says presence with a required field or an attribute premise.

Why: a stored body must decode to the rule stored under its identity,
and #893 is correct only where a blank means what the variable meant.
On an optional field a blank drops the field from the premise.

#### Compatibility and migration

- 0.5.0 stored such a rule with the variable named, under an entity
  this release does not give it. `Branch::upgrade_rules` reinstalls it
  under its identity here; before this fix that upgrade failed, refused
  as forged.

### No entity can be built that this dialog would not read back

[#890](https://github.com/dialog-db/dialog-db/pull/890)

An entity this dialog stores is a URI in its canonical rendering, holding
no whitespace or control character. A parse renders what it is given and
refuses whitespace and controls. `Uri::stored_unchecked` adopted a string
as it was, and the check of a stored string admitted whitespace, which a
canonical rendering can still hold in an opaque path (`user:a b`): so a
read could yield an entity a parse refuses, and a write of it stored a
claim no read takes back as stored. Now one check decides what is
stored, `Uri::check_stored`, and it refuses whitespace and controls. It
returns a `Checked` proof, which only it makes, and `Uri::from_checked`
adopts the string from that proof. `Uri::stored_unchecked` is gone.

What this changes for you:

- A stored claim whose entity, or whose entity value, holds whitespace
  or a control character is a claim this replica cannot read, as an
  uncanonical one already was. Every read passes it over: a scan, a
  cardinality-one read and a lookup by value answer the other claims and
  do not fail. Before, a read yielded the entity as stored.
- `Uri::check_stored` returns `Result<Checked<'_>, IdentityError>`
  instead of `Result<(), IdentityError>`, and refuses whitespace and
  controls as `IdentityError::CorruptEntry`; so do `Uri::from_stored` and
  `Entity::from_stored`.
- `Uri::stored_unchecked` is removed. `Uri::from_checked` takes its place
  for a string `Uri::check_stored` admitted.
- A parse whose rendering a read would not adopt as stored is refused
  with `IdentityError::InvalidUri`, by `Uri` and `Entity`'s `from_str`,
  `TryFrom` and deserialization. `url` renders some inputs to a string
  its own parse renders otherwise: `file://a/\H:#` renders
  `file://a/H:#`. Before, such a parse succeeded and its entity was
  written, and no read took it back.
- No commit refuses an entity it is handed: the parse check above makes
  every `Entity` one this dialog reads back, so the write checks
  nothing.

Why: what a read yields should be what a write may store, decided by one
check that cannot be skipped, rather than a second check at every write
for entities a read should never have built.

### A standing fold can keep records collected by another fold

[#908](https://github.com/dialog-db/dialog-db/pull/908).
A fold can project its group and aggregate fields into one composite
value, and another fold can collect those values into a nested answer.
A fold can collect a group's distinct values as a list.

What this changes for you:

- `Fold::with_projection` builds a record from a fold's row, and that
  fold can be the input of an outer `Fold`. It refuses, when the fold is
  built, a field the fold already binds
  (`TypeError::ProjectionField`), a pattern naming a variable the fold's
  rows do not bind, or a blank (`TypeError::ProjectionVariable`), and a
  pattern naming an aggregate with no identity, `min`, `max`, `avg`,
  `last` or `top`, over a variable the groups query does not bind
  (`TypeError::ProjectionWithoutIdentity`): a group with no inputs has
  no value for it, and would drop out of the fold that collects the
  projection. Over a variable the groups query binds, such an aggregate
  carries a scalar of the group, as `min(?title)` carries a to-do's
  title, present also for a to-do with no inputs. A group whose grouping
  field the pattern names is absent has the projection absent, and the
  other groups fold as before.
- `Application::binds` says which variables a query's rows bind, where
  the query can say: attribute, concept and premise queries and folds
  do. A fold over a groups query that cannot say refuses every
  aggregate with no identity in a projection.
- `Branch::subscribe_nested_fold` and `Stack::nested_fold_subscription`
  take one nested fold of any depth and keep every level standing: each
  level is a standing fold over the level below, so a commit is folded
  again in memory at each level it reaches and no level is evaluated
  again whole. The levels come from the fold's type through the
  `Standing` trait, which attribute and concept queries and folds
  implement; a query type of another crate stands as a plain query by
  implementing it with `type Standing = Subscription<Self>`. The Stack
  form reads the stack's layers, as `Stack::fold_subscription` does; the
  Branch form reads the branch. `NestedFoldSubscription<G, Q>` names the
  subscription of a fold whose groups are `G` and whose inputs are `Q`.
- `Aggregator::Distinct` folds a group to the list of its present
  values, each once by identity as `count-distinct` counts them: the
  natural 3 and the float 3.0 are listed once, as the natural. No rule's
  `reduce` spells it. It has no running value, so a standing fold builds
  it again from the group's rows when a row of the group moves.
- `Aggregator::has_identity` says whether a fold gives a value over a
  group with no inputs.
- `TypeError` has three new variants.

Why: a notebook can collect to-do records, each with its own collection
of tags, with the same engine operations for a select and a subscription.

### Every rule that compiles is stored, and `this()` and `encode()` are total

A premise that reads an attribute directly (`AttributeQuery`, an
optional attribute read, ranked or not, with its relation, entity,
value, cause and layer each a constant, a variable or a blank) had no
spelling in a stored body. A rule holding one had no identity, could
not be registered and could not be asserted. It now has a spelling: an
`assert` of `the`, `cardinality`, `pick` and `optional`, read `where`
`of`, `is`, `cause` and `in`, in the lowest format that says the rest
of the body (format 4, or 5 beside a pattern). Such a rule has an
identity, is registered and is stored under it like any other. A
concept's own rule and its selecting rules spell themselves only when
their identity or body is asked for, so reading a concept does not pay
for a spelling it never uses.

What this changes for you:

- `DeductiveRule::try_this`, `DeductiveRule::try_encode`,
  `InductiveRule::try_this` and `InductiveRule::try_encode` are gone.
  `this()` and `encode()` return `Entity` and `Vec<u8>` for every rule.
  `DeductiveRule::compiled_identity()` is the identity of a rule that
  compiled with its spelling, and `None` for a rule a concept writes
  for itself whose spelling has not been taken yet: what keys a plan,
  a memo or the registry's order by identity uses it.
- `migration::rule_identity_v2` returns `Entity`, not `Option<Entity>`.
- `EvaluationError::RuleWithoutIdentity` is gone, and
  `RuleRegistry::register` no longer refuses a rule for having no
  identity. A `match` over `EvaluationError` naming it loses an arm.
- A rule whose body reads an attribute directly can be asserted in a
  transaction and is stored, read back and derives from a branch loaded
  afresh.

Why: a rule that runs should be a rule that can be written down. A
rule the API could build and run, but not store or name, was one the
analysis could not set aside and a replica could not share.

### A write under cardinality one through a stack succeeds what a rule in its own layer derives

A write under cardinality one succeeds what a read of its cell returns,
and a read returns the newest of the cell's stored claims and the values
rules derive into it. A commit asks once per relation whether any rule
derives it, and only reads the derived values when one does. That
question read the primary's tree, its overlays and the staged layers,
not the stack's memory layers, so a rule held only in a stack's own
layer, `session:`, was taken for no rule. A write over a value it
derived, newer than a stored claim, elected the stored claim and
retracted it, though no read returned that claim. The commit now asks
the stack's memory layers too, as a read of the relation does.

What this changes for you:

- A cardinality-one write through a stack, into a cell a rule in one of
  the stack's memory layers derives, retracts no stored claim older than
  the derived value. It used to retract the newest stored claim.
- A rule written `.at(session_layer())` is pinned as the stack's alone:
  its body is not in the tree, it derives for that stack's queries and
  subscriptions, and a second stack or a second replica after a sync
  sees none of it. That was so before; the tests are new.

Why: a write's meaning should not depend on where the rule deriving the
cell is held.

### A rule with a comparison runs its body once for all its fields

[#901](https://github.com/dialog-db/dialog-db/pull/901)

A concept read through one rule takes each field from one run of the
rule's body only when the body binds at most one row per entity. A
comparison (`<`, `<=`, `>`, `>=`) or an equality in the body made the
engine assume it might bind more, so the body ran once per field of the
head and the fields joined on the entity. A rule that reads a window of
a sorted list, such as `segment { number, text }` over `message` with
`?number >= 150` and `?number < 170`, paid for each field of its head
once more for every other field. Such a body now runs once.

What this changes for you:

- A body that holds comparisons, and equalities with one side a
  constant or a variable an earlier premise determined, reads about F x
  N facts for F fields over N rows, where it read F x F x N. A segment of
  5 fields over 200 messages reads 1,200 rows where it read 6,000.
- The rows a query answers do not change.
- `Subscription::counting` and `Subscription::rows_read` are new: a
  subscription built with `counting()` counts the rows its fact scans give
  to its evaluations, to compare across polls, a row held by several
  layers once. One without it counts nothing and pays nothing, and its
  `rows_read` is `None`.

Why: a comparison only removes rows and an equality with one side known
adds none, so a body that holds them still binds one row per entity, and
running it once per field cost the square of what the read needs.

### A commit refuses a rule body that does not compile here

[#903](https://github.com/dialog-db/dialog-db/pull/903)

A rule installed through the API compiles before it is written, but a
transaction could also write `dialog.rule/source` as a plain fact, and a
body that is no rule here landed: inert where it was read, and answered
under `dialog.rule/error`. A commit now judges every rule body it writes,
bound for the primary or into a layer, and refuses the first that is no
rule under the entity it is written under. Nothing of the commit is
written. A body that arrives from elsewhere (a pull, a merge, another
implementation) is not judged when it arrives: it stays inert where it
is read, as before.

What this changes for you:

- New: `CommitError::InvalidRule { rule, reason: RuleError }`. A
  `match` over `CommitError` with no wildcard arm needs one more arm.
- A commit that writes a `dialog.rule/source` body that is undecodable,
  ill-typed, in a format this release does not read as it stands, or
  stored under an entity it does not hash to now fails with it, where
  it landed before. That includes a body copied from an earlier
  release's store into a transaction: land such data the way a pull
  does, or reinstall the rule through the API.
- A rule that closes a cycle with the rules a branch holds is not
  refused: that is a property of the rule set, not of the rule, and it
  is still set aside where it is read.

Why: a rule that would not compile is refused when it is asserted, and
writing its facts by hand is asserting it.

### The engine declares `syntax/read` and `syntax/analyze`, and a dialog crate supplies their code

[#900](https://github.com/dialog-db/dialog-db/pull/900), in place of
[#894](https://github.com/dialog-db/dialog-db/pull/894). The engine now
declares two more by name and by their cells: a formula `syntax/read`
(a text in, a row a form out) and a resolver `syntax/analyze` (a
document's forms in, at once, a row a thing said of one of them out,
its `at` naming which). Their implementation is not the
engine's. The notation supplies it to the environment a query runs in,
through `Holds`, and a premise asking one finds it there. Both are asked
in a query of premises that no rule holds.

What this changes for you:

- New: `dialog_query::supplied`, with the traits `SyntaxRead` and
  `SyntaxAnalyze`, `supply_read` and `supply_analyze` (hidden from the
  docs, for dialog's own crates alone: what they hold is what every
  query through that environment means by the name), the premises
  `SyntaxReadQuery` (`FormulaQuery::SyntaxRead`) and
  `SyntaxAnalyzeQuery` (`ResolverQuery::SyntaxAnalyze`), and `Facts`,
  the reads an analyzer makes through the query's environment.
- New: `dialog_query::query::{PremiseQuery, PremiseRow}`, a query of
  premises planned as a rule's body is and asked with no rule. It needs
  no entity: its rows are the values it selects, and the entity a
  variable binds only when asked with `.this(variable)`
  (`PremiseRow::entity`, `values`, `get`). So
  `syntax/read` of a constant text, alone, answers on a branch holding
  nothing. A selected variable a row binds to no value is absent from
  that row.
  `TypeError::UnselectedVariable` refuses one that selects what no
  premise binds.
- `syntax/analyze`'s `forms` is a list, the document's forms in the
  order written, refused as `TypeError::KindMismatch` when a premise
  gives it a constant that is not one. No fold builds an ordered list
  from rows, so a query cannot gather it from `syntax/read`'s rows:
  the caller gives it, a constant or a list a fact holds.
- A premise asking either where the environment holds no implementation
  fails the query with `EvaluationError::Unsupplied`, naming it, before
  a row is read. It never answers nothing.
- A row an implementation gives is held to the cells declared here.
  `EvaluationError::UndeclaredOutput`, `MissingOutput` and
  `MistypedOutput` fail the query, naming the formula and the cell.
- A deductive or inductive rule holding either is refused when it is
  compiled, built directly or read from data, with
  `TypeError::SuppliedInRule` (from `AnalysisError::SuppliedInRule`).
- What an analyzer reads through `Facts` is the query's demand, as a
  scan's is: a subscription over it is evaluated again when a fact it
  read changes, and left alone otherwise.
- `FormulaQuery`, `ResolverQuery`, `TypeError`, `AnalysisError` and
  `EvaluationError` have new variants. None of them is
  `non_exhaustive`, so an exhaustive `match` outside this crate needs
  the arms.

Why: the maintainer, 2026-11-26, wants a query to read a source and
analyze the form it gives, with neither step storing anything, and the
point other code reaches the engine through locked down: "define formulas
in the one crate and then implement them in the other through traits".
The names and the cells are the engine's, so no crate adds a formula;
`Holds` is open, so any code holding the environment can supply an
implementation. A built-in formula is on every replica. One whose
implementation comes from another crate is only where that crate is
linked, and what it does would become part of what a stored rule means,
so no rule holds either yet. Opening rules to them is that refusal
removed, once that behaviour is versioned in what a replica stores and a
replica lacking an implementation judges such a rule at rule assembly.

#### Compatibility and migration

- Nothing a replica stores or syncs changes. A rule written as data can
  name `syntax/read` or `syntax/analyze`, which now read back, but
  every rule holding one is refused when it is compiled, so none is
  stored. An older release does not know either name.

### A body variable used once is a blank in a rule's identity

[#893](https://github.com/dialog-db/dialog-db/pull/893)

A rule's identity hashes its canonical spelling, which already ignores
how its variables are named and the order its premises are listed in.
It did not ignore whether a variable used once was named: `_` is a
blank, and a named variable no other place reads matches what a blank
matches, yet the two spelled two rules, under two entities, and a space
holding both fired both. A body variable used once, in a premise that
reads facts (a concept, an attribute, an optional attribute, inside
`unless` too), is now spelled as a blank, in the identity and in the
spelling the rule runs under. A formula, a resolver and a constraint
keep their names.

What this changes for you:

- Two rules that differ only in `_` versus a variable used once are one
  rule, with one entity. A rule with no such variable keeps its entity.
- A rule whose variable is used once moves to another entity. Its
  `this()` and `migration::rule_identity_v2` return the new one.
  Generation 2 is the generation of the next release, which no tag has
  computed yet, so `IDENTITY_GENERATION` stays 2.
- A head field no premise binds is still refused when the rule
  compiles (`TypeError::UnboundVariable`), and a named variable only an
  absence test uses is still refused (`TypeError::RequiredBindings`):
  only the blank spelling of such a test compiles.

Why: a rule's entity should be one per rule, not one per writer's
habit of naming what it does not read.

### A claim this replica cannot read yet is treated as if it did not exist

[#884](https://github.com/dialog-db/dialog-db/pull/884)

A replica takes claims from writers it does not control, such as another
implementation it syncs with, and a pull checks no claim's value. Such a
writer can store a claim this replica cannot read yet: text that is not
UTF-8, an entity value that is not a URI, or one that is a URI but not
in its canonical rendering. Reading a cell that held one failed, a
cardinality-one write to the cell was refused, and an entity stored as
`Ref:qq` read as `ref:qq`, a value no claim stored. Every read and write
now treats such a claim as if it were absent, the way a row whose entity
or attribute column does not read already was.

What this changes for you:

- A cell holding an unread claim answers its readable claims: a
  cardinality-one read elects among them, so an older readable claim
  answers where an unread newer one stands, and a cell holding only
  unread claims answers nothing. A read of every claim, a rule's
  read, a subscription, an export and induction pass it over. None of
  them fails on it.
- An entity value stored in a rendering other than its canonical one is
  unread: it no longer reads as the entity it would parse to.
- A cardinality-one write to a cell holding an unread claim of the
  written value's stratum, read off the claim's key without decoding
  it, lands and evicts it: its keys are erased and the written claim's
  record supersedes its version, so every replica that pulls the write
  evicts it too. An unread claim of another stratum is left in place, as
  a readable one is. A cardinality-many write or a retraction beside it
  lands and leaves it in place. A write that changes nothing evicts
  nothing.
- A claim whose value type this release does not know has a key that
  does not parse, so neither its stratum nor its other orderings can be
  read off it: a cardinality-one write to its cell lands and leaves it
  in place, and every read passes it over (see "A claim whose key this
  replica cannot parse is passed over, and a merge reads a record's cell
  off its key", above).
- Every claim passed over goes through `dialog_corpus::pass_over`, which
  logs it (`tracing::warn`) and returns an `Unread` naming its key
  and why. No query or commit result reports them yet.
- `FactView::checked_or_passed_over` validates a row as `checked` does,
  passing over an unread one.
- A history read (a revision's claims, a claim's lineage) still fails
  on a record whose value does not read.

Why: a replica cannot refuse what a writer it does not control has
stored, and must not fail, or answer a value no claim holds, because of
it.

### A whole number and a float compute as floats

[#892](https://github.com/dialog-db/dialog-db/pull/892)

A formula over a whole number and a float (`math/sum`, `math/difference`,
`math/product`, `math/quotient`, `math/modulo`) gave no row, with no
error, and a fold's `sum` over whole numbers and floats in one group
failed. A read of the number band yields each number as its narrowest
type, so a rule that compiled met this on the data alone: `3 + 2.5` over
an untyped or a `number:` read derived nothing. Such a pair now computes
as floats, each whole number read as the float nearest it, and a `sum`
over a group mixing them sums as floats. Two whole numbers compute as
before, a natural and an integer as the integer they make.

What this changes for you:

- `3 + 2.5` is `5.5`, `-5 + 2.5` is `-2.5`, `3 * 2.5` is `7.5`, where
  each was no row. A field that reads the result through a narrower type
  reads it as a stored float is read: `natural:` floors `5.5` to `5`.
- A whole number past `2^53` mixed with a float loses what a float
  cannot hold: `2^53 + 1` plus `0.5` is `2^53` as a float.
- `sum` over a group holding whole numbers and floats is the float sum.
  It failed with "mixed integer and float inputs". The whole numbers sum
  exactly first and their total meets the floats once: `2^53 + 1`,
  `-(2^53)` and `0.5` sum to `1.5`. Whole numbers whose total overflows
  fail the group, as they do without a float.
- A rule whose two operands are declared of two number types
  (`natural:` and `float:`) is still refused when it compiles.

Why: a rule that passes analysis must not drop a row because of the type
a number happened to be read as; computing at the wider precision and
letting a narrower reader truncate the result is what a stored float
already gets.


### A query reports the rules it left out, as it runs

[#889](https://github.com/dialog-db/dialog-db/pull/889)

A rule a branch holds that did not compile here works as if it were not
there (see the entry below on `dialog.rule/error`), and a query whose
derivation reaches one answered without it and said nothing. A query
now comes with a report of what it left out. The report is filled as
the query runs and readable at any point: the rules of a concept are
assembled before the first row that concept gives, so a report read
when a row arrives already lists the rules left out of what produced
it. A report read before the rows are first polled is empty, since
the query has not run yet. Nothing has to be drained to read it, and
dropping the query early loses nothing reported. Only rules the
query's derivation reaches are reported.

What this changes for you:

- `SelectQuery::perform` (a branch's `query().select(..)`) and
  `TransactionSelectQuery::perform` (a transaction's `query()`) return
  `dialog_repository::Answered<S>`, a stream of the same rows as
  before, so code that reads rows is unchanged. Code that named the
  returned type as `impl Output<..>` still compiles; code that relied
  on it being exactly the inner stream type does not.
- New: `Answered::report()`, a `Report` handle; `Report::entries()`,
  what was reported so far; `Report::stream()`, each entry as it is
  reported, ending when the query's stream ends or is dropped; and
  `Answered::try_report()`, which drains the rows and returns them with
  the report.
- New: `dialog_repository::Entry`, `#[non_exhaustive]`, with
  `RuleSkipped { rule, concludes, reason: RuleError }`. `concludes` is
  the `on:` entity of the relation the rule would have concluded.
- A rule left out for closing a cycle is reported too, as
  `RuleError::Cycle`.

Why: a query that answers without a rule it would have used should say
so, and say it while it runs, not only after every row is read.

### One number held as two types groups, counts and joins as one

[#888](https://github.com/dialog-db/dialog-db/pull/888)

A fold grouped its rows by the encoding of their key values, counted
distinct values by their encoding, and a rule's memo of rows looked a
bound entity up by its encoding, and each encoding tells the types of a
number apart: `3` and `3.0` made two groups, counted as two distinct
values, and missed each other in the memo. A variable joined across two
premises held whichever representation bound it first, so a join
answered `3` or `3.0` depending on the order the plan ran its premises
in. Keys, distinct counts and the memo now go by a value's identity, as
the band keys numbers, and the narrowest type stands for the number, as
a read of the band yields it: a group of `3` and `3.0` is one group
keyed `3`, `count-distinct` of them is 1, and a variable bound to both
holds `3`, whichever came first.

What this changes for you:

- A fold over rows whose group field holds one number as two types gives
  one row for that number, its key the narrowest type. It gave one row
  per type.
- `count-distinct` counts one number held as two types once, folded or
  run as a subscription steps it.
- A variable a join binds to one number in two types holds the narrowest
  of them. It held the first.
- A fold's rows come out in the order of the new keys, which differs
  from the order before for groups keyed by more than one value.
- `Value::narrower` is new: whether a value is a narrower representation
  of a number than another.

Why: an answer must not depend on the type a number happened to be read
as, or on the order a plan ran its premises in.

### A rule a branch does not evaluate is answered under `dialog.rule/error`, with its kind

[#883](https://github.com/dialog-db/dialog-db/pull/883)

A rule that does not compile reaches a branch only from elsewhere (a
replica on another release, another implementation, a writer of raw
`dialog.rule/*` facts), and works there as if it were not there. Why
was answered by two relations: `dialog.rule/invalid` for a body this
release does not read, and `dialog.rule/quarantined` for a rule the
program analysis sets aside for closing a cycle. Both now come from one
judgment, `RuleError`, and one more relation answers every such rule:
`dialog.rule/error`, valued with a diagnostic that begins with its kind.
A body that decodes and does not type-check is now told apart from
bytes that are no body.

What this changes for you:

- New: `dialog.rule/error`, answered for every rule a branch holds and
  does not evaluate, never stored. Its value is `<kind>: <message>`,
  the kind one of `older`, `newer`, `forged`, `undecodable`,
  `ill-typed` or `cycle`.
- New: `dialog_repository::RuleError`, with `code()` and
  `depends_on_other_rules()` (true for a cycle only, which lifts once a
  rule of it is retracted).
- New: `DeductiveRule::read` and `InductiveRule::read`, which return
  `dialog_query::rule::body::BodyError` (`Undecodable` or `IllTyped`).
  `decode` is unchanged and returns the same strings.
- `dialog.rule/invalid` and `dialog.rule/quarantined` answer as before,
  with one difference: an inductive body stored under an entity it does
  not hash to is now listed under `dialog.rule/invalid` as forged.
  Induction already left it out; the relation did not say so.
- A body that is no rule is judged once per process and remembered, as
  a body that is one always was. Before, every query that met it
  decoded it again.

Why: a rule that did not compile is one kind of thing whatever the
reason, and an embedder should find it, and why, in one place.

### A cardinality-one write succeeds only the claims of its own type

[#882](https://github.com/dialog-db/dialog-db/pull/882)

A value of another type under an attribute is a claim of another
relation, and a typed read already elects only among the claims its
type reads (#875). The write side did not follow: asserting a value
under cardinality one retracted the cell's newest claim of any type, so
writing `"hello"` where a cell held `3` removed the `3`, and a `natural:`
reader of the cell lost its value to a write it could not see. A
cardinality-one write now succeeds only the newest claim of its own
stratum, and leaves the claims of every other stratum standing. Numbers
of every type are one stratum, as the band keys them: a float succeeds a
natural. Every other type is a stratum of its own, and a type's finer
forms share it: a listed text (`as: [low, high]`), a prefixed text and a
text are all text, so a write of one succeeds the others.

What this changes for you:

- A cardinality-one assert of a text over a cell holding a number (or a
  number over a text, an entity over a text, and so on) leaves the other
  claim standing. It retracted it.
- A cell under cardinality one can hold one live claim per stratum. A
  typed read answers the newest claim of its own type; a read through a
  field of no type elects the newest claim of all, as before.
- An embedder that changes a cardinality-one value's type (writes an
  entity where a text was) and expects the old value gone must retract
  it.
- Two inductive rules asserting one attribute under cardinality one
  with values of different types no longer succeed each other: both
  claims stand.

Why: an attribute's type is part of which relation a claim belongs to,
so a write must not remove a claim of a relation it does not write.

### Two numbers of one value are equal whatever types they were read as

[#881](https://github.com/dialog-db/dialog-db/pull/881)

A rule's `==` compared two values by type first, so two numbers of one
value read through different number types were not equal and the row
was dropped, with no error: `3` read as `natural:` was not `3` read as
`integer:` or as `float:`, since a typed read gives each number the
representation of its type. `==` now holds between two numbers of one
value whatever types they were read as, as the band keys them (`3`,
`+3` and `3.0` are one number). The same holds where a computed value is
checked against a constant: a formula's output, and a row of the tree's
inspection relations.

What this changes for you:

- `==` between numbers of one value read through different number types
  holds. It was a non-match.
- Two values of one type, and a number against a value of another type,
  compare as before.
- A variable joined across two reads of different number types is still
  refused when the rule compiles.

### A range predicate orders two numbers of different types by value

[#880](https://github.com/dialog-db/dialog-db/pull/880)

A rule's `<`, `<=`, `>` and `>=` compared two numbers of data only when
both were of one type, and a pair of different types was a non-match:
the row was dropped, with no error. A read of the number band yields
each number as its narrowest type (`3` a natural, `-5` an integer, `2.5`
a float), whatever type wrote it, so the types two compared numbers
arrive in depend on the data, and a rule that compiled answered wrongly
on the data it met: `3 > -5` and `3 > 2.5` did not hold over an untyped
or a `number:` read, nor `3 > -5` over a `natural:` and an `integer:`
read. Two numbers of data now order by value, as the band's keys sort
them, so a bound pushed into the scan and the same bound compared row
by row keep the same numbers.

What this changes for you:

- A range predicate between two numbers of data holds or not by their
  value, whatever types they were read as. Rows that were silently
  dropped now match.
- A numeric constant no type of the data takes orders against it by
  value: `?x > 1.5` holds for the natural `3`, and `?x >= -1` for the
  natural `0`. Both were non-matches, by a pushed range and by the
  filter alike.
- A number against a value of another type, and a NaN, are still a
  non-match.

Why: a rule that passes analysis must not answer wrongly because of the
type a number happened to be read as.

### One number held as two types elects its narrowest type

[#879](https://github.com/dialog-db/dialog-db/pull/879)

A cardinality-one election between claims that stand equal is broken by
the hash of the value, which hashes the number and not its type, so it
could not tell one number held as two types (`5` and `5.0`, `3` and the
integer `3`, or the two zeros) apart and kept whichever it met first.
Such a tie now goes to the narrowest type: the natural over the integer
over the float, and `0.0` over `-0.0`. That is the type a read of the
number band yields, so a deduced election answers what a stored read of
the same claims would. It is reachable only for one number in two
representations: any two values that are not the same number hash
apart.

What this changes for you:

- A deduced cardinality-one read, and a `last`, `max` or `min` pick,
  over candidates holding one number as two types at equal standing
  answers the narrowest type, whatever order the candidates arrive in.
  It answered whichever came first, or, for a pick, the float for `max`.
- `Cardinality::newer` and `Cardinality::elect` take the narrowest of
  such a pair; neither was newer than the other.
- No stored answer changes. A tree a release before 0.3.0 keyed in
  per-type bands can hold such a pair in one cell, and every stored read
  of it met the natural first in key order and kept it; it still
  answers the natural, as it does once migrated into the band.

Why: an election must not depend on the order it meets its candidates
in, and the narrowest type is what the band itself reads the number as.

### Two opens of one credential racing both open it

[#878](https://github.com/dialog-db/dialog-db/pull/878)

`OpenCredential::open` loads the credential named, and creates one when
none is there. When another opener created it between this one's load
and its create, the create was refused as already there and the open
failed with `IdentityError::Storage("Space already exists: …")`. It now
loads the credential the other opener created, once, so two opens of one
name racing end with one key.

What this changes for you:

- Opening one credential from two tasks or processes at once no longer
  fails for whichever lost: both get the same key.
- The tests that open peers in parallel through the test helpers no
  longer fail now and then with "Space already exists: Temp/custodian-…"
  (dialog-perf's unit tests among them).

Why: open is the "load it or make it" call. Losing a race to make it is
not a failure to open it, since what it was asked to open is there.

### A typed read elects and picks among the values its type reads

[#875](https://github.com/dialog-db/dialog-db/pull/875)

A value of another type under an attribute is a claim of another
relation, yet a stored cardinality-one read elected among every value
of the cell and only then read the winner through the field's type. When
the newest value, or the one a pick chose, was of a type the field does
not read, the read answered nothing, though the cell held a value of its
type. A field declared `natural:` over `3`, `-3`, `2.5` and then `hello`
answered nothing, and its `min` picked `-3` and answered nothing. The
stored scan and its challenge now set such a value aside before
electing, reading its type off the key and decoding only to ask a
number type whether it reads the number, so the stored read answers
what the deduced one already did.

What this changes for you:

- A stored cardinality-one read through a field of a type answers the
  newest value its type reads. It answered nothing when the newest
  value was of another type.
- A pick over a stored field of a type (`max`, `min`, `last`, ...) picks
  among the values its type reads, as the type reads them: `natural:`
  `min` over `3`, `-3`, `2.5` answers `2`, and `text:` `last` answers
  the newest text. It answered nothing when the value it picked was one
  the type does not read.
- A read of a deduced relation answers as before.
- A read through a field that declares no type answers as before: it
  elects among every value of the cell, whatever its type.
- What a write stores, and how a cardinality-one write supersedes a
  claim of another type, is unchanged.

Why: a field's type is part of which attribute it reads, so a value of
another type must not decide what the field answers, and a stored read
must answer what a deduced one does.

### A push that loses to its own head at a remote that does not say what it holds has landed

[#876](https://github.com/dialog-db/dialog-db/pull/876)

A push writes the remote's head conditioned on the head it last read. A
remote reached on S3 answers a failed condition with 412 and nothing
else, so the push learned only that it lost, not to what, and failed
with the bare `VersionMismatch`. Two syncs of one replica racing both
push the same head: the second lost to the first, to the very head it
meant to publish, and failed. A push that loses at such a remote now
reads the remote's head once. If it is exactly the revision the push
published, signature and all, the push has landed and records its sync
point; anything else is a head that moved, refused as it is at a
remote that says where it stands.

What this changes for you:

- Two syncs or pushes of one replica racing to an S3 remote both
  return. Before, the second failed with
  `PushError::PublishRemoteBranch(Publish(VersionMismatch { current:
  Current::Unknown, .. }))`.
- A push that loses to another head at such a remote now fails with
  `PushError::NonFastForward` naming that head, as at a remote that
  says where it stands, instead of the bare `VersionMismatch`, and that
  head is recorded for the pull that rebases onto it. A caller that
  matched the `VersionMismatch` to detect a conflict matches
  `NonFastForward` instead.
- When the push cannot read the remote's head after losing, it fails
  with that read's error, `PushError::FetchRemoteBranch`, and is not
  taken for landed.

Why: a replica that syncs from more than one place at once, a watch and
a timer say, must not fail a sync because another sync of its own did
the same work first. Taking a head that equals the one published as
landed hides no lost write: every publish is conditioned on the head it
read and is made only of a head that builds on it, so whatever came
between is in the head. A writer that resets the remote without a
fast-forward lost what it overwrote whatever this push does, and a
forged head is never equal to the revision this push signed.

### A pick orders numbers by value

[#874](https://github.com/dialog-db/dialog-db/pull/874)

A field that picks `max` or `min` compared two values by their type
first: a float outranked every integer, and an integer every natural,
whatever the numbers, so `max` over {3, -5, 2.5, 10} answered 2.5 and an
`integer:` field's `max` over {3, -5, 10} answered -5. Numbers are one
stratum, keyed by value in the band whatever type wrote them, so a pick
now orders two numbers of different types by their value, as their keys
sort.

What this changes for you:

- `max` and `min` over numbers answer the greatest and the least number,
  stored or deduced, through a field of no type, a `number:` field or
  any number type. They answered by type first.
- `Value::cmp_number` is new: the order of two numbers by value, total
  and deterministic, NaN least, `-0.0` equal to 0, a float past `2^53`
  read as the decimal it prints as, as the band keys it.
- Two numbers of one value held as two types, such as 3 and 3.0, are
  one value to a pick: the newer claim wins, and between claims that
  stand equal the narrowest type, whatever order they arrive in, for
  `max` and `min` alike (see "One number held as two types elects its
  narrowest type").
- A text, an entity or a listed type picks as before, and a pick over a
  field of no type holding values of several types that are not numbers
  still orders them by type first.
- The `max` and `min` folds of a rule's `reduce` still refuse a group
  holding numbers of different types, as before.

Why: a number is one value whatever type holds it, so which one a pick
elects must not depend on the type it decodes as.

### Writes through one replica on the filesystem take turns instead of failing with a lock error

[#870](https://github.com/dialog-db/dialog-db/pull/870)

The filesystem provider writes a cell under a lock file and refused a
second writer at once, to keep two processes from writing one cell. It
refused a second writer of the same process the same way, so two
writes through one replica that met at a cell (two writes into a stack,
say) failed with "Concurrent write in progress" instead of one losing
the compare-and-swap and running again, as it does on the volatile
provider and on IndexedDB. The writers of one process now take turns at
a cell before its lock file, and the second compares against what the
first wrote. Only a holder in another process still refuses the write at
once.

What this changes for you:

- Concurrent writes through one replica on the native filesystem land:
  the loser of a race at a cell gets `MemoryError::VersionMismatch`,
  which the stack and a commit already run again, instead of a lock
  error that ended the write.
- A cell whose lock another process holds refuses a write as
  `MemoryError::Rejected(Rejection::Unavailable { .. })`, retryable
  as-is, with nothing written. Before, it was a `MemoryError::Storage`
  whose only sign was its message.
- `dialog_storage::provider::FileSystemError::Held` is new: the lock
  is held by another writer. A `match` over `FileSystemError` without a
  wildcard arm needs the new arm. `FileSystemError::Lock` now means only
  that the lock file could not be read or written.

Why: a replica that writes while it syncs, or runs two writes at once,
must not lose one of them to its own other write.

### A rule's write under cardinality one succeeds a claim the same commit wrote

[#872](https://github.com/dialog-db/dialog-db/pull/872)

A round of induction settles a head written under cardinality one
against what the round reads: the write succeeds the newest claim of the
cell. A value the commit itself had written, directly or in an earlier
round, was read and was not taken for a claim a write can succeed, so
the head landed beside it. A cell of cardinality one a rule wrote after
an earlier write in the same commit kept both claims. A rule that feeds
itself (`v + 1` while `v` is below a bound) kept every value it counted
through, and since claims of one commit stand equal, a read elected
among them by the hash of the value: the count stalled where that
election happened to repeat a value, at 4 for any bound above it, with
no error. Now the commit's own writes bound for the primary are claims
a later write succeeds, as a transaction's later write already succeeds
its earlier one. A layer's share and a transient (`channel:`) are still
not.

What this changes for you:

- A cardinality-one cell a rule writes after the same commit wrote it
  holds one claim, the rule's. Before, it held both, and a read elected
  one by the hash of its value.
- A rule counting `v` up to a bound in one commit leaves `v` at the
  bound. Before, it kept every value and stalled at 4.
- A commit whose rules count past the round bound (16 rounds) fails
  with `CommitError::InductionDivergence` and writes nothing. Before,
  such a rule stalled and the commit landed.
- Cardinality many is unchanged: a self-feeding rule keeps every value
  it writes, and fails past the round bound as before.
- The expectation of the test `it_seeds_an_integer_premise_from_a_natural_fact`
  changed from `[40, 41]` to `[41]`: the direct write of 40 and the
  rule's head of 41 are two writes of one cardinality-one cell in one
  commit, and the later succeeds the earlier. The test had stated the
  old behaviour ("the staged 40 is not yet a claim the head can
  succeed"); reverting this change restores it.

Why: a cell of cardinality one holds one claim, the newest, and a
commit's later write of it already succeeds its earlier one when a
transaction makes both; a rule's write in a later round is a later
write of the same commit.

### A rule can be laid over one query of a transaction

[#873](https://github.com/dialog-db/dialog-db/pull/873)

`TransactionQuery::with_rule` lays a deductive rule over a single query
of a transaction's view: the rule reads the claims the branch holds and
the ones the transaction stages, a staged cardinality-one replace as the
commit will leave the cell, and nothing of it is staged or written. A
transaction's view stays closed to more fact sources; a rule adds no
fact, only a way of reading the facts there are.

What this changes for you:

- New: `TransactionQuery::with_rule(DeductiveRule)`, chainable before
  `select`. Each `Transaction::query()` starts with no rule laid over
  it, so one query's rules are never another's.
- Nothing else: a transaction query with no rule laid over it reads as
  before.

Why: a write computed from a read in the middle of a transaction, such
as a notation document's `when`, may read through a rule of its own, a
query of several premises. It had to read the branch without the
transaction's own writes, or stage the rule and take it back before the
commit.

### A rule whose head declares a type its body binds none of is refused

[#869](https://github.com/dialog-db/dialog-db/pull/869)

A head field's declared type is what the rule concludes. A rule whose
body bound the head's variable to a type the field reads none of (a
head declared `integer:` over a body field declared `text:`, or a head
declared `text:` set from a formula's sum) compiled and concluded those
values under the head anyway. It is now refused when it compiles, with
`TypeError::HeadField` naming the field, the attribute, its declared
type and the type the body binds, and so cannot be installed. Where the
body leaves the variable open (a field that declares no type, or an
equality with a constant), the head's type now narrows it, as it already
did for a number head, and the rule concludes only the values the field
reads.

What this changes for you:

- `DeductiveRuleDescriptor::compile` and `DeductiveRule::new` return
  `TypeError::HeadField` for such a rule. It compiled.
- A rule with a non-number head over a body field of no type concludes
  only the values of the head's type: a `text:` head over a field
  holding `"hello"` and `7` concludes `"hello"`. It concluded both.
- A rule whose head variable is set equal to a constant of a type the
  head does not read concludes nothing. It concluded the constant.
- A number of another number type is judged through the band as before
  (an integer into a `natural:` head is refused as possibly negative):
  numbers are one stratum. A text, a symbol and an entity are each a
  stratum of their own, so a symbol or an entity into a `text:` head is
  refused like any other type.

Why: a field's type is part of which attribute a rule concludes, so a
rule must not put a value of another type under it; where that is
certain from the rule alone, saying so when it is written is better
than concluding values no typed read can see.

### A typed read bound to a constant its type does not read answers nothing

[#868](https://github.com/dialog-db/dialog-db/pull/868)

A field that declares a type reads only the values of that type, so a
value of another type is no fact of the field. A cardinality-one read
whose entity was unbound and whose value was bound to a constant found
the facts holding that constant by the constant alone, and answered one
whatever its type: a field declared `text:` bound to the integer `-3`
answered the stored `-3`, and a field that picks `max` over `natural:`
bound to `"hello"` answered the stored `"hello"`. Each fact such a read
finds is now read through the field's type, as the read with its value
unbound reads it.

What this changes for you:

- A read through a typed field whose value is bound to a constant the
  type does not read answers nothing, under every cardinality and
  through a pick, with the entity bound or unbound. Under cardinality
  one with the entity unbound it answered the facts holding the
  constant.
- A constant of another number type than the stored number still finds
  it: a `float:` field bound to the natural `3` finds a stored `3`.
- A read whose value is unbound, and a read through a field that
  declares no type, answer as before.

Why: a field's type is part of which attribute it reads, so binding the
value must not widen what the read answers.

### A typed read of a relation a rule deduces reads it as it reads a stored one

[#866](https://github.com/dialog-db/dialog-db/pull/866)

A field that declares a type reads a stored attribute through that
type: a value of another type is no fact of the field, and a number is
read as the field's number type. A rule concludes its relation whatever
type its head declares, and the values it concluded reached a typed read
unread: a field declared `integer:` over a relation a rule fills with
text answered the text. Every value a rule concludes is now read through
the field's declared type, as the stored scan reads a stored one, when
one rule answers the read, when stored and deduced values meet, and
through the fixpoint of a recursive relation. The type is applied before
the cardinality-one election on deduced reads, as the caller-variable
lens does; the stored scan elects first.

What this changes for you:

- A read of a deduced relation through a field of a type answers
  nothing for a deduced value of another type. It answered the value.
- A deduced number read through a field of another number type comes
  back as that type, as a stored one does: a natural read as `float:` is
  a float, a fraction read as `natural:` is floored, and a negative is
  not a natural. It came back as the rule concluded it.
- A read of a deduced relation whose value is bound to a number finds a
  value of another number type that is the same number, as a stored read
  does: a `float:` field bound to the natural `3` finds a deduced `3`,
  and a `natural:` field bound to `3.0` finds it too. It missed it. A
  number constant still finds no value that is not a number.
- A cardinality-one read of a deduced relation whose newest value is of
  a type the field does not read answers the newest value it does read.
  The same read of a stored relation answers nothing, as before.
- A read through a field that declares no type, and a read of a concept
  of several fields, answer as before.

Why: a field's type is part of which attribute it reads, so a read must
not answer differently because a rule rather than a write put the value
there.

### A replica reads the revision records it wrote from the buffers above the leaves

[#864](https://github.com/dialog-db/dialog-db/pull/864)

A commit reads its parent's revision record to carry the skip links
along, and a stack reads a durable layer's revision from its record. A
commit writes its record into a buffer of the tree, in an index node,
and only a flush moves it into the leaf it belongs in, so a record a
replica wrote a moment ago sits above a leaf the replica may never have
read. A branch remembers the records it mints in memory, which hid this
until the process restarted. A durable layer's line remembers nothing
from one write to the next, so the next write into the layer read its
own record through that leaf. The readers of a revision's record now
look in the buffers on the route to it first, read from what the replica
holds, and take a record there that verifies. Two valid records cannot
share a version, so the leaf has nothing better to offer.

What this changes for you:

- After a restart, a replica's first commit, and its stack's open and
  first write into a durable layer, read the record of the replica's own
  last revision without a fetch. Before, they fetched the leaf beneath
  it when the replica had never held it.
- A second write into a durable layer reads the first's record without
  a fetch.
- `dialog_search_tree::PersistentTree::first_buffered` is new. It offers
  a callback the newest buffered op of each key in a range, along the
  route to the range's start, reading only nodes the replica holds and
  no leaf, and returns the first answer the callback gives.
- A buffered record that does not verify, one whose value spilled out of
  its key, or one a newer op retracted is never taken from a buffer: the
  read falls back to the walk to the leaf, as before.

Why: an editor that answered a keystroke at once must answer the next at
once, after a restart too, and the record of its own last revision is
the one thing every commit on that revision reads.

### A claim one round of induction both retracts and asserts holds afterwards

[#863](https://github.com/dialog-db/dialog-db/pull/863)

Induction runs in rounds, and every rule a round triggers reads the
state before the round. A rule that retracts the old value of a field
beside a rule that asserts the new one is how a rename or a record
replacement is written. When the old and the new value coincided in a
round, the claim was lost: the retraction of a held claim was news and
was written, while the assertion of it was no news and was dropped. A
round now settles its writes once every rule has fired: a retraction a
`retract!` rule wrote of a claim another rule of the same round asserts
again is withdrawn, so the claim keeps the row it had and nothing is
written for it. The outcome does not depend on the order the rules
fire in.

What this changes for you:

- A rule retracting `title = ?old` beside a rule asserting
  `title = ?new` for one entity, with `?old` and `?new` bound to the
  same value, leaves the title. Before, the entity lost it.
- A rule retracting a record, every field named, beside a rule
  asserting it with one field changed, leaves the record with that
  field changed. Before, only the changed field was left.
- The same holds for a cardinality-many attribute and for a head
  landing in a layer (`in:`).
- A commit that used to fail now succeeds: an `assert!` rule and a
  `retract!` rule of one claim, both watching its attribute, that meet
  in a round with the claim held. Before, the claim flipped round after
  round and the commit failed with `CommitError::InductionDivergence`.
  Now the round writes nothing for the claim, and the commit settles
  with it held.
- Unchanged: a retraction with no assertion beside it removes the
  claim, an assertion with none beside it adds it, and a write under
  cardinality one still succeeds the claim it replaces, so a round
  asserting `A`, asserting `B` and retracting `A` of a cardinality-one
  cell leaves `B`, as before.
- Unchanged: a transaction's own writes are a sequence and are applied
  in the order written, so retracting a claim and then asserting it in
  one transaction leaves it, and asserting it and then retracting it
  removes it.

Why: retracting the old value and asserting the new one is how a rule
states a change, and it must not lose data when the two coincide.

### The first commit after a `QueriedRanges` pull reads from the replica's own blocks

[#861](https://github.com/dialog-db/dialog-db/pull/861)

A commit reads its parent's revision record to carry the skip links
along. Before a pull, that parent is the replica's own last revision,
whose record it wrote. After a pull that adopted another device's head,
it is that head, whose record the replica never read. A record is kept
at a key hashed from its version, so whether it fell in a leaf the
replica held was chance, and the first commit after a pull usually
waited on the remote. In a long history that was nearly every time. A
pull asked for `Download::QueriedRanges` now also brings the record of
the head it adopts. Separately, a range scan whose range ended at the
last key of a leaf read the leaf after it as well, and now stops at a
separator past its end.

What this changes for you:

- A pull with `Download::QueriedRanges` that adopts a head fetches the
  leaf holding that head's revision record, when the replica does not
  hold it already. At most one leaf, and its path, per pull.
- The first commit after such a pull answers from the replica's own
  blocks. Before, it fetched that leaf.
- Such a pull can now fail where it used to land: with
  `DownloadError::Snapshot` when the remote cannot serve that one leaf,
  or when every record kept at the head's slot fails verification.
  Before, the pull landed and the next commit failed on the same read.
  A head with no record at all, from history written before records
  existed, is adopted as before.
- A range scan (`PersistentTree::stream_range` and everything built on
  it) no longer reads the subtree after a range that ends at the last
  key of a subtree.

Why: `QueriedRanges` exists so that an editor that answered one
keystroke at once does not take a round trip for the next, and the
record of a head is the one thing every commit on that head reads.

### A rule whose head has a field named `this` is refused, not a panic

[#860](https://github.com/dialog-db/dialog-db/pull/860)

`this` is what every query and rule calls the entity, and a rule's
identity names every head field but the entity. A head field named
`this` made compiling the rule panic looking up its name.

What this changes for you:

- `DeductiveRuleDescriptor::compile` returns
  `TypeError::ReservedField { field }` for a concluded field named
  `this`. `TypeError` has the new variant, so a `match` over
  `TypeError` with no wildcard arm needs one more arm.

Why: an embedder can build such a descriptor without the notation, and
a descriptor a caller can build must not take the process down.

### Dialog-DB has a notation: concepts, rules, queries and views written as forms, in `dialog-notation`

[#773](https://github.com/dialog-db/dialog-db/pull/773), argued in
[design/macros/design-queries.md](./design/macros/design-queries.md) and
[design/macros/claims.md](./design/macros/claims.md).

`dialog-notation` reads a Lisp-like notation and compiles it to
Dialog-DB's own descriptors. A small set of primitive forms (`rule`, the application of
a relation or a formula, and the writes) is all that is compiled; every
other form is a macro written as a rule about syntax, in a prelude the
crate reads. `(concept (todo ?t title: ?x) line…)` declares a concept, a
line being one attribute: `(xyz.todo/title of: ?t is: ?x as: :text
cardinality: :one)`. `(rule head premise…)` derives or writes.
`(query (name ?e … is: ?answer) condition… (is ?answer shape))` defines
a query that nests and collects. `(view (?s :rel {:html ?h}) premise…
(?h = MARKUP))` is a rule whose head holds markup, kept as a shape (the
entry on shapes above). Asking is `(select …)`.

A query's reads run as Dialog-DB queries, each reporting its rows under
the entity they are about. A read that collects one variable or one
entry is folded by Dialog-DB's `Fold` where its shape allows; a collected
call to another query, the shapes built in an answer and the joins
between queries are put together by the crate from the rows.
`dialog_notation::live` keeps a selection or a view current on a branch:
`Live::select` asks once, `Live::standing` subscribes to a selection and
gives its answers on each poll, and `Live::watch` keeps a view's
subscription, whose frames a `Mount` turns into edits.

What this changes for you:

- A new crate, `dialog-notation`, with a `repository` feature, on by
  default, that brings the driver (`live`) and depends on
  `dialog-repository`. Without it the crate is the reader, the analyzer
  and the compiler, and does not depend on the repository.
- `Live::select(&selection, env)` gives the answers asked once, each
  query's rule laid over a query layer for it alone; a document's views
  are answered once by `answer`, each the fold of its subscription.
  `Live::standing(selection)` gives a `Standing`, whose `poll(env)` gives
  the answers again when a row moved. Its rules are laid on the branch's
  session overlay and taken off when the last `Standing` holding them is
  dropped. A poll that fails loses nothing that the next poll does not
  give. `Reader` is the env a poll reads through, and `LiveError` what
  fails.
- The crate's surface is what is named at its root and in its modules
  `apply`, `live` and `view`: `read`, `parse`, `parse_document`,
  `parse_written`, `print`, `check`, `check_forms`, `Analyzer`, the
  driver (`stage`, `answer`, `apply`), `compile` and the types they give,
  and a view's shape, mount and places. The `inspect` feature also
  exposes, for tests, what a driver evaluated.
- Every name the notation makes for itself is under `dialog.n`,
  and a document that names anything under it is refused with
  `Error::Reserved`. Its own variables are spelled with a `[`, which no
  document can write in a variable. A field may not be labelled `this:`.
  `syntax.meta` is read and never written.
- A view's markup makes only the HTML elements of sections and text,
  lists, tables, forms and media, and custom elements; every other
  element, SVG and MathML among them, is refused, with `Error::Unsafe`
  where it would let a row's values reach script and `Error::Refused`
  otherwise.
  Of the attributes it refuses the shapes known to let a row's values
  reach script: a name or local name `on…`, `xml/base`, `srcdoc`, a
  `style` a value writes, a `srcset` a value is written into, and a URL
  attribute, older HTML's included, whose fixed start neither names
  `http`, `https` or `mailto` nor is a path, a query or a fragment. A
  namespaced name written with `/` is compared as `xlink:href`. It is no
  sanitizer: a back end still escapes every text and attribute value it
  serialises.
- A derived attribute, `(rule (list/count-open ?l ?n) …)`, concludes the
  relation `dialog.n.c.<hash>/is`, and one concluded with labels,
  `(rule (list/count-open ?l open: ?n done: ?d) …)`, the relation of
  each label it names, `dialog.n.c.<hash>/open`; the hash 128 bits of the
  reference of the concept's name and the attribute's as written: one
  length whatever the names, and two names that spelled one relation
  before are two. A refusal and an answer name it as written,
  `(list/count-open list:home is: 3)`; only the trees compiled for
  Dialog-DB hold the hash, which `Analyzer::spelled` writes as the name.
- A set, `#{"errand" "home"}`, is a value: an answer that holds one
  reads back from its text and `Syntax::value` keeps it in the order of
  its members, refusing a member twice. A set whose members are not all
  constants, `#{?a 5}`, is refused with `Error::Unsupported` where it
  would be matched or written, since a stored set is a list matched in
  order. The empty set is written `#{}` and the empty map `{}`: a
  collected set with no member answers `#{}`, the two read back as two
  trees and make two values, and `#{}` is stored as the empty list and
  found by a pattern `#{}`. A blank member of a set, `#{_}` or
  `#{1 _}`, is refused by the reader.
- `check(analyzer, text)` gives, form by form, what a document compiles
  to, its diagnostics, and its declarations as data
  (`Declaration::Concept`, `Declaration::Query`).
- In the older spelling, a line's `cardinality:` is the attribute's, and
  every line of a concept or a command writes one, `cardinality: :one`
  or `cardinality: :many`: a line that says none is refused at that
  form. A line read in a rule's body or a select needs none and reads
  every claim. An elector in a concept's head, `status: (max ?s)`, or on
  a line's value, `is: (max ?s)`, is the concept field's `pick`; a
  variant's cases, `as: [:open :done]`, are the attribute's listed
  values, least first. A listed `as:` with no elector chooses nothing.
- Refused, each with what to write instead or why: a fold in a rule
  that derives, a query applied by a rule or a concept, `distinct` outside
  a query, a query that calls itself, a retract of a command, and the
  other forms listed by `Error::Unsupported`.

Why: a form costs a release when its meaning is in code. A notation
whose forms are rules about syntax can grow without one, and the same
text means the same to a person, an agent and a replica. Queries are the
second layer because no rule may read a fold; the engine folds, and the
notation evaluates only what the engine cannot yet state.

### A rule can name an entity it did not read

[#773](https://github.com/dialog-db/dialog-db/pull/773), argued in
[design/macros/primitive.md](./design/macros/primitive.md).

A rule that concludes a fact of an entity its premises did not bind, the
row of a command it issues or a record it creates, had no way to name
that entity. The formula `entity/derive` makes one from two values: `id:`
followed by the base58 of the two values' references, as a list under the
type `id:`. Equal values name one entity on every replica. Deriving again
from the result takes in one more value, and the order values are taken
in is part of the name.

What this changes for you:

- `entity/derive` is a formula: `{ "assert": "entity/derive", "where":
  { "of": …, "with": …, "is": … } }`. In Rust it is
  `dialog_query::formula::entity::Derive`, and
  `dialog_query::formula::entity::derive` is the same function for a
  caller that has both values.
- A derived entity has the scheme `id:`. Nothing reserves the scheme: an
  entity written `id:…` by hand is an entity like any other.

Why: a command a rule issues is a fact of a new entity, and that entity
has to be the same wherever the rule fires on the same bindings. Nothing
but the bindings can name it.

Its two cells are a stand-in, and this entry is not to be released as it
reads: the formula is to take one record once a rule can build one, and
the entities it names will change with it.

### A fold can give the set of a group's values

[#773](https://github.com/dialog-db/dialog-db/pull/773).

`Aggregator::Distinct` folds a group to its distinct present values, a
composite list in the order of their bytes, each value once; a group
whose inputs are all absent gives the empty list. It is what a folding
query (`Fold`, `Branch::subscribe_fold`) gives for the whole of a field.

What this changes for you:

- `dialog_query::reduce::Aggregator` has a `Distinct` case. A `match`
  over it that lists every case needs one more arm.
- No rule's `reduce` spells it: `"distinct"` does not deserialize as an
  aggregator, as `top` does not.

Why: #839 left it out because a list had no value to be on main; the
composite value is that value now.

### Every identity generation a release computed is named, and the current one is a constant

[#859](https://github.com/dialog-db/dialog-db/pull/859).

`dialog_query::migration` now says, for attributes, concepts and rules,
which identity each release computed and what it hashed, and exports a
function for each generation an embedder can reproduce, named by its
generation, beside `IDENTITY_GENERATION`, the generation this release
computes. Generation 0 is 0.1.0's (`attribute_uri_v0`,
`concept_identity_v0`), generation 1 is 0.3.0 to 0.5.0's
(`attribute_uri_v1`, `concept_identity_v1`), and generation 2 is this
release's (`attribute_uri_v2`, `concept_identity_v2`,
`rule_identity_v2`). 0.2.0 computed identities of its own, which nothing
reproduces; no embedder is known to hold them. Rule identities of
generations 0 and 1 are not exported: no fact holds a rule's identity as
a value, and `Branch::upgrade_rules` finds an earlier rule by the entity
it is stored under.

What this changes for you:

- New: `migration::IDENTITY_GENERATION` (2), `attribute_uri_v2`,
  `concept_identity_v2`, `rule_identity_v2` (taking a `DeductiveRule` or
  an `InductiveRule` through `migration::AnyRule`). They return what
  `to_uri` and `this` return today, and keep returning it when a later
  release moves identities.
- New: `migration::picked_attribute_uri_v1` and
  `picked_attribute_reference_v1`, the identity 0.3.0 to 0.5.0 gave an
  attribute read under `max`, `min` or `top` (a listed `as` with no pick
  read as `top`) on its own, not through a concept. It was computed
  privately for `concept_reference_v1` and is now public.
- An embedder that writes dialog identities into its own facts records
  `IDENTITY_GENERATION` beside them, and when a release reports another,
  rewrites each value from the earlier generation's identity to the
  current one. The module documentation has the table of releases and
  generations, and an example.
- The documentation of `attribute_uri_v0` and `concept_identity_v0` said
  they reproduce 0.2's identities. They reproduce 0.1.0's; the functions
  compute what they always did.

Why: an embedder rekeys its own facts when dialog's identities move, and
had no way to tell that they had moved, nor a name for each generation
it had to compute the old identity in. A test now pins this
generation's identities beside the constant, so moving one means bumping
it.

### A rule that holds a constant map or list reads back from its stored body

[#855](https://github.com/dialog-db/dialog-db/pull/855)

A stored rule body writes a constant map or list as its canonical
bytes, and the reader of a rule body buffered each term through a
form that holds no bytes. So a rule holding a composite constant, as a
term or as a pattern with no variable in it (which is that constant),
was written in format 4 and then refused on every read: `decode`
failed with "invalid type: byte array", a branch listed the rule in
`dialog.rule/invalid` as undecodable, and it never fired. The reader
now reads such bytes as the composite they are. Only a composite is
written as a byte string: a bytes constant is written as an array of
integers under `bytes:`, so it reads back as bytes, and a bytes constant
and a composite of the same bytes are two rules, of two bodies. That was
also why format 5 refused a rule holding a constant map or list inside a
pattern; it is stored now, every rule that compiles has a body, and the
refusal is gone.

What this changes for you:

- `DeductiveRule::decode` and `InductiveRule::decode` read a body that
  holds a composite constant, at any depth, as the rule that wrote it.
  A branch fires such a rule instead of listing it in
  `dialog.rule/invalid`.
- A rule holding a constant map or list inside a pattern is stored in
  format 5: `encode` returns its body, and asserting it into a
  transaction, a batch, the session overlay or a query layer stages that
  body.
- Gone, as nothing produces them (none was released):
  `DeductiveRule::storable`, `InductiveRule::storable`,
  `TypeError::UnstorablePattern`, `Update::refuse`, `Update::hold`,
  `Refusal`, `Changes::refused`, `CommitError::Refused` and
  `DialogCorpusError::Refused`. An `Update` implementor implements the
  methods it did before #778. A query layer no longer keeps rules in
  memory beside its changes: it reads every rule from its stored body.
- Bytes in a rule body that are no map or list are refused when the body
  is decoded, with an error, as any malformed body is.

Why: composite values (#843) made a map or a list a constant a rule can
hold, and a rule that can be built and run should run once it is stored.

### `max` and `min` over a listed type rank by the listing, least first

[#858](https://github.com/dialog-db/dialog-db/pull/858).

A listed `as` is a scale written least first, `[low, medium, high]`. A
concept field picking `max` over an attribute that lists its values now
reads the claim holding the last listed value present, and `min` the
first, whatever the values' own order; before, both compared the values,
so listed symbols ranked by their bytes. A value the listing does not
hold loses to every listed one, claims holding one value fall to the
newest, and a cell holding no listed value reads its newest claim, as
under `top`. Over an attribute that lists nothing, `max` and `min` are
unchanged. `top` reads as it did: the first listed value present, which
is now also what `min` reads.

What this changes for you:

- A field with `pick: max` or `pick: min` over a listed attribute reads
  a different claim wherever the listing's order and the values' order
  disagree: over `[low, medium, high]`, `max` reads `high` where it read
  `medium`, and `min` reads `low` where it read `high`. A subscription or
  a rule reading such a field follows.
- `max` and `min` over a listing are accepted whatever the listed values'
  type: `TypeError::SelectiveAggregate`'s "type has no order" refusal
  applies only to an attribute that lists nothing.
- `Selective::compares` takes the listing (`compares(listed)`) and is
  false for `max` and `min` over one.
- Deprecated: `pick: top` (`Selective::Top`). It reads the first listed
  value present, which is `min` over the same list; a list written least
  first is read with `max`. It is still read and keeps its identity, is
  marked deprecated in `notes/notation/schema.json`, and goes in the next
  version.
- Removed: `Selective::bounds`, which nothing called.
- `ReduceEntry::try_listed` builds an entry ranking by a listing, and
  `ReduceEntry::orders_by_standing` says whether a fold over it is
  evaluated afresh: true for a `max` or `min` over a listing, as for
  `top`.

Why: a list written top to bottom read as "best first" only for `top`,
and `max` over the same list, the reading a scale invites, ranked by
bytes nobody chose. A listing written least first gives `max` and `min`
the order its author wrote.

### A tree names the subject whose nodes it reads, and holds no reader

[#785](https://github.com/dialog-db/dialog-db/pull/785),
[design/tree-node-reads.md](./design/tree-node-reads.md), a follow-up to
[#755](https://github.com/dialog-db/dialog-db/pull/755); the
[journal](./design/tree-node-reads/journal.md) records the two decisions
and the inventory behind them.

A tree is a root and a `Reading`: the subject whose nodes it reads, the
priority its hydrations rank at, and whether it reads only this replica.
Every operation is handed the environment it reads through and performs
`nodes::Read` and `nodes::Preload` on it; nothing in the tree crate keeps
an environment. The node requests name a subject instead of a catalog,
and which block catalog a node is kept in, when it is kept as a block, is
the translation layer's business.

What this changes for you:

- `Accessor` is gone. `Reading` carries the subject (`Reading { subject,
  priority, local }`, `Reading::new(subject)`, `.ranked(priority)`,
  `.locally()`), builds the requests (`read(&hash)`, `preload(&hash)`), and
  reads a node a tree links to with `node(env, &hash)`, where absence is
  an error. `Accessor::new(env, &catalog).get_node(&hash)` becomes
  `tree.reading().node(env, &hash)`, or `Reading::new(subject).node(env,
  &hash)`; a forced local read becomes `nodes::Read::new(subject,
  hash).locally().perform(env)`.
- The free `dialog_search_tree::load_node(env, &catalog, &hash)` is gone:
  `nodes::Read::new(subject, hash).perform(env)` is the same read, `None`
  for a node nobody can reach.
- `nodes::Read`, `nodes::Preload` and `nodes::Write` carry `subject:
  Subject` where they carried `catalog: CatalogScope`, and their `new`
  takes the subject. `Read::load()` still hands the translation layer the
  block load, in the subject's index catalog, and
  `dialog_search_tree::nodes::blocks_of(&subject)` names that catalog for
  a store that answers the node requests over blocks of its own, as the
  single-file archive (`dialog-chronicle`) does.
- The trees take a `Subject` where they took a `CatalogScope`:
  `PersistentTree::empty_in`, `empty_with_manifest` and `at`,
  `TransientTree::new`, `empty_with_manifest`, `with_manifest` and
  `stitch`, `HitchhikerTree::empty`, and above them
  `TreeHistory::from_root` and `empty` and
  `dialog_corpus::tree::distribution::capture`. `catalog()` is
  `subject()` on each tree and on `CorpusWriter`;
  `PersistentTree::reading()` returns `&Reading`, and `TransientTree`
  has one too.
- An edit reads as the tree it was opened from, and the tree it persists
  reads that way too. `tree.locally().edit()` reads only this replica and
  fails with `DialogSearchTreeError::Node` on a node it lacks instead of
  hydrating it; `tree.ranked(priority).edit()` ranks its hydrations at
  that priority; `HitchhikerTree::open` inherits the same way. Before,
  every edit read on demand and could hydrate, and the tree it persisted
  read on demand whatever it was opened from.
- For tests, `dialog_search_tree::helpers::test_subject()` names the test
  trees' subject and `Blocks::subject()` a block store's;
  `test_catalog()` is the block catalog beneath them.

Nothing a replica stores or syncs changes: a node is still kept as a block
in its subject's `index` catalog, and no data is rewritten.

Why: after #755 the `Accessor` no longer owned the cache, and what was
left bundled an environment with a catalog and a reading policy, which
put a storage handle back into the tree's vocabulary and gave callers
outside the crate a second way to read a node. The catalog name was
always `index`, so the part of it that mattered was the subject; an
environment serving several subjects (a peer, a query over lines of
several repositories, a push reading one tree locally and forwarding
another's blocks) routes, caches and hydrates by it. The edit's reading
policy was dropped by accident, so a local tree could hydrate the nodes
its edit rewrote.

### A standing fold steps a group's value instead of folding the group again

[#856](https://github.com/dialog-db/dialog-db/pull/856). The design it follows is
`design/fold-maintenance/design-fold-state.md` (#837), approach 2.

`Branch::subscribe_fold` folded a group again over all its kept input rows
whenever one of them moved: one to-do changed among 10,000 in one list cost
the 10,000. Where every entry of the fold is `count`, `count-distinct`,
`sum`, `min` or `max`, a group that has moved once now keeps a running value
(`dialog_query::reduce::Running`): a count, an integer sum, the chosen
extreme, or for `count-distinct` each distinct value with the number of rows
holding it. A poll takes the rows it added and took away into it. A group is
still folded again where a running value cannot be exact: a float sum, the
last row holding a `min` or `max` taken away, a value that does not order, a
moved group row, a group of no input rows or of two group rows, and `avg`.
`last` and `top` are evaluated afresh as before.

What this changes for you:

- Nothing in the answers: every row and every delta is the one folding the
  group again gives. This changes what a poll costs, not what it reports.
- `FoldSubscription::refolds` counts fewer groups; `FoldSubscription::steps`
  is new and counts the groups given by their running value.
- New: `Reduce::runs` and `Running` in `dialog_query::reduce`.

Why: a view keeps a count on a fold, and a change to one row has to cost
that row, not the group it is in.

### A rule that holds a pattern is stored, in rule body format 5

Stacked on [#778](https://github.com/dialog-db/dialog-db/pull/778); the
design is in [design/patterns/design-rule-identity.md](design/patterns/design-rule-identity.md).

A rule that holds a map or a list of terms needs a stored body that can
write a pattern, which format 4 has no way to do. Rule body format 5
writes one. Where a parameter holds a map or a list, the
body writes it under the one key `match` as a composite value is written
for a human reader: a map as its entries, each a pair of a key and a
pattern, and a list as its items, with what takes the rest beside them
under `...`. Inside a pattern a map or a list is `{"map": ..}` or
`{"list": ..}` again, a key is any value a map holds as a key (text, a
symbol, a number), and a constant is written under the name of its type.
Every pattern has one encoding, its entries in the order the map holds
them:

```json
{ "match": { "map": [[{ "text:": "title" }, { "?": { "name": "heading" } }]], "...": { "?": {} } } }
{ "match": { "list": [{ "?": { "name": "first" } }], "...": { "?": { "name": "more" } } } }
```

A body is written in the lowest format that can say it: format 5 for a
rule that holds a pattern, and format 4, byte for byte as before, for
every other rule. This departs from the stamping note of the earlier
draft (#799), which wrote every body in the newest format: a rule of
terms means what it did, so it keeps its bytes, an embedder's stored
rules are not migrated a second time for patterns, and a rule already
stored is still found and retracted by encoding it. A pattern rule is now installed like any rule: it
commits, is read back from the branch, fires, replicates, and is held in
the session overlay, so a subscription or a fold over the concept it
concludes stays current. Rule identity does not move: a rule of terms
keeps its entity and its body, and a pattern rule keeps the name it had.

What this changes for you:

- Asserting a rule that holds a pattern into a transaction, a batch, the
  session overlay or a query layer stages its `source` body with its
  index facts, and committing it or applying it to an ephemeral line
  lands it. A map pattern keyed by any value is stored, and so, since the
  entry above, is a pattern that holds a constant map or list.
- `Parameters` and `Pattern` serialize a map or a list of terms under
  `match`, and read it back, in JSON and dag-cbor. A `ConceptQuery` writes a name that holds a pattern as that
  pattern in its `where`, where it wrote the variable standing for the
  whole value, and reads it back: a negated premise keeps its pattern in
  the concept application, so a rule negating one was written without it.
- `dialog_query::rule::body::FORMAT` is 5, the latest format this release
  reads and the one a pattern rule is written in.
  `rule::body::TERMS_FORMAT` is 4, the format of a rule that holds no
  pattern, and `rule::body::format_for` picks between them.
- A body stamped with a format below 5 that holds a pattern is refused when
  it is decoded: no release wrote one.
- A constant inside a pattern is held to what a stored body carries, as a
  constant elsewhere in a rule is: an integer past 64 bits or a float that
  is not finite fails the rule with `TypeError::UnencodableConstant`.

Why: the notation compiles a query of more than one column into a rule
whose conclusion builds the row as one record with a map pattern. Such a
rule could not be committed, held in the session overlay or subscribed to,
so the notation's cards, tables and measurements had nothing to stand on.

### A parameter can hold a pattern: a map or a list of terms, taken apart or built

[#778](https://github.com/dialog-db/dialog-db/pull/778), on the composite
value of [#843](https://github.com/dialog-db/dialog-db/pull/843). The design
is in [design/patterns.md](design/patterns.md).

A premise's parameter held one variable or one constant. It can now hold a
`Pattern`: a term, or a map or a list of patterns, with an optional rest (the
entries a map pattern does not name, bound as a map) or run (the items after
a list pattern's, bound as a list). Where the value is bound, the pattern
takes it apart and binds the variables inside it; where every variable
inside it is bound, the pattern builds the value. A map pattern with no rest
matches a map of exactly its entries, and a list pattern with no run a list
of exactly its items. The planner counts a pattern bound when every variable
inside it is, and inference types a slot that holds one as a composite and
each leaf as its term is typed. A rule that holds a pattern has an identity,
and rule body format 5 (the entries above) stores it as any rule.

What this changes for you:

- `Equality.this` and `Equality.is` are a `Pattern` where they were a
  `Term<Any>`. `Equality::new` takes terms as before, and a `Pattern`
  compares with a `Term<Any>` and answers `name` and `is_constant`.
- New: `Pattern`, `MapPattern` (`MapPattern::new` refuses a key given
  twice, as a map holds it, with `MapPatternError::DuplicateKey`),
  `ListPattern`, and on `Parameters` `set` (a pattern under a name),
  `shape`, `pattern`, `shapes`, `has_shapes`, `leaves`, `lowered`, `plain`
  and `map_terms`. `get` and `iter` still answer terms: under a name that
  holds a pattern, a variable that stands for the whole value.

Why: a rule could not say a value by its shape, so a command could not be
given a record, an entity could not be derived from one, and a syntax tree
could not be taken apart in a rule. The pattern is the notation's struct
with variables in it, one thing both ways.

### A value can be a composite: a map, a record or a list, held as one value and read in place

[#843](https://github.com/dialog-db/dialog-db/pull/843).

From the record values research ([#748](https://github.com/dialog-db/dialog-db/pull/748)),
replacing the draft [#812](https://github.com/dialog-db/dialog-db/pull/812);
the layout and its measurements are in
[design/composite-value.md](design/composite-value.md).

A value that is compound but atomic (a location's latitude and longitude, a
table a view resolved, a syntax tree) had nowhere to go but an opaque
`record:`, each writer inventing its own encoding and its own tag. A
composite is a value type of its own, written and replaced whole like any
value. It is a map, whose keys are any values but composites (text the
usual one) and whose key may hold several values, or a list, whose items
keep their order and repeats. A record is the map whose every key is an
attribute: the same kind, told by its keys, as a natural is a number. Two
composites are equal exactly when they hold the same content, whatever
order it was given in, and the natural `3` and the float `3.0` are one value
in a composite as anywhere.

A composite has one canonical encoding: a table of its atoms, every
scalar it and the composites nested in it hold, keys and values alike,
once, sorted by their bytes; then its body, in which every scalar is a
reference to its place in the table (a slot that starts with type byte
26, reserved for that and for nothing else) and a nested composite is its
own body, which says its size. A sequence of more than `SCAN_LIMIT` items
carries a table of offsets. Bytes that are not that encoding are refused,
so equal composites have equal bytes and a composite is keyed in the
tree by them. A `Composite` is a view, its buffer shared and the place of
its body, so a nested composite, a field or an item is read where it
sits: the length, a field by key, an item by index and iteration decode
only what they return. Its identity is its merkle reference: for a map, a
map under `composite:` from each key's reference to its value's (or to
the `set:` of its values'); for a list, the `list:` of its items'
references. No part of the layout enters it.

An atom is a scalar in the bytes a tree key holds it in, so the
single-file archive (`dialog-chronicle`) keeps a composite in a key as
the token ids of its atoms and its body, and each atom as the token a
key holding that scalar alone names: a text a thousand composites hold
is stored once. A composite whose key holds only a prefix of it (one
that spilled) is kept whole, and a composite is kept as its atoms only
when that rebuilds the very key it was given. Blocks, sync and identity
are unchanged: the atoms are shared inside the file only.

What this changes for you:

- `Value` has a new variant, `Composite`, keyed with type byte 22.
  `ValueDataType` (the query layer's `Type`) has `Composite`
  (`composite:`, any composite, the band every composite is keyed under),
  and in its band `Map` (`composite:map`), `CompositeRecord`
  (`composite:record`) and `List` (`composite:list`), which type
  slots and never keys, as the sized number types do. A composite value's
  `data_type()` is `Map` or `List`. A `match` over either
  enum needs arms. `Value::Record` and `record:` are unchanged, identities
  included.
- Build with `Composite::map`, `Composite::record` (`Composite::new` is the
  same) and `Composite::list`; read with `len`, `kind`, `is_record`, `get`
  and `first` by key, `field` by attribute, `item` by index, `entries`,
  `items` and `fields`, and `first_view` and `item_view` for a value whose
  text borrows from the buffer. `Composite::from_bytes` refuses any bytes
  but the canonical ones with a `CompositeError` saying why;
  `Composite::to_bytes` gives them; `Composite::reference` gives the
  identity. Refused on construction: a composite as a key
  (`CompositeError::CompositeKey`), NaN (`NotANumber`), nesting past
  `MAX_DEPTH`, 128 (`TooDeep`), and bytes past 4 GiB (`TooLarge`).
- `Composite::split_atoms` splits a composite's bytes into its atoms and
  its body, and `Composite::join_atoms` writes them back, for a store
  that keeps scalars once. `ValueDataType::ATOM_REFERENCE` (26) is the
  reserved reference byte; no type takes it. `key_value_is_spilled` says
  whether a key holds its value only as a prefix.
- A composite says its layout in the high four bits of its first byte;
  this release writes layout 0, so no byte of its encoding moves, and
  `Composite::from_bytes` refuses any other layout by name,
  `CompositeError::UnsupportedLayout`.
- `ValueView` has a `Composite` variant: a scanned row holding a composite
  binds in place, as every other value does.
- An attribute declared `as: composite:`, `composite:map`,
  `composite:record` or `composite:list` holds what its type says; a write
  of a list where a record is declared is refused. The query layer's
  `Primitive` gives maps and lists a bit each (a record is on the map's),
  `Primitive::ALL` includes both, and the wire names them `map` and `list`.
  A query cannot yet read a field out of a composite it bound; that comes
  with destructuring.
- In JSON a composite is `{"composite:map": {"map": [[key, value], ...]}}`
  or `{"composite:list": {"list": [...]}}`, its entries in canonical order;
  in a binary format, its canonical bytes; in a CSV export, `composite` with
  its bytes in base58.
- `ValueDataType::max()`, the largest type a key carries, is now
  `Composite`, so a scan bound from it covers composites.

Why: a value that has to change as a whole was either split into claims,
which concurrent writers can leave half updated, or packed into opaque
bytes no query could read and no two writers spelled alike. The notation
keeps its syntax trees as maps and lists, and a composite that is read
without decoding all of it is what lets a rule reach one node of one.

### A block `append` acknowledged stays readable while threads of one process append to one file

[#851](https://github.com/dialog-db/dialog-db/pull/851)

Since 0.5.0, when several threads of one process appended to one
Chronicle file while sync points freed extents and claims reused them, a
block `append` had acknowledged could be missing afterwards: `get`
returned `None` for it, on the handle that wrote it and after reopening
the file. A thread gathering extents to fold in, on a snapshot taken
before one of them was retired, took that extent as abandoned. A claim in
the writer's turn then reused the same extent from the free list and
handed it to a writer, because it marked the extent busy without looking
whether a thread of this process held it already, and its lock on the
extent's byte succeeded since POSIX locks belong to the process. When the
gathering thread let go, it unmarked the extent and unlocked its byte
under the writer. Another thread could then fold the extent in and retire
it while the writer still wrote to it, and the writer gave the retired
extent back to be written again: what went into it after that was listed
by no slot.

A thread of a process now takes an extent only if no other thread of the
process has it, idle or busy, so the thread that marked an extent and
took its byte is the only one that lets go of either. The claim passes
over an extent a stale gather holds and takes the next free one, or a new
one at the file's end.

What this changes for you:

- Appends from many threads of one process to one file no longer lose
  blocks. Nothing in the API changes.
- Another process can no longer take an extent a writer of this process
  holds, which the unlock above allowed: two processes could have written
  one extent.
- A claim that finds the only free extent held by a stale gather grows
  the file by one extent instead of waiting for it.

Why: an extent's owner byte cannot keep threads of one process apart, so
the process's own record of who has each extent has to, and it has to
refuse a second taker rather than let two share one mark that either can
erase.

### A rule over an attribute a deductive rule derives from what a commit writes fires for what is derived

[#791](https://github.com/dialog-db/dialog-db/pull/791), following
[#802](https://github.com/dialog-db/dialog-db/pull/802).

Since 0.5.0 an inductive rule is evaluated seeded, with each row of a
commit bound into the premises that read it, unless what it reads
changed derivedly. An attribute counted as derived only when no row of
the commit wrote it. So when a commit wrote an attribute that a
deductive rule also derives from something the commit touched, the rule
over it was seeded with the rows written and missed what was derived
from them: the kind of an event mirroring the one written, a value
derived beside the one written at the same entity, or a value derived
from another attribute written in the same commit, at another entity.
Such an attribute now counts as derived, written or not, and a rule
premised on it is evaluated in full.

What this changes for you:

- A rule premised on an attribute that a deductive rule derives from
  what a commit touched fires for every match the commit made, derived
  ones included. The firings 0.5.0 missed now happen.
- Evaluated in full, such a rule also fires for matches the commit did
  not make: a command is issued again for every entity it matches, and
  a durable head is written again where it differs from what the
  entity holds, over a later write by hand. This is what a rule over an
  attribute that changed only derivedly already did.
- A commit writing such an attribute costs what a full evaluation of
  the rule costs. One row written under a rule over 1,000 events whose
  kind a deductive rule restates from itself: 283M instructions in
  0.5.0, 379M now; over 10,000 events, 2.79G and 3.76G. Without the
  deductive rule the same commit costs 4.3M and 5.6M: reading a derived
  attribute already evaluated the deductive rule over the relation.
- Rules over attributes no deductive rule derives from what a commit
  touched are seeded as before.

Why: a seed finds the matches a row is part of, at its value and its
entity, and a fact derived from the row is another fact. Narrowing the
full evaluation to deductive rules that can derive for another entity
than the one they read is not sound: a value derived at the entity
read, or derived from another attribute written beside it, is missed
as well.

### A concept read copies no inner evaluation, and a concept's descriptor clones without copying its fields

[#806](https://github.com/dialog-db/dialog-db/pull/806)

Every evaluation of a concept built a stream of about 12.5 KB, because it
held the inner evaluation of both of its arms (rows sorted on the entity,
and rows in rule order) inline, side by side, at 5.8 KB each. Its caller
moved the stream when it was returned and again when it boxed it, so a
concept read copied about 25 KB before it read a row. The inner
evaluation is now boxed, and the stream is under 1 KB. A
concept descriptor's fields are now shared, so the clones a query makes of
it on every evaluation (into its plan, its rule lookup, its renamed
premises) no longer copy every field name and attribute.

What this changes for you:

- A point read of a concept costs 16 to 26% fewer instructions: the
  `read-point` perf scenario goes from 23.0 M to 17.1 M, `rule-point` from
  51.6 M to 39.8 M, `rule-recursive` from 801.6 M to 636.1 M. Scans and
  commits do not move.
- No API, result, stored fact or wire format changes.

Why: copying that stream was 28% of the instructions of a single-entity
read of a rule-derived concept, more than the read's tree scans.

### A poll scopes its diff to the cover as it stands, copying none of it

[#844](https://github.com/dialog-db/dialog-db/pull/844).

A subscription's cover was kept sorted and disjoint, but every poll
merged its fact and rule ranges into a new list to scope the diff, the
diff checked that list's order twice, and the poll then dropped it: a
cover of ten thousand ranges cost tens of thousands of range copies,
comparisons and frees per poll, whatever changed. The cover is now kept
as one shared sorted list (`dialog_search_tree::KeyRanges`), and the
poll's diff borrows it as it stands
(`PersistentTree::differentiate_covered`). A range a re-derivation
records again, which the cover already holds, changes nothing.

What this changes for you:

- Nothing in the API of a subscription. A poll's delta, its order and
  `results()` read as they did.
- A poll does work in the log of its cover, not its size: one changed
  fact under a cover of ten thousand ranges costs what it does under a
  hundred.
- `dialog_search_tree` adds `KeyRanges`, a set of key ranges kept sorted
  and disjoint as ranges are added, and `PersistentTree::differentiate_covered`,
  a scoped difference over a union of them.

Why: after #838 the diff searched its scope, so what a poll over a large
answer still paid in the size of its cover was building, copying and
dropping that scope.

#### Compatibility and migration

- A concept the notation declared with `top` before this release keeps
  its stored `pick: top`, which the engine reads as before until it
  removes `top`. The notation no longer writes `top`; declaring the
  concept again with `max` over its list reversed stores a new concept, with
  a new identity. Nothing is rewritten automatically.
- The notation stores nothing of its own: what it writes are concepts'
  facts and rules in the formats this release writes. A rule that uses
  the formula `entity/derive` is read by no older release, which does
  not know the formula; nothing an older release wrote is rewritten.
  `Aggregator::Distinct` is never stored. Nothing an embedder has to run.

- A rule that holds a composite constant: one of terms is written in
  format 4 byte for byte as before, and one holding the constant inside a
  pattern is written in format 5. Only the reader changed: a body that
  read before reads as it did, and nothing is rewritten. No release has
  stored a composite, so no older release meets such a body. Nothing for
  an embedder to run.
- `max` and `min` over a listed type: nothing stored is rewritten and no
  identity moves, an attribute's, a concept's or a rule's: a stored list
  keeps its order and `top` keeps its name. What a stored concept field
  with `pick: max` or `pick: min` over a listed attribute reads changes,
  as above. An older release reading the same descriptor ranks by value.
  A stored field with `pick: top` reads as before; `top` is deprecated
  and goes in the next version, so such a field is to be rewritten as
  `min` over the same list, which changes that concept's identity.
  Nothing is rewritten automatically. An embedder runs nothing.
- Rule body format 5: what a replica holds is unchanged. A rule that
  holds no pattern is written in format 4 as before, under the entity it
  had, so nothing is rewritten on upgrade, and `Branch::upgrade_rules`
  leaves a format 4 or format 5 body as it is (it still rewrites a body
  below format 4, into format 4). A rule that holds a pattern is written in
  format 5. A release that reads up to format 4, which is every build of
  `main` before this one, does not read a format 5 body: it lists the rule
  in `dialog.rule/invalid` as newer, the rule is inert there (it derives
  nothing and fires at no commit), and no read fails over it; the rule's
  facts replicate untouched, and the rule fires once that replica
  upgrades. 0.5.0 reads up to format 3, so it treats format 4 and format 5
  bodies alike. Nothing an embedder has to run.
- Patterns: a rule that holds one is stored in format 5 (the entry on
  format 5 above); nothing else stored changes. Nothing an embedder has
  to run.
- Nothing stored or synced changes.

### A stored rule that reads a collection entry with its key and value blank reads back

[#835](https://github.com/dialog-db/dialog-db/pull/835), reported in
[#834](https://github.com/dialog-db/dialog-db/issues/834).

A concept application that reads a collection and binds neither the key
nor the value of its entries, `entry: {the: _, is: _}`, writes the entry
as `{}`, both halves left out as blanks are. Reading it back took `{}`
for a constant and failed, so the rule's stored body did not decode and
the rule could not be loaded from a branch:
`rule hydrate: dag-cbor decode failed: an empty map names no type`. It now
reads `{}` under a collection field as that entry.

What this changes for you:

- A rule holding such a read loads from the branch it was installed on,
  under the identity it was installed with. The error above is gone for
  it.

Why: the writer and the reader of a concept application disagreed on one
form of an entry, so a rule that compiled had a body nothing could read.

#### Compatibility and migration

- Nothing is rewritten and no rule's bytes or identity change: bodies an
  earlier release stored with `{}` already hold what this one reads.
  An earlier release cannot read such a body, as it could not before.

### A read that names a derived value no longer fails with an unbound variable

Refs [#793](https://github.com/dialog-db/dialog-db/issues/793)

A read of a relation some rule derives tests the value its caller
names against what the relation's cardinality keeps; the value never
seeds the rule's body. The body was still planned as if it did, so a
premise reading the value could be ordered ahead of the one binding
it, and the read failed with `Unbound variable "is"`.

What this changes for you:

- A query, a negation (`unless`) or an inductive rule that reads a
  derived relation with both its entity and its value given now
  answers where the rule's body compares or computes with that value.
  A commit that failed with `Commit-time induction failed: rule body:
  Unbound variable "is"` goes through.
- No answer that was returned before differs.

Why: the plan and the row it runs on have to agree on what is bound.
A rule's body is now planned for the terms that seed it.

### A rule body a branch cannot read is skipped, and listed with why

Refs [#793](https://github.com/dialog-db/dialog-db/issues/793)

A stored rule body is whatever some peer wrote: one in a format an
older release stored, one in a format this release does not know yet,
bytes that are no rule, or a rule's body under an entity it does not
hash to. None of them is evaluated, and no query fails over one: a
query that met an undecodable body used to fail with `rule hydrate`,
so one bad rule arriving by merge stopped every read of its relation.

A branch now answers `dialog.rule/invalid`: one row per stored body it
does not read, of the rule's entity, valued with the reason. The reason
begins with its kind:

- `older:` the body is in a format before this release's, which
  `Branch::upgrade_rules` rewrites;
- `newer:` the body is in a format after this release's, which a newer
  release reads;
- `undecodable:` the bytes do not decode as a rule, followed by what
  the decoder said;
- `forged:` the body decodes, and does not hash to the entity it is
  stored under.

The body's format is probed before it is decoded, so the first two are
told apart from the third. Like `dialog.rule/quarantined`, the relation
is never stored: it is answered from the rule bodies the branch's
layers hold, and facts written under it are not read.

What this changes for you:

- A query over a relation some undecodable rule body would derive
  answers from the rules that do read, where it failed.
- An application lists the rules a branch skipped by querying
  `dialog.rule/invalid`, as it lists the rules set aside by querying
  `dialog.rule/quarantined`. `dialog_query::rule::statement::invalid_attr`
  names the attribute.

Why: rules are replicated facts, and a merge must never be able to stop
a program that worked before it. Skipping a rule is only safe if the
skip can be seen.

### A concept field reads one claim with a `pick`, and its cardinality follows from the pick

Refs [#793](https://github.com/dialog-db/dialog-db/issues/793), detail in
[`notes/aggregation.md`](./notes/aggregation.md) ("Selective
aggregators").

An aggregator is selective when its result is always one of its
inputs, as `max` and `min` are; a computing aggregator (`count`,
`count-distinct`, `sum`, `avg`) produces a value none of its inputs
holds. A concept field's `pick` names a selective one, which chooses
one of its relation's claims per entity: `last` the newest, `max` the
greatest value, `min` the least, and `top` the value listed first in
the attribute's `as`, which ranks its values best first as 0.4 did. The
attribute says what a write does, the pick what a read returns, so a
ranking field reads a cardinality-many attribute, whose cell keeps every
claim to rank:

```json
{ "with": { "status": {
  "the": "account/status",
  "as": ["suspended", "active", "registered"],
  "pick": "top"
} } }
```

A field's cardinality is derived from its pick unless it is written:
`last`, or no pick, is cardinality one, and `all`, `max`, `min` and
`top` are many. Written beside a pick it has to be one the pick can
read: `"pick": "last", "cardinality": "many"` keeps every claim and
reads the newest, and `"cardinality": "one"` beside any other pick is
refused. An attribute on its own takes `pick: last` or `pick: all` in
place of its cardinality, and refuses a ranking pick.

Writing `active` to an account that holds `suspended` adds a claim and
does not displace it; un-suspending is retracting `suspended`. The
aggregator ranks stored and derived claims alike, and among values it
holds equal it falls back on the order a cardinality-one read elects by.

What this changes for you:

- `ConceptFieldDescriptor` has a pick, set with `picking` and read with
  `pick` and `ranking`; `"pick": "top"` on the wire. `last` over a
  cardinality-one attribute is what the field reads anyway and declares
  nothing. A field refuses a pick its attribute cannot be read under
  (`TypeError::SelectiveAggregate`): `max`, `min` or `top` over
  cardinality one, `top` over an attribute that lists no values, `max`
  or `min` over a type with no order, or any aggregator on a keyed
  collection.
- `#[derive(Concept)]` takes `#[dialog(pick = last | max | min)]`
  on a field. `top` is refused at compile time, since
  `#[derive(Attribute)]` cannot declare a listed `as`; a ranking
  aggregator over a `#[cardinality(one)]` attribute fails when the
  concept's descriptor is first built.
- A concept's identity hashes each field's aggregator beside its
  optionality and conformance, so a field reading `top` and one reading
  without an aggregator over the same attribute are two concepts, and a
  one-field concept with an aggregator is not the attribute's relation.
- `dialog_query::selective::{Selective, Ranking}` are new, and
  `ReduceEntry::selects` is `is_selective`.
- A listed `as` is ordered: `[registered, active, suspended]` and
  `[suspended, active, registered]` are two types, and the second ranks
  `suspended` best.
- `top` is no longer an aggregator a rule's `reduce` spells, and
  `ReduceSpec` and `ReduceEntry` lose `among`: a ranked read is a field
  with a selective aggregator.
- A read of a field over stored claims chooses in the scan, as a
  cardinality-one read does. A field over a relation some rule derives
  folds the relation's claims, which is set aside like any fold if the
  field's concept closes a cycle through the relation.

Why: a rule concluding a ranked value into a relation of its own put
that value in competition with the relation's stored claims, so a
status set by hand outranked the fold until a newer state arrived. A
field with a selective aggregator reads the one relation the claims are
in, and a write through it adds to that relation. The ordering is the
type's, so a comparison in a rule body and the aggregator agree on it.

### An attribute is a relation, a type and a cardinality, and a ranked read is a concept field's pick

Refs [#793](https://github.com/dialog-db/dialog-db/issues/793) and
[#759](https://github.com/dialog-db/dialog-db/issues/759), detail in
[`notes/glossary.md`](./notes/glossary.md) and
[`notes/notation.md`](./notes/notation.md).

An attribute no longer reads under a ranking pick. It is a relation, a
value type and a cardinality, `one` (the default) or `many`, which
`pick: last` and `pick: all` also spell. Under one a read returns the
cell's newest claim, built in, recursion included, and a write succeeds
that claim: what `last` did. Under many a read returns every claim and
a write adds one: what `all` did.

```json
{ "the": "person/email", "as": "text:", "cardinality": "many" }
```

No attribute reads under `max`, `min` or `top` any more, and `the` names
one relation: a list of relations, ranked, is gone. A read that ranks a
cell's claims is a concept field picking `max`, `min` or `top` (see the
previous entry). A listed `as: [a, b]` stays, as an enumerated type
ordered best first.

An attribute spelled with a ranking pick, `select`, the entity spelling
0.3 to 0.5 wrote (`"pick": "top:"`), or a list of relations under
`the` is refused by name, so a definition in the format those releases
wrote is never read with another meaning. A rule
those releases stored is inert until `Branch::upgrade_rules` rewrites
it (see Compatibility and migration).

What this changes for you:

- `dialog_corpus::Pick` and `dialog_query::Pick` are gone.
  `dialog_corpus::Cardinality`, re-exported as `dialog_query::Cardinality`,
  takes their place on the write path: `Change::Assert(Value,
  Cardinality)`, `Instruction::Assert(Fact, Cardinality)` and
  `Update::associate(.., Cardinality)`. `Cardinality::One` succeeds the
  newest claim and `Cardinality::Many` adds. `Pick::newer` is
  `Cardinality::newer`, the one order the tree, a transaction's
  settlement, a cardinality-one read and the selective aggregators share, and
  `Cardinality::elect` is what `Pick::Last.elect` was. A batch spells
  the cardinality `one` or `many`, and reads the picks 0.3 to 0.5 wrote
  there (`last` and `max`, `min`, `top` as one, `all` as many).
- `Cardinality::estimate` is `dialog_query::estimate_cost(cardinality,
  ..)`.
- `AttributeDescriptor` loses `pick`, `with_pick`, `pick_error`,
  `with_then`, `relations`, `is_chain`, `reads_elected`,
  `scan_cardinality`, `writes`, `adding` and `adds`. `cardinality` is
  what both a read and a write go by, `with_cardinality` sets it, and
  `without_pick` is `plain`. `Attribution::pick` is `cardinality`, and
  `AttributeStatement` (`DynamicAttributeExpression`) has no `pick`
  field: its `cardinality` says how it writes, many when it is `None`.
  `TypeError::UnfitPick` is gone.
- `#[derive(Attribute)]` reads `#[cardinality(one)]` (the default) or
  `#[cardinality(many)]`, which `#[pick(last)]` and `#[pick(all)]` also
  say. A ranking `#[pick(..)]` no longer compiles on an attribute, and
  says to put the pick on the concept field.
- A query over `{ "the": .., "pick": "max:" }` fails to parse. Read a
  field `{ "the": .., "pick": "max" }`.
- `Election` elects by cardinality alone; `Election::elect_claims`,
  `ConceptRules::chain_scans` and `ConceptRules::ranks` are gone.
- An attribute's identity hashes its relation, its cardinality, its type
  and its listed values, where it hashed the list of relations it read
  and its pick. Every attribute's identity moved, and every concept's
  and every rule's with it. `dialog_query::migration` reproduces the
  identities of 0.3 to 0.5 (`attribute_reference_v1`,
  `attribute_uri_v1`, `concept_reference_v1`, `concept_identity_v1`).
- A rule body is stored in format 4, which spells cardinalities.
- `RulesUpgraded::unmapped` lists the rules the upgrade left inert, with
  why (`dialog_query::migration::Unmapped`), and
  `dialog_query::migration::rewrite_body` is the rewrite it runs.
  `dialog_query::rule::body::format_of` reads the format a stored body
  names.
- A stored rule body this release does not decode, a body spelling
  picks or one in a later format, is inert on a read as it already was
  at commit: a query that finds it no longer fails with `rule hydrate`.

Why: a pick made one attribute decide both how a relation is read and
what a write to it retires, so the relation's contents depended on how
each writer read it, and a ranked read forced a succeeding write. A
cardinality says only how many claims a cell holds. How to rank them is
the reading concept field's selective aggregator, which reads the relation as it is and
can be changed without rewriting it.

### A ranked field over a derived relation picks among its candidates, and a cycle through one is set aside

Refs [#793](https://github.com/dialog-db/dialog-db/issues/793), detail in
[`notes/aggregation.md`](./notes/aggregation.md).

A concept field with a `pick` may read a relation rules derive: it
picks among every candidate the rules offer and every stored claim.
The value it picks stands as the fact it was picked from, a derived
candidate as the newest fact its derivation consumed, so `last` over a
derived relation reads the newest derivation.

A deductive rule an author writes still takes no `reduce`
(`TypeError::ReduceInOpenRule`), as since
[#580](https://github.com/dialog-db/dialog-db/pull/580). A computed
value (`count`, `sum`, `avg`) is none of the claims it was computed
from, so concluded into an attribute it would compete with the claims
stored there; it belongs in a query that folds
([#839](https://github.com/dialog-db/dialog-db/pull/839)), and is still
refused in a deductive rule.

What this changes for you:

- A concept whose ranked field closes a cycle through the relation it
  reads is not evaluated in the cycle: the rule of the cycle installed
  last is quarantined, and `Quarantine::tested` carries
  `Absence::Folded`. The queries touching such a cycle used to fail
  (`AggregationThroughRecursion`), which remains for a cycle with no
  rule to set aside.
- `max` and `min` over values that compare equal pick the one from the
  newest fact, where they picked the one of the smaller encoding;
  values that also stand equal still fall to the encoding.
- A subscription over a concept with a ranked field on a derived
  relation is maintained per entity: a change picks again for the
  entities whose candidates it touches, and no other. Inside a
  recursion it is still recomputed.
- A concept of one field that picks, over a relation rules derive
  outside any cycle, is answered by gathering the relation's
  candidates and picking among them, without a selecting rule and a
  fold between, and a subscription over one discovers what a change
  touches over that relation. `ConceptDescriptor::picked_relation`
  names it.
- `Aggregator::Last` is new and `ReduceEntry::is_selective` tells a
  picking fold from a computing one. A sum of naturals is a natural.
- A query that folds with `last` or `top`
  (`Aggregator::orders_by_standing`) is evaluated afresh, under a
  standing fold, on each poll that moved one of its rows: a row the
  subscription keeps carries no standing, which those two choose by.
  Every other fold is still maintained per group.

Why: a status ranked among the cases several rules derive is the read
tonk's library needed, and it has to answer the same on every replica
whatever order the candidates arrive in.

### A rule deciding on a cardinality-one value inside its own cycle is set aside

Refs [#793](https://github.com/dialog-db/dialog-db/issues/793), detail in
[`notes/attribute-heads.md`](./notes/attribute-heads.md).

Inside a recursive component a cardinality-one read sees every
candidate the fixpoint derives, and readers elect the newest once the
component is derived in full. That is exact for a rule that passes the
value along: each candidate it derives stands by the one it carried, so
the election at the exit picks what a stratified read would have. It is
not for a rule that decides on the value. Such a rule fires for a
candidate no reader elects, and nothing at the exit takes its
conclusion back: with `b` reading `own` over a losing `end`, a rule
concluding a label for `a` from `x/label(next) = "end"` concluded it,
though every read of `b` returned `own`. The same body under another
head, outside the cycle, concluded nothing.

A cardinality-one read whose value the rule decides on is now an
absence test, so a rule closing a cycle through one is quarantined. A
rule decides on a value when the read is pinned to a constant, or when
the value, or anything a formula or an equality computes from it, is
compared, joined on by another read, negated over, or checked against a
constant. A rule passes a value along when it reaches the head and
nothing else, directly or through formulas.

What this changes for you:

- A rule that reads its own relation under cardinality one, of another
  entity, and decides on the value read is set aside, and listed by
  `ProgramAnalysis::quarantined` and `dialog.rule/quarantined`. A query
  over the relation returns what the remaining rules derive. Before, it
  returned that rule's conclusions too, the ones drawn from losing
  candidates among them.
- So is a rule deciding on a field of a concept of several fields,
  where the field is of cardinality one or declares a selective
  aggregator: the concept elects the field's claim, and the premise
  tests that election. A rule deriving a relation from the claim a
  field's aggregator elects of that same relation closes its cycle
  through a fold, and is set aside as one.
- A rule carrying a value down a chain, or computing from it (a
  position from a successor's position, a depth from a parent's), is
  unaffected.
- A rule rewriting the cell it reads, `x/status(e) := "todo" :-
  x/status(e) = "triage"`, is unaffected: it reads its own relation of
  its own entity, and its conclusion succeeds the value it read.
- The same rule outside a cycle is unaffected: there the read is of a
  relation derived in full.
- To decide on a value inside a recursion, conclude into another
  relation, which takes the decision out of the cycle, or make the
  decision in an inductive rule, which runs at commit over the settled
  value.
- A quarantine says what it was made over. `Quarantine::tested` names
  the cycle's plainest absence test: the rule making it (`by`), the
  relation tested (`target`) and how (`absence`). `Tested` is new, and
  `Absence::Decided` is a cardinality-one read the rule decides on.
  `Absence::Elected`, a ranked read, is gone with ranked reads. Code
  building a `Quarantine` by its fields names the new one.
- `Polarity::Electing` carries `decides`, and no longer `ranked`.

Why: a rule set has to mean one thing whatever else is installed. The
same body gave a different answer when an unrelated rule closed a cycle
around it, with nothing reported. Setting the rule aside is reported,
and names the rule.

### Compatibility and migration

- A replica may hold facts under the names now refused: an application's
  `dialog.concept/transient`, `dialog.layer/revision`, `dialog.command/*`
  rows or a rule's storage written by hand under an earlier release, or a
  peer's. Nothing is rewritten and the replica opens and reads as before.
  A stored deduction concluding one is set aside and reported under
  `dialog.rule/invalid` and `dialog.rule/error`. A stored induction
  writing one into the primary, a durable layer or a session layer
  stays installed, and each of its firings is set aside and reported
  under `dialog.rule/set-aside` in `session:`: one that wrote
  `dialog.concept/*`, `dialog.command/*`, `dialog.provider/*`,
  `dialog.layer/*` (but `dialog.layer/type`) or a rule's storage before
  now writes nothing, and a peer's `retract!` of `dialog.rule/source` no
  longer withdraws a rule. Every other rule answers as before. An older
  release reads what this one writes, and this one reads what an older
  one wrote. Nothing to run.
- A document writes no `dialog.rule/source`, and a commit writes no non-bytes value there: what a replica already holds under it, its own or a peer's, is not rewritten and is read as before: bytes that are no rule's body are set aside and reported under `dialog.rule/invalid`, and a value that is not bytes is skipped as no rule, as it was. An older release reads what this one writes. Nothing to run.
- A stored rule may now hold a write folded by `distinct` (`"fold": {"apply": "distinct"}`), which `Aggregator::Distinct` reads back; before, it was never stored and was not read back. An older replica holds no such rule, and nothing it stored is rewritten. A release before this one cannot decode a rule a document with a premise's `(distinct ?s)` or a `deduce` head's `(distinct ?x)` stores: it sets that rule aside as a body it cannot read, and every other rule answers as before. Nothing to run.
- A handler under the key HTML gives its event, only in a view: nothing
  a replica stores or syncs is rewritten, and the wire contract is
  unchanged (a binding still carries the event's kind, `click`). A
  document that writes `:on/<kind>`, `:on-<kind>` or `:onKind`, or a
  handler in markup no view holds, is refused at check until it is
  rewritten. An embedder has nothing to run.
- One rendering path (the legacy view plan is gone): nothing a replica
  stores or syncs changes, and the wire contract is unchanged. No
  release stored a view or a `:html/render` fact, and a view keeps
  nothing of itself on a branch. A document holding a query view is
  refused at check, `Error::Retired`, until it is rewritten as a view.
  An embedder has nothing to run.
- A fact with no per-fact cause: nothing stored is rewritten and every
  stored byte stays as it was, so a tree holds the same nodes and root as
  before for the same facts. An older release reads what this one writes,
  and the other way round. No repository writer stored a cause; an entry
  a `dialog_corpus` caller stored with one keeps it through a clone, a
  version fold, a retirement and a write beside it, keeps the winner's
  through a merge, and loses it when a write builds the entry anew or a
  retraction deletes the entry, as before. Nothing reads its content: it
  orders no election and binds no query `cause` term. Nothing for an
  embedder to run.
- A fact of `dialog.site.param/*`, what a page's path captured: an
  application may now write one, where it was refused as reserved.
  Nothing stored is rewritten and nothing has to be run; an older
  release reads such a fact as any other, and refuses to write one.
- A rule body in format 4 or 5 read strictly: one holding a key this
  release does not know is `Undecodable`. 0.5.0 wrote format 3, which
  reads as it did, and `Branch::upgrade_rules` migrates it. Unreleased
  builds between 0.5.0 and #932 wrote, for a premise leaving an optional
  field blank, a format 4 or 5 body that still binds the field: it is
  refused as `Undecodable`, `upgrade_rules` reports it undecodable, and
  its rule has to be installed again.
- A credential, site secret or certificate save on the filesystem:
  nothing stored is rewritten and the layout is unchanged. Each file
  holds the same bytes as before; only how it gets there changes. A save
  that dies before its rename can leave a `*.tmp` file beside the
  credential or certificate, which every read ignores. A certificate
  file an older release left partial is rewritten whole by the next save
  of its delegation. An older release reads what this one writes, and
  the other way round. Nothing for an embedder to run.
- An entity holding whitespace or a control character: nothing stored is
  rewritten. A claim another writer stored with one, as its entity or as
  its entity value, is passed over by every read of this release, where
  an older release read it as stored. This dialog never wrote one through
  a parse, so a replica holds one only from such a writer, and keeps it:
  a cardinality-one write evicts it only when it shares the written
  claim's cell, which for an entity column it cannot, since no entity
  names its key bytes. What this release writes, an older release reads.
  An entity an older release wrote through a parse whose rendering does
  not read back was already refused by its reads and stays so: this
  release refuses the parse instead. Nothing for an embedder to run.
- Every rule that compiles is stored: nothing stored is rewritten and no
  entity moves. No stored body held an attribute read before, a
  concept's own rule is never stored, and every other rule spells and
  hashes as it did. New: a rule reading an attribute directly is stored
  under its identity, in format 4 (5 when it also holds a pattern). A
  build of `main` from before this change reads such a body as
  undecodable: inert, answered under `dialog.rule/error`, and refused
  at commit by a build with #903. 0.5.0 reads up to format 3, so it
  judges the body newer. An embedder runs nothing; code calling
  `try_this`, `try_encode` or `rule_identity_v2`, or matching
  `RuleWithoutIdentity`, changes as above.
- A write through a stack succeeding what a rule in its own layer
  derives: nothing stored is rewritten and no identity moves. A claim a
  build before this one retracted this way stays retracted, and such a
  build still retracts it, so replicas running both can differ in what
  such a write keeps. An embedder runs nothing.
- A commit refusing a rule body that does not compile: nothing stored
  changes and nothing is rewritten. What a replica already holds stays
  as it is, inert where it is not a rule here. An older release does
  not refuse such a write, and what it writes arrives here as before.
  An embedder runs nothing.
- A body variable used once is a blank: what a rule hashes changes, so
  a rule with such a variable has another entity, and nothing stored is
  rewritten until the embedder runs the upgrade. A body in format 4 or
  5 holding such a rule, which only builds of `main` after 0.5.0 wrote,
  no longer hashes to the entity it is stored under: it is judged
  `forged`, is answered under `dialog.rule/error` and
  `dialog.rule/invalid` and listed in the report of a query that reaches
  it, and derives nothing and fires at no commit until
  `Branch::upgrade_rules` reinstalls it under its new entity. A body
  0.5.0 or earlier stored, holding such a rule, is judged `older` and is
  reinstalled by the same upgrade, as other older bodies are. A rule
  with no such variable is not touched. A build of `main` from before
  this change reads what this one writes: the body spells the variable
  as a blank, which both releases hash alike. 0.5.0 reads neither
  format. Run `Branch::upgrade_rules`.
- A claim this replica cannot read yet: nothing stored is rewritten on
  upgrade, and no identity moves. A replica that holds one reads its cell
  as if it were absent; the first cardinality-one write to the cell
  evicts it, and the write's record, which an older release reads as it
  reads any record, evicts it on every replica that pulls it. An older
  release still fails to read the cell until it has the write.
- A whole number and a float compute as floats: nothing stored or
  synced changes, no identity moves and nothing is rewritten. A stored
  rule keeps its identity and now derives the rows its formula dropped;
  an older release still drops them, so a mixed fleet differs in what
  such a rule derives until every replica upgrades.

- A query's report: nothing stored or synced changes. An embedder runs
  nothing.
- One number held as two types groups, counts and joins as one: nothing
  stored or synced changes, no identity moves and nothing is rewritten.
  A fold's groups, a distinct count and a join's binding are computed
  as a query runs; an older release still splits them, so a mixed fleet
  differs in what such a query answers until every replica upgrades.

- `dialog.rule/error`: nothing is stored under it and nothing stored
  changes; it is answered from the rule bodies a branch holds, as
  `dialog.rule/invalid` and `dialog.rule/quarantined` are. An older
  release answers nothing under it. An embedder runs nothing.

- A cardinality-one write succeeds only its own type's claims: nothing
  stored changes shape, no identity moves and nothing is rewritten on
  upgrade. Every replica already holds at most one live claim per cell,
  which is one per stratum. What a write retracts differs: an older
  release retracts the newest claim of any type, this one only of its
  own. An older release reads what this one writes; its cardinality-one
  read elects the newest claim of any type and answers nothing when that
  claim is of another type than its field. A mixed fleet differs in
  what a cell holds until every writer upgrades: an older writer's
  write still retracts the claim of another type, and that retraction
  reaches every replica on sync. Concurrent writes converge on pull
  whichever replica merges, before and after this change and in a mixed
  fleet. Upgrade every writer; an embedder runs nothing.
- Two numbers of one value equal whatever types read them: nothing
  stored or synced changes, no identity moves and nothing is rewritten.
  A stored rule keeps its identity and now keeps the rows its `==`
  dropped between numbers of different types; an older release still
  drops them, so a mixed fleet differs in what such a rule derives until
  every replica upgrades.
- A range predicate between numbers of different types: nothing stored
  or synced changes, no identity moves and nothing is rewritten. A rule
  stored before keeps its identity and now keeps the rows its range
  predicate dropped between numbers of different types; an older
  release still drops them, so a mixed fleet differs in what such a
  rule derives until every replica upgrades.
- A rule's write under cardinality one after the same commit's write
  of the cell: nothing stored changes shape, no identity moves and
  nothing is rewritten on upgrade. What a commit writes differs: one
  claim where an older release wrote several. A cell an older release
  stored with several claims of one commit keeps them, and a read keeps
  electing among them by the hash of the value. An older release reads
  what this one writes. An older replica committing under the same
  rules still writes the extra claims until it upgrades. An embedder
  runs nothing.
- A rule whose head declares a type its body binds none of: an older
  replica may hold one, installed by a release that compiled it.
  Nothing is rewritten. On upgrade it fails to hydrate, so it is inert:
  it derives nothing, fires at no commit, and no read, commit or pull
  fails over it, and `dialog.rule/invalid` lists it as `undecodable:`
  with the head's attribute and both types. An older release still runs
  it, so until every replica upgrades a mixed fleet differs in what the
  rule derives. The author re-authors the rule (reads the body field as
  the head's type, or declares the head as the body's), which gives it
  a new identity. `Branch::upgrade_rules` leaves it as it is and lists
  it in `RulesUpgraded::undecodable`.
- A claim one round of induction both retracts and asserts: nothing
  stored changes shape, no identity moves and nothing is rewritten on
  upgrade. What induction writes differs: such a claim keeps its row,
  where an older release retracted it. An older release reads what
  this one writes. An older replica committing under the same rules
  still drops such claims in its own commits until it upgrades; what it
  pulls from a newer one simply holds them. An embedder runs nothing.
- Composites: nothing an existing space holds is rewritten or read
  differently, and opaque `record:` values keep their encoding and identity.
  No release up to and including 0.5.0 wrote a composite (the draft #812 was
  never released), so there is nothing to migrate. A space that stores a
  composite cannot be read by an older release, which takes a key with type
  byte 22 for corruption: once a replica writes one, every replica reading
  that space needs this release. Nothing an embedder has to run.
  A single-file archive keeps a composite's atoms as tokens of their own;
  a file this release writes holding a composite is read by no older
  release, as the space is not. Nothing in a file an older release wrote
  is rewritten.
- A rule over an attribute a deductive rule derives from what a commit
  writes (#791): nothing stored changes shape and nothing is rewritten on
  upgrade, and an older release reads everything this one writes. What
  induction writes can differ: the firings 0.5.0 missed happen from
  the first commit after the upgrade, and are not replayed for commits
  made before it. An embedder runs nothing.
- A rule an older release stored spells its attributes under picks (0.2.0 to 0.5.0) or under the older `cardinality` (0.1.0), and sits under an
  identity that hashed them. This release reads a rule body only in its
  own format and only under the identity it gives it now,
  so every such rule is inert: it derives nothing, fires at no commit,
  and no read fails over it. Nothing is rewritten on upgrade.
  `Branch::upgrade_rules` (or `Branch::migrate`) is what an embedder
  runs: it rewrites each rule whose attributes read under `last` or
  `all` (spelled, or implied by a plain attribute) into cardinality one
  or many, asserts it in format 4 under its identity now, and retracts
  every rule fact the older release wrote for it. An attribute read
  under `max`, `min` or `top` (including a listed `as` without a pick,
  which read as `top`) is rewritten into a field with that pick over a
  cardinality-many attribute, a `top`'s list kept in its order, best
  first. A rule
  over a chain of relations has no rewriting with the same meaning: it
  is left as it is, inert, and listed in `RulesUpgraded::unmapped` with
  why. Its author replaces it with a rule deriving one relation from
  each, read by a field with a selective aggregator. When to run the upgrade,
  once after a full replication or on every pull, is the embedder's
  decision, as before.
- Identity generations: nothing stored changes, no identity is
  computed differently and nothing is rewritten on upgrade. An older
  release reads everything this one writes as it did. An embedder runs
  nothing for this; the constant and the generation 2 functions are for
  the rewrite it runs when identities move.
- The upgrade also moves a `dialog.concept/transient` marker keyed by a
  concept's 0.3 to 0.5 identity, as it moves one keyed by its 0.1.0
  identity. An application that keyed its own facts by an attribute or
  concept identity moves them with `dialog_query::migration`.
- An older release cannot read what this one writes: a rule body in
  format 4 is refused by name, and a rule stored under its new identity
  is inert there, as an older release's rules are here. A batch this
  release encodes spells `one` and `many`, which an older release does
  not read; this release reads the batches an older one encoded.
- What the tree stores is unchanged: a cell's claims, and how a
  cardinality-one write elects the claim it succeeds, are as `last`
  left them. A write a 0.3 to 0.5 replica made under `max`, `min` or
  `top` succeeded the claim that pick elected; those claims stay as
  written. A field the upgrade rewrote to read with that pick's aggregator
  reads the same claim; any other read under cardinality one returns the
  cell's newest.
- A rule the analysis sets aside for deciding on a cardinality-one value
  in its own cycle stays installed and is evaluated again once the cycle
  it closed is gone. Replicas on releases either side of this one can
  answer a query over such a cycle differently.

## 0.5.0 (2026-11-19)

### A subscription's poll costs the entities it touched, not its whole answer

[#838](https://github.com/dialog-db/dialog-db/pull/838).

A subscription keeps a range of its cover per entity it read, and a
poll gates the tree difference by that cover. Every node, buffered
operation and changed entry the difference walked was tested against
every range, so one changed fact under a cover of ten thousand ranges
cost tens of thousands of comparisons per node. The scope is now sorted
and merged once and each test is a binary search. A maintained poll
then compared each re-derived entity with the kept answer by scanning
every kept row; the kept answer is now indexed by entity, so the
comparison reads that entity's rows only.

What this changes for you:

- Nothing in the API. A poll's delta, its order and `results()` read as
  they did.
- A poll over a large cover, and a poll that re-derives many entities of
  a large answer, does work in the touched entities and the log of the
  cover, where it did work in their product.

Why: a subscription's answer grows with the data it watches, and the
cost of a poll that changed one fact grew with the square of it.

#### Compatibility and migration

- Nothing stored or synced changes.

### An ephemeral line can be read as it stood, at no cost to take: `Ephemeral::frozen`

[#841](https://github.com/dialog-db/dialog-db/pull/841).

`Ephemeral::frozen` returns a `Frozen`: the line's facts, tombstones and
revision as they stood when it was taken, answering the reads the line
answers (`scan`, `select`, `export`, `len`, `is_empty`, `revision`) and
never changing after. The line now holds its facts in chunks shared by
reference count, so taking one copies nothing, and a write to the line
while one is held copies the chunk it changes rather than every fact.

What this changes for you:

- New: `Ephemeral::frozen() -> Frozen`, and the `Frozen` type.
- Nothing a read of a live line answers changes.

Why: a subscription's poll is to read one fixed state of every layer,
so that subscriptions of one view agree and a channel's facts, which
last one tick, are read by a retry as they stood. Until now the state of
a session overlay or a memory layer at an earlier point was had only by
copying the whole line and undoing its instants.

#### Compatibility and migration

- Nothing stored or synced changes, and nothing is rewritten.

### A query can fold, and a fold can be kept current

[#839](https://github.com/dialog-db/dialog-db/pull/839).

Decided in [dialog-db/dialog-db#830](https://github.com/dialog-db/dialog-db/pull/830)
(a fold is a query type, not a rule) and
[dialog-db/dialog-db#837](https://github.com/dialog-db/dialog-db/pull/837)
(how it is kept current).

`Fold::new(groups, inputs, reduce)` is a query in `dialog-query` that
folds the rows of `inputs` with a `Reduce`, one row for each row of
`groups`, joined on the grouping fields of the `Reduce`. A group no input
joins is folded over inputs all absent, so `count` gives 0 for it. A fold
is asked and subscribed to as any query is; it has no name and installs
no rule, so an authored deductive rule still cannot fold.

What this changes for you:

- New: `Fold` and `FoldConclusion`, a folded row with the value of each
  grouping field and each fold.
- New: `Branch::subscribe_fold(fold)` and `Stack::fold_subscription(fold)`
  give a `FoldSubscription`, polled as a `Subscription` is and giving
  `Delta<FoldConclusion>`. It keeps a subscription of each of the fold's
  two queries and the rows they report, and folds again in memory only the
  groups a change moved a row of: a group whose row changed reports the
  old row retracted and the new one asserted, and what it reports adds up
  to what asking the fold whole gives. Both inner subscriptions are polled
  at one state of the branch.
- `Branch::subscribe(fold)` works too, and asks the whole fold again on
  each poll that touches what it read; `Branch::subscribe_fold` is the
  one that keeps it current.
- New: `Application::bindings`, with a default of `None`: the bindings a
  conclusion was realized from. Attribute queries, concept queries and
  folds give them, and a `FoldSubscription` needs them of both its
  queries; one over a query that gives none fails to poll.
- New: `Fold::groups`, `Fold::inputs`, `Fold::key`, `Fold::fold_groups`
  (the fold of a set of groups, which asking a fold and a
  `FoldSubscription` both fold with) and `Reduce::fold_rows`.

Why: a rule cannot fold, and a fold asked again whole on every change
folds every group for a change to one. A query that folds needs no name
and no stored value beside its own, and kept current it costs the two
inner polls and the groups a change moved.

#### Compatibility and migration

- Nothing stored or synced changes: a fold is a query asked in memory and
  nothing of it is written. Nothing is rewritten on upgrade, and an older
  release reads what this one writes.

### A concept read binds stored values in place, and reads optional fields in one pass

[#825](https://github.com/dialog-db/dialog-db/pull/825). Research: [zero-copy answers](research/zero-copy-answers.md)

A concept read used to turn every row it scanned into owned values (an
entity with a hash of its URI, an attribute, a value, a claim) and copy
them again into each joined row. It now binds the scanned row in place
and makes a value only when something reads it as one; a join compares
the stored bytes. A concept with optional fields used to be read by
probing every optional field once per entity; its optional fields are
now read once each, in entity order, beside the required ones, and an
entity a field lacks binds `Absent` as before.

What this changes for you:

- **List reads and subscriptions are faster.** On tonk-team at 10×, the
  issue list reads in 82 ms where it took 288, the activity list in 106
  where it took 486, and their subscription polls in 23 and 46 ms where
  they took 939 and 1,398. Results are the same, row for row.
- **New reads that do not hydrate:** `Match::view` and
  `ConceptConclusion::view` return a `ValueView` borrowed from the stored
  row; `Match::absent` answers without making the value;
  `Conclusion::this_uri` (with a default) and
  `ConceptConclusion::this_uri` give the entity's URI as stored.
  `dialog_corpus` gains `ValueView`, `FactView::checked` and `CheckedRow`.
- Nothing stored or synced changes.

Why: copying values was most of a concept read's cost after the scan,
and a concept with an optional field, which most of tonk's are, was
never merged, so its list read probed every field of every entity.

### A coverage entry spills nothing

[#833](https://github.com/dialog-db/dialog-db/pull/833).

A coverage key carries a hash of the covered value in the spilled form,
whatever the value's size, so claims can be matched by it; no value is
stored under that hash. `tree/entry` read it as a spilled value, so an
inspector offered to read a value that could never be read, and waited
on it.

What this changes for you:

- `tree/entry` yields no `spill` for an entry at a coverage key, and
  `inspect::entries` no `spill` in its `EntrySummary`.
- `dialog/key-part` reads a coverage key as its index, origin, edition,
  entity and attribute and a part of kind `reference`, `value:<hash>`,
  where it read a value type of `Bytes` and a `spill` part.

Why: a spill names bytes a reader can fetch; a coverage key's hash names
none.

#### Compatibility and migration

- Nothing stored changes.

### An index node's buffered operations are its entries, and a separator reads as the key it is

[#832](https://github.com/dialog-db/dialog-db/pull/832).

An index node buffers writes headed for its children (`novelty`), and
`tree/entry` gave no rows for an index, so a query could count them but
not read them. A separator was split into its tag and one `prefix` part
of lossy text, which for a history separator was the origin's raw bytes,
and a forced seam's separator, the last key before the seam padded with
zero bytes past the separator bound, read as a key whose value was the
padding.

What this changes for you:

- `tree/entry` of an index node yields one row per operation it
  buffers, with a new slot `span` naming the span the operation rides,
  as `tree/span` names it. `span` is absent on a segment's entry. `at`
  counts the node's buffered operations; `rank` is absent on them.
- `dialog_corpus::inspect::entries` returns an index node's buffered
  operations, and `EntrySummary` has a new field `span: Option<u64>`.
- `dialog/separator-part` reads a separator field by field as far as it
  reaches, as `dialog/key-part` reads a key: `entity`, `attribute`,
  `vtype` and `value` parts in the ordering's order, the value-type byte
  on its own, and a Bytes or Record value as hex. A history or coverage
  separator yields its `origin` (hex) and `edition`. The `prefix` part is
  gone.
- A separator that is a whole key reads as that key. A forced seam's
  separator reads as the key before the seam and a part of kind
  `padding`.

Why: an inspector shows what a node holds, and the operations an index
buffers and where its boundaries fall are part of that.

#### Compatibility and migration

- Nothing stored changes: both read blocks as they are.

### A revision is named by `revision:`, not by a `did:key:`

[#829](https://github.com/dialog-db/dialog-db/pull/829).

A revision's entity was `did:key:z6Mk<base58(hash)>`: the shape of a key
DID around a blake3 hash of the revision's version. It read as a
principal and was none, and nothing could tell a revision from a branch,
a replica or an operator by its name.

It is now `revision:<base58(hash)>`, over the same hash
(`Version::entity`, `Revision::entity`). A commit writes the revision's
signed record under that entity, `dialog.branch/revision` carries it, and
the built-in `Revision`, `RevisionParent` and `RevisionAncestor` concepts
yield it for `this`, `parent` and `ancestor`.

What this changes for you:

- A revision entity you read from a query starts with `revision:`. Code
  that told revisions apart by parsing `did:key:z6Mk` has to change; an
  entity compared whole needs nothing.
- `Version::entity_did` is `Version::entity_uri`. `Version::legacy_entity`
  and `Version::legacy_entity_uri` give the name a revision had before,
  and `Version::legacy_of` turns the current name into it.
- A new formula, `dialog/revision-slot`, takes a revision entity as `of`
  and yields as `is` each entity its record may be stored under: the
  entity itself, then its older name.
- A fact your space wrote about a revision under its older name (a
  comment on a commit, say) still names the older entity, and no longer
  joins the `this` of `Revision`. Join through `dialog/revision-slot`,
  or rewrite those facts.

Why: an entity's scheme is what a reader, a rule and a view have to tell
kinds of thing apart, and a node (`node:`) and an asset (`asset:`)
already say what they are. A name shaped like a key invites treating it
as one.

#### Compatibility and migration

- A replica written by an older release holds each revision's record
  under `did:key:z6Mk…`. Nothing is rewritten on upgrade: this release
  reads a record under either name (the history reader, the built-in
  revision concepts and a stack's durable layers all do) and writes new
  ones under `revision:`, so one tree can hold both. An embedder runs
  nothing.
- A durable layer's pointer, the `dialog.branch/revision` of
  `memory:<name>` stored in the primary's tree, names its revision by
  the name the release that wrote it used. This release follows a
  pointer an older release wrote, by either name, and opens the layer;
  the layer's next move points the primary at the new revision by its
  `revision:` name and retires the older claim, as any move does.
- An older release cannot find a record written under `revision:`, so
  it cannot read the history of what this release committed, nor follow
  a durable layer's pointer this release wrote. Upgrade every replica of
  a space before any of them commits with this release.

### A tree node is a handle, and five resolvers read it

[#829](https://github.com/dialog-db/dialog-db/pull/829), argued in [design/tree-exploration.md](./design/tree-exploration.md).

The seven `tree/*` resolvers each loaded a node's block and decoded one
part of it, so a query asking three things of one node decoded it three
times. A segment's entries were split across three of them (`tree/key`,
`tree/entry`, `tree/blob`) and paired by position. A node was named by
the base58 string of its hash, which is not an entity, so a rule could
not derive a concept whose rows were nodes.

A node is now opaque to a query, which holds its handle: the entity
`node:<base58(hash)>` (`Entity::from_node`, `Entity::node_hash`).
`dialog.branch/tree` carries the root's handle and `tree/span` yields
each child's. A resolver takes the handle as `of`, asks the environment
for the decoded node (`nodes::Read`, as the tree's own reads do), and
yields one part of it. The environment decodes a node once and keeps it.

```text
tree/node   what the node is, and the format it was written under
tree/span   an index node's children, with what the node holds about each
tree/entry  a segment node's entries, each whole
tree/block  the node's block as stored
tree/value  a spilled value's bytes, by its asset: entity
```

What this changes for you:

- `dialog/key-part` and `dialog/separator-part` yield `part`, each
  component's own entity (`part:<base58(blake3(key))>/<at>`), so a rule
  can derive one row per component. A query asking either formula
  names `part` among its terms too.
- `tree/key`, `tree/blob` and `tree/manifest` are gone, with
  `TreeKeyQuery`, `TreeBlobQuery` and `TreeManifestQuery`. A key and its
  rank, and a blob record's fields, are slots of `tree/entry`; the
  manifest's fields are slots of `tree/node`. `tree/block` is new.
- `of` is an entity: a `node:` for every resolver but `tree/value`,
  which takes an `asset:`. A base58 string or raw bytes, which `of`
  used to take, match nothing.
- `dialog.branch/tree` is an entity (`branch::Tree(Entity)`), not text.
  A concept that reads it declares the field as an entity; the hash is
  `tree.0.node_hash()`.
- `tree/span` yields `node` as a `node:` entity, and a new slot `span`:
  the span's own entity, `span:<base58(node)>/<position>`. `tree/entry`
  yields `entry`, `entry:<base58(node)>/<position>`. A rule deriving a
  concept of spans or of entries has an entity for each row.
- `tree/entry` yields `spill` and `blob` as `asset:` entities. A slot
  that does not apply to a row is absent: `spill` when the value is
  inline (it was an empty string), `origin` and `edition` when the
  write was unversioned (they were empty and 0), the blob slots on any
  entry that is no blob record, and the claim slots on one that is.
- Slot names are kebab-case: `max-separator`, `inline-n`,
  `spill-prefix`, `max-segment`, `frame-ceiling-factor`,
  `anchor-selector`. `fanout_n` is `fanout-exponent`. `tree/node` also
  yields `entry-overhead`, `key-overhead` and `link-overhead`, which no
  resolver did.
- `RESOLVER_COST` is 50,000, from 200. Where a rule's body has a fact
  that decides whether a node is read, the planner now asks the fact
  first, whether or not the caller gave the node.
- `dialog_corpus::inspect` has a reading of each part that takes a
  decoded node (`summary`, `spans`, `keys`, `entries`, `blob_records`,
  `manifest`) beside the `inspect_*` functions that take bytes.
- A resolver still requires its handle. A rule whose body is a resolver
  alone is refused at install as before; a rule that names its nodes by
  a fact installs, and reads those nodes and no others.

Why: a query should be able to read everything a node holds without the
embedder decoding blocks for it, and the reading and decoding of a node
belong to the environment, which already does both for the tree. A
handle that is an entity is what a rule needs to make a node, a span or
an entry the subject of a concept.

#### Compatibility and migration

- Nothing stored changes. A branch's `dialog.branch/tree` is derived
  when a query runs and never written; it now reads as a `node:`
  entity. A durable layer's pointer does write `dialog.branch/tree`, of
  `memory:<name>` in the primary's tree, and still writes it as the
  tree's base58 text, so the same attribute reads as an entity of a
  branch and as text of a layer: a rule reading a layer's pointer reads
  text. Resolver rows are read off blocks. An older release reads
  everything this one writes. A rule stored on a branch that uses `tree/key`,
  `tree/blob` or `tree/manifest`, a snake_case manifest slot, or a
  base58 string as `of`, or that reads `dialog.branch/tree` as text, no
  longer compiles or no longer matches, and has to be re-authored.

### A stack learns what its replica holds of a tree by command

[#829](https://github.com/dialog-db/dialog-db/pull/829), argued in [design/tree-exploration.md](./design/tree-exploration.md).
Built on the stack's providers
([#816](https://github.com/dialog-db/dialog-db/pull/816)).

A tree resolver fetches a node the replica lacks, so that what a query
answers does not depend on what happened to be local. That left a
consumer no way to know, before it asked, whether asking for a node
would fetch it.

`dialog_repository::holdings` has two commands for that and the
providers that answer them (`holdings::provide(&stack, env)`):

- `dialog.node.probe/node`, the node to ask about, is answered with
  `dialog.node.probed/node` and `dialog.node.probed/local`: whether the
  replica holds the node, with nothing fetched.
- `dialog.node.fetch/node`, the node to bring local, is answered with
  `dialog.node.fetched/node` and `dialog.node.fetched/local`: whether
  the replica holds it, having tried.

What this changes for you:

- `holdings::{provide, providers, probe, fetch}` and the attribute names
  beside them are new. A stack they are not registered with reports
  these commands as unhandled, like any command no provider claims.
- An answer is written into `control:`, so it is a command for one tick
  and nothing keeps it. A space keeps it with a rule, and where the
  rule's attribute is placed is where it is kept: on a layer of the
  session it is read and subscribed to through the stack, never
  committed or synced, and gone with the session. A space with no such
  rule gets nothing.
- A command whose value is not a `node:` entity, and a read that fails,
  fail the command: it gets a `dialog.command/failed` row with the
  reason.

Why: whether a block is held changes with no commit, so a query step
that reported it would answer the same query differently from one
moment to the next. As a command's answer captured by a rule, it enters
a query as a fact of a layer the query has pinned.
### A provider claims the commands whose rows satisfy its concept, and a command sees the rows of its tick

[#823](https://github.com/dialog-db/dialog-db/pull/823). Refs
tonk-labs/tonk#1318, issues 9 and 10.

A provider now claims a landed command when the command's rows satisfy
its concept, the test decoding the concept from them would pass: every
required field of the concept has a row of the field's attribute and,
when the field declares a type, a value of that type. Optional fields are
not needed, and rows of other attributes do not disqualify. Every
provider whose concept a command satisfies runs, in registration order,
each writing its own `answered` or `failed` row. One provider can answer
several concepts (`Provider::new(&current, handler).also(&legacy)`); it
runs at most once per command, and its `answered` row names the first
of its concepts the command satisfies. The rows of the `control:` entity
itself that land in a tick are the tick's own facts (who asked, and
whatever an embedder stamps on the loopback): they are no command, and
each command carries them as `Command::tick`.

What this changes for you:

- A provider no longer claims a command because one of its rows has an
  attribute of the provider's concept. A command that carries one shared
  attribute (a time stamp, an email) and lacks the concept's other
  required fields is no longer that provider's; a command no concept is
  satisfied by is `unhandled`, where before the first provider sharing
  an attribute ran.
- A command whose rows satisfy several providers' concepts runs every
  one of them, in registration order, where before only the first
  registered ran. It gets one `dialog.command/answered` row per provider
  that answered and one `dialog.command/failed` row per provider that
  failed (both are now cardinality-many), and `EffectReport::answered`
  and `EffectReport::failed` name it once per provider. A rule copying
  `answered` should read it under `pick: all`.
- `Provider::also(&concept)` adds a concept to a provider, and
  `Provider::concepts()` lists them; `Provider::concept()` is the first.
  Registering a provider writes one `dialog.provider/command` row per
  concept no provider registered before, and replaces the first
  registered provider that shares a concept with it.
- `InvocationReport::commands()` and `Effect::commands()` leave out the
  rows of the `control:` entity itself, so they are never a command,
  never `unhandled` and never marked `dialog.command/invoked`.
  `InvocationReport::tick()`, `Effect::tick()` and `Command::tick()`
  return them.

Why: three of tonk's command groups share an attribute
(`dom.event/time-stamp`, `elements.email/value`, `current-target/value`),
so the provider of the wrong one ran: CheckEmail answered
RegisterAccount, ProfileRename renamed a profile with a space's name.
Tonk's own registry ran every handler whose decode succeeded, once per
handler, which is the rule now. And tonk writes the asking client as a
row of `control:` for the tick, which no provider could read and every
effect reported as an unhandled command.

#### Compatibility and migration

- Nothing stored or synced changes: the rule is applied in memory when
  an effect runs, and the lifecycle and tick rows live in `control:` for
  one tick. Nothing is rewritten on upgrade, and an older release reads
  what this one writes.

### A stack transaction's publish reports like an invocation, so its commands reach the stack's providers

[#821](https://github.com/dialog-db/dialog-db/pull/821).

`Stack::transaction()` now returns a `StackTransaction`, the
stack-bound counterpart of a branch `Transaction`, and its publish
returns an `InvocationReport`, the type `Invocation::perform` returns:
the revision the publish left the primary at, the ticks its induction
ran, and the commands it landed on `control:`, with `effect()` to run
the stack's providers over them. That holds for the one-step
`.commit().publish().perform(&env)` and for a staged chain:
`.commit().perform(&env)` returns a `StackBatch`, whose next links are
stack transactions too, and its `publish().perform(&env)` reports the
commands of every link. A publish that loses its compare-and-swap
still fails with `PublishError::VersionMismatch`, lands nothing and
reports nothing; it is not re-run. `Branch::transaction()` is
unchanged, and its publish still returns a `Revision`.

What this changes for you:

- A stack transaction's publish returns an `InvocationReport`, not a
  `Revision`: `let revision = stack.transaction()...publish().perform(&env).await?`
  becomes `let report = ...; report.revision()`, and the same for a
  staged chain's `batch.publish()`. This is breaking for callers that
  read the revision.
- `Stack::transaction()` returns `StackTransaction<&Branch>`, its
  `commit()` a `StackCommit`, its staged batch a `StackBatch` and their
  publishes `StackPublish` and `StackBatchPublish`. They carry the
  methods of the branch types they wrap (`assert`, `retract`,
  `dispatch`, `integrate`, `query`, `allow_empty`, `canonicalize`,
  `amend`, `version`, `revision`, `induced`, `shares`, `claims`,
  `select`); a signature that named `Transaction<&Branch>` for a stack
  transaction names `StackTransaction<&Branch>`. Their `perform` takes
  a `StackEnv`, as `Invocation::perform` does.
- `report.effect().perform(&env)` after a stack transaction runs the
  providers over its commands, as after an invocation; before, a
  command asserted through a stack transaction landed on `control:`
  but no report named it, so no provider answered it.
- `dialog-stack` re-exports the five new types.

Why: tonk's evaluate route and its "absent branch" transact path build
the transaction themselves, resolved against a head they chose, and
published it with `.commit().publish()`, which answered a `Revision`
and nothing more, so a command asserted that way was never answered by
a provider. Only its route through `Stack::assert(..).perform(&env)`
got a report. A stack transaction's publish now reports what it landed
the same way, so every route runs the providers.

#### Compatibility and migration

- Nothing stored or synced changes: the publish writes what it wrote
  before, and the report is computed in memory from the staged chain.
  Nothing is rewritten on upgrade, and an older release reads what this
  one writes.

### A stack shares one evaluation of a query among its readers, and delivers to them after a dispatch

[#819](https://github.com/dialog-db/dialog-db/pull/819).

`Stack::subscribe(query)` now registers the stack's subscription to a
query, or attaches to the one it holds, and returns a `Subscriber`: a
second reader of the same query reads the same evaluation instead of
running its own. A subscription is keyed by `QueryHash`, a new hash of
the query's canonical encoding in `dialog-query`, and its type. A
dispatch through the stack that published or wrote into a memory layer
schedules a poll; `Stack::settle(&env)` polls every subscription once
when one is scheduled, delivers each reader the `Delta` the poll made,
and clears the mark, so the writes of one request cost one
evaluation. `Effect::perform` settles after its answer dispatch. The
evaluation is still dialog's demand-gated `Subscription`, unchanged.

What this changes for you:

- `Stack::subscribe` returns a `Subscriber<Q>`, not a `Subscription<Q>`,
  and asks `Q: Serialize`. The unshared evaluation it returned is now
  `Stack::subscription(query)`; `Branch::subscribe` is unchanged.
- `Subscriber` has `poll()` (the deltas delivered since the last read,
  without waiting), `next().await` (waits for a delivery), `hash()`,
  `results()` (the whole current set), `evaluated()`, `recomputes()`,
  `maintenances()` and `close()`. A reader's first delivery is the whole
  result set as `asserted`; each later one is what a poll changed, and a
  poll that changed nothing delivers nothing.
- `Stack::settle`, `Stack::schedule_poll`, `Stack::poll_scheduled` and
  `Stack::subscriptions_held` are new. A write the stack does not see,
  into `Branch::overlay()` among them, is scheduled with
  `schedule_poll`. A sync that moved the primary, `Stack::channel`
  creating a channel and `Stack::provide` schedule one too; a write into
  a channel does not.
- A subscription lives as long as a reader of it: the stack holds it
  weakly, and it goes when its last `Subscriber` is dropped or closed.
- `Stack::settle` and `Effect::perform` need a `Clone` environment.
- `Effect::perform` settles the stack, with or without commands to
  perform. A failed poll does not fail the effect: it is reported by
  `EffectReport::unsettled()` and stays scheduled.
- `dialog_query::QueryHash` is new: `QueryHash::of(&query)` hashes the
  query's DAG-CBOR encoding with its fresh variables (`__<n>`) named
  again by where they first occur, so two queries built alike hash
  alike.
- `dialog-stack` re-exports `Subscriber`, `Subscription`, `Delta` and
  `QueryHash`, and `dialog-repository` re-exports `QueryHash`.

Why: tonk kept this registry, the fan-out and the poll scheduling in a
reactive layer of its own over dialog, keyed by a query hash it
computed itself. They are generic: one evaluation per query, delivery
to every reader, and polls scheduled by writes and drained once per
turn belong beside the stack's channels, so an embedder keeps only its
transport.

#### Compatibility and migration

- Nothing stored or synced changes: subscriptions and their deliveries
  live in memory, and the stack writes no fact for them.
- A caller of `Stack::subscribe` that polled the returned
  `Subscription` itself calls `Stack::subscription` instead, or moves
  to the `Subscriber` and `Stack::settle`.

### The stack has a crate of its own, `dialog-stack`, which re-exports it from `dialog-repository`

[#818](https://github.com/dialog-db/dialog-db/pull/818), argued in
[notes/layers.md](./notes/layers.md) ("Decisions of 2026-11-15",
point 1).

The maintainer decided that the stack gets a separate crate later and
its name now. `dialog-stack` is that crate's seam: it re-exports the
stack from `dialog-repository` under one roof, and its README is the
crate's front page, a guide for an embedder, with every example
compiled as a doc test. No code moved. When it does, an embedder that
imports from `dialog_stack` changes no import.

What this changes for you:

- `dialog-stack` is a new workspace crate, released with the others at
  the workspace version. It re-exports `Stack`, `OpenStack`,
  `StackEnv`, `OpenStackEnv`, `SyncStack`, `SyncEnv`, `SyncError`,
  `Layer`, `LayerType`, `LayerDeclaration`, `Durable`, `Ephemeral`,
  `Channel`, `Arrivals`, `Invocation`, `Attempt`, `InvocationReport`,
  `MAX_RERUNS`, `Effect`, `EffectReport`, `Provider`, `Command`,
  `Failure`, `Backup`, `LayerBackup`, `CommitError`, `Download`, the
  layer names (`MEMORY`, `SESSION`, `CONTROL`, `memory_layer`,
  `session_layer`, `control_layer`) and the attribute functions of the
  facts a stack writes (`layer_type_attr`, `layer_branch_attr`,
  `revision_attr`, `selection_attr`, `invoked_attr`, `answered_attr`,
  `failed_attr`, `unhandled_attr`, `progress_attr`, `provided_attr`).
- Nothing in `dialog-repository` changes: every name above is still
  exported there.

Why: the stack is moving into its own crate, and an embedder (tonk is
the first) should take its imports from where the stack will live, so
the move does not touch them. The README gives the stack one place
that explains it from opening to backup.

#### Compatibility and migration

- Nothing stored or synced changes. `dialog_repository::Stack` and
  `dialog_stack::Stack` are the same type, as is every other name the
  crate re-exports, so the two imports mix freely.

### A stack's `session:` is its own store, apart from `Branch::overlay`, and `Stack::backup` and `OpenStack::restore` carry it to another stack

[#817](https://github.com/dialog-db/dialog-db/pull/817), argued in
[notes/layers.md](./notes/layers.md) ("Decisions of 2026-11-15",
point 8).

A stack's own layer, `session:`, was the primary's session overlay,
`Branch::overlay()`, so everything the stack records (revision rows,
`dialog.layer/*` facts, the selection, `dialog.provider/command`
discovery) landed in the store an embedder keeps its own session facts
in, and an embedder that snapshots, clears or prunes the overlay had to
filter dialog's rows out by hand. A stack now mints its own store for
`session:` when it opens. `Branch::overlay()` is the embedder's: the
stack writes nothing into it, and a read through the stack binds its
rows to the primary, `memory:`. `session:` is the stack's own rows and
the branch metadata (`dialog.branch/*`, `dialog.replica/*`,
`dialog.peer/*`), and holds one row per cell: the primary's
`dialog.branch/revision` is the metadata's row alone, where the stack
used to record a second one that read differently between a head move
and the next dispatch. `Stack::backup()` takes `session:` and every
declared session layer as a serializable `Backup`, and
`branch.stack().restore(backup)` opens a stack holding them again.

What this changes for you:

- `Backup` and `LayerBackup` (`Serialize + Deserialize + Clone +
  Debug`), `Stack::backup()` and `OpenStack::restore(backup)` are new. A
  backup holds each session layer's rows (tombstones too), the revision
  it stood at, the primary's branch entity, and the revision the stack
  last recorded the primary at. It leaves out channels, durable layers
  and `Branch::overlay()`. Restoring replays the rows, records again the
  layers that stood where their rows said, and leaves a layer that had
  moved unrecorded, like a primary committed or pulled through another
  handle while the backup was away, to be the first dispatch's stimulus,
  so a rule premised on its revision fires once. Providers' discovery
  rows and channels created at run time are not restored: register and
  create them again. A layer the schema no longer declares is dropped
  and the rest is restored.
- `CommitError::ForeignBackup` is new: a backup restored on a stack of
  another branch, refused before any layer is built, with nothing
  written.
- `Branch::overlay()` holds none of dialog's rows: `Stack::layer` of
  `session_layer()` returns the stack's own store, a write
  `.at(session_layer())` through a stack lands there, and
  `Stack::channel` and `Stack::provide` write there. A row of the
  overlay is read through a stack as `in: memory:`, not `session:`. A
  branch read or committed without a stack is unchanged.
- A second stack opened on a branch has a `session:` of its own, with
  its own revision rows, selection and created channels; it no longer
  sees what the first one wrote there. Restore a backup to carry them.
- The stack records no `dialog.branch/revision` row of the primary in
  `session:`: the metadata's row is the one, reading the head the read
  stands at. A rule premised on it needs no `dialog.layer/branch` join
  to tell a stack from a plain branch, and fires once per move. Since
  the metadata row is read on a plain branch too, such a rule fires
  when installed on one; install it through the stack.
- Tonk's overlay operations map onto the stack: `export_overlays` /
  `import_overlays` is `stack.backup()` / `branch.stack().restore(..)`;
  `retain_overlay_entities` and `clear_overlay` stay
  `Branch::overlay().retain_entities` and `Branch::overlay().clear()`,
  which now meet only the embedder's rows and leave `session:` intact.

Why: the embedder's session store and dialog's bookkeeping were one
cell, so neither could be exported, cleared or pruned without the
other, and the primary's revision cell held two rows. Tonk needed to
carry a session across workers, which `backup` and `restore` provide.

#### Compatibility and migration

- Nothing stored or synced changes, and nothing is rewritten:
  `session:` and a `Backup` are process-local, held and carried by the
  embedder. An embedder that filtered `dialog.*` rows out of
  `Branch::overlay()` can stop; one that read its overlay rows through a
  stack with `in: session:` reads them with `in: memory:`, or writes
  them `.at(session_layer())` through the stack instead.

### A stack transacts through a closure re-run on a moved head, an invocation reports what it landed, and providers run as a separate effect

[#816](https://github.com/dialog-db/dialog-db/pull/816), argued in
[notes/layers.md](./notes/layers.md) ("Decisions of 2026-11-15",
points 6 and 7).

`Stack::transact` took the facts to write, so a write computed from a
read was published against whatever head the dispatch re-ran on. It now
takes a closure, run once per attempt against an `Attempt` that reads
the stack at the head the attempt begins at and stages writes and
commands; a lost compare-and-swap runs the closure again from the new
head and drops what the lost attempt staged. The public verb is
*invoke*: nothing in the API is "dispatched" any more (a dispatch is
the unit of publication an invocation runs). `Invocation::perform`
returns an `InvocationReport` instead of the bare revision: the head it
left the primary at, the ticks it ran and the commands it landed on
`control:`'s outside end. Its `effect()` is the next step, performed
when the embedder chooses (a worker's `waitUntil`): it runs the
providers registered with `Stack::provide` over those commands, writes
their answers in one more dispatch with each command's lifecycle rows,
and says whether that dispatch landed commands of its own. Every change
in a command's life is a row of the command's entity in `control:` for
one tick, which a rule copies into a layer that keeps it, and a
registered provider is recorded in `session:`.

What this changes for you:

- `Stack::transact(|tx| async move { .. })` replaces
  `Stack::transact(facts)`: the closure returns `Result<(),
  CommitError>`, is `ConditionalSend + ConditionalSync + 'static`, and
  its future `ConditionalSend`. `Attempt` (`query`, `assert`,
  `retract`, `invoke`, `number`, `stack`) is new; `.at(layer)` on a
  statement places it as before. `Stack::assert(facts)` is the
  one-statement shorthand, for writes with no read.
- `Invocation::dispatch` is renamed `Invocation::invoke`.
- `Invocation::perform` returns `InvocationReport` (`revision()`,
  `ticks()`, `commands()`, `effect()`) instead of `Revision`: take
  `report.revision()` where the revision was used. `commands()` leaves
  out lifecycle rows.
- `CommitError::Read` (a read in a transact body failed, converted from
  `EvaluationError`) and `CommitError::Aborted(reason)` (the body gave
  up) are new; either fails the invocation with nothing written.
- `Stack::provide(Provider)`, `Provider::new(&concept, handler)`,
  `Command` (`entity`, `rows`, `progress`), `Failure`, `Effect`
  (`perform`, `commands`, `is_empty`) and `EffectReport` (`invocation`,
  `answered`, `failed`, `unhandled`, `remaining`, `effect`) are new. A
  provider claims a command whose rows carry an attribute of its
  concept; the first registered claiming one runs. Its answer is
  written as a transact body's writes are, and a statement it places
  `.at(control_layer())` is a command the next effect runs. A provider
  that fails answers with the failure and does not stop the others; a
  command no provider claims is answered `unhandled`, not an error.
  `Invocation::perform` runs no provider.
- Lifecycle rows, each of the command's entity in `control:` for one
  tick: `dialog.command/invoked` (the tick of its dispatch it is
  stimulus of, from 1, written beside the command's own rows),
  `dialog.command/answered` (the provider's concept),
  `dialog.command/failed` (the reason), `dialog.command/unhandled`
  (`true`), all three by the effect's answer dispatch, and
  `dialog.command/progress` (`Command::progress`). Their attributes
  are exported (`invoked_attr` and the rest).
- `session: dialog.provider/command <concept>`, cardinality-many, is
  written when a concept is first provided; providing it again
  replaces the handler and writes nothing (`provided_attr`).
- The corpus write gate admits `dialog.command/*` and
  `dialog.provider/*` from application writes, as it admits
  `dialog.layer/*`.

Why: a write that depends on a read must be computed again when the head
it read moved, which only a closure can be. An embedder answering
commands in a request cannot block the response on every provider, so
running them is a step it performs later, and it needs to know whether
anything is left; a command's life written as rows lets rules keep what
an embedder wants to show, and the discovery rows say what this
process can perform.

#### Compatibility and migration

- Nothing stored or synced changes: the lifecycle rows live one tick on
  `control:`, which is process-local, and the discovery rows are in
  `session:`, which is too. A tree written by this release holds them
  only if an application asserts them durably, which an older release
  refuses with `ReservedRelation`.

### A channel is a layer of its own type, with two ends, whose rows live one tick

[#815](https://github.com/dialog-db/dialog-db/pull/815), argued in
[notes/layers.md](./notes/layers.md) ("Decisions of 2026-11-15",
point 5).

A channel was an `Ephemeral` layer like a session layer: a table whose
rows stayed until its consumer retracted them, with an instant chain a
reader followed. It is now a `Channel`, simpler than `Ephemeral`: it
keeps no table, and a row of it lives one tick. It has two ends. What
the outside end sends (`Channel::send`) is read by the next dispatch
through the stack at its first tick, as rows of the channel, and by no
tick after; a send while a dispatch runs is the next dispatch's. What a
dispatch writes into the channel, `.at(channel)` or through a rule head
naming it, is the next tick's stimulus inside the dispatch, and once its
publish has won lands on the outside end as one tick of a log, each
tick a sequence and its rows. A lost publish lands nothing. `control:`
is the built-in channel, the loopback: `Stack::invoke` sends its
command into it and runs a dispatch, and what lands on its outside end
is what the stack's providers read. The log keeps every tick some
reader has not passed and drops a tick every reader has; while no
reader exists, it keeps the latest tick alone. A channel is any entity
but one under `memory:` or `session:`, and `Stack::channel` creates one
at run time.

What this changes for you:

- `Channel` is new (`dialog_repository::Channel`): `send`,
  `send_changes`, `entity`, `sequence`, `revision` (a hash over the
  sequence of the last tick that landed), `is_waiting`.
- `Stack::channel(&entity)` is new: it returns the stack's channel of
  that name, the loopback for `control_layer()`, creating one if the
  stack holds none and asserting `<entity> dialog.layer/type channel:`
  into `session:` as one instant. It returns `Result<Channel,
  CommitError>`: a name under `memory:` or `session:` is refused with
  `CommitError::InvalidPlacement` and nothing is written. `layers()`
  lists a channel it created after the durable layers.
- `Stack::layer(&entity)` returns `Option<Layer<'_>>` instead of
  `Option<&Ephemeral>`: `Layer::Ephemeral(&Ephemeral)` for `session:`
  and the declared session layers, `Layer::Durable(Durable)` (its
  `name()` and the `revision()` it stands at) for `memory:` and the
  declared durable layers, and `Layer::Channel(Channel)` for
  `control:` and every other channel. `Layer::ephemeral()`,
  `durable()` and `channel()` pick one out.
- A channel is no longer required to be named `control:<name>`: any
  entity outside `memory:` and `session:` names one. A declared
  channel named under either is refused at open with
  `CommitError::InvalidPlacement`.
- The rows-until-retracted model is gone: a channel's rows are no rows
  of any layer after their tick, a query through the stack reads none
  of them, and a consumer retracts nothing. A reader built late reads
  every tick the log holds, once.
- `Arrivals` keeps its API (`poll`, `next`, `rows`, `next_rows`,
  `layer`); it reads the channel's log from its position, and
  `Stack::arrivals` returns `None` for a layer that is no channel.
- `Stack::invoke` and `Invocation::invoke` (`Invocation::dispatch`
  before #816) send into `control:`,
  and every dispatch takes what each channel's outside end was sent;
  what a caller observes of `invoke` is unchanged. A dispatch that
  fails puts back what the channels were sent, not its own commands.
- A channel's `dialog.layer/revision` row in `session:` names the
  channel's revision, the base58 of the hash over its last tick's
  sequence, and moves when a tick lands in it.

Why: a channel is state of one tick with a transport, so the place it
lives is a layer with two ends, and the simplest one: nothing to
rewind, nothing to retract. A log read from each reader's own position
gives a reader that was not reading every tick, which the retained
rows gave before, without keeping rows in a layer a query reads.

#### Compatibility and migration

- Nothing stored or synced changes: a channel's declaration is still
  `dialog.layer/type channel:` on its entity, and its rows were never
  stored. A schema declaring `control:<name>` channels keeps working.
  A schema declaring a channel under `memory:` or `session:`, which no
  earlier build could have used as a channel either, now fails the
  open with `CommitError::InvalidPlacement`.

### A durable layer is the tree the primary points at, with no head of its own, and a pull merges a layer two replicas moved

[#814](https://github.com/dialog-db/dialog-db/pull/814), argued in
[notes/layers.md](./notes/layers.md) ("Decisions of 2026-11-15",
point 4).

A durable layer `memory:<name>` was a branch with a head of its own
beside the primary's pointer to it, so the two could disagree: a
partial publish moved one and not the other, and a pull could race
them. Now the primary's pointer is the only head. The layer is the
tree named by two facts of the layer's own entity in the primary,
`memory:<name> dialog.branch/revision <revision entity>` and
`memory:<name> dialog.branch/tree "<tree hash, base58>"`, written
together under `last`. A dispatch that writes into the layer mints
the layer's next tree on the one the primary pointed at, uploads its
blocks to the local store, and names it in the same commit of the
primary: one compare-and-swap, the primary's. A lost one leaves the
minted tree an orphan nothing names, and the dispatch re-runs from the
new head, reading the layer where that head points it. The pointer is
keyed by the layer's entity because a branch entity is derived from
the replica, so a pointer keyed by one is never the same cell on two
replicas.

`Stack::sync` pulls and pushes the primary alone. Its pull downloads
the trees the incoming primary points the layers at, to the
`Download` given, before the primary's head moves, as it downloads
the primary's own tree, so a replica that goes offline after a pull
reads every layer. When the pull merged two primaries that each moved
a layer, the pointer cells hold a claim of each; rather than `last`
picking one, the sync replays this replica's changes to the layer
since the two met onto the other's tree, as a branch pull rebases
local commits: our writes win on the cells they touch (a write that
succeeded a cell's claims replaces theirs there), theirs stand
elsewhere. The merged tree is minted locally and the primary pointed
at it alone. The push uploads the pointed trees' blocks before the
primary's head.

What this changes for you:

- `LayerType::Branch` carries no entity: declare a durable layer with
  `LayerDeclaration::new("memory:notes".parse()?, LayerType::Branch)`,
  which writes `dialog.layer/type branch:` alone. `LayerType` is
  `Copy`. `LayerType::branch()` is gone.
- `Stack::durable(name)` and `Stack::durables()` are gone: a durable
  layer has no branch to hand out, and no upstreams of its own; the
  primary's `dialog.branch/pull` and `dialog.branch/push` carry it.
  `Stack::layers()` still lists it, and `Stack::layer` still answers
  `None` for it.
- `Stack::branch_of(name)` answers for `memory:` alone; `None` for a
  durable layer.
- The `dialog.layer/branch` refusal of a durable layer naming another
  branch's entity, and the acceptance of one naming another replica's,
  are gone with the fact. A durable layer named outside `memory:`
  still fails the open with `CommitError::InvalidPlacement`.
- A write into a durable layer no longer commits on a branch `<name>`:
  no such branch is opened or written. A rule premised on the layer's
  `dialog.branch/revision` reads the fact of the layer's entity.
- A `Stack::query` reads a durable layer at the tree the primary
  pointed it at when the stack last read the primary (at open, after
  each dispatch and sync through it, and before a dispatch that finds
  the primary moved). A transaction from `Stack::transaction` whose
  primary moved since the stack last read the pointers is refused with
  `PublishError::VersionMismatch`, after reading them again, so its
  retry builds on fresh ones.
- `SyncError::Upstreams` and `SyncError::Pull` and `SyncError::Push`
  now speak of the primary alone; `SyncError::Commit` also covers
  minting a merged layer.
- The corpus write gate admits `dialog.branch/tree` from an application
  write, beside `dialog.branch/revision`.

Why: two heads for one layer can disagree, and nothing can say which
is right; one head cannot. A pull of the primary already downloads
what it adopts before moving, so the trees it points at are part of
that download, and a merge of the primary that leaves two pointers has
to rebase the layer the way a branch pull rebases commits, not drop
one replica's writes.

#### Compatibility and migration

- A primary written by an earlier pre-release build of this line
  holds `dialog.branch/revision` facts of its layer branches' entities,
  and those branches have heads. This build reads the pointer facts of
  the layer's own entity and ignores the branch heads: such a primary
  opens its durable layers empty until a dispatch writes into them,
  and the rows on the old branches stay there, unread. Nothing is
  rewritten. A build from before this change refuses a durable layer
  declared by this one, which names no `dialog.layer/branch`, with
  `CommitError::InvalidPlacement` when it opens a stack.
- Nothing already released is affected: no release carries durable
  layers.

### A `Session` is a `Stack`, every stack lists and records its three implied layers from open, and a layer is declared by its type

[#813](https://github.com/dialog-db/dialog-db/pull/813), argued in
[notes/layers.md](./notes/layers.md) ("Decisions of 2026-11-15",
points 1 to 3).

The layers an embedder opens on a branch are a `Stack`, opened with
`branch.stack()`: `schema::Session` (`db:session`) already names
something else. Every stack has three layers whatever its schema
says, `memory:` (the primary), `session:` (its own) and `control:`
(the loopback), and now lists all three; their revision rows exist
from the moment it opens, written with the facts that describe the
three layers. A layer is declared by its type, a bare-scheme entity,
`dialog.layer/type session:`, `channel:` or `branch:`, in place of
`dialog.layer/store "memory"`, `"control"` or `"durable"`. A branch's
revision is the meta branch's `dialog.branch/revision`, naming the
revision entity: the primary's row in `session:` is that attribute of
the primary's branch entity (the branch metadata's row, since the entry
above that separates `session:` from `Branch::overlay`), the one the meta branch derives from
`(replica, name)`, where it was `dialog.layer/revision` of `memory:`
with the tree's hash as text. A durable layer's pointer facts are the
same attribute of the layer's own entity (see the entry above).

What this changes for you:

- Renamed: `Session` to `Stack`, `OpenSession` to `OpenStack`,
  `OpenSessionEnv` to `OpenStackEnv`, `SessionEnv` to `StackEnv`,
  `SyncSession` to `SyncStack`, `Branch::session()` to
  `Branch::stack()`, and the module `session` to `stack`
  (`dialog_repository::stack::invoke`, `stack::arrivals`,
  `stack::sync`). `Store` is `LayerType`: `Store::Memory` is
  `LayerType::Session`, `Store::Control` is `LayerType::Channel`, and
  `Store::Durable` is `LayerType::Branch`. `LayerDeclaration`'s
  `store` field is `kind`.
  `CommitError::UnboundLayer` says "stack" where it said "session".
- `LayerDeclaration::new(layer, kind)` writes `dialog.layer/type`, under
  `last`. `layer_type_attr()` and `layer_branch_attr()` are new, the
  latter naming the primary's branch entity of `memory:`;
  `LayerType::entity` is the type's bare-scheme entity. `dialog.layer/store` is no longer
  read: a schema declaring its layers that way opens a stack with the
  three implied layers alone.
- `Stack::branch_of(layer)` is new: the branch entity of `memory:`.
- `Stack::layers()` lists `memory:`, `session:` and `control:` first,
  then the session layers and channels the schema declares, then its
  durable layers. It used to list `session:` first and leave the other
  two out.
- Opening a stack writes, as one instant of `session:`, the revision
  row of the primary, `session:`, `control:` and each declared memory
  layer, and the implied layers' facts: `control: dialog.layer/type
  channel:`, `session: dialog.layer/type session:`, `memory:
  dialog.layer/type branch:` and `memory: dialog.layer/branch <the
  primary's branch entity>`. Each stack writes them into a `session:`
  of its own, which a second stack on the branch does not share. A
  rule premised on a layer's revision therefore no longer fires on a
  stack's first dispatch; it fires when the layer moved since the row
  was written.
- The primary's revision row is `<the primary's branch entity>
  dialog.branch/revision <the revision's entity>` in `session:`, the
  branch metadata's row of that cell, in place of `memory: dialog.layer/revision "<tree, base58>"`, and the
  stimulus a dispatch takes of it changes the same way. A memory
  layer's row (`session:`, `control:`, a declared session layer or
  channel) stays `<layer> dialog.layer/revision "<chain hash,
  base58>"`: an in-memory layer's revision has no entity form yet.
- A durable layer's pointer fact in the primary is
  `dialog.branch/revision` naming the revision's entity, in place of
  `memory:<name> dialog.layer/revision "<tree, base58>"` (its form is
  in the entry above). `session:` holds no row for a durable layer any
  more: the primary's pointer fact is the record. A rule premised on a
  durable layer's revision reads the pointer fact.
- `control:` is recorded like any memory layer, after the dispatch's
  commands land in it: a dispatch whose commands land there rewrites
  `control:`'s row, as one instant of `session:`.
- `OpenStackEnv` also requires `Provider<Identify>`: the stack derives
  the primary's branch entity from the operator's profile when it
  opens. Every env that attests already provides it.
- The corpus write gate admits `dialog.branch/revision` from an
  application write, as it admits `dialog.layer/*`: the pointer fact is
  written by the stack's dispatch.

Why: the thing an embedder opens is a stack of layers, and naming it
a session collided with the session the schema already has. A layer's
revision row is where it stands, so it exists as soon as the stack
does. A revision is the meta branch's `dialog.branch/revision`, the
fact a pull and a push already read, rather than a second vocabulary
of layer facts and base58 text.

#### Compatibility and migration

- The `dialog.layer/store` declarations and the `dialog.layer/revision`
  pointer facts that earlier pre-release builds of this line stored
  are no longer read: a primary holding them opens a stack with the
  three implied layers alone, and its durable layers' pointer facts
  are written afresh under `dialog.branch/revision` by the next
  dispatch that moves them. Re-declare the layers with
  `LayerDeclaration` to keep them. Nothing is rewritten. A build from
  before this change reads the new declarations as facts it does not
  understand and opens no layer from them.
- Nothing already released is affected: no release carries layers, and
  0.4.0 and earlier read every fact this change writes as an ordinary
  one. The rows a stack writes into `session:` are process-local and
  never stored or synced.

### A stack writes a layer's revision row only when the layer moved, and `Stack::sync` writes the rows its pulls moved

[#810](https://github.com/dialog-db/dialog-db/pull/810).

A stack's own layer, `session:`, holds a revision row for each of its
layers. Every dispatch used to rewrite all of them
after it published, so `session:` minted an instant on every dispatch
even when no layer had moved, and its own row moved every time, since
the recording itself moved it. Now a dispatch writes only the rows of
the layers whose revision is not the one `session:` holds, and writes
nothing when none moved. Writing the rows is no longer a move of
`session:`: its own row names the revision it stood at before the
recordings that followed its last change, and moves only when
something was written into it. `Stack::sync` did not write the rows
at all; it now writes those its pulls moved, and after its pushes
those the pushes moved, through a dispatch that takes them as
stimulus.

What this changes for you:

- A dispatch that writes nothing into `session:` and moves no other
  layer (an empty transaction) writes no revision row and mints no
  instant in `session:`. One that moves the primary alone rewrites the
  primary's row alone. A command landing in `control:` moves that
  layer, so its row is rewritten (see the entry above).
- A rule premised on the `dialog.layer/revision` of `session:` fires on
  a stack's first dispatch and when something wrote into `session:`
  outside a dispatch, no longer on every dispatch after the first.
- A rule premised on the primary's `dialog.branch/revision` in
  `session:`, or on a durable layer's pointer fact, fires when a
  `Stack::sync` pull moved it, as it does when a commit did. A sync that moves nothing dispatches nothing.

Why: a revision row says where a layer stands, so it changes when the
layer moves, by a commit, a pull or a push, and not on every dispatch.
A reader of `session:`'s instants, and a rule premised on a revision,
then sees one change per move.

#### Compatibility and migration

- Nothing stored or synced changes, and nothing is rewritten: the rows
  live in `session:`, which is process-local. `session:` mints fewer
  instants.

### A stack's transaction lands its commands when it publishes, a stack opens through a read-only environment, and a whole layer is a legal scan

[#809](https://github.com/dialog-db/dialog-db/pull/809).

Three gaps an embedder met moving onto stacks. A transaction a
stack hands out (`Stack::transaction`), committed and published
through the transaction API, never landed what it dispatched in
`control:`: only `Invocation::perform` did. Now its publish lands them,
as an invocation's does. Opening a stack asked for an environment
that can commit, though opening only reads the primary and opens
branches; it now asks for what a read needs. And a scan whose every
term is a variable but a constant `in` was refused as an empty
selector; a constant layer now constrains a scan, so it reads every row
of that layer, and `Arrivals` can yield the arrived facts themselves,
without a query.

What this changes for you:

- A transaction from `Stack::transaction`, published with
  `.commit().publish().perform(env)` or staged and then
  `TransactionBatch::publish`, lands the commands it dispatched (with
  `Transaction::dispatch`, or written `.at(control_layer())`) and the
  ones its rules dispatched in the stack's `control:` once the publish
  wins, as one instant gone in the next, and wakes every `Arrivals`
  waiting. A publish that loses its compare-and-swap lands nothing. It
  is still not re-run on a moved head; `Stack::invoke` and
  `Stack::transact` are.
- `OpenStackEnv` is new: the providers opening a stack and reading
  through it need, with nothing that commits. `OpenStack::perform`,
  `Arrivals::poll` and `Arrivals::next` are bounded on it rather than on
  `StackEnv`, which now extends it with what a commit needs (`Attest`,
  `Publish`, `Import`, blob import and size). Every environment that
  met the old bounds meets the new ones.
- A scan with a constant `in` and every other term a variable, an
  `AttributeQuery` with `.with_layer(Term::from(layer))`, reads every
  row of that layer: of a memory layer, `control:` or a channel, its
  rows alone; of the primary or a durable layer, the whole tree, which
  is legal and costs what reading the whole tree costs. Before, it
  failed with `EvaluationError::EmptySelector`. A scan with nothing
  constant at all, the layer included, still does.
- `Selector::only_in(layer)` is new: a selector the layer alone
  constrains. A tree reads it as its whole entity index.
- `Arrivals::rows` and `Arrivals::next_rows` are new: every fact the
  layer's assertions since the last read assert, each once, oldest
  first, with no query; `Stack::arrivals_rows(layer)` builds a reader
  for them. Rows and `poll` read the same arrivals, so a row one yields
  the other does not. `Arrivals` takes its query type as a default
  parameter, `Arrivals<Q = ()>`.

Why: an embedder resolves its commands with its own transactions, so
the commands a stack's transaction dispatched must reach the
stack's providers whichever way it was published; it opens branches
with an environment that only reads, and the stack beside them needs
no more; and its providers tell a command apart by the attributes its
entity carries, so they need every row of the arrived instant, not one
concept's.

#### Compatibility and migration

- Nothing stored or synced changes, and nothing is rewritten:
  `control:` is process-local, and a scan of a whole layer reads what
  is already stored.

### A durable layer is a tree the primary points at, and `Stack::sync` carries it with the primary

[#808](https://github.com/dialog-db/dialog-db/pull/808), argued in
[notes/layers.md](./notes/layers.md) (points 1, 11 and 13, and
"Durable layers" under "Open"); the model is the one
[#814](https://github.com/dialog-db/dialog-db/pull/814) settled (see
the first entry above).

A stack's layers were all in memory. A layer can now be durable,
declared in the primary as `memory:<name> dialog.layer/type branch:`
(`LayerType::Branch`): a tree the primary points at. A stack reads it
as a line whose rows bind `in` to `memory:<name>`. A write `in:
memory:<name>`, a rule head whose descriptor names it, and a write
while it is selected are minted as the layer's next tree as part of
the dispatch, and nothing of them lives in memory. The primary records
the tree each durable layer stands at as pointer facts of the layer's
entity, `dialog.branch/revision <its revision's entity>` and
`dialog.branch/tree "<its tree, base58>"`, under `last`, written by
the dispatch that moved the layer, so the primary's history says which
tree of each layer goes with each of its own, and the primary's
compare-and-swap is the layer's. `Stack::sync` pulls the primary,
downloading the trees it points at, and pushes it, uploading them.

What this changes for you:

- `LayerType::Branch` is new; `LayerDeclaration::new("memory:notes".parse()?,
  LayerType::Branch)` declares one. A durable layer named under another
  store (`session:notes`) or with no name (`memory:`) fails the
  stack's open with `CommitError::InvalidPlacement`.
- `Stack::layers` lists the durable layers after the memory layers.
  `Stack::layer` answers `None` for a durable layer, which holds no
  memory cell.
- A dispatch that writes a durable layer publishes on the primary,
  with the pointer facts, even when it wrote nothing else there. A
  rule premised on a durable layer's pointer fact fires when the
  dispatch that moved the layer writes it.
- `CommitError::UnboundLayer` refuses a write into `memory:<name>` the
  primary does not declare, before anything is minted.
- `Stack::sync(download)` and `SyncStack`, `SyncEnv` and
  `SyncError` are new. A sync names its `Download`, as every pull does.
- A query through a stack, `Stack::query`, a transaction through
  it, and `Stack::subscribe` read the durable layers too. A
  subscription re-evaluates when a durable layer moved.

Why: a device-local or replicated table beside the primary is a layer,
not a separate mechanism, and its history has to be tied to the
primary's, the way a submodule pointer ties a submodule to its
superproject, so one revision of the primary names the whole
composite.

#### Compatibility and migration

- `dialog.layer/type branch:` and the pointer facts
  `dialog.branch/revision` and `dialog.branch/tree` of the layer's
  entity are new stored facts in the primary, replicated with it; the
  layer's rows are in the tree they name, synced with the primary.
  0.4.0 and earlier know no layer declarations and read them as
  ordinary facts, and read the primary without the layer's rows.
  Nothing already stored is rewritten, and nothing has to be run.
- What a durable layer syncs to is the primary's upstreams. The
  declaration carries no upstream.

### `control:` is the layer a command lives in for one tick, a channel is a layer whose rows live one tick, and a provider reads what arrives in either

[#807](https://github.com/dialog-db/dialog-db/pull/807), argued in
[notes/layers.md](./notes/layers.md) (points 7 to 18, and "Open").

A command used to be a fact apart: dispatched into a transaction, read
by the rules of one tick, then kept by the stack in a command feed
that handlers and readers drained. It is now a row of a layer.
`control:`, the loopback every stack has, holds what a dispatch
writes into it for one tick: a command dispatched, a write
`.at(control_layer())`, and a rule head landing there. Each is the
next tick's stimulus, read as a row of `control:`, and is gone after
that tick. Once a dispatch has published, its commands stand in the
stack's `control:` layer for one instant and leave it in the next, so
the layer's instants are every command, in order, once, and nothing of
them stays. A channel is a layer for a consumer outside the invoke
loop or the process; since #815 (see its entry above),
its rows live one tick too, and what a dispatch writes into it lands
on its outside end as one tick of a log every reader reads in full. A
provider reads either through `Stack::arrivals`, which yields each
row of its query that arrived, once, and answers by invoking.

What this changes for you:

- A rule premise whose descriptor names `in: control:` reads the
  tick's commands alone; one binding `in` to a variable binds a
  command's to `control:`. A transaction's query reads its dispatched
  transients as rows of `control:` too. A premise naming no layer reads
  them as before.
- A rule head cell whose descriptor names `in: control:`, and a write
  `.at(control_layer())`, are dispatches: the next tick's stimulus, in
  no layer and never committed, whether or not the concept carries the
  `dialog.concept/transient` marker. A command head (one whose concept
  carries the marker) lands its cells that name no layer in `control:`
  as before, and now lands a cell that names another layer, a channel
  say, in that layer, where before the layer it named was ignored.
- `LayerType::Channel` is new: `LayerDeclaration::new(entity,
  LayerType::Channel)` declares a channel, stored as `dialog.layer/type
  channel:`. A stack builds it as a `Channel` (see #815 below):
  a write into it is the next tick's stimulus, read as a row of the
  channel, and lands on its outside end once the dispatch has
  published. Declaring bare `control:` builds nothing apart.
- `Stack::arrivals(layer, query)` and `Arrivals` are new: a reader
  of what arrives in `control:` or a channel. `poll` yields the rows of
  the query the ticks landed since the last read make, evaluated over
  those rows alone; `next` waits for the stack's next dispatch while
  there are none. `Stack::layer(&control_layer())` hands out the
  loopback, which holds nothing between dispatches.
- `Stack::commands()`, `Commands`, `Dispatched`, `Lost` and
  `FEED_CAPACITY` are gone: read `control:` with
  `Stack::arrivals(&control_layer(), query)` instead, or a channel with
  `Stack::arrivals(&channel, query)`. A reader loses nothing: the log
  keeps every tick some reader has not passed.
- `Handler`, `HandlerError`, `Answering`, `Stack::handle` and
  `MAX_ANSWERS` are gone: a provider reads its commands with
  `Stack::arrivals` and answers with `Stack::invoke`, a dispatch
  with its own compare-and-swap. `Invocation::perform` publishes once
  and no longer chains answers. Since #816 a provider is registered
  with `Stack::provide` and run by a report's effect, a step apart
  from the invocation; `Stack::arrivals` stays for a consumer that
  reads the log itself.
- `CommitError::AnswerDivergence` and `CommitError::Handler` are gone:
  nothing runs an answer inside an invocation, so neither can happen.
  A provider's own failure is the provider's to report.

Why: a command is state of one tick, so the place it lives is a layer,
and observing it is reading that layer, not a mechanism apart. A
channel's log keeps every tick for a reader that was not polling, where
a view polled after a one-tick row came and went sees nothing. Commands reach `control:`
only after their dispatch has published, so a dispatch re-run from a
moved head re-runs no effect, and an answer needs no isolation of its
own.

#### Compatibility and migration

- A channel's declaration, `dialog.layer/type channel:` on the
  channel's entity, is a new stored value, replicated with the
  primary like every layer declaration. 0.4.0 and earlier know no
  layer declarations and read it as an ordinary fact. A build of this
  release line from before this change opens no stack on a primary
  that declares a channel: it refuses the declaration with
  `CommitError::InvalidPlacement`. Nothing already stored is
  rewritten, and nothing has to be run.
- Commands were never stored and still are not: `control:` and every
  channel are process-local, as memory layers are.

### A memory layer mints one instant per tick that changed it

[#805](https://github.com/dialog-db/dialog-db/pull/805), argued in
[notes/layers.md](./notes/layers.md) (point 12).

A dispatch through a stack runs in ticks: the transaction's own
writes are the first, and each induction round after it is one more.
A memory layer used to take a dispatch's writes as one instant holding
the merged result, so a reader of its instants could not see the states
the rules saw in between. It now takes each tick's writes as an
instant of its own, in tick order. The instants are still minted only
once the primary's commit publishes: a dispatch is one unit of
publication, and a refused publish shows in no layer.

What this changes for you:

- A dispatch whose rules write a memory layer in several rounds mints
  that many instants there, and `Ephemeral::since` yields each
  intermediate state in order. A tick that writes no layer mints
  nothing in it.
- `TransactionBatch::shares` returns the shares tick by tick,
  `&[Vec<(Entity, Changes)>]`, one entry per tick that wrote a layer,
  in place of one merged entry per layer.
- An induction round now reads what the rounds before it wrote into a
  layer, as that layer will hold it once the ticks land: a rule
  premised on a memory layer's row fires on an earlier round's head
  there, and a head under `last` succeeds the layer's own row of the
  cell. Before, a round read only the layer as the dispatch began, so
  such a rule did not fire within the dispatch.
- The transaction's own writes into a layer are read the same way and
  are stimulus of the first round: a rule premised on the layer's row
  fires on them in the same dispatch. Before, they were routed away
  before induction and no rule saw them until the next dispatch.
- A write under `last` into `session:`, the transaction's own or a
  rule's head, succeeds the row the layer already holds within the
  dispatch, so a chain of rules over `session:` runs as one over a
  declared layer does. Before, the held row stood above the write and
  the next round read it instead.
- A maintained subscription over a stack reads the several instants
  in order and still equals a fresh evaluation.

Why: a subscriber, or a rule premised on a layer's revision, should see
the ticks the rules ran through, so a maintained view equals a fresh
evaluation after any sequence of ticks.

#### Compatibility and migration

- Nothing stored or synced changes, and nothing is rewritten: memory
  layers are process-local. A stack's memory layers mint more
  instants per dispatch, which a reader pinned to an older sequence
  sees as more instants, not a different state.

### Every stack has its own layer, `session:`, which records the layers' revisions and which layer is selected

[#803](https://github.com/dialog-db/dialog-db/pull/803), argued in
[notes/layers.md](./notes/layers.md) ("The `session:` layer").

A stack now holds its own layer, `session:`, whether or not the
primary's schema declares it: a process-local store of the stack's
own, apart from `Branch::overlay`. After each dispatch publishes, the
stack writes into it, under `last`, the `dialog.layer/revision` hash
of the instant chain of each declared memory layer and of `session:`
itself; the primary's revision is read there too, as the branch
metadata's `dialog.branch/revision` of its branch entity. Of the same rows, as the layers stood when
the dispatch began, those the stack has not recorded are the
dispatch's stimulus, so a rule premised on a layer's revision fires
when the layer moved (and on the first dispatch, which finds nothing
recorded). A row
`session: dialog.session/layer <layer>` selects a layer: while one is
selected, a write with no layer named, and a rule head whose descriptor
names none, lands in it instead of the primary. Machinery under
`dialog.` (rules, layer declarations, the revision rows) never follows
the selection.

What this changes for you:

- `Stack::layers()` lists `session:` first, and `Stack::layer` of
  `session_layer()` returns the stack's own store. A declaration of
  `session:` in the schema no longer builds a second store.
- `Stack::select(Option<Entity>)` and `Stack::selected()` are new.
  A selection takes effect from the next dispatch; selecting a layer the
  stack does not hold makes a commit that would land a write in it
  fail with `CommitError::UnboundLayer`, and nothing is written.
- `revision_attr()` (`dialog.layer/revision`) and `selection_attr()`
  (`dialog.session/layer`) are new.
- Every dispatch through a stack now mints one instant in `session:`
  and runs induction even when it writes nothing else. A commit on a
  branch outside a stack writes no revision rows and ignores the
  selection.

Why: the stack's own layer is addressed like any other layer, so a
layer's revision becomes a row a rule or a subscription
reads like any other, and the layer a write lands in becomes data a
rule or the embedder sets, the way an image editor's stroke lands on
the selected layer.

#### Compatibility and migration

- The `session:` rows are process-local: they live in the stack's own
  store, which is never committed or synced. Nothing stored or synced
  changes, and nothing is rewritten.

### A stack's handlers answer a dispatch's commands

[#797](https://github.com/dialog-db/dialog-db/pull/797), argued in
[notes/layers.md](./notes/layers.md) ("Handlers").

A command is scratch: it lives one tick and lands on no layer, so
nothing could react to it with an effect. Now a stack holds
handlers (`Stack::handle`), built into dialog or registered by the
embedder through the same `Handler` trait. Once a dispatch has
published, every command of it, the one invoked and the ones its rules
dispatched in any tick, is offered to each handler; what they answer is
dispatched as the next tick's stimulus, where a rule captures what it
wants of the answer on the layer its attribute is placed on, and a
subscription through the stack sees the capture. The chain ends when
no handler answers.

What this changes for you:

- `Handler`, `HandlerError`, `Answering` (a handler over a function) and
  `Stack::handle` are new. A handler sees commands as `Changes` and
  answers with `Changes`; an answer names the command it answers by that
  command's entity.
- `Invocation::perform` now runs the handlers after each publish and
  chains their answers, so one `invoke` can publish several times. It
  still returns the head the last dispatch left the primary at.
- `Stack::commands()` is new: a reader of the stack's command feed,
  the control channel. Each `poll` yields every dispatch since the last,
  in order and once, as `Dispatched { sequence, revision, commands }`.
  A consumer outside the stack's process, or one that answers in its
  own time, reads it and answers by invoking through the stack; the
  feed holds `FEED_CAPACITY` dispatches, and a reader it moved past is
  told with `Lost` and starts over with `catch_up`.
- `CommitError::AnswerDivergence` is new: handlers that keep answering
  are stopped after `MAX_ANSWERS` dispatches. `CommitError::Handler` is
  new: a handler's failure fails the invocation. Both come after the
  dispatch they follow has published; what it wrote stands.
- A stack with no handler behaves as before.

Why: an embedder's command handlers (tonk's command providers) and
dialog's own effects, such as fetching a tree node a page asked for,
need one way to observe a command and answer it, and the answer has to
enter the stack as a fact on a pinned layer rather than as something
a query could observe outside any revision. Running handlers after the
publish keeps a dispatch a function of head and stimulus, so a lost
compare-and-swap re-runs no effect.

### A row has a layer, `in`, and a stack reads and writes its layers as one

[#795](https://github.com/dialog-db/dialog-db/pull/795) and
[#800](https://github.com/dialog-db/dialog-db/pull/800), argued in
[notes/layers.md](./notes/layers.md).

Where a fact lies is now a dimension of the row, beside `the`, `of` and
`is`: its layer, `in`. An attribute descriptor may name it (`in:`), a
constant layer or a variable a concept field binds; a statement may
name it for every fact it writes (`Statement::at`). A read with `in`
unbound reads every layer and binds each row's layer as `in` in the
match, `memory:` for the primary's rows; one with `in` bound reads that
layer alone; a write lands in the layer named, the primary with none. A
claim carries no layer: a reader that asks where a row lies names `in`
and reads the binding. `LayerDeclaration` (`dialog.layer/type`) declares a layer
beside the primary, backed for now by memory. `Branch::stack()` opens
a `Stack` over the primary: it mints a memory layer for every declared
layer, reads the composite, and commits a transaction by routing each
write to its layer. `Stack::invoke` drives it: one dispatch is one
publication, re-run from the new head when the head moved under it.
The primary's share is minted and published as before; a layer's share
is applied only after the publish wins its compare-and-swap, so a lost
head leaves no layer changed. A rule head whose descriptor names a
layer lands there, keeping its pick, and succeeds no claim of the
primary. The layers every stack has are named: `memory:` is the
primary, `session:` the stack's own process-local store, `control:`
the loopback a command lands in.

What this changes for you:

- `AttributeDescriptor::in_layer` and `layer`, the descriptor's `in` on
  the wire, `Attribution::layer`, and `Statement::at` are new. `Claim`
  is unchanged: the layer a row was read from is the match's `in`
  binding, bound only when the scan names `in:`. `AttributeQuery::with_layer` reads a layer by a term.
  `Selector::in_layer` reads one layer of a store that reads several,
  and `SelectIn` reads every row with the layer it came from, for a
  scan that binds `in`; a `Select` reads the rows bare, as before, and
  a `FactView` carries no layer.
- `Changes` keeps writes into layers apart (`associate_in`,
  `dissociate_in`, `take_shares`, `iter_in`, `into_layer`), serialized
  under an `in` key beside `facts` and `assets`. `into_instructions`
  yields the writes bound for the primary alone.
- `Branch::stack()`, `OpenStack::declare`, `Stack::{query,
  transaction, layer, layers, declare, declared}` are new. A branch
  read or committed directly, with no stack, behaves as before, and
  a write `.at(session:)` through it lands in the branch's overlay
  (through a stack, in the stack's own `session:`).
- `Stack::invoke(command)` and `Stack::transact(facts)` drive a
  session (since #816, `Stack::transact` takes a closure and
  `Stack::assert(facts)` takes the facts): each returns an
  `Invocation` whose `perform` commits and publishes as one unit, and re-runs the whole dispatch from the new
  head when the publish loses its compare-and-swap, up to `MAX_RERUNS`
  times before reporting `PublishError::VersionMismatch`. A dispatch
  that writes only to memory layers publishes nothing and returns the
  unchanged head.
- `Stack::subscribe(query)` is new: a standing query over the primary
  and every layer the stack holds. A commit to the primary, a share a
  dispatch lands in a memory layer, and a write to the primary's session
  overlay each propagate as a result delta on the next poll, maintained
  incrementally from the layer's instants as an overlay change is. A
  maintained subscription through a stack equals a fresh evaluation
  after any sequence of dispatches (pinned by a seeded churn test).
- `CommitError::UnboundLayer` is new: a write named for a layer the
  stack does not hold is refused before anything is settled or
  minted. `CommitError::InvalidPlacement` is new: a layer declaration
  whose value names no store is refused.
- The corpus write gate admits `dialog.layer/*` from an application
  write, as it admits `dialog.rule/*`.

Why: local state that moves at frame rate, replicated state and
ephemeral state peers learn of are different layers, not different
kinds of fact. A row's layer being a term lets one set of rules act
across layers and choose where a write lands from data, the way a
stroke lands on the layer an editor's tool is on, and lets a stack
recreate every layer from the primary's declarations when it opens.

#### Compatibility and migration

- A replica that declares no layer stores and syncs exactly what it did.
  Layer declarations are ordinary facts under `dialog.layer/`; an older
  release reads them as facts it does not understand and ignores them.
  A batch of `Changes` that writes into a layer serializes with an `in`
  key an older release does not read; one that writes into none
  serializes as before. Nothing is rewritten.

### A rule that leaves a premise's subject unnamed fires for the entity a commit wrote

[#802](https://github.com/dialog-db/dialog-db/pull/802), fixes
[#801](https://github.com/dialog-db/dialog-db/issues/801)

Commit-time induction starts a rule from each row a commit changed. It
bound the row's value to the premise's field, and the row's entity to
the variable the premise gives `this`. A premise that gave `this` no
variable left the entity unbound, so the premise was read at every
entity holding the value written, and the rule fired for entities the
commit did not touch. Such a premise is now seeded with its subject
named, in a variable nothing else in the rule reads, so the seed binds
the entity the row is about.

What this changes for you:

- **A rule whose premise names no `this` fires for fewer entities.**
  Writing one field of one entity no longer fires the rule for every
  entity that holds the same value in that field. A command is no
  longer issued again for them, and a durable head under `last` no
  longer writes its value again over what was written since. It fires
  for what the same rule with its subject named fired for already.
- A commit that writes one field of an entity and a commit that writes
  two now fire such a rule for the same entities. Before, the two
  fields together found the entity written and the one field found
  every holder of its value.
- A rule fired in full is not seeded and is unchanged: a rule installed
  over existing state, one whose premise changed through a deductive
  rule, and one enabled by a retraction under `unless` fire for every
  match, as before.
- Nothing stored changes shape. A rule that relied on being fired for
  every holder of a value has to be given a premise that says so.

Why: a row is a fact of one entity, and the matches it newly makes are
those where the premise is read at that entity. Reading by value alone
found matches the commit did not make and fired for them again.

### A tree write sizes its segments before filling them

When a write regroups a window of entries into segments, each segment
is now moved out in one step at its final size, and a merged stretch
is allocated at its final size, where both grew entry by entry. The
trees written are the same.

What this changes for you:

- A commit that rewrites many entries copies far less: the perf
  scenario that succeeds a standing claim on 500 entities retires 26%
  fewer instructions, and its reallocations start from 50 MB in all
  where they started from 530 MB.

Why: a growing vector is copied each time it outgrows its allocation,
and a write regroups large windows many times over.

### A tree reads a node from its block or from rows a store keeps it in

[#733](https://github.com/dialog-db/dialog-db/pull/733),
[design](./research/single-file-format/design.md)

A node's body is now read through views, `IndexView` and `SegmentView`, that
either a block or a store's rows back. A store that keeps nodes as rows
implements `NodeRows`, and answers the tree's `nodes::Read` with nodes
over them (see the entry on the tree asking its environment for nodes).
Such a node is read in place: keys compare part by part, values
are read as archives where the store keeps them, and no block is built,
hashed or validated. `Chronicle` is such a source.

What this changes for you:

- `NodeBody::Index` and `NodeBody::Segment` hold `IndexView` and
  `SegmentView` instead of `&ArchivedIndex` and `&ArchivedSegment`;
  `PersistentNode::as_index` and `as_segment` return the views. The views
  have the archived types' methods. `index.novelty` is `index.buffers()`,
  a buffer's `child` is `child()`, its `count` is `count()`, and its
  `polarity` is `is_assert(at)`.
- `PersistentNode::buffer` returns `Result<&Buffer, _>`: a node read from
  rows builds its block the first time it is asked, and that can fail.
- A segment's `keys()` returns a `KeyCursor`, which has `next_key` as
  `StreamingLeaf` does.
- Nothing changes for a tree read through a store that keeps blocks.

Why: a store that keeps nodes compactly need not rebuild a block for every
read. Read in place, the single-file archive's cold reads match the `fs`
archive's, where rebuilding made them about 2× slower, and its cached nodes
take about a third of the memory of cached blocks.

### A transaction that loses its branch's race runs again over the head that won

[#733](https://github.com/dialog-db/dialog-db/pull/733),
[design](./design/file-writers.md)

`Branch::transact(|transaction| async { ... })` takes the code that builds
a transaction instead of the transaction. Each try hands it a fresh
transaction on the branch's head as it is then, commits what it returns,
and publishes that compare-and-swapped against the head it read. When
another writer moved the head first, the head that won is read and the
code runs again: its queries read over the winner, so a write computed
from a read is computed again, as in a software transactional memory. It
tries as many times as a commit does (64) before returning
`VersionMismatch`.

What this changes for you:

- New: `Branch::transact(build).perform(&env)`, with `allow_empty()` and
  `canonicalize()`; `build` returns `Result<Transaction, E>` where
  `E: From<CommitError>`, and an error from it ends the transaction with
  nothing written.
- Deprecated: `branch.transaction()...commit().publish().perform(&env)`.
  It keeps failing with `CommitError::Publish(PublishError::VersionMismatch)`
  on a lost race, as it did. Move to `Branch::transact`, which builds the
  same transaction inside the closure.
- `Branch::induce` runs its rules again over the head that won.
- A `TransactionBatch` its caller staged (`.commit().perform(..)`, then
  `.publish()`) is still refused on a lost race: its caller read what it
  staged on. The repository's own commits (delegations, migrations) apply
  their instructions again over the winner, as before.
- `dialog_corpus::Instruction` is `Clone`.

Why: processes writing one branch concurrently should not each catch and
retry every commit; and retrying the instructions a transaction computed
reapplies writes derived from reads of a head that lost, where running the
transaction again computes them over the head that won.

### A space can keep its memory cells in its file, branch heads included

[#733](https://github.com/dialog-db/dialog-db/pull/733),
[design](./design/file-writers.md)

`Chronicle` provides the memory effects (`Resolve`, `Publish`,
`Retract`, `List`), so a `Space` can name it as its memory as well as its
archive: `Space<Chronicle, Chronicle, ...>` keeps a space's blocks and
its cells, branch heads among them, in one file. A cell is kept as a
log: each update appends a record with the cell's value, in the writer's
turn, and the cells' own index files the cell at its newest record. The record names the writer's extents that
still hold blocks, and recovery takes it as whole only with those
extents' frames, so a power loss can undo the last updates (synced at the
next sync point), never leave a head naming what is gone.

What this changes for you:

- A `Space` whose memory is a `Chronicle` keeps no `memory` directory:
  its cells are in `archive.dialog`.
- A cell's edition is the BLAKE3 hash of its value, as under `fs`, so a
  `Publish` names the same version either way, and publishing the value a
  cell already holds succeeds whatever edition the writer expected, as on
  every memory store.
- A cell's update takes the writer's turn for the append of one small
  record: an update waits while another process holds the turn, for its
  own appends' laying out and writing. Splitting and encoding an append, folding extents in and
  syncing are done before or after the turn, not in it.
  A `Resolve` takes no lock, and reads the newest update another process
  made.
- A value of any size is kept in its record.
- `List` walks the cells' own index, not the blocks'.

Why: a space that is one file is one thing to copy, back up and keep
consistent, and a head kept apart from the blocks it names was a second
thing to keep in step with them. Written in place, a head could reach the
disk before the blocks it names, which the power-loss tests showed.

### Writers to one space's file do not wait on one another

[#733](https://github.com/dialog-db/dialog-db/pull/733),
[design](./design/file-writers.md)

A writer to a `Chronicle` tries the file's turn without waiting. With
it, it appends as before. Without it, it writes its blocks whole into an
extent of its own, space it claimed in an earlier turn, and they read back
at once, in its process and in others. The next writer to get the turn,
usually the same one after its commit, turns those blocks into frames and
tokens, and the extent is freed once a sync point makes that durable. A
process that holds the turn keeps an extent ready for itself; a process
that opens the file with the turn free leaves one no process owns, and
takes one back as it closes, so there is one for each process that has the
file open. A process with none takes one of those, or one whose writer
died, so a process that has never held the turn writes without waiting for
it too. A writer waits for the turn only to claim an extent when there is
none to take, or for a catalog the file has not numbered.

What this changes for you:

- Processes writing one space (separate branches, or the same one) no
  longer queue behind each other's appends, as they did not on the `fs`
  store either.
- The writer's turn is a lock on one byte of the file rather than on the
  whole file, on every platform.
- `Options::extent` sets how many bytes of blocks an extent holds (1 MiB
  by default). Each process that writes keeps one extent claimed while it
  has the file open, and each process that has it open leaves one for
  another; the last process to close the file retires them and cuts free
  extents that end the file off it. One left before blocks were appended
  stays free mid-file and is the next one claimed.
- Claiming an extent writes its header and grows the file, without
  writing the extent's bytes: an unused extent is a hole on file systems
  that keep sparse files.
- `Options::leave_extent` (on by default) is whether opening leaves an
  extent for another process; a process that only reads can turn it off
  and leave the file's length alone.
- Opening the file no longer waits for another process's turn: the slot
  it opens from was written in this boot, so there is nothing to repair.
  After a reboot, or for a new file, opening still takes the turn.
- A file reached by two names in one process (a hard link, a symbolic
  link) is one handle, as a path reached two ways already was: two would
  both hold the writer's turn.
- A file whose making a power loss cut short opens, made again: one no
  longer than its header, whose first bytes were never written or are the
  format's with no durable slot. Any other file that is not an archive is
  still refused.
- A writer thread taking the turn just as another thread of its process
  let it go no longer lets another process take it under it: the file's
  lock is let go before the process's own. Two writers could append at
  once before.
- A block another process holds only in its extent is written again into
  the writer's own, so a head it commits never names a block another
  process has not yet folded into the file.
- The file starts with a 16-byte header: `DIALOG`, the byte `0xB6` (not
  valid UTF-8 on its own, so a file read as text fails at once), the
  format version, 1, and zeros, reserved. A file written by an earlier
  build of `dialog-chronicle` does not open.

Why: many processes work on separate branches of one space at once, and on
main they never wait on one another to write. A file whose every append
took one turn made them wait, which would rule the file out wherever such
processes run.

### A space can keep its blocks in one file

[#733](https://github.com/dialog-db/dialog-db/pull/733),
[design](./research/single-file-format/design.md)

The new `dialog-chronicle` crate adds `Chronicle`, an archive
provider that keeps a space's blocks in one append-only file instead of a
file per block. It answers `archive::Get`, `Put` and `Import` like the
`fs` provider, and opens from a space's `Location` (`Resource<Location>`),
so a `Space` can take it as its archive and keep memory, credentials and
blobs where they were. A node of the artifact tree is kept as a frame:
rows of ids into the file's tokens (each distinct entity, attribute, value
and datum once, and each revision's version once, so a history record
shares its fact's tokens), written against the node it supersedes. A frame is only
written once it realizes to the exact block; anything else is kept whole.
A read realizes the block. Native only.

What this changes for you:

- Nothing, unless you choose it: `Space<Chronicle, FileSystem,
  FileSystem, FileSystem, FileSystem>` is a space whose blocks live in
  `archive.dialog` in the space's directory. The tree, queries and sync
  work through it unchanged.
- Any number of processes can open one file. Writers take turns on a
  lock on one byte of it, and a writer that finds the turn taken writes
  into an extent of its own instead (see the entry on writers above);
  readers take no lock. A file this process already has open is shared,
  not opened twice.
- The file is synced after an append once 64 appends have come since
  the last sync or 2 seconds have passed, on `Chronicle::sync`, on the
  last close, and by a sync thread once appends have waited 2 seconds
  for a sync (`Options::sync_in_background`, on by default), so a commit
  no other append follows is durable within about three seconds. The
  thread is one per process, for every file it has open, and wakes once a
  second. Dropping a handle waits for it only when that handle may be the
  last. That is weaker than the `fs` provider, which syncs every
  block it writes; call `Chronicle::sync` where a commit must be durable
  before anything else happens. A power loss loses at most the appends
  since the last sync, and never leaves the file damaged: opening goes back to the newest state
  that is whole. The slot that state is read from is kept twice, and a
  sync writes over the older copy, so a sync torn by power loss leaves
  the previous copy whole.
- Every frame is checked before it is written: one that does not realize
  to the exact block it stands for (a node another peer wrote in another
  layout, say) is kept whole, never written as rows that read back
  different bytes.
- A file shorter than its durable slot names (cut short by something
  other than the archive, such as a copy that did not finish) does not
  open, where it used to be filled back out with zeros and opened as an
  older state.
- A cell's update that names blocks still in its writer's extent names
  their frames by a checksum, so a power loss that keeps the extent's new
  count but loses a frame no longer leaves the cell naming a block the
  file does not hold: an extent claimed again can still hold a whole frame
  from its earlier claim in the same place.
- What a sync point frees is taken up by a writer only once the durable
  slot that frees it is on the disk, and a sync point made in the writer's
  turn waits for one made without it, so two never write the same durable
  copy.
- Every write (`Put`, `Import`, the tree's `nodes::Write`, and a cell's
  `Publish` and `Retract`) runs on tokio's blocking threads when a tokio
  runtime runs the caller: it can wait for the writer's turn another
  process holds and make a sync point, and holds up none of the runtime's
  other tasks while it does. Reads (`Get`, `Resolve`, `List`, the tree's
  node reads) answer at once from the file's mapping.
- An append of more than 32 Ki blocks is committed in parts, so the index
  pages one commit frees fit the slot that lists them.
- An open of a file that has to be recovered holds up no open or close of
  another file in the process. Two opens of one file in a process wait
  for each other, by its path and, once it exists, by the file, so the
  second shares the first's handle even when the first made the file.
- An extent a process left behind when it closed or died is written into
  again by the next writer that needs one, instead of a new one, so a
  file opened and closed many times does not grow a dead extent each
  time.
- Opening reads small slots at the head of the file and nothing else.
  The file's index is in the file, so a reader holds a few tens of KB,
  not an index that grows with the file; its pages are written over once
  nothing reads them. The format is still changing, and a file written
  now may not open in the release.
- `Options::frames = false` keeps every block whole.
- The new `dialog-migration` crate holds migrations an application runs
  before it opens a replica, each behind a feature of its own, and the
  `dialog-migrate` binary that runs them. A migration is a `Step` that finds
  its work by looking at the replica, so it is safe to run on every start:
  `Migrations::plan` says what the steps would do, `Migrations::run` does
  it, and an interrupted run picks up where it stopped. The `chronicle`
  step (`chronicle::IntoChronicle`) moves every space of a replica the
  `fs` provider wrote into the `archive.dialog` a file-archive space reads,
  writing it under another name and renaming it once complete, or, for a
  space that has an `archive.dialog` already, into that file through
  `Chronicle` (so what it holds stays, and a process with it open goes on
  using it), and then writing `archive.dialog.migrated`. A space is
  migrated when that marker is there, not when it has an `archive.dialog`
  (opening a `Chronicle` creates one). With `remove_source` it deletes
  the `fs` archive after, unless a block's bytes did not match its name
  or a file in it was not a block (`chronicle::strays`): then it fails and
  keeps the `fs` archive. It moves blocks only: a space's cells, branch
  heads among them, stay in its `memory` directory, so a migrated space
  names `Chronicle` as its archive and not as its memory. It is a
  conversion an application opts into, not an upgrade every replica
  needs. Every block
  reads back as the bytes it was; nodes in an older layout are kept whole.
  `dialog-migrate [--dry-run] [--step <id>] [--remove-source] <replica>`
  runs the steps; `--source`, `--target` and `--catalog` move one store.

Why: a replica's history costs a file per block per version, which is
most of what a replica weighs. Replaying 4096 Stack Exchange commits, the
`fs` archive takes about 1.2 GiB and the file 13 MiB.

### Compatibility and migration

- Nothing an existing space holds changes or is read differently for the
  single-file archive: it is a new provider a space opts into. A space
  opened with `Chronicle` does not read an `fs` archive's directory of
  blocks, and the reverse; moving a space between the two means copying
  its blocks with `Import`. The blocks are the same bytes in both, so an
  older release reads any block this one stores.
- A `Chronicle` file is format 1, the first released; one written by an
  earlier, unreleased build of `dialog-chronicle` does not open, and is
  moved again from the replica it came from with `dialog-migrate`. Nothing
  else stored or synced changes: blocks, their hashes and what a replica
  syncs are the same.

## 0.4.0 (2026-11-14)

### A prefetch hint a query took but did not finish is resumed by the next query

[#770](https://github.com/dialog-db/dialog-db/pull/770), argued in
[notes/fetch-scheduler.md](./notes/fetch-scheduler.md) ("A hint outlives
the driver that took it").

Every evaluation (a query, a subscription, a query inside a transaction)
drives the env's queue of prefetch hints while it is polled, walking each
hinted range so its blocks are local before a read asks for them. A hint
it took lived only in that evaluation: when its stream ended or was
dropped, an unfinished walk was dropped with it and no later evaluation
saw the hint again. Now an evaluation that ends with walks unfinished
hands their hints back to the queue, and whichever evaluation runs next
resumes them. A resumed walk starts again from the root, but what earlier
attempts fetched is already local, so it gets further each time.

What this changes for you:

- On a replica whose remote is slow relative to its queries, a hinted
  range is fetched in full across the queries that follow, where before
  it stayed partly remote and the range's own read fetched the rest.
- `PreloadQueue::pending()` counts a hint a dropped evaluation handed
  back; it no longer drops to zero the moment a driver takes a hint whose
  walk never ends inside that evaluation.
- A hint handed back goes through the same path as a new one: refused
  with a zero `FetchBudget`, not enqueued twice while the same selector is
  pending, and behind fresher hints under the same 1,024-per-rank bound.

Why: speculation should be driven by whichever consumer is running, not
lost with the one that popped it; on wasm a query regularly ended before
its walk did, so the hint it existed for was wasted.

### A read's warm walk picks children by the read's own routing, and decodes no buffer

Refs [#762](https://github.com/dialog-db/dialog-db/issues/762).

A query on a branch whose repository tracks a remote warms the ranges it
is about to read with a scoped walk of the tree
(`Traversable::traverse_available_within`). At each index node the walk
decoded the write buffer of every link to see whether a buffered op fell
in its scope. It now keeps exactly the children a read of the scope
descends into, found by binary search on the node's separators
(`ArchivedIndex::route` and `children_within`), with no buffer decoded and
no separator rebuilt. A write buffers each op on the link that same rule
picks, so the children kept are the ones that can hold in-scope content,
buffered or stored.

What this changes for you:

- A view read on a member that tracks a remote and holds every block
  costs a third fewer instructions (the `query-member` perf scenario:
  181.8 M to 120.2 M), and no longer grows with how many links hold
  buffered ops.
- A scoped walk (a warm walk, or a download `within` a scope) may keep
  child 0 of a node for a scope below its first separator, one path to the
  leftmost leaf it did not keep before, because a read of that scope
  descends there too.
- `dialog_search_tree::helpers::buffer_decodes()` counts the novelty
  buffers the calling thread has decoded, for tests.

Why: on a member whose blocks are all local, the walk was most of a view
read, and its cost rose with every change that left more ops buffered.

### A typed variable reads the values of its type through a concept, as it does through a scan

[#782](https://github.com/dialog-db/dialog-db/pull/782),
[design/typed-read-of-untyped-field.md](./design/typed-read-of-untyped-field.md).

A variable's type says which values it reads, and an attribute's type is
part of which attribute it is. A scan of an attribute into a variable
typed as text passes over a number stored under it, and so does a read of
a recursive concept. A read of a concept that is not recursive did not: a
value of another type under a field that declares no type failed the
whole query with `Variable ?x of kind String cannot bind UnsignedInt(7)`.
It now takes such a value for a fact of another attribute, so every way
a concept is read agrees.

What this changes for you:

- A query that reads a concept field into a typed variable no longer
  fails when the field holds a value of another type for some entity. It
  yields the rows whose value the variable reads.
- A variable that reads a type or nothing (`Option<T>`) is bound absent
  for an entity whose only values are of another type, as it is for an
  entity with no value. A value of the variable's type that disagrees
  with what the variable is already bound to is still no row.
- Where a pick elects one of an entity's values (`max:`, `top:`, a field
  a rule derives), a typed variable elects among the values of its type.
  A greater value of another type no longer takes the place of the one
  the variable reads.

Why: which of a concept's rows a caller's terms match should not depend
on whether a rule makes the concept recursive, which the caller cannot
see. `Match::bind` already says a value a type does not read is a
mismatch that "callers that filter rows treat as a non-match"; the plain
concept read was the one caller that did not.

### A rule seeded by several rows of one entity is evaluated once when they agree

[#763](https://github.com/dialog-db/dialog-db/pull/763), [#762](https://github.com/dialog-db/dialog-db/issues/762)

Commit-time induction evaluated a seeded rule once per changed row a
premise names. Rows of one entity that each bind one distinct field of
the premise, a single attribute read under `last`, are now bound into
one evaluation first. When it finds any match, it finds every match the
rows find one by one: a seeded read yields a row's value only when the
round view elects it, so every field then reads its row's value either
way. When it finds none (an overlay row, a derived candidate or another
claim stands above one of the rows, or the rest of the body fails), the
rows are seeded one by one, as before. Every other row seeds alone.

What this changes for you:

- What induction writes is unchanged. The matches of one firing keep
  the order seeding the rows one by one finds them in, so when two of
  them write one transient cell under `last`, the same one wins. In
  this crate's tests every seeded firing also seeds its rows one by one,
  writes those matches the same way, and checks that the novelty and
  transients are the same.
- A command whose event names several fields of a premise evaluates the
  rule once. On a tonk-shaped replica, a warm command's median fell from
  6.9–8.7 ms to 4.7–5.9 ms; 1,861 of 1,900 groups found their match
  together while building and pulling, 200 of 220 in warm commands.

Why: an event's fields are one binding; evaluating it once per field
repeated the same joins.

### A rule seeded by several rows of one change writes its head once

[#761](https://github.com/dialog-db/dialog-db/pull/761)

Commit-time induction evaluates a rule once for each changed row a
premise names, with that row bound. A command whose event carries
several of a premise's fields seeds the rule once per field, and every
evaluation finds the same binding. Each wrote the rule's head again: a
`set assignee` event of eight fields wrote its assignee and its activity
record eight times over, and each copy seeded the next round's rules
again. A firing now writes each distinct head once.

What this changes for you:

- What a commit stores is unchanged: the copies were the same claims,
  and a set holds a claim once.
- A commit that fires rules writes fewer ops into the tree. On a
  tonk-shaped replica, a warm command wrote 177–198 ops before and 26–33
  now, and its median time fell from 12.7–14.1 ms to 7.1–9.2 ms.

Why: the copies were most of what a warm command wrote, so they filled
the tree's root buffer on nearly every commit, and each overflow
rewrote the leaves it sheds into.

### A pull says how much it downloads, and can bring along only what the replica holds

[#775](https://github.com/dialog-db/dialog-db/pull/775),
[design/held-across-pull.md](./design/held-across-pull.md).

A pull that adopts an upstream head by root (a fast-forward, a rival
merge settled, a reset brought forward) reads none of the head's tree, so
every leaf the upstream changed is held by reference once the head lands,
whether the replica held it before or not. A read or a write the replica
had answered from its own blocks then waits on the peer that holds the
block, and fails without one: a page rendered from a device's own store
did not render offline after a sync it had no part in, and an edit that
had been answered at once took a round trip after every pull. Whether a
pull did that was decided by a modifier (`pull().download()`) that was
easy to leave out, and was left out.

How much a pull brings local is now an argument of the pull, with no
default: `branch.pull(Download::…)`. `Download` is an enum:

- `Download::MinimalRanges`: nothing. The head is adopted by reference,
  as a bare `pull()` did.
- `Download::QueriedRanges`: what the replica holds of its head, as the
  head it would adopt has it. New. `PersistentTree::follow(held, env)`
  walks the two trees in step and reads a node of the adopted one,
  fetching what the replica lacks, only where the keys it is routed meet
  those of a leaf the replica holds.
- `Download::Operational`: the entity, attribute and value orders and the
  blob index, as `pull().download().operational()` did.
- `Download::Ranges(scope)`: the key ranges given, as
  `pull().download().within(scope)` did.
- `Download::Everything`: as `pull().download()` did.

Whatever it names is fetched before the head moves, by `perform` and by
`prepare` alike, and a download that fails leaves the head where it was.

A pull can also be made again when a commit overtakes it.
`Pull::retry(Limit)` makes a pull that lost its publish merge onto the
head the commit left and publish that, `Limit::Times(n)` more times or
`Limit::Unlimited`.

What this changes for you:

- `Branch::pull` takes a `Download`. Write `pull(Download::MinimalRanges)`
  where you wrote `pull()`, to keep what it did.
- `Pull::download`, `PullDownload` and its `within` and `operational` are
  gone: the extent is the pull's argument. `PreparedPull` is already
  downloaded when `prepare` hands it back, so a caller that ran a
  download between `prepare` and `commit` drops it.
- `Branch::download` takes a `Download` too, and its command struct is
  `DownloadBranch` (it was `Download`, the name the enum now has).
  `download().operational()` is `download(Download::Operational)`,
  `download().within(scope)` is `download(Download::Ranges(scope))`, a
  bare `download()` is `download(Download::Everything)`, and `.of(revision)`
  is unchanged.
- `Branch::replicate` takes a `Download`, which every pull it makes uses.
- `Pull::perform` and `Pull::prepare` are bounded by `PullEnv`, which is
  `ResolveEnv` and `Provider<Fork<RemoteSite, blob::Read>>`: a download
  that brings blobs along reads them from the upstream's site. Every
  environment that could run a pull download satisfies it.
- With `Download::QueriedRanges`, every key a replica reads or writes
  from its own blocks before a pull it reads or writes from them after
  it. A replica that holds every leaf of its head ends holding every leaf
  of the head it adopts. A range it never read stays by reference however
  much of it changed, and a replica with no head, or one that holds none
  of its head's leaves, fetches nothing.
- `Download::QueriedRanges` brings tree nodes, not what they point at: a
  spilled value or a blob that a changed leaf newly references is fetched
  when it is read.
- A replica's first write to a key it only read still fetches the leaves
  of the orders it never read that key through. A write reads the leaves
  it writes to, in the entity and attribute orders and in history.
- The head stays where it was while a download runs, and reads and
  commits go on against it. A commit that lands meanwhile makes the pull
  lose its publish, as before. `Pull::retry` makes it again; without it
  the pull fails with `PublishError::VersionMismatch`, the head where the
  commit put it.
- A `Download::QueriedRanges` that cannot fetch a node fails with
  `DownloadError::Tree`, a new variant.
- New: `PersistentTree::follow` in `dialog-search-tree`; `Download`,
  `DownloadBranch`, `PullEnv`, `Pull::retry`, `Limit` and
  `DownloadError::Tree` in `dialog-repository`.

Why: a partial replica's promise is that what it read it can read again
without the network. Adopting by root keeps the cost of a pull independent
of what the upstream changed, and breaks that promise each time the
upstream changes something the replica read. Bounding the fetch by what
the replica holds keeps both. Which of the two a branch wants is not
something a library can guess, and a modifier that is easy to miss made
the cheap answer the one a caller got by not deciding: an argument makes
every pull say. A pull is retried by the pull because a replica that keeps
writing while it syncs would otherwise have every caller write the same
loop.

### `wbg-pool` gives every test's tab focus

[#774](https://github.com/dialog-db/dialog-db/pull/774).

`wbg-pool` runs each test in a tab of its own, many at once, and Chrome
shows only the latest tab of a window. The rest are hidden: their
`visibilityState` is `hidden`, `hasFocus()` is false, and animation frames
and `ResizeObserver` deliveries are held back. `wbg-pool` now turns on
focus emulation for a tab as it opens it, so each page acts as the focused,
active one.

What this changes for you:

- A wasm test that waits on an animation frame, a `ResizeObserver`, focus
  or visibility passes beside other tests as it does alone. Run eight at
  once in headless Chromium and 15 of 24 tabs passed before; all 24 do now.
- A tab that cannot be given focus is closed and its run fails with
  `failed to give a test's tab focus`, where the tab would have run without
  it.
- A dependent that carries this as a patch against `wbg-pool` (tonk's
  `wbg-pool-focus-tabs.patch`) drops it when it builds `wbg-pool` from this
  release.

Why: a test that depended on rendering failed or hung only in a full run,
with nothing in its output to say its tab was in the background. Chrome's
flags against backgrounding (`--disable-renderer-backgrounding` and its
kin) do not change it; focus emulation does.

### A provisioned wasm test is given its address when it runs

[#774](https://github.com/dialog-db/dialog-db/pull/774).

A test that takes a provisioned address (`#[dialog_common::test]` with a
parameter) runs under `web-integration-tests` as a native test that starts
the service and a wasm test that uses it. The wasm test read the address
from `option_env!`, so it was compiled into the test binary. It now reads
it when it runs: the native test names the variable in `WBG_POOL_PASS_ENV`,
and `wbg-pool` defines the variables named there on
`globalThis.__wbg_pool_env` in the page or worker the suite runs in.

What this changes for you:

- A package's wasm test binary is built once for all of its provisioned
  tests, where every test rebuilt and relinked it. Nothing in a test
  changes.
- The wasm side needs the `wbg-pool` of this release as its runner. Under
  an older `wbg-pool`, or `wasm-bindgen-test-runner`, a provisioned wasm
  test fails with `Missing PROVISIONED_SERVICE_ADDRESS environment
  variable`. A dependent that builds `wbg-pool` from this repository takes
  both together; patches it carries against `wbg-pool`'s `shim.rs`,
  `daemon/harness.rs`, `daemon/server.rs` or the scripts under `daemon/js`
  may need rebasing.
- `dialog_common::helpers::address` reads the passed variable on
  `wasm32-unknown-unknown` and the process environment elsewhere.
  `dialog_common::helpers::PASSED_VARIABLES` is the name of the variable
  that lists what to pass.
- `wbg-pool` passes any variable named in `WBG_POOL_PASS_ENV`, not only
  this one (see its README).

Why: cargo tracks a variable read with `option_env!` as a build input, and
every provisioned test has its own address. Each test of
`dialog-repository` therefore rebuilt and relinked the crate's wasm test
binary, 82 seconds a test on a CI runner, and the cross-target job spent
over an hour of its 79 minutes of tests there. Two tests of one package
could also build over each other's binary.

### A read reads one revision, and a transaction reads and commits against the one it opened at

[#757](https://github.com/dialog-db/dialog-db/issues/757),
[#758](https://github.com/dialog-db/dialog-db/pull/758),
[design/query-isolation.md](./design/query-isolation.md)

A query performs many selects on its environment: a conjunction looks
its second premise up per row of the first, a resolver re-reads a
reference per outer row. A transaction performs many queries, and a
commit's settlement and induction read the line many times over. Each
of those reads took its tree root from the branch's head cell as it
stood at that moment, and that cell is shared by every handle of the
branch, so a commit made through another handle while a read ran moved
the root under it: the read saw some of the line at one revision and
the rest at another, and could yield rows no revision held. Every unit
of isolation now pins its line when it begins (a query, a select, one
poll of a subscription, a transaction from open to commit), and every
scan it performs reads that revision. Inside the crate a read source is
a pinned `View` and the live `&Branch` or `&Snapshot` is reachable only
by what needs the current head (a commit's CAS, a subscription deciding
whether to re-evaluate), so a read that follows the head cannot be
written. A query over a `Snapshot` was already pinned, and is
unchanged.

What this changes for you:

- A `Branch::query()`, `Branch::select()`, `Branch::claims().select()`,
  a subscription's poll, and the induction and succession reads a
  commit makes each see one revision throughout. A commit that lands on
  the branch while one of them runs is seen by the next read, not by
  the rest of this one.
- A `Transaction` reads the revision its line stood at when it was
  opened, in every query it runs, and its commit builds on that
  revision. If the head moved meanwhile (a commit through another
  handle of the branch, a pull, a commit through the same handle of a
  snapshot), `commit().perform()` and `commit().publish().perform()`
  are refused with `CommitError::Publish(PublishError::VersionMismatch)`
  and nothing of the transaction lands: open a new transaction on the
  fresh head. Before, such a transaction silently built on the moved
  head, reading one revision and committing against another. The
  publish still CAS's the head cell against the version the transaction
  read, so the refusal holds under a race too; the check at commit is
  only the early word.
- `Transaction<L>` requires `L: Line`, a new sealed trait implemented
  for `&Branch`, `&Snapshot` and `TransactionBatch`. Code generic over
  the line (`fn f<L>(t: Transaction<L>)`) adds the bound. The lifetime of
  `Transaction::query()`'s `TransactionQuery` is now that of the borrow
  of the transaction, not of the branch.
- The heads a read settlement records (`ReadObservation`) are the
  revisions the transaction pinned, and the edition its writes stand at
  is that head's successor, whatever the head is by the time it commits.
- A line's session overlay (`Branch::overlay`) is not pinned: it is
  read live, as before.
- `SourceRef`, the crate's internal borrowed line, is gone; `View` and
  `Live` replace it. It was never public.

Why: a read's answer should be a function of one state of the branch,
and a transaction's commit should apply what the transaction read.
Reading each scan against whatever the head happened to be made both
depend on the timing of unrelated commits, which no caller can reason
about.

### The corpus crate is `dialog-corpus`, and it asks its environment for everything it reads

[#768](https://github.com/dialog-db/dialog-db/pull/768), decided in
[design/tree-node-reads](./design/tree-node-reads.md); the spilled-value
read is argued in
[design-spilled-values.md](./design/tree-node-reads/design-spilled-values.md).

The crate that held the data model and its indexes, `dialog-corpus`, is
`dialog-corpus`: the corpus is the body of claims a branch holds, in the
search tree. Its storage side is named after it, and the crate
no longer depends on a store crate. What it reads beside its nodes, a
value spilled out of its key, it asks its environment for through
`blob::Load`, performed in one place and checked against the reference;
nothing in the crate reads a store by type. The word "artifact" is
retired: what the model called an artifact is a fact, a claim with its
cause.

What this changes for you:

- The crate is `dialog-corpus`; paths that began `dialog_corpus::`
  begin `dialog_corpus::`. `tree::Corpus` is `tree::Corpus`,
  `CorpusExt` is `CorpusExt`, `CorpusCache` is `CorpusCache`,
  `BufferedCorpus` is `BufferedCorpus`, `CorpusWriter` is
  `CorpusWriter` and `DialogCorpusError` is `DialogCorpusError`.
- The model side is renamed the same way. `Fact` is `Fact`,
  `FactView` is `FactView`, `FactViewStream` is `FactViewStream`,
  `Selector` is `Selector`, `fact_index_keys` and
  `fact_index_keys_with` are `fact_index_keys` and
  `fact_index_keys_with`, and every `from_fact`, `to_fact` and
  `for_fact` is `from_fact`, `to_fact` and `for_fact`. The module that
  held them, `artifacts`, is `model`. In `dialog-query` the re-export
  module `artifact` is `corpus`, and its aliases `ArtifactsRelation` and
  `ArtifactTypeError` are `CorpusRelation` and `CorpusTypeError`. `Fact`
  prints as `Fact` in its `Debug` and `Display` forms.
- The nightly fuzz soak is `soak:facts`, run by `--test fact_fuzz`, and
  reads `DIALOG_FACT_FUZZ_SEEDS` and `DIALOG_FACT_FUZZ_OPS` where it read
  `DIALOG_ARTIFACT_FUZZ_*`.
- `dialog-corpus` does not depend on `dialog-storage`. `Blake3Hash` is
  still `[u8; 32]` and is defined in the crate; the `HashType` re-export
  is gone (it is `dialog_storage::HashType`). `IndexRoot`, a CBOR wrapper
  nothing used, is removed. `From<DialogStorageError> for
  DialogCorpusError` is gone: a storage error reaches the corpus as an
  `ArchiveError`, a `BlobError` or the tree's error, each of which still
  converts. `DialogSearchTreeError` implements `AuthorizationFailure` and
  has `rejection()`, so a decision made beneath the tree is read without
  naming the store's error type.
- `ArchiveDelta::block` and `ArchiveDelta::flush_blocks` are gone, and
  `DeltaOverlay` no longer answers `archive::Load`, `archive::Get` or
  `Holds`: it answers the node layer's `Read`, `Preload` and `Write` for
  `CorpusNode`, and `blob::Load` for a value the batch staged. A caller
  that shipped a batch's nodes as blocks takes them with `flush_nodes()`
  and writes them with `nodes::Write`, as a commit does.
- `Provider<blob::Load>` is no longer asked of an environment by an
  operation that never reaches a spilled value: `CorpusExt::select_data`,
  `format_manifest`, `record` and `estimate`; `BlobIndexExt::get_blob`,
  `has_blob` and `list_blobs`, and `blob_changes`; a buffered batch's
  `record` and `seal`; `rekey_tree`; `history::context_in` and
  `region_entry`; `spilled_refs`; `merge::screen_history`. It stays on
  `apply`, `select_record`, `scan`, `write_instructions`, the buffered
  applies, `observe_revisions`, `TreeHistory` and, through
  `select_record`, `content_size` and `asset_size`. A caller that carried
  the bound only to satisfy one of the former can drop it.

Why: a crate named for artifacts no longer said what it held, and a crate
that embodies the model should not depend on a store. #755 made the tree
ask its environment for nodes; this makes the layer above it ask for
everything else the same way, so what a store is and where it is stay the
environment's business.

### A tree asks its environment for nodes, and the environment keeps them

[design/tree-node-reads.md](./design/tree-node-reads.md), planned in
[#753](https://github.com/dialog-db/dialog-db/pull/753).

A search tree no longer reads blocks and decodes them, nor finds the node
cache for itself. It performs three commands on the environment it is
given, defined in `dialog_search_tree::nodes`: `Read` (the node a name
names, from anywhere or from this replica alone), `Preload` (make a node
cheap to read soon) and `Write` (the nodes a persist sealed, to store and
keep readable). The environment answers however it keeps nodes. A store
that keeps blocks (`Volatile`, `FileSystem`, `IndexedDb`) answers through
the translation layer in the tree crate, which loads, checks and decodes;
`Storage` routes a request to the space the catalog's subject is mounted
as, and `Space` hands it to its archive; a peer answers from the node cache
it holds, then its storage, then a hydration from the subject's routes, and
keeps what it read or wrote. A store that keeps nodes in a form of its own
implements the three commands and is reached the same way.

What this changes for you:

- A request is written at the node it is about: `nodes::Read<N>`,
  `nodes::Preload<N>` and `nodes::Write<N>` for an `N: nodes::Node`, a
  sealed trait `PersistentNode<Key, Value>` implements. A tree operation's
  environment bound is spelled out, `Env:
  Provider<nodes::Read<PersistentNode<Key, Value>>> +
  Provider<nodes::Preload<PersistentNode<Key, Value>>> + ConditionalSync`,
  with no alias trait in between, instead of `Provider<archive::Load> + Holds + ConditionalSync` (and `+
  Provider<archive::Get>` where a difference was computed). `Holds`, `Load`
  and `Get` are no longer asked of a tree's environment.
- `dialog_corpus::tree::CorpusNode` names the node of the corpus, the
  tree over claims (`PersistentNode<Key, State<Datum>>`), and an
  environment a corpus is read through is bounded as
  `Provider<nodes::Read<CorpusNode>> + Provider<nodes::Preload<CorpusNode>>`,
  one that is written through as `Provider<nodes::Write<CorpusNode>>`.
  There is no alias trait for either: a signature says which requests it
  performs. "Corpus" is the name the crate's storage side will carry when
  `dialog-corpus` is renamed; everything new here uses it.
- `TransientTree::persist(delta)`, `HitchhikerTree::persist(delta)`,
  `HitchhikerTree::persist_mut(delta)` and `Node::into_link(delta,
  manifest)` take no environment and no cache, and the delta they fill is
  a `Delta<Blake3Hash, PersistentNode<Key, Value>>`: the sealed nodes, not
  their blocks. A persist keeps nothing in any cache; the environment keeps
  the nodes when the commit performs `Write`. `ArchiveDelta::nodes()`
  replaces `blocks()`, `node(hash)` and `flush_nodes()` are new, and
  `block(hash)` and `flush_blocks()` still hand out blocks to a caller that
  ships them. A batch that reads a node it sealed before the flush gets
  the staged node back from its `DeltaOverlay`.
- `Accessor::new(env, catalog)` asks nothing of the environment;
  `Accessor::cache`, `cached` and `keeps` are gone, and `load_node` needs
  `Provider<nodes::Read<PersistentNode<Key, Value>>>` and
  `Provider<nodes::Preload<PersistentNode<Key, Value>>>` of its environment.
- An environment that answers `Load` and holds handles answers the node
  requests through `dialog_search_tree::reads_nodes_through_blocks!` and
  `writes_nodes_through_blocks!`; one with a store beneath it and a
  hydration uses `dialog_repository::read_node_or_hydrate`,
  `preload_node_or_hydrate` and `write_nodes`. `Peer`, `AccessEnv`, the
  query session, `DeltaOverlay`, `Counting`, `Metered`, `Storage`, `Space`
  and the three stores answer them; `PeerSpace` requires them of a space.
- A difference's boundary side reads locally through the node layer
  instead of performing `Get`: the environment's cache is consulted, which
  changes no answer, since a scope's cache holds only what its archive has
  produced or a successful write stored.
- The query session no longer decodes and caches the blocks it loads; a
  node read through it reaches the peer's cache. An integration opens its
  read-ahead window once per batch of pending changes instead of when a
  path misses the cache, since nothing outside the environment can tell.
- A node the environment holds is answered at once, with nothing
  allocated: the translation layer, `read_node_or_hydrate`, the overlay
  and the query session return `Resume::now` on a hit (see the entry
  below). Under `dialog-perf` the point-read scenarios are within 0.4% of
  before and the commit scenarios 0.6% to 1.9% cheaper; the design topic's
  journal has the table.

Why: the tree was written before the capability model and only partly
moved onto it, so what it needed from the world was not expressed as
capabilities. It performed `Load` for bytes and then did a provider's work
itself: found a cache through a lookup that could come back empty,
checked, decoded and kept nodes, while other code kept them again its own
way. A store that keeps nodes in a form of its own (the single-file
archive of #733) could only reach the tree through a side channel. With
nodes as the tree's requests, each concern sits with whoever owns it, and
a store's byte representation is not the tree's concern.

### A provider answers at once or later, and a caller cannot tell

[#755](https://github.com/dialog-db/dialog-db/pull/755), argued in the
journal of [design/tree-node-reads.md](./design/tree-node-reads.md).

`Provider::execute` is no longer an `async fn` under `async_trait`. It
returns a `Resume<'_, Output>`: either the output at once
(`Resume::now`), or a future that produces it (`Resume::later`). A caller
awaits either one the same way, so the change is invisible where a
command is performed; what it changes is that a provider holding the
answer (a cache that has the value, a check that fails before any I/O)
hands it back without allocating a future, and a provider standing in
front of another hands back what it was handed.

What this changes for you:

- A `Provider<C>` impl is written one of two ways. Under
  `#[dialog_capability::provider]`, `async fn execute(&self, input) ->
  Output` as before: the attribute replaces the `async_trait` pair, and
  the body becomes the future. Without it, `fn execute(&self, input) ->
  Resume<'_, Output>`, returning `Resume::now` on the paths that have the
  answer and `Resume::later(async move { .. })` on the rest. A forwarding
  impl returns what the inner provider returned, boxing nothing.
- `#[derive(Provider)]` forwards without boxing, and no longer asks
  `ConditionalSend` of the command's input or `ConditionalSync` of the
  struct.
- `Resume` implements `Future` and `Unpin`, and offers `is_now`,
  `into_now` (the answer, or the future that waits for it) and `map`.
  `dialog_capability::Pending<'a, T>` names the boxed future.
- A generic provider whose future awaits another `execute` and holds its
  output needs `C::Output: ConditionalSend`, since a `Resume` is `Send`
  only when its output is; `async_trait` hid that bound inside the box.
- `nodes::Ready` and `nodes::held_node`'s role as its answer are gone from
  `dialog_search_tree`, and so is the `Nodes<Key, Value>` alias trait: a tree
  operation bounds on `Provider<Read<PersistentNode<Key, Value>>> +
  Provider<Preload<PersistentNode<Key, Value>>> + ConditionalSync` itself. `Read::through_blocks`,
  `through_loader` and `through_held_blocks`, `Preload::through_blocks`
  and `through_held_blocks`, `Write::through_blocks` and
  `through_held_blocks`, every request's `perform`, and
  `dialog_repository::read_node_or_hydrate`, `preload_node_or_hydrate`
  and `write_nodes` return a `Resume` instead of being `async fn`;
  `through_loader` takes an `FnOnce(Load) -> impl Future` instead of an
  `AsyncFnOnce`.
- `dialog_common::provider` (the test provisioning attribute) is
  unchanged; in `dialog-macros` it is now `provision`.

Why: the cost of crossing a provider boundary was a boxed future per
call, paid even when the provider had the answer in hand. The first fix
for the tree's node reads was a side door beside the capability model,
which was a symptom of the model: a provider could only ever answer
later. Answering now or later in the one trait keeps every answer inside
the model, with sync and async providers written against the same
signature, and takes the box off every hit in the workspace, not just the
tree's.

### Two claims that stand equal are told apart by the hash of their values

[#752](https://github.com/dialog-db/dialog-db/pull/752)

A cell read under `last` elects its newest claim: the greater standing
(the version, then the cause, then the succession). Two claims stand
equal when one revision wrote both under one cause, which is what two
writes to one cell in one transaction are. Between those, the election
fell to the values and the greater won. It now falls to the hash of each
value's identity key (`Value::tiebreak`), the greater hash winning. Every
place that elects does the same: the tree, a commit's settlement, a
concept read, and `top` among values of one rank.

What this changes for you:

- Where one transaction writes two values to a cell under `last`, or
  under `top` at one rank, the value a read returns may change: it is the
  one whose hash is greater, not the greater value. Claims at different
  standings, which is every concurrent edit between revisions, elect as
  before.
- `max` and `min` elect as before: by value, then between equal values
  by standing. Equal values hash alike, so the hash never decides there.
- Replicas on releases either side of this one can show different values
  for such a cell. Nothing a replica stores is rewritten, and the claims
  are the same on both; only which one a read returns differs.
- `Value::tiebreak` is new.

Why: a tie broken by value favours some values over others, so a writer
can choose the value that wins (the greater number, `true` over `false`).
The hash favours none, as the version's hash already does between
concurrent revisions. It came up while designing record values, whose
values all share one version, so every tie among them reaches this rule
([#748](https://github.com/dialog-db/dialog-db/pull/748)).

### A file store's write lock is never taken by two writers at once

[#741](https://github.com/dialog-db/dialog-db/pull/741), on [#723](https://github.com/dialog-db/dialog-db/pull/723)

A native file store guards each cell's compare-and-swap with a lock file.
It was a PID lock taken through `pidlock`, whose acquire creates the file
and writes the PID after; a second writer arriving in between read no PID,
removed the file as corrupt, and took the lock too. Both then compared
against the same version and both wrote, so the later write replaced the
earlier one and each reported success: a commit racing a pull of the same
branch could vanish without an error. Two writers that both found a dead
holder's lock could also both remove it and both take it.

The lock is still a file, `{cell}.lock`, now holding `{pid} {token}`: the
holder's process and a random token naming that one hold. A lock file is
held unless proven otherwise, so one that is empty or does not read as
`pid token` is held and never deleted; the one exception is a bare PID,
the previous release's lock file, read as that PID with token `0`. A writer writes its content to a
temporary file first and hard-links it into place, which fails if a lock
file is there, so a lock file never exists without its content; on a
filesystem without hard links it creates the file and writes it after,
and a writer arriving in between is refused. A lock naming a process
that is not running is recovered by exactly one writer, which first
links it to `{cell}.lock.stale.{token}` (a name only one writer can
create) and checks the file still names the gone holder before removing
it.

What this changes for you:

- Concurrent writers of one store, in one process or several, no longer
  lose a write to each other. A writer that finds the lock held is
  refused with `FileSystemError::Lock` (`Concurrent write in progress`),
  as before.
- A crashed writer's lock is recovered by the next writer, once the
  crashed process is gone. Whether it is gone is asked of the OS in the
  writer's own PID namespace, so writers sharing one store must share a
  PID namespace. If the crashed writer's PID has been given to another
  process, its lock looks held until the lock file is deleted by hand;
  so does a crashed writer's lock on a filesystem without hard links.
- A lock file that is empty or does not read as `pid token` (or as a
  bare PID) is held, whoever wrote it, and has to be deleted by hand if
  no writer is running.
- Lock files are removed on release, by the writer that holds them
  only: a writer whose lock file now names another holder leaves it.
- Cells whose names differ only in extension (`a.x`, `a.y`) get a lock
  each, instead of sharing `a.lock`.
- `pidlock` is no longer a dependency.

Why: a write lock that two writers can hold at once does not guard the
compare-and-swap, and the writes it loses are reported as successes, so
nothing downstream can notice or repair them. The lock stays a file
rather than an OS lock (`flock`), which errors or is not enforced on
network and FUSE filesystems that stores live on.
### An environment bounds every cache it holds, and spilled values share one budget

[#742](https://github.com/dialog-db/dialog-db/pull/742)

`HeldCaches::builder()` returns a `CacheBudget` that sets the size of
every cache an environment holds for its repositories: tree nodes and
spilled values in bytes, the rest in entries. Spilled values are now kept
in one cache for the whole environment, under one byte budget, instead of
one 8 MiB cache per repository. A snapshot taken through the environment
and the caches a transaction batch keeps to itself take their sizes from
the same budget. Nothing configured, every cache keeps the size it had.

What this changes for you:

- `HeldCaches::builder().nodes(bytes).spills(bytes).entries(n).rules(n)
  .plans(n).formulas(n).build()` builds caches that keep to each cap.
  `entries` bounds each repository's causal verdicts, contexts, revision
  records and rewritten trees; `rules` bounds the shared rule content
  (heads, bodies, selecting rules) and `plans` the query plans. `HeldCaches::new()` and
  `with_budget(bytes)` are shorthands for the defaults
  (`CacheBudget::default()`), and `HeldCaches::limits()` reads the budget
  back.
- Memory for spilled values no longer grows with the number of open
  repositories: the default 8 MiB (`SPILL_CACHE_BUDGET`) is now the total.
  `HeldCaches::release(repository)` no longer drops spilled values, since
  one cache holds them for every repository by content; they age out under
  the budget, and `clear()` drops them.
- `HeldCaches::bytes()` now counts spilled values as well as tree nodes.
  `spill_bytes()` reads the spilled share, and `entries()` counts what the
  entry-bounded caches hold (a count, not bytes).
- `Repository::snapshot_in(env, revision)` takes a cold snapshot sized by
  the caches `env` holds, reading spilled values, rule content and plans
  through them. `Repository::snapshot(revision)` keeps the default sizes.
- A cache bounded by entries now holds at most the capacity it was given
  on native targets, however small. Below 2048 entries a sharded cache
  used to keep at least one entry per shard, up to 16, so a capacity under
  16 held more than asked. The default sizes keep all 16 shards.
- New accessors: `CausalityCache::with_capacity`, `ContextCache::with_capacity`,
  `PlanCache::with_capacity` (with `PLAN_CACHE_CAPACITY`), `len` on these and
  on `dialog_search_tree::Cache` (with `capacity` and the now public
  `CACHE_CAPACITY`), and `budget`, `bytes`, `len` and `clear` on `SpillCache`.

Why: an embedder running in a fixed memory limit, such as a Cloudflare
Durable Object with 128 MB for everything, could bound only the tree
nodes. The spill budget multiplied with each repository opened, and every
other cache was fixed when it was made (#706).

### A repository an earlier release left opens, whatever layout its registry is in

Opening or loading a repository that predates layout versioning carries
its remote and upstream cells over into facts in its registry branch
(`meta`). A registry an earlier release wrote is laid out from before the
number band, and a commit into such a tree is refused with
`CommitError::NeedsMigration`. Nothing moved the registry first, since
nothing outside dialog-repository writes it, so the open failed with
`OpenRepositoryError::Upgrade` / `LoadRepositoryError::Upgrade` on every
attempt, and the repository could not be opened at all. Every write to a
registry or a host's contacts now moves the branch to this release's
layout first, when it needs it, and applies the changes on the rewrite.

What this changes for you:

- A repository last written by a release before 0.3.0 opens instead of
  failing with "The branch must be migrated before it is written".
- Upstream changes (`set_upstream`) and contact writes on such a branch
  succeed the same way, where they failed with `NeedsMigration`.
- An embedder no longer needs to migrate a registry itself; it could not,
  since the open that fails is the one that would hand it the branch.

Why: the open-time upgrade is the only thing that writes a registry an
earlier release left, and it ran before any embedder could migrate it.

### dialog-storage reads a browser file without `wasm-streams`

[#744](https://github.com/dialog-db/dialog-db/pull/744)

The web file system provider read a `File` through the `wasm-streams`
crate's `ReadableStream` adapter. That crate exports its adapters through
`#[wasm_bindgen]` under names that carry no version, so two versions of it
in one wasm module are duplicate symbols at link time. The workspace had
pinned it to 0.5 to match the copy `reqwest` brings in through `iroh`
(#521), while an embedder linking the Cloudflare `worker` crate needs 0.6,
and no version satisfied both. The provider now reads the stream through
web-sys's default reader and the crate is gone from dialog-storage.

What this changes for you:

- dialog-storage no longer depends on `wasm-streams`, so an embedder may
  link whichever version its other dependencies need.
- Nothing stored or synced changes, and the reader's behaviour is the
  same: chunks arrive as they are read, and dropping the reader before the
  end cancels the stream.

Why: a dependency that can only ever be one version across a whole wasm
module should not be pinned by a library that uses one call of it.

### A pull or a push that meets another revision under its own head's version is refused

[#707](https://github.com/dialog-db/dialog-db/pull/707), fixing [#705](https://github.com/dialog-db/dialog-db/issues/705)

Two replicas writing with one key on one branch share an origin, since
an origin derives from the branch and the issuer. When both build on the
same head, each mints the next edition of it over its own tree: two
revisions under one version. Every context that holds one claims the
other, so the second writer's pull took the first's head as already seen
and merged nothing, and its push then replaced that head. Both writers
were told their write synced, one write was gone, and the two replicas
kept different trees under one version for good. A pull or a push now
compares the upstream's head with the branch's own head first, and when
they are the same version over different trees, refuses with an error
that says so.

What this changes for you:

- `PullError::WriterRacedItself { branch, ours, theirs }` and
  `PushError::WriterRacedItself { branch, ours, theirs }` are new. A pull
  or a push that meets the rival head returns one and writes nothing: not
  the branch's head, not its sync base, not the upstream. A sync loop
  that pulls on `PushError::NonFastForward` and pushes again now stops
  with this error instead of reporting the write synced.
- The refused write is not lost: written again on a replica that has
  not written (one that pulls the upstream fresh), it lands on top of the
  rival. Writers that need to write at once each need a key of their
  own, which is what dialog's model has always assumed.
- A head that wrote first and a sync with no rival behave as before. The
  check compares two heads already in hand, so it reads nothing.
- Still not detected: a replica that minted two or more revisions on the
  shared head before it syncs holds a head above the rival's edition,
  and nothing on either head tells the rival from its own earlier
  revision. One write per sync per key, as the stateless workers of #705
  do, is caught.

Why: concurrent writers sharing one identity are outside the model, but
breaking that rule cost a write without an error. A refusal the writer
can see is the least the replica owes it; keeping both writes by a merge
cannot be done soundly, since each head's context already claims the
other's write and the merge would screen it out as removed.

### `ConditionalSync` means `Sync`, not `Send + Sync`

[#734](https://github.com/dialog-db/dialog-db/pull/734)

`dialog_common::ConditionalSync` was `Send + Sync` on native targets, so
a `ConditionalSync` bound quietly asked for `Send` as well, and a bound
that needed only `Sync` could not say so. It is now `Sync`, matching its
name and `dialog_ucan_core::ConditionalSync`; `ConditionalSend` is the
bound for `Send`. On wasm both remain no bound at all.

What this changes for you:

- A generic bounded only by `ConditionalSync` is no longer known to be
  `Send` on native. Where your code moves it into a `Send` future, sends
  an `Arc` of it to a task, or stores it in a type that must be `Send`,
  write `ConditionalSend + ConditionalSync`.
- These traits now name both bounds as supertraits, so what implements
  them and what a bound on them implies is unchanged:
  `dialog_corpus::{ValueType, History}`, `dialog_did_web::Fetch`,
  `dialog_remote_ucan::Presented`, `dialog_peer_iroh::{Channel, Connect}`
  and the `dialog_peer` helpers' `Meter`.
- A store a tree reads through by value asks for `ConditionalSend` as
  well, since it is moved into the read's future: the `S` of the
  `dialog_corpus::CorpusExt` and `BlobIndexExt` methods,
  `TreeHistory`, `blob_changes` and `spilled_refs`, and of the query
  builder's `execute`, `execute_owned` and `estimate` in
  `dialog_repository`. An env passed by reference (`perform(&env)`)
  still asks only for `ConditionalSync`.
- `dialog_query::merge_join` and `multi_merge_join` ask for
  `ConditionalSend + ConditionalSync` on their key function and key, and
  the `Resolver` and `Revocations` of `dialog_peer_iroh::accept` ask for
  both, as they always needed.

Why: a bound named `Sync` that also demands `Send` hides what code
actually needs, and makes a type that is `Sync` but not `Send` impossible
to accept through it.

### A pull that loses its publish forgets the head it minted

[#704](https://github.com/dialog-db/dialog-db/pull/704)

A pull remembered its merged head's causal context at prepare time,
before publishing it. A merge prepared on a stale view of the head mints
the version of the commit already landed on it (a version is the origin
and its edition, so two revisions minted on one parent by one origin
share it), so when its publish lost, its context stayed in the memo under
that commit's version: the commit read as having seen the upstream, and
the next merge screened the upstream's claims out as removed. The context
now enters the memo only once the head is published, as a commit's does.

What this changes for you:

- A branch whose pull loses the race to a commit through another handle
  no longer drops the upstream's claims on its next merge. Nothing stored
  changes: the memo is in memory, and a pull that lands is remembered as
  before.
- `PreparedPull::commit` still fails such a race with
  `PullError::Publish(PublishError::VersionMismatch)`; the caller refreshes
  and pulls again, as before.

Why: the memo speaks for heads that landed, and a context remembered
before the publish speaks for one that may never land.

### Distinct members inserted between the same neighbours get distinct positions

[#729](https://github.com/dialog-db/dialog-db/pull/729).

A position's fractional tail comes from a bias derived from the member's
identity. The bias was the first six base62 digits of the identity bytes,
and base62 is a big-endian re-encoding, so those digits depend only on the
identity's leading bytes and its length. Every `did:key:z6Mk…` entity
shares both, so every one of them got the same bias (`13lS7E`, or
`FvVVmY` one character shorter). The bias is now taken from the identity's
BLAKE3 digest.

What this changes for you:

- `Bias::derive` returns a different bias for the same identity, so
  `dialog_corpus::position::insert` and the `dialog/position` formula
  derive different positions than before for the same member and
  neighbours. Derivation is still deterministic: every replica on this
  release derives the same position for the same insert.
- Two different members inserted into the same slot used to derive the
  same position, so a relation that keeps one member per position kept
  only one of them. They now land apart.

Why: the bias exists so distinct members disperse while the same member
converges. Read off the identity's head it converged for everything, so
concurrent inserts into one slot collided instead of interleaving.

### A tree reads its catalog's blocks through `Load` on the env, and the env hydrates

[#735](https://github.com/dialog-db/dialog-db/pull/735), after
[#730](https://github.com/dialog-db/dialog-db/pull/730); argued in
[notes/tree-reads-as-effects.md](./notes/tree-reads-as-effects.md).

A search tree is now a root under a catalog, and it reads a node by
performing the new `dialog_effects::archive::Load` command on the
environment it is given: the block its `Get` names, from the local
archive, or else hydrated from where the environment knows the subject's
blocks live. A spilled value is read the same way through
`dialog_effects::blob::Load`. The environment holds the checked-node
cache (`NodeCache::of(env, subject)`) and the hydration routes
(`dialog_network::Routes`, which a branch registers when it opens), so a
peer answers every tree read the same way, sharing in-flight hydrations
through its `Hydrate` scheduler. The store wrappers that bridged the old
subject-less `LoadBlock` to the env are gone. `Get` is unchanged and
never hydrates.

What this changes for you:

- `LoadBlock`, `LoadBlob`, `ArchiveReader`, `Nodes`, `Cached`,
  `ArtifactNodes` and `MemoryBlocks` are removed. A tree reads through any
  `Env: Provider<archive::Load> + Holds + ConditionalSync` (plus
  `Provider<blob::Load>` for artifact trees, and `Provider<archive::Get>`
  where a difference is computed). A test store is
  `dialog_search_tree::helpers::Blocks`, a `Volatile` under a test
  catalog.
- `dialog_repository::LocalIndex` and `NetworkedIndex` are removed: read
  through the env itself (`tree.get(key, &env)`, `select.execute(&env)`).
  `NetworkedIndex::with_priority(p)` is `tree.ranked(p)`; a tree that
  must read only what the replica holds is `tree.locally()` (or
  `Load::locally()` for a single read). `load_or_hydrate`,
  `load_blob_or_hydrate`, `hydrate` and `RemoteFallback` stay where they
  were exported.
- `PersistentTree::empty()` and `PersistentTree::from_hash(root)` are
  `PersistentTree::empty_in(catalog)` and `PersistentTree::at(catalog,
  root)`; `empty_with_manifest`, `TransientTree::new`,
  `TransientTree::with_manifest`, `TransientTree::empty_with_manifest`,
  `TransientTree::stitch`, `HitchhikerTree::empty`, `TreeHistory::from_root`,
  `TreeHistory::empty` and `distribution::capture` take the catalog, and
  `Accessor::new(env, catalog)` does too. `PersistentTree::catalog()`,
  `with_root`, `reading()`, `ranked(priority)` and `locally()` are new;
  `NodeCache::of`, `NodeCache::hold` and `NodeCache::held_by` find and
  place the cache an env holds.
- `fetch_spilled`, `fetch_spilled_cached`, `fetch_spilled_reference` and
  `merge::observe_revisions` take the archive the value lives in; a
  spilled value is read by `load_spill`.
- `Branch::history`, `Snapshot::history`, `Branch::log`, `Snapshot::log`,
  `Select::perform` and `Select::estimate_perform` ask less of the env
  (the two loads and `Holds`), and the commands that read trees ask
  `Holds` of it. Every peer and session already holds.
- `HeldCaches` holds its node cache where trees find it, so the budget,
  `release` and `clear` govern every tree read through the env, and an
  env given its own `HeldCaches` before anything opens keeps nodes under
  that budget.
- A borrowed environment is an environment: `&T` provides every command
  `T` provides (`dialog_capability::Provider`) and holds what `T` holds
  (`dialog_common::Holds`).
- A resolver premise (`tree/node`, `tree/span`, `tree/key`, `tree/value`)
  loads the block it names against the wildcard subject's archive
  (`dialog_query::resolver::anywhere`), and `Scope` asks for the two
  loads instead of `LoadBlock` and `LoadBlob`. A query over several lines
  answers from each line's catalog in turn.
- Any read of a repository one of whose open branches tracks a remote
  can hydrate a block it lacks, a snapshot's and a transaction's staged
  view included, and a branch can hydrate a block only a sibling's remote
  holds. A miss tries every remote the subject's open branches track, in
  the order they were opened and each in its tracking order, where before
  only the reading branch's first remote was asked; a miss no reachable
  remote answers fails naming the first remote that could not be reached,
  rather than reading as absent. With no remote tracked a read is local,
  as before. An export that does not download reads only what the replica
  holds.
- A push's novelty walk, its subtree forwarding and its spilled-value
  shipping read only the local archive, by `Get`, and never hydrate.

Why: the tree's read was a command with no subject, so every reader
needed a wrapper that knew the catalog, another that knew where to
hydrate from (worked out per read by `Branch::fallback`, which was about
9% of a worker's CPU), and the node cache was plumbed through them. Read
as a capability on the env, there is one way to get a node, which goes
through the cache and the env's hydration, and nothing to wrap.

### A difference reads a leaf both sides share only at the keys its buffered ops touch

[#736](https://github.com/dialog-db/dialog-db/pull/736)

When two trees hold the same leaf and differ only in the ops a buffer
above routes to it, the comparison now resolves just the keys those
ops cover: each side's winning op, or the stored entry where that side
has none. Before, the entry walk streamed every stored entry of the
leaf on both sides and dropped the ones that matched. A commit buffered
at the root routes each op to a whole leaf, so every subscription poll
over the commit decoded every entry of each leaf the commit's ops
landed in, whatever its scope. A scoped difference now resolves only
the covered keys inside its scope, so a poll whose scope the commit
missed reads nothing of those leaves. The buffered fast path also
checks the leftmost separator before decoding any buffer, since a
root's is always empty and the decode could never be used.

What this changes for you:

- A subscription poll after a commit costs in proportion to the ops
  the commit buffered, not to the size of the leaves they land in.
  `subscribe-fanout` and `subscribe-pulled` (201 polls after a one-note
  commit) go from about 203M to about 39M instructions, and
  `subscribe-repoll` from 14.2M to 12.6M.
- A poll's cost no longer depends on where a written value sorts. A
  note body sorting into a leaf that every note subscription's
  rule-discovery scope crosses used to cost each of the 201 polls about
  370k more instructions than one sorting elsewhere.
- `differentiate`, `differentiate_within`, `changes` and
  `changes_within` report the same changes. `TreeDifference::changes`
  on a difference built by `compute_within` no longer yields
  out-of-scope spillover from such a leaf; `changes_within` already
  filtered it.

Why: the stored entries of a shared leaf are the same bytes on both
sides, so only a key an op covers can differ, and decoding the rest
was work every subscriber repeated for every commit.

### A tree reads every node through its store, which keeps what it checked

[#730](https://github.com/dialog-db/dialog-db/pull/730)

A search tree no longer carries a node cache. The store a tree reads
through implements the new `dialog_search_tree::Nodes` trait: `kept()`
names the node cache it holds, if any, and `load_node()` answers a read
from that cache, else from the store's blocks, checking the node once and
keeping it. Every tree read goes there: point lookups, scans, traversals,
differences, edits loading the nodes they rewrite, and persists, which
keep the nodes they seal in the same cache. A new read path therefore
cannot bypass the cache, as the difference, `traverse_available`, push's
subtree forwarding, diagnose and `canonical_divergences` did. In the
repository the cache is the line's: `LocalIndex` holds the handle and
`NetworkedIndex` forwards it.

What this changes for you:

- Every tree method that took `Env: Provider<LoadBlock>` takes
  `Env: Nodes<Key, Value>`. A block store that keeps nothing implements
  it in one line (`impl<K, V> Nodes<K, V> for MyStore {}`), as
  `MemoryBlocks`, `ObservingBlocks` and `JournaledBlocks` do; wrap one in
  `Cached::new(cache, &store)` to keep the nodes read through it.
- `PersistentTree::node_cache`, `PersistentTree::empty_with_cache` and
  `PersistentTree::from_hash_with_cache` are removed: use `empty()` and
  `from_hash(root)`, and give the store the cache.
  `PersistentTree::empty_with_manifest` takes only the manifest.
- `TransientTree::new(root)`, `TransientTree::with_manifest(root,
  manifest)` and `TransientTree::empty_with_manifest(manifest)` drop
  their cache argument.
- `TransientTree::persist(delta, store)`, `HitchhikerTree::persist(delta,
  store)` and `HitchhikerTree::persist_mut(delta, store)` take the store
  whose cache keeps the sealed nodes. `TransientNode::persist`,
  `TransientNode::persist_mut` and `Node::into_link` take
  `Option<&NodeCache>`.
- `Accessor::new(env)` takes only the store.
- A difference's `MissingBlocks::Deny` side reads through the store's
  cache. A `MissingBlocks::Boundary` side reads the store's blocks
  directly, so absence is the store's own word.
- A store that keeps nothing skips the range scan's sibling read-ahead
  and an integration's open-ahead pass, which would only read each node
  twice.
- `dialog_corpus::ArchiveReader` requires `ArtifactNodes`
  (`Nodes<Key, State<Datum>>`). `DeltaOverlay` keeps what its
  environment keeps.
- `TreeHistory::from_root_with_cache` and `TreeHistory::empty_with_cache`
  are removed: use `TreeHistory::from_root(root, store)` and the new
  `TreeHistory::empty(store)`. `rekey_tree` drops its cache argument.
  `distribution::capture` reads through the store.
- `LocalIndex::new(env, catalog, nodes)` and `NetworkedIndex::new(env,
  index, remote, nodes)` take the node cache the index keeps.
- `Select::execute(store)` probes the root and scans through the store,
  so a store passed in should keep a node cache for repeated selects to
  be answered from memory.
- Reads that went around the cache now hit it: a subscription poll's
  difference, a snapshot export's walk and a preload walk read the
  line's cache, and a select's scan no longer reads its root again
  after the probe. The `subscribe-repoll` perf scenario reads no block
  from the archive where it read 6, and runs 10.6% fewer instructions.
- A poll after a commit that adds one note, with a subscription per
  note of 200 (the new `subscribe-fanout` perf scenario), reads 0
  blocks instead of 806 (32 MB). Every subscription diffs the same two
  trees within its own demand, and the first to read a changed block
  keeps it for the rest. In a browser over IndexedDB, which pays a
  transaction per block read, a write from another device showed on a
  200-note page in about 0.4 s instead of 2 to 3 s.

Why: the cache was carried by trees and threaded through `*_with_cache`
constructors, so every read path had to remember to use it, several did
not, and two places copied the cache-then-store read by hand. Putting it
on the store makes the cached read exist in one place and every read go
through it.

### A read finds its remote without deriving every upstream

[#730](https://github.com/dialog-db/dialog-db/pull/730)

Every select, subscription poll and migration check asked the branch
where a read held by reference falls back to, and the branch answered
by building its full upstream list: deriving each upstream's sync
target, a hash, and comparing every pair. It now takes the first route
at a peer among the pulls and then the pushes, through
`Tracking::first_remote_route`, so the answer is the same without that
work. It was about 9% of a Tonk service worker's CPU while switching
spaces.

What this changes for you:

- `Upstreams::fallback` is removed; `Branch::fallback` no longer builds
  `upstreams()`.
- A read's fallback is the one it was: the first upstream at a peer,
  reachable or not, pulls before pushes, else the first synced route at
  a peer.

Why: the fallback is asked on every read, and the answer needs one
route, not a hashed and deduplicated set of them.

### A request the access service never answers is given up on, and a read is sent again

[#727](https://github.com/dialog-db/dialog-db/pull/727)

An invocation `dialog-remote-ucan` sends as an HTTP request (every one
when the service names no socket, a block read or write, or the fallback
when the socket does not connect) waited for its answer with no bound.
One sent on a pooled connection the network had silently dropped, as a
NAT or a mobile network does a quiet one, was never answered and never
failed. It now waits as long as an invocation over the socket waits
(`Liveness::answer`, 30 s by default), plus the time its payload takes
to upload at 16 KiB/s, and is then aborted and answered as unavailable.

What this changes for you:

- A memory operation sent this way that the service does not begin
  answering in time fails with `Rejection::Unavailable`, as one over a
  silent socket already did; a blob read or write fails with a transport
  error. Either may be tried again with an invocation of its own.
- `UcanSite::with_liveness` now bounds these requests too.
- A block or blob read the service has not begun answering after 3 s
  is sent again, up to seven copies (one more than the connections a
  browser keeps to one host), and the first answer is taken. A
  read that met connections the network forgot is answered in seconds
  rather than failing after 30 s each. The copies carry one invocation,
  so a service may see it presented more than once; the refusal of a
  copy as replayed is not taken for the read's answer.

Why: in tonk, a sync whose request was lost this way held the sync of
every space behind it, so after a few minutes idle on a NATed network,
changes from another device stopped arriving until the page reloaded.

### A rule's conclusion under `last` succeeds the claim its body read

Fixes [#724](https://github.com/dialog-db/dialog-db/issues/724)

A deductive rule that reads a cell and derives another value for it,
`x/status(e) := "todo" :- x/status(e) = "triage"`, rewrites the cell,
the way a write does. Its conclusion stood as the newest fact its body
consumed, which for such a rule is the very claim it rewrites, so the
two tied on standing and a `last` read fell to value order: `"triage"`
won over `"todo"`, and the reverse rewrite only appeared to work because
`"triage"` sorts after `"todo"`. Inside its component the rule still
reads the cell as a set, and its conclusion now remembers the values of
the cell it displaced. When the component is derived, each cell's
candidates are ranked by those successions, a rewrite after what it
read and a rewrite of a rewrite one further, and the pick elects over
the ranks: by version, then cause, then rank, then value. A conclusion
of the value it read displaces nothing, so a rule deriving a relation
from itself still settles; one whose body does not read the cell
stands as before, as the newest fact it consumed.

What this changes for you:

- A `last` read of a cell some rule rewrites returns the rule's value,
  whatever the values' order. Two rules rewriting one claim elect by
  which one read newer facts, as concurrent writes do, and a later
  write to the cell still wins. `all` is unchanged and keeps both.
- A chain of rewrites reads its last link.
- Rewrites that read each other back, `"triage"` to `"todo"` beside
  `"todo"` to `"triage"`, form a cycle no rank orders. Its members
  share one rank and are elected among as concurrent candidates, by
  version then value, so a merge that closes such a cycle leaves every
  query answerable. Before, the same pair also fell to value order,
  but so did every rewrite.
- `dialog_corpus::Standing` carries a `succession`, zero for every
  claim, and `Standing::new` builds a claim's standing. Code building a
  `Standing` by its fields names the new one. Nothing stored or synced
  changes: a rank is computed when a component is read.

Why: a succession orders a cell's candidates by what each saw, and a
conclusion that read a claim and replaced its value saw it. Letting
value order decide made the result of a rewrite depend on the spelling
of its values and on unrelated facts its body happened to read. Ranking
at the exit rather than inside the fixpoint keeps the component
positive and finite, so a cycle of rewrites converges instead of
failing, which an open rule set has to guarantee under every merge.

### A subscription learns of the readable change to a single-valued cell, not only the moved row

Following [#710](https://github.com/dialog-db/dialog-db/pull/710) and
[#714](https://github.com/dialog-db/dialog-db/pull/714)

A poll told incremental maintenance which rows moved. What a rule reads
of a single-valued attribute is the one claim its pick elects from the
cell, and a cell can hold several: a session value over a committed one,
or two committed claims after concurrent writers merged. A row moving
then changes which claim is read without that claim moving: a session
value outvoting a committed one reported only the session value arriving,
and retracting a cell's winner reported only the winner going, not the
claim beneath it coming back. A rule reading the cell from the entity it
derives was unaffected, since that entity is re-derived whole; a
recursive rule, or one reading another entity's cell by its value, kept
a stale row. For every touched cell of an attribute some reachable rule
reads as single-valued, when any reachable rule joins across entities or
recurs, the poll now counts every claim the cell holds as asserted and
every claim it held before as retracted, so the delta-join and the
fixpoint learn of the readable change.

What this changes for you:

- A subscription over a recursive rule, a rule two concept layers deep,
  or a rule reading another entity's single-valued attribute no longer
  keeps a stale row when a session write outvotes a committed value or a
  retraction uncovers an older one. Its results match a fresh evaluation.
- Such a poll reads each touched single-valued cell once more. A
  subscription whose rules are all entity-local pays nothing new.
- `dialog_query::concept::query::affected::elected_attributes` and
  `Elected` are new: the attributes a concept's reachable rules read as
  single-valued.

Why: the invariant that a maintained result equals a fresh evaluation
holds only if maintenance learns of every change a reader can see, and
election makes a cell's readable value a function of all its claims.

### A subscription's view of the state before a change is exact over a cleared or committed-over overlay

Following [#710](https://github.com/dialog-db/dialog-db/pull/710)

A subscription maintained incrementally reads the state before a change
from its pinned revision under the session overlay rewound to the pinned
sequence. The rewind undid each instant's readable moves, and a session
line holds a fact in two independent ways, stored in it and hidden
beneath it by a tombstone, so one fact can be both at once: asserted over
its own tombstone. The readable moves do not say which of the two an
instant changed. A commit retracting such a fact takes the stored copy
out and leaves the tombstone, which the rewind undid by lifting the
tombstone instead; clearing the overlay lists the fact as removed and
un-hidden at once, which the rewind took for no move. Either left the
view before the change short of a fact, and a subscription could keep a
row a fresh evaluation no longer returned. An instant now records how
the line held each fact it moved, and the rewind restores exactly that.

What this changes for you:

- A subscription over a non-local rule no longer keeps a stale row after
  an overlay clear, or a commit retracting a fact the overlay had
  re-asserted over its own tombstone. Its results match a fresh
  evaluation again.
- `Instant` carries `found`: how the overlay held each fact the instant
  moved, before it did, as a `Hold` (stored, hidden).

Why: the rewind inverted a log that did not determine what it changed.
Recording what each instant found makes the inverse exact for any move,
instead of assuming one representation per fact.

### A subscription retracts a row whose supporting facts go together

[#710](https://github.com/dialog-db/dialog-db/pull/710), fixing
[#708](https://github.com/dialog-db/dialog-db/issues/708)

A concept subscription maintained incrementally finds the rows a change
can affect by binding each changed fact into the premise it matches and
joining the rule's remaining premises sideways. It joined them against
the state after the change, so a row two retracted facts had supported,
each under a different premise of a non-local rule, was found through
neither: bound into its premise, each was joined against a state the
other had already left. The row stayed in the subscription's results,
with an empty delta, while a fresh evaluation had none. The join now
runs against the state the derivation it looks for holds in: the state
before the change for a fact that stopped being readable, the state
after it for one that became readable, and the other way round under a
negated premise, where the mirror image (two facts asserted together
under two `unless` premises) was missed the same way. The state before
a change is the subscription's pinned revision under the session
overlay rewound to the pinned sequence, so a change through the overlay
is covered too. An optional premise is read again on each side for the
changed fact's subject, since the row through its old binding and the
row through its new one both change; before, a row that came to exist
because an optional value went absent, or stopped existing because one
arrived, was missed the same way.

What this changes for you:

- `dialog_query::concept::query::affected::affected_entities` takes the
  asserted and retracted facts separately, the environment of the state
  after the change, and a function yielding the state before it, in
  place of one list of facts and one environment.

- A poll after a commit or an overlay instant that retracts more than
  one fact supporting the same row, or asserts more than one under
  negated premises, now moves that row, through the maintenance path,
  where it used to keep it with an empty delta. `Subscription::results`
  matches a fresh evaluation again.
- A subscription whose rule has one premise that does not bind the
  head, such as a department's salaries derived from each member's,
  is now maintained per head instead of recomputed on every poll: the
  join keeps the premise the change was bound into, so it reaches the
  head through it. An election the subscription reads under (`max`,
  `last`) is per entity, so re-deriving the entity takes it again.
- A concept subscription first polled before the branch's first commit
  has no revision to read the state before a change from, so a poll of
  it that needs that state (a retraction, or an assertion under a
  negation, through the session overlay) recomputes instead of
  maintaining, until the branch has a revision. Its results are the
  same.

Why: a derivation a change touches holds on exactly one side of the
change, and its other premises hold only there. Joining every change
against the new state is exact for one changed fact, since every other
premise reads the same facts on both sides, and silently incomplete for
two.

### A difference fetches the blocks it reads a batch at a time

[#690](https://github.com/dialog-db/dialog-db/pull/690), part of [#646](https://github.com/dialog-db/dialog-db/issues/646)

`Prefetch::Lazy`, the default for every difference (`compute`,
`compute_with`, `compute_within`, `differentiate_within`), read each block
at the moment its walk reached it, so a difference over a remote store
paid one round trip per block, one after another. Each pass of the walk
now first plans its reads: a dry run of the walk finds the blocks it is
going to read without reading any, they are fetched concurrently, up to 16
at a time, and the dry run goes on from what they turned out to be until
the pass needs nothing more. The walk then makes the decisions it made
before, over blocks already fetched. It reads the same blocks as before,
each as often; a test holds it to that, read for read, over every case of
the differential's oracle. A pass also resumes where the last one stopped
instead of starting over, below any change since.

What this changes for you:

- A difference over a store with latency costs a round trip per batch
  rather than per block: on a large tree with 1 000 changes spread across
  it, 184 round trips instead of 1 053, for the same 1 054 reads. A
  one-change difference reads 8 blocks in 4 round trips instead of 7.
- Up to 16 reads of one difference are in flight at once against its
  store, and fetched blocks wait for the walk: at most 63 in that
  measurement.
- In memory, where there is no latency to save, a difference costs about
  the same: the spread one about a quarter less CPU, since a pass no
  longer rescans what the last one passed, and a small repeated one, as a
  subscription's poll takes, about 1% more instructions.
- Nothing else is observable: the same blocks, the same changes, the same
  errors and the same `MissingBlocks` outcomes. `Prefetch::Eager` is
  unchanged.

Why: the round trips of a difference were most of what a subscribed
replica waited on to catch up (#646), and they were serial only because
the walk read as it went, not because its reads depended on each other.

### A reset moves a branch forward only

[#686](https://github.com/dialog-db/dialog-db/pull/686), fixing [#682](https://github.com/dialog-db/dialog-db/issues/682)

`Branch::reset` now refuses a revision that does not hold the branch's
head, and the head does not move. A reset back to an older head, or onto
another writer's line that lacks this writer's commits, followed by a
commit, broke what every causal context assumes: that one origin's
revisions form one chain. Below the writer's last revision the commit
re-minted a version already used; above it, on a line without that
revision, the commit forked the origin. Either way a context holding one
revision claimed the other, and merges dropped writes as already seen. The
push guard from #681 could not catch the fork, since a context keeps one
watermark per origin: a push from such a head rewound its upstream.

What this changes for you:

- A reset to a revision that does not hold the branch's head fails with
  `PublishError::Rejected(Rejection::Unsupported { reason })`, whose
  reason says a reset only moves a branch forward. Nothing is written. To
  take another line's work, pull it; to go back to an older revision,
  start a new branch from it.
- A reset to a revision that holds the head, to the head's own tree, or
  on a branch with no head, lands as before.
- `Reset::perform` reads the archive to decide: one entry of the
  revision's context, from the memo, from its edition when the head is of
  the same origin, or one point read of its region, through the remote
  that serves the branch's blocks when they are not local. Its bounds grow
  from `Provider<Publish>` to the read bounds `Branch::history` takes plus
  `Provider<Publish>`. An environment that is a bare storage provider
  without those, such as `Volatile` on its own, can no longer reset a
  branch; a session or a peer can.
- A replica of an earlier release can still reset any way and sync with
  this one. The sync-base and push checks of #681 meet a head it moved
  back. A fork it makes (a takeover followed by a commit) is not detected
  by anything on this release: the forked revisions share an origin and
  no context can tell them apart. Upgrading every writer of a branch
  closes it.

Why: reset was documented as fast-forward bookkeeping, not rewind, and
nothing held it to that. A rewind costs other replicas their writes, and
no later check can tell the forked revisions apart.

### A sync uses its base only while both heads hold it

[#681](https://github.com/dialog-db/dialog-db/pull/681), fixing [#673](https://github.com/dialog-db/dialog-db/issues/673)

A pull merges three ways from the sync base it recorded with an upstream:
it takes everything the base holds as already in our head, and anything
the base holds that the upstream lacks as removed upstream. That holds
only while both heads hold the revision whose tree the base is, and three
paths broke it:

- Settling rival merges. When two writers each merge the same two heads
  at once, the greater keeps its head and recorded the lesser's tree as
  its base without holding it. Once the lesser had built on its merge,
  the greater side's next pull from it never imported the lesser merge's
  revision record. Every later head carried the hole: its ancestry walk
  failed, and a replica that never held the lesser merge could not
  vouch for the revisions a pull from it brought in.
- A reset that moves our head behind the base. The next pull returned at
  once when the upstream had not moved, or merged from the base and
  dropped what only the base held, facts included.
- A reset that moves the upstream's head behind the base. The merge read
  what the upstream never held as removed there, and removed it from
  ours.

A push made the same assumption. It took the upstream for a fast-forward
target whenever the upstream's tree was still the sync base, so a push
after a reset behind the base published the older head and moved the
upstream back, dropping what only the base held from every replica that
then pulled it.

A sync now records the revision whose tree the base is, in a
replica-local cell of its own beside the tracking cell, written after it.
A merge runs from the base only when both heads' contexts observe that
revision; otherwise it runs from no base, screened as a first contact is,
or adopts the upstream by root when the upstream has seen our head. When
our tree is the base, the revision is our head. Otherwise a revision that
is not known (no record, as after an upgrade, or a record of another tree,
as an older release moving the tracking cell or a crash between the two
writes leaves it) is not trusted: the pull merges from no base once, and
the sync it records writes the revision. The shortcut for an upstream
that has not moved checks the same of our head. A push lands only when
our head's context observes the upstream's head.

What this changes for you:

- A pull after a reset keeps every fact either side held, and so does a
  pull from an upstream someone else reset.
- A push from a head that does not hold the upstream's head, as after a
  reset behind the sync base, now fails with
  `PushError::NonFastForward { branch, expected, actual }`, the error a
  push to an upstream that moved already gets. `expected` and `actual`
  can name the same tree here, since the upstream has not moved; the
  local head is what is behind. Pull, then push again. A refused push
  writes nothing: no block is uploaded, the upstream's head is not
  published, and neither the head nor the sync records of the pushing
  branch change. Before, the push published the older head and moved the
  upstream back.
- What the released `0.3.0` does, measured with this release's tests run
  against it:
  - A reset followed by a pull loses the upstream's facts that only the
    base held: 40 of 40 runs.
  - A reset followed by a push rewinds the upstream to the older head:
    10 of 10 runs to a local upstream. The remote push has the same
    tree-only check, read from the code.
  - A replica that never resets is exposed too. When another writer
    resets the upstream behind the replica's sync base, the replica's next
    pull removes facts the base held: 10 of 10 runs. When another replica
    resets, pushes, commits and pushes again, a replica that never reset
    loses its own fact on its next pull: 10 of 10 runs. A deployment is
    exposed if any writer of a branch it syncs with has reset that branch,
    or pushed from a reset one.
  - This change restores nothing already lost. Heads minted by a losing
    merge lack those facts, and pulls carry the heads on. The facts may
    still be in the trees of older revisions wherever their blocks are
    kept, but nothing in dialog brings them back from there.
- Pulls that settle rival merges leave complete histories, and
  `PreparedPull::novelty` vouches for every revision such a head brings
  in. This was introduced by #623, which no release contains.
- A pull whose base either head no longer holds merges from no base. It
  reads both sides' differences in full, once, where a merge from the
  base read only what changed since it; the next pull runs from the new
  base again. The first merging pull after an upgrade does the same once
  per upstream, since a base recorded by an older release is not trusted,
  and so does a pull after a crash between a sync's two writes.
- A push that does not land as is checks that our head holds the
  upstream's: from the memo, from our edition when the upstream's head is
  of our origin, or with one point read of our tree's region. One case
  needs the network: our head reached the branch without its region being
  read (adopted by root, or reset to a head another replica made), the
  upstream's head is of another origin, and the memo does not have the
  answer. Then the read goes to the remote that serves our head's blocks,
  even for a push to a local upstream. When that remote cannot be read,
  as offline, the push fails with `PushError::Unreachable`, naming the
  remote, with a reason saying it could not confirm the branch's head
  holds the upstream's head, and writes nothing. Push again once the
  remote answers: the read is kept locally, and the push lands.
- Opening a branch reads one more replica-local cell, and a sync writes
  one more after the tracking cell. No API changes.

Why: the merge's assumption about its base was true on every path that
existed when the base was introduced, and nothing checked it once resets
and rival merges could break it. Checking it against the revision the
base stands for makes it hold however the heads moved.

### A subscription catching up re-derives its touched entities together

[#679](https://github.com/dialog-db/dialog-db/pull/679), for
[#646](https://github.com/dialog-db/dialog-db/issues/646)

A poll that finds facts changed inside a subscription's cover re-derives
each touched entity with a restricted evaluation of the query. Those
evaluations ran one after another, and on a cold replica each one is a
point read of its entity's leaf, so a catch-up cost a round trip per
touched entity. They now run sixteen at a time, and their rows are folded
into the result in entity order once all of them have finished.

What this changes for you:

- A subscription catching up on many changed entities waits on far fewer
  round trips. In the catch-up soak, a poll after a hundred one-fact
  commits goes from a chain of 80 dependent requests to 31, and from
  18.2 s to 7.5 s on the mobile profile (6.9 s to 2.8 s on broadband,
  18.2 s to 8.0 s in a browser). A poll after ten goes from a chain of 11
  to 3. The remaining chain is the cover diff's own walk.
- It reads the same blocks: request and byte counts are unchanged.
- Deltas, their order and the retained results are as before.
- Nothing stored or synced changes.

Why: the restricted evaluations are independent of one another. Each
reads its own entity's facts, and the cover they record is a union, so
nothing ordered them but the loop.

### A subscription poll that fails part-way no longer loses deltas

[#679](https://github.com/dialog-db/dialog-db/pull/679), for
[#646](https://github.com/dialog-db/dialog-db/issues/646)

When a poll's re-derivation of one touched entity failed, the poll
returned the error, but the entities re-derived before it had already
been applied to the subscription's retained results. The next poll found
those entities unchanged and never emitted their rows, so a subscriber
missed them for good. A failed poll now leaves the retained results as
they were, and the next poll re-derives every touched entity and emits
the whole delta.

What this changes for you:

- After a poll returns an error, the next successful poll emits every
  change since the last successful one, including those of the entities
  the failed poll had already re-derived.
- The error a failed poll returns is unchanged.

Why: a delta a subscriber never sees leaves its view wrong with nothing
to correct it.

### dialog-query no longer turns on dialog-common's test helpers

[#675](https://github.com/dialog-db/dialog-db/pull/675)

dialog-query asked for dialog-common's `helpers` feature in its normal
dependencies, though only its tests use anything behind it. Every build
of dialog-query, and of dialog-repository and dialog-peer above it, on
every target, therefore compiled dialog-common's test helpers: the
`helpers` module (service provisioning, `BenchData`), and the `test` and
`provider` macros. dialog-query now takes the feature as a
dev-dependency only, so a build of these crates no longer turns it on.

What this changes for you:

- A dependent that uses `dialog_common::helpers`, `dialog_common::test`
  or `dialog_common::provider` without enabling `dialog-common/helpers`
  itself, and so got them only because dialog-query turned the feature
  on, no longer compiles. Enable the feature where you use them,
  usually in `[dev-dependencies]`:
  `dialog-common = { version = "...", features = ["helpers"] }`.
- Nothing else moves. dialog-query's, dialog-repository's and
  dialog-peer's own APIs are unchanged, and nothing stored or synced
  changes.

Why: test scaffolding has no place in a production build, and a
feature turned on through a normal dependency reaches every build above
it. #670 puts a seeded source of identifiers for the soak harness behind
that same feature, which makes keeping it out of production builds a
requirement rather than a cleanup.

### A query pinned to one value of a single-valued attribute reads a cold replica in parallel

[#658](https://github.com/dialog-db/dialog-db/pull/658), for
[#650](https://github.com/dialog-db/dialog-db/issues/650)

A premise that binds a single-valued attribute to a value without binding
the entity, such as `status = "open"`, scans the value index for
candidates and checks each candidate against its entity's stored values,
so that an entity whose winning value is no longer `"open"` is not
yielded. Each check now goes out as a preload hint while an earlier one
is awaited. The other premises' entity probes were already pipelined this
way. The checks were not, and they were the chain. On a cold replica each
check fetched one entity leaf, and the probes of the next premise landed
in that same leaf, so the query cost one round trip per entity leaf it
touched.

What this changes for you:

- A cold query driven by such a premise takes about a fifth of the round
  trips it did. The soak's `rule` phase, a rule whose body pins
  `status = "open"`, goes from a chain of 98 to 18 dependent requests and
  from 8.4 s to 1.7 s on the broadband profile (22.6 s to 4.7 s on mobile,
  22.4 s to 6.4 s in a browser). The `filtered` phase, a concept query
  pinning a status, goes from 8.8 s to 1.7 s on broadband.
- It fetches no more blocks: the hinted leaves are the ones the checks
  read anyway. Request and byte counts are unchanged.
- Results are unchanged, and so is the plan. A replica whose speculation
  budget is zero (`FetchBudget::ZERO`) behaves as before.
- Nothing stored or synced changes.

Why: #536 made a rule body plan with its pinned values bound, which is
correct and reads fewer blocks. It also made the value-pinned premise the
driver, and that premise's checks were the one per-row read in the
nested-loop join that nothing read ahead.

### A difference prunes a subtree both sides route the same buffered ops to

[#669](https://github.com/dialog-db/dialog-db/pull/669), fixing [#662](https://github.com/dialog-db/dialog-db/issues/662) and [#648](https://github.com/dialog-db/dialog-db/issues/648)

Comparing two trees prunes a subtree both sides hold by the same hash
only when nothing a buffer above it routes down could differ. Before
this, any subtree with buffered ops routed down to it was expanded, even
when both sides routed it the same ops. A root's buffer reaches every
child, and a root cannot settle against the other side's root on its
buffers alone, so a commit that added one fact made the walk read
nearly every leaf of a deep tree. Now a pair with the same hash and the
same winning routed ops prunes unread. A pair with the same hash and
different routed ops is expanded one level, so the ops reach the
children they belong to and the shared children prune there.

What this changes for you:

- A push after a commit on another writer's head no longer uploads the
  whole tree. On a deep tree a replica that took turns with another
  writer could download every leaf during induction's catch-up on its
  second commit, and then upload every one of them on every later push
  (about 350 nodes and 16 MB per push in the soak's alternating-writers
  scenario, in about one run in five). Each push is the new root again.
- A joiner's first push no longer re-uploads index nodes it held of the
  adopted head (#648).
- `TreeDifference`, `differentiate` and `differentiate_within` read and
  report fewer blocks over trees whose buffers hold the same ops on both
  sides. The changes they report are the same.

Why: a wrong prune would silently drop a change in sync, so pruning
stayed conservative wherever buffered ops were pending. Ops routed from
an ancestor are not in a subtree's hash, but a subtree's whole
contribution to the difference is its hash and the winning ops routed
to it, so when both match nothing beneath can differ. The argument is
in `SparseTree::prune`'s documentation, and a property test checks it
against a materialized difference over random trees with divergent
flush histories.

### A transaction's writes to a cell under `last` commit as they would one by one

[#647](https://github.com/dialog-db/dialog-db/pull/647)

A transaction that wrote one cell under `all` and under a choosing pick
(`last`, `max`, `min`, `top`) could commit something other than what the
same writes committed one per transaction leave. The commit squashes a
cell's writes value by value: a repeated assertion of a value is
dropped, and an assertion a later retraction of its value cancels is
dropped. Neither holds once a choosing write stands between them, since
it succeeds whichever claim its pick elects at its place in the order,
and that may be the value an earlier write of the transaction asserted.
Two shapes lost a fact:

- Assert a value under `all`, write the cell under `last`, assert the
  value again: the commit dropped the repeat, and the `last` write
  retired the value. The value was missing.
- Assert a value under `all`, write the cell under `last`, retract the
  value: the commit dropped the assertion against the retraction, so
  the `last` write succeeded the claim the line held instead. That
  claim was missing.

A cell holding a choosing write is now committed as written, every
write in order, and the tree settles it as it settles one commit per
write. A cell with no choosing write is squashed as before.

What this changes for you:

- A transaction of either shape commits what the same writes committed
  one by one leave: a read after the commit returns the value asserted
  again, or the line's claim, beside the `last` value.
- A transaction that asserts and then retracts a value in a cell it
  also writes under a choosing pick now leaves a retraction record for
  that value in the history, where it left none. The facts are the
  same.
- No API moves.

Why: the squash reasons about one value at a time, which is exact only
while writes of different values commute. A choosing write is the one
write that does not commute with the others, so a cell holding one has
to reach the tree in the order it was written.

### A chain canonicalized at a link that changes nothing is canonical

[#649](https://github.com/dialog-db/dialog-db/pull/649)

A staged chain canonicalizes at its last link. When that link was an
amend that changed nothing (a retract of a fact the chain never held, a
re-assert of a value that stands), the commit returned the tip as it
was, before the seal that flushes the buffers, so the canonicalize was
dropped and the chain kept whatever buffered form its earlier links
left. An amend asked to canonicalize now canonicalizes its tip whether
or not the link changed anything, and reports the tip unchanged only
when it was already canonical.

What this changes for you:

- Two replicas holding the same facts no longer disagree on the root
  because one chain ended in a no-op amend. Before, each named a root
  that depended on where its earlier links flushed, so a sync saw
  divergence where there was none and a merge did work that found
  nothing.
- `TransactionCommit::amend` with `canonicalize` on a link that changes
  nothing returns a batch whose tree is canonical; it returned the
  buffered tip before. A commit that is not an amend keeps its rule: a
  batch that changes nothing mints nothing and canonicalizes nothing,
  unless `allow_empty` asks for a revision.
- A commit that changes nothing hands its live spine back to the line,
  so the next commit appends to it instead of opening the root frame
  from bytes again. The bytes written are the same either way.
  `BufferedBatch::release` and `SpineSlot::root` are new.

Why: the canonicalize request was checked after the no-op return. An
amend is the one commit that rewrites a revision's tree in place, so it
has a tree to canonicalize even when the link itself wrote nothing.

#### Compatibility and migration

- Nothing stored or synced changes for the corpus rename: keys, node
  encodings, spilled-value references, revisions and the wire format are
  the same bytes, nothing is rewritten on upgrade, and an older release
  reads everything this one writes. Only Rust names and the crate graph
  move.
- `Download::QueriedRanges` changes nothing stored or synced: the blocks
  it fetches are blocks the replica would have fetched at its next read
  of them, nothing is rewritten on upgrade, and releases on either side
  read what the other writes. Nothing for an embedder to run.
- Bounding the caches changes nothing stored or synced: caches hold only
  what a replica can read again, nothing is rewritten on upgrade, and
  releases on either side read what the other writes. Nothing for an
  embedder to run.
- Nothing stored or synced changes for trees reading through `Load`:
  blocks, nodes, spilled values and their hashes are the same bytes,
  `Get`'s wire shape is unchanged, nothing is rewritten on upgrade, and an
  older release reads everything this one writes. `Load` is a local
  command and never crosses the wire; what changes is which reads may
  hydrate a block the replica lacks (any read of a repository an open
  branch of which tracks a remote), and that a hydrated block is written
  back locally as before. Nothing for an embedder to run.
- A reset that moves a branch forward only changes nothing stored or
  synced, and rewrites nothing. Heads an earlier release forked by a
  takeover and a commit keep their fork; nothing finds or repairs it.
- A branch has a new replica-local cell, `bases`, never synced, that
  records each sync base's revision. A replica upgraded from an older
  release has none, and its bases are not merged from: the first pull
  that has to merge runs from no base and writes the record. That covers
  a bad base an older release left behind, by a reset, a kept rival or
  `upgrade`. An older release ignores the cell, and the tracking cell's
  encoding is unchanged; when an older release moves the tracking cell
  the record no longer matches it and is not used. Nothing is rewritten
  on upgrade, and nothing an embedder runs is needed.
- Nothing repairs what earlier pulls did. Heads already minted with a
  hole by a build of `main` since #623 keep it, and facts a replica lost
  to a pull after a reset are not restored by this change. Nothing synced
  changes shape: an older release pulls everything this one mints.
- Nothing a replica stores or syncs changes shape, and nothing is
  rewritten. A head an older release published from such a chain names
  a buffered tree; it stays valid, reads, pulls and merges as before,
  and converges on the canonical root at its next canonicalizing commit
  that mints a revision (one that changes a fact, or one with
  `allow_empty`). Nothing an embedder has to run.

### A branch's live spine is held only while a handle of it is open

[#637](https://github.com/dialog-db/dialog-db/pull/637)

The environment's caches kept, per repository and branch name, the live
buffered spine a commit leaves for the next commit on that branch, for the
life of the environment. A repository visited by many writers once each
(open, commit, drop the handle) held a spine per writer: about 146 kB each
at 10 000 writers in the crowd scenario of
[#633](https://github.com/dialog-db/dialog-db/issues/633), 1.5 GB in all.
The caches now hold the spine weakly: every open handle of one branch, and
every snapshot or transaction taken from one, shares it, and the last of
them dropped takes it with it.

What this changes for you:

- A branch opened again after its last handle went decodes its root once,
  on its first commit, from the node cache (no block is read). In the
  crowd scenario that first commit costs about 0.3 ms more than one with
  the spine held at 1 000 writers (1.1 ms against 0.8 ms) and is within
  the run-to-run noise at 10 000 (2.7 to 3.0 ms either way); every later
  commit through the handle is as before, and a handle kept open commits
  as before.
- What an environment retains no longer grows with the number of branches
  written through it once. The crowd scenario's peak at 10 000 writers
  goes from 1.75 GB to 0.29 GB live (1.95 GB to 0.42 GB resident).
- `HeldCaches::release` and `clear` behave as before. `SpineSlot` gains
  `downgrade`, `shares` and `is_held`, and `WeakSpineSlot` is new.
- Nothing stored is rewritten and no format changes: the persisted bytes
  are identical with or without the spine.

Why: the spine is an accelerator for the next commit on the branch, and
only a handle can make that commit; keeping it after the handle went
bought nothing and cost a root per writer.

### A persisted node's bytes can be attributed to what they carry

[#634](https://github.com/dialog-db/dialog-db/pull/634), for
[#632](https://github.com/dialog-db/dialog-db/issues/632)

`PersistentNode::attribution` reports where a node frame's bytes go: the
prelude, the link hashes, separators and scales of an index, and its
entries' keys, values and polarity, next to the weight the pacing metered
for the same entries and a share per key layout. The perf matrix gains
`first-query`: a replica that adopted a head by root, two hundred
one-commit origins deep, runs one point query, and the gate holds the
blocks and bytes it reads and the root frame's bytes.

What this changes for you:

- A new method on `PersistentNode` and a new `FrameAttribution` type in
  `dialog-search-tree`. Nothing existing moves.
- Nothing stored or synced changes.

Why: the root a replica's first query reads carries the write buffer the
history's commits left in it, and choosing a policy for what a published
root may cost needs the bytes attributed and the shape in the gate first.

### A head carries no causal context, and its tree carries all of it

[#625](https://github.com/dialog-db/dialog-db/pull/625)

A head no longer carries one watermark per origin its history ever
included. It carries its own, as its edition and a signed count of its
own origin's revisions, and a signed marker saying its tree holds the
rest, in a new context region with one entry per origin. The region is
exact for every origin except the head's own: that entry is where the
writer's chain of commits began, and a reader brings it up to the head
from the head's edition, one edition and one revision per commit, and
refuses a region that does not bring it to the count the head signed. A
commit on a head of its own origin therefore writes nothing to the
region and reads nothing of it. A commit on another origin's head writes
two entries: that origin's exact watermark, which the head carries, and
its own, one past what the head holds of its origin, which one point read
of the region answers: a root-to-leaf path, a subset of the whole region.
A commit never reads the region whole. A merge writes its own entry and every entry its two sides hold
differently. A pull answers whether our head has seen the upstream's
from our head's record when the record names it as a parent or skip
link, so a pull right after a commit on the upstream's head reads
nothing. A pull decides "nothing new" from its own context and the
upstream head's version, and a fast-forward from the two heads' editions
when they share an origin, at zero reads; a fast-forward across origins
reads the upstream's region, its root and a leaf.

What this changes for you:

- `Revision` has fields `region: bool` and `count: Option<u64>`. A
  struct literal must name them. `Revision::publish_region` takes the
  head's own count, and `Revision::own_watermark` gives the head's own
  watermark when it carries its count.
- `Revision::context` is `None` on every head this release mints. A
  head's whole context is in its branch's memo
  (`Branch::contexts().cached(&version)`), in its tree
  (`history::context_in`, then `Revision::context_from_region`), or
  derived by the ancestry walk (`history::context_of`).
  `Revision::inline_context` gives the context of a head minted before
  the region, and `Revision::publish_region` marks a head as carrying
  its context in its tree.
- `Context::get`, `Context::set` and `FromIterator<(Origin, Watermark)>`
  are new, and so is `Watermark::check`, the per-entry bounds
  `Revision::verify` applies. `EDITION_CEILING` moves to
  `dialog_capability::history` and stays exported from `identity`.
- `ContextCache` holds `Arc<Context>`. `cached` and `context_of` return
  one, and `insert` takes anything that converts into one.
  `merge::screen_data` takes anything that converts into an
  `Arc<Context>`.
- The context region is `CONTEXT_KEY_TAG` (6). It comes with
  `context_key`, `context_entry`, `read_context_entry`,
  `merge::context_scope`, `merge::without_context`,
  `history::context_in`, `history::region_writes` and `history::Held`.
- `Revision::verify` refuses a head that claims both an inline context
  and a context region, and a count on a head without a region, a zero
  count, or a count above what the head's edition leaves room for. A
  pull refuses a head whose region holds no entry for the head's own
  origin, holds it above the head, holds an entry outside the watermark
  bounds, or derives a count other than the one the head signed, as
  `DialogCorpusError::InvalidKey`, and keeps its own head.
- A commit no longer remembers the new head's whole context in the
  branch's memo unless it had the parent's there already. The first
  reader that needs the whole map reads the region then.
- `Revision::precedence` compares two heads by their contexts only when
  both carry them inline, and orders two heads of one origin exactly by
  edition. Any other pair is answered from editions without reading
  either tree: a higher edition is `After`, and one at or below the
  other's is `Concurrent`, never `Before`. A cell watcher therefore
  fetches a lower head of another origin (a branch reset to it, or one
  delivered out of order) instead of dropping it as stale.
- A fast-forward between heads of different origins now reads the
  upstream's root and the path to its region's leaf (3 blocks in the
  tests); before, it read nothing.
- `diagnose --head <revision cell>` prints the origin count and recent
  writers of a head that carries its context inline, and
  `ContextProfile::from_region` profiles one from its region's entries.

Why: every head carried every origin that ever wrote, so every commit
signed and every pull and cell watcher moved a head whose size grew with
the number of writers, dead ones included. Atop 10 000 origins a head
was 390 kB, its signed payload 480 kB, and a one-fact commit took
5.4 ms, against 0.25 ms atop 10. Now the head is under 300 bytes and its
signed payload 183 bytes at any origin count, and a one-fact commit atop
10 000 origins costs what one atop a history as deep from one origin
does (2.4 ms against 2.3 ms). A dead origin costs its 48
region bytes once per replica instead of once per operation.

### A differential over a buffer holding several ops for one key compares the newest op on each side

[#630](https://github.com/dialog-db/dialog-db/pull/630)

A hitchhiker link buffer can hold several ops for one key, newest last, and
every reader resolves the key to its newest op. The settled-node path of the
differential (two nodes with identical children that differ only in their
buffers) subtracted one side's ops from the other's op by op, so an op a side
had already superseded could cancel the other side's live value, or surface
as a change neither side could observe. Both sides are now reduced to their
newest op per key before the comparison.

What this changes for you:

- A differential between two trees sharing a settled node, where one side
  buffers several ops for a key below the node's lowest separator, now
  reports what each side resolves the key to. Before, with ours holding
  `k: v1` then `k: v2` and theirs holding `k: v1`, the diff reported ours'
  `v2` and nothing for theirs; it now reports ours' `v2` against theirs'
  `v1`. With theirs holding `k: v2`, the diff reported a spurious change on
  ours' `v1`; it now reports no change at `k`.
- Nothing stored is rewritten and no format changes: frames holding several
  ops for one key read as before, and an older release reads what this one
  writes.

Why: a pull of one head against another where the newer head re-asserted a
key it still buffered could miss the older head's value or carry a change
that was not one. A buffer's older ops are history, not state, and the
differential has to compare state against state, as every other reader of a
buffer does.

### A dialog peer can be reached over iroh

[#521](https://github.com/dialog-db/dialog-db/pull/521)

`dialog-peer-iroh` reaches another dialog process, on the same machine or
another one, over iroh QUIC. A peer is named by the `did:key` of its iroh
endpoint, so its address is `did:key:...?route=...` and the routes are hints:
a peer that moves is still the same peer. An iroh address is one more address
a contact can be reached at, carried in `dialog-network`'s table beside the
other sites, and the same code runs in a browser over a WebRTC data channel.
Each request is a signed invocation; the payload is bound to it, and carried
blocks are checked by blake3 rather than trusted by address. Blobs stream over
a channel of their own. A watch is refused as unsupported until a peer streams
one; the cell is read by resolving it again.

What this changes for you:

- `dialog-peer-iroh` is new: the site (`Iroh`), the responder that performs a
  verified invocation against a local store, and the transport.
- `peer::Hello` (`/use/get/dialog/peer/hello`) asks a peer which peer it is
  and which key signs for it, and `peer::Spaces`
  (`/use/get/dialog/peer/spaces`) which spaces it keeps, under the names it
  recorded them by. `Peer` answers both.
- `MemoryError`, `ArchiveError`, `BlobError` and `memory::Current` are
  `Serialize` and `Deserialize`, so a peer that performs an effect can send
  its refusal back.

Why: every replica holder is a peer, but none of the existing transports
could reach one that is another dialog process, since they all assume a
server already reachable at a URL.

### A snapshot can be exported without the bytes of its assets

[#623](https://github.com/dialog-db/dialog-db/pull/623)

`SnapshotExport::without_assets` exports a revision's tree and its spilled
values, and leaves the bytes of each asset the revision records where they
are. A replica that adopts the head this way holds every fact of it, such as
`dialog.asset/size`, and none of the bytes those facts name; they come on the
first read of the asset, as they do after a pull.

What this changes for you:

- `SnapshotExport::without_assets()` is new. An export that does not call it
  carries the asset bytes, as before.

Why: a member who joins a space should not download every file in it before
they can read its facts. With the bytes left behind, a file they never open
costs them its facts alone.

### A pull settles rival merges of simultaneous mutual pulls on one head

[#623](https://github.com/dialog-db/dialog-db/pull/623)

Two replicas that pull each other at the same moment each mint a merge of the
same history. The two merges hold the same data and differ only by their own
revision records, so a merge of them matched neither tree, and every round of
simultaneous pulls minted two new merges. A pull now recognises the pair, from
the two heads' contexts and revision records, and both sides settle on the
merge with the greater version: that side keeps its head and advances only its
sync base, and the other adopts that head by its root, as a fast-forward does.

What this changes for you:

- Two replicas that keep pulling each other reach the same head and stop
  minting merges, where they used to mint two more every round.
- The side that adopts the greater merge drops its own, which recorded no
  claim of its own.

Why: two replicas that sync with each other continuously, as two devices of
one person do, pulled at the same moment often enough to grow their history
without bound.

### A batch lands when another writer moved the induction watermark

[#623](https://github.com/dialog-db/dialog-db/pull/623)

Publishing a batch advances the branch's induction watermark to the head it
landed. A second writer over the same replica, another process over the same
store, can land a commit on that head and advance the watermark in the window
before this write. The publish then failed with `VersionMismatch`, though its
head had landed. It now reads the watermark again and moves it to its head
only while the watermark still stands at the head the batch built on, or at
none; anywhere else, another writer moved it on.

What this changes for you:

- `TransactionPublish::perform` no longer fails with
  `PublishError::VersionMismatch` from the induction watermark after its head
  has landed. It still fails that way when the head itself moved.

Why: a commit whose head has landed is in the branch. Failing it told the
caller to retry a write that had already happened.

### A peer or a session names the replica it writes as

[#623](https://github.com/dialog-db/dialog-db/pull/623)

`PeerBuilder::profile` names the profile a peer writes as, where it is not the
peer's home. A session of a persona that writes into a space of that persona
names the persona, and so does a device of a persona whose state branch is in
a repository of the device. The profile names the replica, not only the
authority: a branch the peer opens keeps its metadata, its tracking and its
records in the registry under the profile's replica of the repository.

What this changes for you:

- `PeerBuilder::profile(did)` is new. A peer that does not call it writes as
  its home, as before.
- With a profile, each revision names the profile as its authority, and every
  entity the peer writes derives from the profile's replica, not the home's.

Why: a Wasm component that holds a space is given that space as the one
storage it can reach, yet it writes on behalf of a persona. Its revisions have
to say so, and what it records about its replica has to be the persona's.

### A prepared pull names what it merges and what is new in it

[#623](https://github.com/dialog-db/dialog-db/pull/623)

A caller can now decide, before it commits a pull, whether each revision the
pull brings in may enter the branch: checking the authority each one names,
say. `PreparedPull::upstream` is the head the prepare fetched and verified,
the one revision the commit adopts. `PreparedPull::novelty` lists the
revisions the commit brings into the branch, ancestors first, each as a
`NewRevision` with its record and its claims. `history::novelty` in
`dialog-corpus` is the walk underneath it.

What this changes for you:

- `PreparedPull::upstream`, `PreparedPull::novelty`, `NewRevision` and
  `dialog_corpus::history::novelty` are new.
- A revision whose record neither the upstream nor the branch holds fails
  the walk with `DialogCorpusError::IncompleteHistory`, where
  `history::log` skips it.
- A no-op pull names nothing new, and neither does one whose commit keeps the
  branch's head and advances only its sync base.

Why: a pull adopted whatever its peer's head held. A replica that checks what
it accepts needs to see every revision a pull would bring in before it lands.

### A replica can be reached at addresses its embedder keeps

[#623](https://github.com/dialog-db/dialog-db/pull/623)

`ConnectedReplica::reached_at` reaches a replica held at a peer at addresses
the embedder gives it, without recording them as contacts of the host.

What this changes for you:

- `ConnectedReplica::reached_at(host, peer, addresses, subject)` is new. Its
  `addresses` must not be empty.

Why: an embedder that keeps the addresses of its peers itself, as a daemon
that dials its peers does, had to record each one as a contact before it
could reach the replica.

### Dialog builds for WASI, and a key held outside the process can sign

[#594](https://github.com/dialog-db/dialog-db/pull/594)

`dialog-repository`, `dialog-query` and `dialog-peer` build for
`wasm32-wasip2` and `wasm32-wasip3`. The browser paths of `dialog-common`,
`dialog-ucan-core` and `dialog-credentials` are for `wasm32-unknown-unknown`
alone, and a WASI build takes the native ones. `ed25519::external` adds a
signing key that holds only a public key and an `ExternalSign`, which gets
the bytes to sign and gives back the signature.

What this changes for you:

- `Ed25519SigningKey` has a third variant, `External`, and
  `Ed25519KeyError` has a variant of the same name. A match that names every
  variant of either no longer compiles.
- An external key cannot be exported (`Ed25519KeyError::External`), and has
  no agreement key, so `agreement_key` gives `AgreementKeyUnavailable` and
  `Secret::derive` and `Secret::reveal` give
  `SecretError::AgreementKeyUnavailable`.
- `dialog_common::random::fill` is where the workspace gets random bytes.
  On WASI it uses `getrandom` 0.4, and `getrandom` 0.2 everywhere else.
- `Invocation::issued_at` reads the time an invocation was issued.
- On WASI the file system provider compiles and refuses every call.

Why: a Wasm component reaches storage, keys and the clock through the host
that runs it. It cannot use the browser's APIs, and its memory is not where
its host wants a signing key kept.

### A write is safe to send again, and a refused one says what to do next

[#564](https://github.com/dialog-db/dialog-db/pull/564)

A refused request now tells its caller what to do next: try again (and when), rebase onto what the cell holds and write again, or get authority and try again. The access service's writes are made safe to send again to get there. A write that would leave the cell as it already is succeeds, so a publish whose answer was lost, sent again, finds its own write instead of a conflict. A write that does conflict says what the cell holds, so the writer rebases without a read of its own. The cell's state is told only after the write's authority verified; a write without authority is refused for that, and learns nothing of the cell.

What this changes for you:

- `MemoryError::VersionMismatch`, `PublishError::VersionMismatch`, `RetractError::VersionMismatch` and `ResolveError::VersionMismatch` say what the cell holds instead as `current: Current`: `Current::Holds(edition)`, `Current::Empty`, or `Current::Unknown` when whoever refused the write did not say, as S3 does not. Their `actual: Option<Version>` is gone; `Current::version()` reads the version where the cell holds one. Code that builds the variant names `current`; a match with `..` is unaffected. The volatile, filesystem, IndexedDB and loopback stores answer `Holds` or `Empty`, which they used to report as a bare `actual` version.
- A remote branch's `publish` that the remote took, but whose local record was written first through another handle, is refused as `PublishRemoteBranchError::Publish(VersionMismatch)` with `Current::Unknown`: what the local record holds is not the remote's head, and `push` would otherwise rebase onto it.
- The access service answers a publish of the content the cell already holds as done, with the version the cell is at, and a retract of an empty cell as done, whatever version either named.
- It answers any other conflict with `412`, the cell's state as a DAG-CBOR `CellState` in the body (`CELL_STATE_MEDIA_TYPE`) and its version as the `ETag`. Over the socket the `Answer` carries the same. The client decodes it into `current`; an older service's bare `412` decodes as `Current::Unknown`.
- `push` onto a remote that answers with its head reports `PushError::NonFastForward` naming that head and records it, verified, so `pull().assuming_upstream()` rebases onto it without asking the remote again.
- `Rejection::Unavailable` has a `retry_after: Option<u64>` (seconds), left out of the encoding when unsaid, so an older peer reads and writes it as before; `Rejection::unavailable(reason)` builds one without it and `Rejection::retry_after()` reads it. The service sends it as `Retry-After` too (`Response::retry_after`).
- An invocation sent and not answered is `Rejection::Unavailable`, a write included, where a write was `Rejection::Unclassified` before.

Why: an error is useful when the caller can act on it. A bare conflict made every writer read the cell before it could rebase, a lost answer left it unable to tell a write that landed from one that did not, and a retryable refusal gave no hint of when.

### A socket that fails is noticed, and every way it fails has an answer a caller can act on

[#564](https://github.com/dialog-db/dialog-db/pull/564)

A space's resolves, publishes and watches share one long-lived socket, and a connection that went quiet (a laptop that slept, a changed network, a NAT that forgot the mapping) was never closed: the platform reports nothing until something it sends fails, and a watch sends nothing. Every invocation for the space then waited for ever, and replication went on counting the upstream as watched while it no longer followed it. The client now keeps each connection honest, says what became of a frame it sent, and recovers from each way a connection fails: silent, cut, lost in flight, refused, behind, or judged by a clock that differs. The socket module's documentation lists each case and what the client does.

What this changes for you:

- The client pings each connection with a text `ping` every `Liveness::heartbeat` (15 seconds by default) and closes one it heard nothing from for `Liveness::deadline` (45 seconds). A service answers `ping` with `pong`, as text, without reading it as a frame; a hibernating Durable Object answers it through `setWebSocketAutoResponse` with the pair `PING`, `PONG`. A service that does not answer has its connections closed every deadline.
- An invocation waits for its answer, and a watch for its first state, no longer than `Liveness::answer` (30 seconds). A connection nothing waits on is closed after `Liveness::idle` (a minute). Invocations that race to open a socket share one connection. `UcanSite::with_liveness` and `Sockets::with_liveness` set these.
- A socket that cannot be opened holds off every space's socket at the same service, not only its own, for 30 seconds, doubling with each failure in a row up to 15 minutes and starting over once one opens. A service without sockets, such as a deployment whose upgrade answers 404, is tried a few times an hour, not once per space every 30 seconds.
- A frame that never left goes as a request instead, whatever it does. An invocation sent and not answered, over the socket or as a request, is `Rejection::Unavailable`, so a peer's next address is tried with a fresh invocation. That is safe for a write too (see the entry on writes that are safe to send again).
- A push whose publish landed but whose answer was lost no longer leaves every later push refused as `PushError::NonFastForward`: a remote already at the head being pushed is taken as the push having landed, and the sync point is recorded.
- A watch's states are coalesced to the newest while it is not read, instead of queued per change; the last state before it ends is never dropped.
- A watch the service refuses is an error of the `Watch` effect, not the first item of its `EditionSource`.
- `branch.replicate()` begins an ended watch, or one it could not begin, again on its own, after a wait that doubles each time in a row from a second up to a minute and starts over once a watch delivers. Host ticks do not jump the wait.
- An effect at a peer refused as `AuthorizeError::Stale` is sent once more, stamped by the clock the refusal said the service read. `dialog_ucan::clock` keeps the difference per subject, for the process.
- `Access::with_clock` sets the clock a service judges by (the system's by default), and `Access::now` reads it; hand it to `Access::recheck` and `Session::deliver`. `Presented::record` is told the time by it, as a third argument.
- `dialog_common::time::sleep` waits on native and in a browser or worker alike, and `dialog_common::time::Instant` is a clock that only moves forward.
- Test helpers: `UcanSettings::fault` has the loopback service's socket fail on cue (`Fault::Cut`, `Fault::Freeze`, `Fault::LosePublish`), and `UcanSettings::clock_offset` sets its clock ahead or behind.

Why: a socket is worth having only if a caller can rely on it as it relies on a request: an answer or an error it can act on, in bounded time. Each of these was a way it gave neither.

### A peer is reached where its DID document says

[#564](https://github.com/dialog-db/dialog-db/pull/564)

A peer is named by its DID, and where it is reached is what its DID document says. `contact(did).discover()` reads the services the document names and records the access service among them as the peer's address. `Discover` asks for a DID's services beside `Resolve`: a `did:key` names none, and a `did:web` or `did:plc` document is fetched as resolving it is. A document naming a DID other than the one asked for is refused, so a host serving a DID's URL cannot point it at services the DID never named.

What this changes for you:

- `PeerBuilder::discovery` sets how a peer discovers; by default it reads `did:key` locally and `did:web` and `did:plc` over the network, and a peer's sessions discover as it does.
- `UcanAddress::from_services` reads the endpoint from a `UcanAccessService` entry (`ACCESS_SERVICE`) and the socket from a `UcanAccessSocket` entry (`ACCESS_SOCKET`). A service that wants to be discovered adds both to its DID document.
- Discovering a contact again follows its document: an address recorded at the same endpoint that the document no longer names, such as a socket the service stopped announcing, is taken back. Addresses at other services are kept. `DiscoverContact::perform` asks its environment for `Provider<RemoveAddress>` as well, which a `Peer` provides.
- A loopback `did:web` (`localhost`, `*.localhost`, `127.x.x.x`) resolves over plain `http`, so a service on the same machine is discovered as a deployed one is. Every other host stays on `https`.
- `dialog-peer` and `dialog-repository` now depend on `dialog-did-web`.

Why: a peer's address was configured by hand beside its DID, so the two could disagree, and a service could not move or add a socket without every client being told. The DID document already answers who a peer is; it now answers where too.

### Invocations say when they were issued, and a service refuses one that is stale or presented again

[#564](https://github.com/dialog-db/dialog-db/pull/564)

The client stamps every invocation with `iat`. `Access::admit` refuses one issued longer ago than its freshness window (`FRESHNESS`, 30 seconds by default) and one presented before, remembering the invocations it accepted while they are fresh through a `Presented` record. Over a socket an invocation must say when it was issued; over HTTP one that does not is still served, so a client that predates the stamp keeps working.

What this changes for you:

- New refusals: `AuthorizeError::Stale { issued_at, at }`, which carries the service's time, and `AuthorizeError::Replayed { invocation }`. Both answer 401. An exhaustive match on `AuthorizeError` needs the arms.
- The record of accepted invocations (`RecentInvocations` by default) is per `Access`, so per process. An embedder that builds a service per request, or runs several processes, shares one record across them with `Access::with_presented`, or a replay can reach another instance; `Access::with_freshness` sets the window.
- A test that presents one invocation twice to one `Access` now gets `Replayed`.
- A client whose clock is more than the window off from the service's has its first invocation for a subject refused as `Stale`; the refusal says what the service's clock read, and the effect is sent once more stamped by it (see the entry on the socket's failures).

Why: an invocation carried no time of its own and the service never asked how old one was, so a captured invocation held for as long as its delegations did.

### A cell can be watched, and a cell's invocations go over the access service's socket

[#564](https://github.com/dialog-db/dialog-db/pull/564)

`memory::Watch` follows a cell: what it holds when the watch begins, then each state it takes, through an `EditionSource` that may skip intermediate states but never the last one. Its command is `/use/get/memory/cell/watch`, so any grant to read the cell covers it. A UCAN address can name a `socket`: one connection per space, shared by every watch of a cell in that space, which also carries the cell's resolves, publishes and retracts; blocks and blobs stay requests. Every frame on it is an invocation verified on its own, and the service checks a running watch's authority again, as of the time it delivers to it, once it was last found to hold more than an interval before (`Access::recheck`). `Session` is the service's side of one connection and holds no connection or clock, so a loopback server and a service that hibernates between messages serve it alike.

What this changes for you:

- `UcanAddress` has a public `socket` field (`with_socket`, `socket`), so a struct literal of it needs the field; `UcanServiceAddress` (test helper) has one too.
- A site that cannot follow a cell answers a watch with the new `Rejection::Unsupported`, as S3, the filesystem remote and a UCAN address with no socket do; the caller resolves the cell again instead. An exhaustive match on `Rejection` needs the arm.
- `Access::subscribe` accepts a watch and answers a `Subscription`, plain data a service can store, which names the cell it follows (`subject`, `space`, `cell`).
- A frame the client sends names itself (`Request::Invoke { id, .. }`) and the service's answer echoes it, so the answer to an invocation the service could not read reaches whoever sent it. An answer that names neither a frame nor an invocation fails every invocation awaiting an answer on that connection.
- Dropping a site closes its sockets, so the service ends their sessions.
- `dialog-remote-ucan` now depends on tokio and tokio-tungstenite natively and on web-sys's `WebSocket` on wasm.

Why: a host learned that a remote branch moved only by resolving its head again and again, each time a verified invocation the service pays for. A watch tells it when the head moves.

### A branch keeps itself in step with its upstreams, and a head delivered late is not recorded over a newer one

[#564](https://github.com/dialog-db/dialog-db/pull/564)

`Branch::replicate()` keeps a branch in step with its upstreams for as long as its stream is read: an upstream that can be watched is followed and each head it delivers is pulled with no round trip of its own, and one that cannot be watched, a local one, or one whose watch ended is pulled from on the ticks the host passes to `every`, which also begin an ended watch again and push the branch's own commits. A bare replicate pulls and pushes; `pull()` or `push()` does one. `ConnectedBranch::watch` follows a remote branch's head, and `ConnectedBranch::observe` records a delivered head only when it is ahead of the one recorded, read from the local record at that moment, since more than one handle records heads of one remote branch.

What this changes for you:

- `Revision::precedence` orders two heads of one branch (`Precedence::{Same, Before, After, Concurrent}`) by their signed contexts, falling back to editions for heads without one.
- `ConnectedBranch::observe` answers `Observation::{Advanced, Stale, Diverged}`; a diverged head is not recorded, and `replicate` asks the remote where it stands instead.
- `Pull::assuming_upstream` merges the head recorded for a remote upstream without asking the remote.
- `replicate` answers `Replicated::Pulled`, `Replicated::Pushed`, and `Replicated::Unwatched(target)` when a watch ends. An ended watch is begun again on its own after a wait that doubles each time in a row, up to a minute; without `every`, an upstream that cannot be watched at all is pulled from only as the replication begins.
- A watched head that cannot be recorded is answered as an error, and the remote is then asked where it stands, so the head is still pulled.
- `Cell::watch` and `Cell::decode` give any cell a watch.

Why: a delivered head can arrive after a newer one was fetched or delivered. Recorded as it came, it would move the sync point back and make the next push fail or upload what the remote holds.

### A rule's head refuses a number its field may not hold, a difference may be negative, and floats round to integers

[#617](https://github.com/dialog-db/dialog-db/pull/617), after [#615](https://github.com/dialog-db/dialog-db/issues/615) and [#616](https://github.com/dialog-db/dialog-db/pull/616); the design is in `notes/formula-schemes.md`, "Addendum: the number band"

A compiled rule is meant not to fail or go quiet at run time over the type a number happened to take. Three things made that false for numbers since they became one band. `math/difference` shared one type across its operands and result, so a natural minus a larger natural was a non-match and a decrement over a natural counter could not be written with a `-1` literal at all. A head field's declared type was never checked against what the body binds to it, so a rule could write a negative into a `natural:` field, where no natural reader sees it. And a comparison proved nothing to the type system, so no guard could make a difference a natural again. This change fixes all three and adds the rounding formulas a float needs to reach an integer field.

What this changes for you:

- `math/difference` yields an integer for integer operands, naturals included (`3 - 5` is `-2`), and a float for float operands. A rule whose natural head took the difference directly no longer compiles (see the next point); the difference used to be a non-match on underflow.
- Compiling a rule whose head field cannot hold every number the body binds to it fails with `TypeError::HeadField`: an integer that may be negative into a `natural:` field, a float that may have a fraction into an `integer:` field. The error names the field, the variable, both types, why the field does not read it, what to do (`?n >= 0`, `math/floor`, or widening the field) and the premise that gave the variable that shape. A natural into an `integer:` or `float:` field, and an integer into a `float:` field, compile as before.
- A comparison that proves a value non-negative (`>= 0`, `> -1`) makes an integer variable a natural, so a decrement guarded by `>= 0` on its result compiles against a natural head and leaves no row for the negative case instead of writing it.
- A numeric head field narrows a body variable the body left open: a count read through a field with no declared type and stepped by `1` is a natural when the head is, and the scan feeding it reads naturals.
- `math/floor`, `math/round` (halves away from zero) and `math/truncate` take any number to an integer; a float with no finite value yields no row.
- Rust: `Difference<N>::is` is `N::Signed`; the `Number` trait has `Signed`, `subtract_signed`, `floor`, `round` and `truncate`; `Cell::signed_of` and `Cell::is_signed`, `Primitive::SIGNED_NUMERIC`, `Primitive::without`, `Type::proves_non_negative` and `Type::normalized` are new; `TypeEnv::infer_for` infers a body against its head's field types.
- Two values of different integer storage variants (a stored natural and a negative integer) now compute together in `math/sum` and the other arithmetic formulas instead of being a non-match.
- Type inference keeps two variables one variable after a static resolves one of them. Before, a polymorphic literal such as `1` resolving a formula's scheme to the whole numeric set split the formula's cells into separate variables, and a field's type reached only the cell it was written on.

Why: numbers are one band and a rule compiles against types; what the body can bind has to be checked against what the head holds at compile time, with the error saying what to do, rather than refused or dropped at run time.

#### Compatibility and migration

- Nothing stored or synced changes shape, and nothing is rewritten on
  upgrade. A fact can be missing at rest from any replica that wrote it
  under 0.2.0 or 0.3.0 in one transaction of either shape above: the
  write never reached the tree, and the history holds no record of it,
  so it cannot be found or repaired from the data. Asserting the value
  again in a new transaction restores it.
- An embedder that logs what each transaction wrote, in order, can find
  the transactions of 0.2.0 or 0.3.0 the squash bug may have affected.
  Group each transaction's writes by cell, entity and attribute, a
  concept statement's fields each their own cell. A cell is at risk when
  it holds an `all` assertion of a value, then a write under `last`,
  `max`, `min` or `top`, then another assertion of that value or its
  retraction. A cell whose relation a rule derives, or that the session
  overlay held, was settled correctly; counting it only over-reports. To
  see what a flagged cell should hold, replay its writes one per commit
  on a scratch branch and compare. One difference is not the bug: when a
  choosing write lands on a cell holding two claims of its own
  transaction, the two stand equal and the value with the greater hash
  is elected, so one transaction and one commit per write can end
  differently, before this release and after it.
- Nothing a replica stores or syncs is rewritten. A stored rule that no longer compiles under the head check (one that wrote a possibly negative integer into a `natural:` field, or a float into an `integer:` field) is held inert by `Branch::commit`, as any rule that fails to hydrate is: it stops firing and does not fail commits. Re-evaluate such a rule with a guard or a rounding formula, or widen the field, to have it fire again.

### A number binds a typed rule variable as the variable's type reads it

[#616](https://github.com/dialog-db/dialog-db/pull/616), fixes [#615](https://github.com/dialog-db/dialog-db/issues/615)

Since 0.3.0 a non-negative number reads back from storage as a natural, whatever type wrote it, and a field declared `integer` reads it as the integer it is. A scan already did. A value bound into a typed variable by any other route (a commit's induction seeding a rule from a new fact, a formula result, a merge of two rows) was instead held to the variable's exact type, and a natural meeting an `integer` variable failed the whole commit with `Commit-time induction failed: seeded rule body: ... Variable ?n of kind SignedInt cannot bind UnsignedInt(40)`. Binding now reads the value through the variable's type, as a scan does: the natural 40 binds an `integer` variable as the integer 40, and only a value the type does not read at all (a string into a number, a negative into a natural) is a mismatch, which the callers that filter rows treat as a non-match.

The route that showed it needed two replicas. A commit's induction replays every fact that reached the branch since it last induced, so the first commit after a pull seeds its rules with the pulled facts, among them a count the other replica's rule wrote, which reads back as a natural. A replica's own writes advance that watermark, so alone it only ever read the count by scan and never hit the check.

What this changes for you:

- An inductive rule over a field declared `integer` (or `float`) no longer fails the commit when the fact seeding it holds a natural, which is what every non-negative number is once stored. The first increment after a pull commits and syncs instead of being lost.
- A constant premise field agrees with a seeded fact its type reads as the constant (`count: 40` matches the stored natural 40), as a scan for that constant does.
- `Match::bind` on a typed variable stores the value as the variable's type reads it (`SignedInt(40)` for an `i128` variable given `UnsignedInt(40)`), not the value as given.

Why: numbers are one band, and the band is read through a type at every boundary, not only at the scan. A rule that compiles must not fail at run time over the type a number happened to be stored as.

### Repositories opened through one environment decode and plan the same rules once

[#611](https://github.com/dialog-db/dialog-db/pull/611)

The rule cache and the plan cache were held per branch and per repository. What rule resolution decodes and builds from content (rule bodies, keyed by entity and the bytes the reader read; inductive bodies; a rule's head re-spelled onto an attribute; selecting rules) and query plans are now held once per environment and shared by every repository opened through it. Each of those maps is bounded. Assembled rule sets, the rules set aside, rule discovery and the trigger footprint stay per branch.

What this changes for you:

- A peer with many spaces holding the same rules decodes each rule body and plans each rule once, not once per space.
- `HeldCaches::release` keeps the shared rule content and plans, since nothing in them belongs to the released repository; `HeldCaches::clear` drops them.

Why: those entries are pure functions of content and answer nothing about which rules a repository holds, so sharing them is sound. An assembled rule set is keyed by its lines' rules roots and kept one per spelling of a concept: shared across repositories, the sets of every repository querying the same concept would evict each other on every query. Sharing assembled sets between repositories whose rules are equal would need the key to name a line by its rule content rather than its root, and is left until a workload shows it is needed.

### An assembled rule set stands until a rule fact of its layers changes

[#610](https://github.com/dialog-db/dialog-db/pull/610)

A rule set, and the analysis of which rules are set aside, was kept per exact layer state: each line's tree root, each overlay's revision, each staged layer's generation. Any write moved one of those, so a session-overlay fact, a staged fact or a commit of plain facts rebuilt every rule set on the next query, and a transaction's query never shared the set its branch had assembled. Rule resolution reads only `dialog.rule/*` and `dialog.concept/transient`, so an entry is now keyed by those facts alone. A line is named by its rules root: a commit whose batch writes no rule fact carries the rules root of the head it built on to the head it mints, and any head moved another way (a pull, a merge, a raw commit) is its own rules root. An overlay or a staged layer is named by a hash of the rule facts it holds and hides, and is left out of the key when it holds none. Lookup is an exact match; nothing is replayed.

What this changes for you:

- A query or subscription after a session-overlay write, a transaction write or a commit that writes no rule fact reuses the assembled rule set instead of rebuilding it. Results are unchanged. On the `rule_cache` bench (a chain of 10 committed rules over 50 people, native, arm64), such a query takes 0.40 ms after an overlay write (1.78 ms on 0.4.0-rc.2), 0.46 ms after a commit (1.99 ms) and 0.39 ms in a transaction (1.91 ms); with nothing written in between it takes 0.39 ms on either.
- The first query after a commit that installs or retracts a rule, or after a pull or merge, assembles its rule sets once, as before. That includes rules a transaction staged and then committed: the staged layer and the committed line name the same rule facts differently, so the `rule-dispatch` perf scenario assembles 6 sets, as on 0.4.0-rc.2, not the 3 an earlier draft of this change reached by replaying reads.
- Each spelling of a concept (the same relation under different field names) keeps its own assembled rule set, at most four per concept; before, queries alternating between two spellings evicted each other's. The `subscribe-repoll` perf scenario assembles 9 rule sets instead of 18.
- A decoded rule body is cached by its entity and the hash of the bytes it was decoded from, and is used only after the reader's own read returned those bytes. A rule whose stored bytes do not hash to its entity stays inert even when the genuine body under that entity was decoded earlier; before, a cached body stood in for whatever bytes a layer held.
- A subscription now records, as rule demand, the rule reads the branch's head cache answered. Before, a rule set assembled from cached discovery did not demand that range, and a rule installed into it did not re-run the subscription.

Why: tonk writes session facts through the overlay and commits as commands run, and every such write took it off the rule cache. A rule set is a function of the rule facts of its layers, so that is what the cache is keyed by.

### A query's own overlay is held as a line, so every rule set it assembles is cached

[#609](https://github.com/dialog-db/dialog-db/pull/609)

The facts a query folds in beside its lines, the injected `db:session` metadata and whatever `.with(..)` adds, were a `Changes` batch read as a store: filtered and sorted per selector, scanned for retracts and for rules on every read. A rule in that batch turned the assembled rule-set cache off for the whole query, and its bodies were decoded every time. The batch is now held as an `Ephemeral`, the store a branch's session overlay already uses. It is read by range, and its revision joins the key of every rule-set and read-settlement cache, so a query folding in the same facts as an earlier one is served what the earlier one assembled. Every overlay and staged rule is read through one function and hydrated once per content address. `Changes` stays the write batch and the wire form; nothing reads one as a source any more.

What this changes for you:

- `QueryLayer::overlay` returns an `Ephemeral` instead of an `Arc<Changes>`.
- `Changes::select` and `impl Provider<Select> for Changes` are removed from `dialog-corpus`. To read facts held in memory beside a tree, hold them in an `Ephemeral` (`Ephemeral::apply` takes the batch) and read it with `Ephemeral::select`.
- A query or subscription whose `.with(..)` carries a rule no longer rebuilds the rule set and re-decodes each rule body on every evaluation. Results are unchanged.
- Asset changes in a `.with(..)` batch are dropped from the query's overlay, as they were before: a query reads facts only.
- `EntityKey::from_fact`, `AttributeKey::from_fact` and `ValueKey::from_fact` build the key from its parts in one pass instead of parsing and re-encoding it once per field. The bytes are unchanged. `dialog_corpus::fact_index_keys`, which builds all three at once, is now public.

Why: a query fell off the cache whenever its overlay held a rule. A performance report on Sapling, which hands rules to each query in its overlay, measured rule decoding and assembly at about 60% of instructions on that path. Reading the per-query batch as a separate kind of store is what let that path skip the cache, so the batch now goes through the store and the cache key every other overlay goes through.

### The storage rewrite carries blob-index keys over as they are

[#605](https://github.com/dialog-db/dialog-db/pull/605), forward-ported from `release/0.3.x`

The rewrite that moves every number into one band (`rekey`, run by `Branch::migrate`) parses each stored key as entity, attribute and value. A tree written before the blob index was retired can still hold blob-index keys, a tag and a hash with no value slot, and those did not parse, so the whole rewrite aborted. `rekey` now copies a blob-index key unchanged.

What this changes for you:

- A branch an 0.2.x release wrote with blob-index entries migrates instead of failing with `Could not convert bytes into key: a stored key does not parse`. For tonk, that was every pull of such an account's `main`.

Why: 0.3.1 ships this fix from `release/0.3.x`; without it on `main`, the next release would bring the failure back.

### `dialog-network`, `dialog-repository` and `dialog-peer` are built as `rlib` only

[#601](https://github.com/dialog-db/dialog-db/pull/601)

The three crates declared `crate-type = ["cdylib", "rlib"]` since they were created. Nothing in the workspace, its CI or tonk consumes the dynamic library the `cdylib` target produced: the wasm test jobs build `wasm-bindgen-test` binaries, and tonk's worker crates are cdylibs of their own that link these as `rlib`s. They are now `rlib` only.

What this changes for you:

- `cargo build` no longer emits a `libdialog_network`, `libdialog_repository` or `libdialog_peer` dynamic library. A build that needs one declares its own wrapper crate with that crate type.
- A clean release build of `dialog-peer` overlaps the compilation of `dialog-query`, `dialog-repository` and `dialog-peer` instead of running them one after another.

Why: with a `cdylib` target, cargo waits for every upstream crate's full object code before starting a crate, rather than starting on its metadata. A crate type nobody consumed serialized the slowest part of every build that reaches the peer.

### A certificate a remote refuses as revoked is retracted only on a signed revocation that verifies

[#602](https://github.com/dialog-db/dialog-db/pull/602)

A refusal of a revoked certificate now carries the signed revocation,
and a peer retracts the certificate only once that revocation verifies.
Before, a peer retracted whatever certificate a remote named as revoked,
so a remote could make a holder discard grants that still stand just by
naming them. A revocation checker now returns the revocation document
with its match (`RevocationMatch::proof`, a UCAN container's DAG-CBOR
bytes). The UCAN access service hands it to the holder in
`AuthorizeError::Revoked`'s new `revocation` field, in the container's
base64url tagged form. The peer decodes it and checks four things
before it retracts. The document is a `/ucan/revoke` of the very
certificate named. Its issuer stands above that certificate in a chain
the peer retains. Its signature and proofs verify. Its evidence shows
the issuer could withdraw what it names. A refusal with no revocation,
or with one that fails any check, retracts nothing and is reported as it
came.

What this changes for you:

- `RevocationMatch` has a new field, `proof: Option<Vec<u8>>`. A
  checker that builds one needs `proof: None`, or the document when it
  keeps one.
- `ContainerError::Revoked` is now `{ cid, found: Box<RevocationMatch> }`.
  The revoker that was its `revoker` field is `found.principal`.
- `AuthorizeError::Revoked` has a new field, `revocation:
  Option<String>`. A pattern that spells out its fields needs `..` or
  the field; a constructor needs `revocation: None`.
- A fork refused as revoked by a responder that sends no revocation
  (any responder before this release, and a revocation index that does
  not keep documents) retracts nothing and fails with the refusal, where
  it used to retract the named certificate and retry.
- A revocation the peer accepts must be signed by a `did:key`
  principal, the way the proof walk checks the certificates it admits.
- The UCAN test service (`dialog-remote-ucan-s3`'s `helpers`) takes
  `POST /revocations` with a signed revocation container in the body and
  returns it with each refusal. `POST /revocations/<cid>` still refuses
  the certificate, with no document, as an older service would.
  `REVOCATIONS_PATH` moves from the native-only server module to
  `helpers` itself, so a client test can name it on wasm.

Why: a refusal naming a certificate is a claim, and a holder that acts
on it discards authority it may still have. The signed revocation is the
evidence the claim rests on, and only the holder can tell whether its
issuer was entitled to withdraw that link, since only the holder knows
the chains it retains. A lenient fallback that retracted when no
revocation came would let a remote omit it and be believed anyway.

### A certificate a remote refuses as revoked is retracted, and the request is proved again through another grant

[#598](https://github.com/dialog-db/dialog-db/pull/598)

A peer that retains two grants for the same claim, one revoked and one
fresh, presented whichever the proof walk admitted first, and the walk
admits candidates in content hash order: half the time it presented the
revoked one, and the remote refused a request the peer had every right
to make. A device linked to an account again, after the account revoked
its earlier grant, holds exactly that pair until the revocation reaches
it, which is how this surfaced as a flaky sync.

The refusal now names the certificate. `AuthorizeError::Revoked` carries
`certificate`, the CID text of the revoked link, when the responder
knows which it was (the UCAN access service does). A `Peer` performing
a fork that comes back `Revoked` with a certificate retracts that
certificate where it retains grants, as one commit on the branch it
proves from, and authorizes the fork again; the walk no longer sees the
revoked link and admits the other grant. The loop ends when the request
goes through, when the named certificate is not retained here (the
original refusal is reported, since it names the authority that was
withdrawn), or when the remote names one already retracted.
`Delegations::retained(cid)` finds a retained certificate by the CID a
refusal names, and the new `AuthorizationFailure` trait, implemented by
every effect error that wraps an `AuthorizeError`, is how a caller reads
the refusal back out of an effect's error without matching each enum.

What this changes for you:

- `AuthorizeError::Revoked` has a new field, `certificate:
  Option<String>`. A pattern that spells out its fields needs `..` or
  the field; a constructor needs `certificate: None`.
- A fork refused as revoked retracts the named certificate from the
  peer's access branch and is retried once per named certificate,
  through the peer's remaining grants. A caller that retried on
  `Revoked` itself can stop; a caller that counted requests to the
  access service sees one more per revoked link in a presented chain;
  a caller that lists the grants a principal holds no longer sees a
  grant a remote refused as revoked.
- The retraction takes the remote at its word. Only a certificate the
  peer retains can be named to any effect, and a certificate retracted
  this way comes back if a later sync re-retains it, to be retracted
  again on the next refusal.
- `Delegations::retained(cid)` on a branch reads back the retained
  certificate with that CID, or `None`.
- `AuthorizationFailure::authorization_failure(&self) ->
  Option<&AuthorizeError>` on `ArchiveError`, `BlobError`, `MemoryError`,
  `BranchError`, `PeerError`, `ForkError`, `DialogStorageError`,
  `DialogCorpusError`, `ResolveError`, `PublishError`,
  `RetractError`, `S3Error` and `AuthorizeError` itself.
- The UCAN test service (`dialog-remote-ucan-s3`'s `helpers`) accepts
  `POST /revocations/<cid>` and refuses that certificate from then on.

Why: the retaining replica is the one that learns of a revocation, and
until it does the revoked grant is a valid candidate on every other
replica. The remote is the first to know; it says which link it refused,
and the peer that asked is in the best position to drop that grant and
try the others rather than report a refusal that a different grant would
have avoided. Retracting rather than remembering the refusal in memory
makes the answer outlive the process and reach the replicas the branch
syncs to, through the one mechanism a grant already leaves a replica by.

### An entry a read yields is its key and value, and the hash of its key is kept by the segment it is edited in

[#600](https://github.com/dialog-db/dialog-db/pull/600)

[#569](https://github.com/dialog-db/dialog-db/pull/569) gave every `Entry` the cell the blake3 of its key is kept in. Only the boundary rules read that hash, on the edit path, but every entry a scan yields carried the cell too: about 48 bytes more per entry, enough that moving an entry through the scan's stream adaptors became a `memcpy` call. The cell now lives in a `SegmentEntry`, the entry as a `TransientSegment` holds it, and `Entry` is a key and a value again. A stored leaf still keeps its keys' hashes for every opening of it, a node sealed from ranked entries still opens with their hashes, and an edit's key hashed before it lands still brings its hash into the leaf. Trees are shaped byte for byte as before.

What this changes for you:

- `TransientSegment::entries`, `entries_mut`, `into_entries`, `into_parts` and `take_entries` hold `SegmentEntry`s. A `SegmentEntry` derefs to its `Entry`, `into_entry` takes the entry out, and `set_value` replaces the value and keeps the key's hash. `TransientSegment::new` takes `SegmentEntry`s, built `From<Entry>`; `upsert` takes either.
- `Entry::hashed` is gone: `SegmentEntry::hashed` and `SegmentEntry::key_hash` read the kept hash. `Entry::key_hash` computes the hash each time it is called, as in 0.3.0.
- `PersistentSegment::from_entries` and `PersistentNodeBody::segment_from_entries` take `Entry`s or `SegmentEntry`s.
- An `Entry` can be built with a struct literal again.

Why: a scan moves every entry in its range and never asks for a hash; the edit path asks for few. Measured on a cold reopen against 0.3.0 the cell cost `number-range-mixed` 6.0% more instructions and `number-range-wide` 3.4%.

### A revoked delegation's match is boxed in `Invalid::Revoked`

[#599](https://github.com/dialog-db/dialog-db/pull/599)

`Invalid::Revoked` carried the revoked delegation's CID and the matching
`RevocationMatch` (a second CID and its issuer) inline, which made every
result of `Invocation::check` and `Chain::check` at least 208 bytes. The
match is now behind a `Box`.

What this changes for you:

- `Invalid::Revoked { found, .. }` is a `Box<RevocationMatch>`. Reading
  its fields (`found.principal`, `found.revocation`) is unchanged; code
  that builds the variant wraps the match in `Box::new`, and code that
  needs the `RevocationMatch` itself takes `*found`.

Why: Rust 1.99's clippy flags the size as `result_large_err`, and every
verification paid to move it, on success as well as on refusal.

### A flush that fails leaves nothing in the held caches, and environments sharing them share branch writers

[#579](https://github.com/dialog-db/dialog-db/pull/579)

A seal keeps the nodes it produces in the node cache before they reach
the archive, and that cache outlives the handle. A commit, merge or pull
whose flush failed left those nodes held for the repository, so a later
read of them was answered from the cache and never fetched. They are now
forgotten when the flush fails. Separately, a session works through its
peer's archive and caches, so its handles of a branch and its peer's now
share one writer: the writers live in `HeldCaches` beside the caches.

What this changes for you:

- A failed flush no longer leaves the repository's scope holding blocks
  its archive never received.
- A peer and its sessions take turns moving a branch's head. `release`
  and `clear` leave writers alone.
- One `HeldCaches` is for one archive: environments over different
  storages must not share a set.
- `NodeCache::forget` and `Delta::keys` are new.

Why: a scope must hold only what its archive has, and every handle that
writes to one archive must take turns.

### A formula derived `#[formula(cached)]` is computed once per input

[#576](https://github.com/dialog-db/dialog-db/pull/576)

A formula says it wants caching where it is derived, and the engine
keeps its outputs by the formula and its input values in the
`FormulaCache` the environment holds, bounded at 4,096 applications and
evicting by SIEVE. A computation that fails is not remembered. The
revision formulas are marked cached, and the process-wide memo of
verified revision records they used is gone.

What this changes for you:

- `Scope` requires `Holds`: an environment a query runs through has to
  hold things, which a wrapper does by forwarding to its operator.
- `FormulaQuery::evaluate` takes the environment. `expand_with` expands
  through a given cache; `expand` still works without one.
- `Formula` gains `resolve_with` and `formula::emit`.
- `HeldCaches::formulas()` is the cache, and `clear()` clears it.
- An environment that holds nothing remembers nothing across
  evaluations.

Why: verification dominates projecting a record and the fixpoint
evaluator re-applies these formulas every round; any costly formula
needs the same, and each hand-written memo was another static nobody
owned.

### Branch writers and in-flight block reads belong to the environment

[#575](https://github.com/dialog-db/dialog-db/pull/575)

The writers of open branches and the in-flight block GETs of the S3 and
filesystem transports were process-wide statics: they outlived every
environment, and two environments in one process shared them whether
they meant to or not. A branch's writer is now held by the environment,
and each `S3` and `Fs` site owns its in-flight GETs, so readers join one
another's requests only through the same site.

What this changes for you:

- `S3` and `Fs` are no longer `Copy`, and are built with `default()`.
- `Holds` gains `held_or`, which `Holdings` answers under its lock, and
  `held_key::<T>(name)` names a key by its type. An environment that
  forwards `Holds` should forward `held_or` too, or two first opens at
  once may each make their own writer.
- Two environments in one process that hold nothing in common no longer
  share a writer or join each other's block reads. A race between them
  as one issuer is refused by a merging commit rather than minting an
  edition twice.

Why: none of the three registries had an owner, so none could be
scoped, bounded or released with the work it served.

### A branch's caches are held by the environment it is opened through

[#574](https://github.com/dialog-db/dialog-db/pull/574)

Tree nodes, spilled values, verified revision records, causal verdicts,
contexts, plans, rule sets, the live spine and the memo of trees
rewritten under the number band were made with each branch handle and
died with it, so a service that opened the branch per request reused
nothing. The environment now holds them as one `HeldCaches`, each at the
width it is sound to share: tree nodes under one byte budget for every
repository, each reading through its own scope; what is addressed by
content or version per repository; what is tagged by a head per branch.
Opening a branch again through the same environment finds them warm.

What this changes for you:

- `OpenBranch::perform` and `LoadBranch::perform` require the
  environment to implement `Holds`. Peers and sessions do. A bare
  `Volatile` holds nothing, so a branch opened on it directly starts
  cold every time, as before.
- Build a peer `.with(HeldCaches::with_budget(bytes))` to bound its node
  cache. `peer.caches()` gives `release(&repository)`, `clear()` and
  `bytes()`. A session shares its peer's caches unless given its own.
- Code that reopened a branch to get cold caches has to release them
  first: `HeldCaches::of(env).release(&repository)`.
- The process-wide root-manifest memo is gone.
- The per-repository caches accumulate until the repository is released
  or the environment dropped.

Why: whoever owns the environment decides how long its caches live, and
can bound or drop them; a cache nobody owns can be neither.

### The node cache is bounded by bytes and shared between scopes

[#573](https://github.com/dialog-db/dialog-db/pull/573)

`NodeCache` is its own type. It holds up to a budget of stored node
bytes (`NODE_CACHE_BUDGET`, 128 MiB, unless built with another), evicts
by SIEVE, allocates nothing until a node is kept, and serves a node
larger than it can keep without keeping it. A handle has a `Scope` and
is answered only with nodes its scope holds: `scoped` hands out a handle
on the same cache for another scope, and `release` forgets what a scope
held. A node two scopes hold is kept once.

What this changes for you:

- `NodeCache` is no longer an alias of `Cache`. Build it with
  `NodeCache::new()` or `NodeCache::with_budget(bytes)`.
- A cache that held 2,048 nodes of any size now holds 128 MiB of node
  bytes, whatever their count. What a node derives from its bytes
  (decoded keys, key hashes, its summary) is not charged, so resident
  memory can run to about twice the budget.
- `Cache<K, V>` is unchanged and still serves the count-bounded caches of
  small values.

Why: nodes differ in size by orders of magnitude, so a count bounded
nothing; and a cache that repositories share must never answer one with
a block only another holds.

### Measurement counters are compiled in by an `audit` feature

[#570](https://github.com/dialog-db/dialog-db/pull/570)

The search tree counted every hash its shaping paths asked for, and the
volatile archive looked each block up before storing it to count
duplicates, in every build. Both now exist only with the `audit` feature
of `dialog-search-tree`, which turns on `dialog-storage`'s.

What this changes for you:

- `dialog_search_tree::audit::report` and
  `dialog_storage::dup_audit::drain_sets` exist only with the `audit`
  feature. The public counter statics are gone.
- `Volatile` no longer reads a block before storing it unless the
  feature is on.

Why: measurement plumbing should cost nothing in a build that does not
measure.

### The hashes a tree is shaped by are kept by what owns the bytes, not in per-thread memos

[#569](https://github.com/dialog-db/dialog-db/pull/569), fixes
[#566](https://github.com/dialog-db/dialog-db/issues/566)

The boundary rules decide from the blake3 of a key or a separator, and
ask again on every regroup. Two thread-local memos answered them: every
thread that committed filled its own and kept it for the thread's life,
with no way to see, bound or release it. A full one held about 46 MiB at
257-byte keys, per thread. Now an entry in a segment keeps the hash of its key, a
separator its own, and a stored node the hashes of its keys and its
piece summary, each computed on first ask and dropped with its owner. A
node a persist seals is kept in the tree's node cache. Trees are shaped
byte for byte as before; nothing stored changes.

What this changes for you:

- The entries a `TransientSegment` holds keep their key's hash, so
  replace one whose key changes rather than assigning the key in place.
- `Link::separator` is a `Separator`, which derefs to `[u8]` and is
  built `From<Vec<u8>>`. `Link` no longer derives its rkyv form.
- `Distribution::rank`, `seam_rank` and `leaf_cut` take a `Hashed<'_>`:
  the bytes with wherever their hash is kept. `Hashed::from(&bytes)`
  wraps bytes with none.
- `TransientNode::persist` and `persist_mut` take the node cache the
  sealed nodes are kept in.
- A process that commits on many threads no longer grows a memo per
  thread.

Why: a memo with no owner cannot be bounded or released, and one per
thread multiplies whatever it holds by the size of the thread pool.

### Compatibility and migration

- Nothing stored or synced changes for the file store's lock; only the
  lock files beside its cells do. A lock file the previous release left
  behind holds a bare PID, which this release reads as a holder: one
  left by a writer that crashed is recovered like any other, and one
  whose writer is still running is held. Only a writer on the previous
  release that is still running excludes nothing: it and a writer on
  this release do not exclude each other while both write one store
  during an upgrade, since the older one deletes a lock file it cannot
  read as a PID as stale, and this release's is `pid token` (and for a
  cell whose name has an extension, the two releases lock different
  files). Stop writers on the previous release before starting ones on
  this release.
- A registry branch (`meta`) or host state branch an earlier release laid
  out is rewritten under the number band the first time this release
  writes it, as `Branch::migrate_storage` rewrites any branch: one pass
  over its entries, published as a revision that descends from the head.
  0.2.0 and earlier refuse the rewritten tree by name, as they refuse any
  migrated tree. An embedder runs nothing.
- Nothing stored or synced changes for the refusal of a rival head of
  one version (#705): nothing is rewritten on upgrade, and heads, trees
  and the wire format are as before, so an older release reads all this
  one writes. An older release still takes a rival head as seen, so a
  write it races with one of this release under the same key can still
  be dropped there; upgrade every replica that shares a key.
- Positions already stored keep their bytes and their order: nothing is
  rewritten, and both releases read every position the other writes. Only
  newly derived positions differ. An older replica and this one derive
  different positions for the same insert, so the same insert made on both
  no longer converges to one entry; each still lands between the
  neighbours it named.
- Nothing stored or synced changes for the node cache moving to the
  store: trees, nodes and their hashes are the same bytes, nothing is
  rewritten on upgrade, and an older release reads everything this one
  writes. Only how often a node is read from the archive changes.
- Nothing stored changes for the difference that prunes shared
  subtrees: no stored data is rewritten, trees are laid out as before,
  and an older release reads everything this one writes. Only how many
  blocks a comparison reads and reports changes.
- An older replica holds heads that carry their whole context inline,
  or none, and trees with no context region. Nothing is rewritten on
  upgrade: those heads verify under their own payload shapes and pull as
  before. The first head this release mints on top of one writes the
  whole map into its tree's region, once, in the same batch as its
  revision record.
- An older release cannot verify a head this release mints: its signed
  payload ends in a `0x03` marker and the head's own count, which the
  older release does not know, so its pull refuses the head as an
  invalid signature. Upgrade every replica that pulls from one running
  this release. Nothing an embedder runs is needed beyond that.
- A head minted by a build of this release from before heads carried
  their count ends in a lone `0x02` marker. No release or pre-release
  tag carries such a build (none contains #625's commit), so these heads
  exist only where an untagged build of `main` ran, and the `0x02` shape
  can be retired before the release. Until then it still verifies and
  pulls, nothing is rewritten, and a reader derives its count from its
  region.
  A commit on such a head of another origin reads the head's region for
  the count, as those builds did, and the head it mints carries one.
- `UcanAddress` encodes an optional `socket`, left out when absent, so an address without one keeps its bytes. An older replica reads an address that names a socket and drops the socket, reaching the peer over requests.
- Invocations now carry `iat`. A service from this release refuses a stale or replayed invocation (`AuthorizeError::Stale`, `AuthorizeError::Replayed`), and over HTTP still serves one without `iat`, so an older client keeps working against it; over a socket `iat` is required, and an older client never opens one.
- The socket carries text `ping` and `pong` messages beside its frames. A service's socket must answer `ping` with `pong`, or a client closes the connection every `Liveness::deadline`; no released service has a socket, so none predates this.
- A conflict's `412` now has a body, and `Rejection::Unavailable` may carry `retry_after`. An older client ignores both; this client reads an older service's bare `412` as a conflict that does not say what the cell holds.
- Nothing stored is rewritten.
- Nothing new is stored by the rewrite fix: a blob-index entry keeps the
  key and value it had, so the tree reads as the older release wrote it
  apart from the numbers the rewrite moves. A branch whose migration
  failed on such an entry wrote nothing, and migrates on upgrade.
- Nothing new is stored. A certificate a remote refuses as revoked is
  retracted with the ordinary delegation retract, the same facts and
  blob tombstone a `Delegations::retract` by hand writes, so an older
  release reads the branch as before. The `certificate` field is
  additive on the wire: an older access service answers `Revoked`
  without it, and a peer on this release reports that refusal as
  before, without retracting or retrying. An older peer reading this
  release's answer ignores the field.
- Nothing stored changes for a refusal's revocation either. The
  `revocation` field is additive on the wire: an older access service
  answers `Revoked` without it, and a peer on this release reads that
  refusal and retracts nothing. An older peer reading this release's
  answer ignores the field and retracts the named certificate on the
  service's word, as it did before.

## 0.3.0 (2026-10-13)

### Every number is keyed in one band, and a branch an earlier release wrote is migrated in one pass

[#593](https://github.com/dialog-db/dialog-db/pull/593),
[identity, storage and notation](./notes/identity-storage-notation.md#numbers-one-band-typed-views)

A tree's manifest now sets `value_encoding` to the number band: every
number is keyed in one band of the value index, in dialog-number's
decimal encoding, the encoding identity already used. `3`, `3.0` and
the natural `3` are one value in the index as they are in identity, and
a range over a numeric attribute is one scan rather than three. The
manifest field is critical, so a release before the band refuses a
migrated tree by name rather than misreading it.

A branch an earlier release wrote is read, never extended:
`Branch::migrate` rewrites its head's tree under the band
(`migrate_storage`) and then re-installs its rules (`upgrade_rules`),
one call for everything an earlier release stored. The rewrite is
deterministic, so two replicas that migrate the same head produce the
same tree, and a pull that meets a head an old client wrote rewrites
it in memory before merging, so the old client's writes are not lost.

What this changes for you:

- A commit on a branch whose head an earlier release laid out fails with
  `CommitError::NeedsMigration` and writes nothing. Run
  `Branch::migrate` (or `migrate_storage`) first; `Branch::needs_migration`
  says whether a branch is in that state, and `storage_encoding` which
  layout its head has.
- A number read back raw (an `Selector` select, a `Value` match)
  comes back as the narrowest type that holds it: a natural when it is
  whole and not negative, an integer when whole and negative, a float
  otherwise. Code matching `Value::UnsignedInt` on counts and timestamps
  still sees them; code matching `Value::Float(5.0)` on a stored `5.0`
  now sees `UnsignedInt(5)`. A typed read (a concept field, a derived
  struct) views the number as the type it declares, unchanged.
- An `Selector` range bound reads each number through the lens
  its type names before comparing, as a field declared with that type
  reads it: an integer bound sees `34.5` as `34`, a natural bound does not
  see `-3`, a float bound sees every number as it is, and
  `across_numbers()` compares every number as it is for any bound.
  Before, a bound admitted only numbers written with its own type; a
  natural bound `>= 20` now finds a stored `30.0`.
- An exact number, in a selector's `is(..)` or a query's constant, is the
  range of that one number read through the same lens: `is(4)` as an
  integer finds the stored `4`, `4.0` and `4.3`; `is(4.0)` as a float
  finds the number `4` alone. This holds on the cardinality-one election
  too, which compared the constant with the stored value by type and so
  missed `+41` against a stored natural `41`.
- A cardinality-one assertion of a value its cell already reads as,
  through the lens of the asserted value's type, is a no-op
  (`Value::reads_as`): asserting the integer `4` over a stored `4.3`
  writes nothing, since an integer reader observes `4` already; asserting
  `5` supersedes it.
- A float is the decimal it prints as, in memory as in the band:
  `Value::viewed_as` reads `1e30` through an integer lens as the natural
  `10^30`, not the float's binary value, and `Value::same_number` says
  two values are one number exactly when the band keys them as one, so
  `2^64` as a float is the natural `18446744073709552000` and not
  `2^64`. Before, the in-memory views and the stored identity disagreed
  past `2^53`.
- Rows a query derives are one row per number: two rules deriving the
  natural `3` and the float `3.0` for one relation yield one row, through
  a union and through a fixpoint alike, as two such facts are one fact in
  storage; an `all` pick tells values apart the same way
  (`Value::identity_key`, the band's encoding of a number). Before, the
  rows were keyed by type as well, and a `number:` reader saw both.
- A number constant finds its matches on every path: the cardinality-one
  lookup with the entity unbound compared the constant with the elected
  claim by type, and a variable bound to a stored `4.3` refused the
  constant `4` that arrived after it; both now read through the lens
  (`Value::reads_as`), in either order.
- A concept write (`ConceptDescriptor::edit`, the derive's builders)
  writes each field under the field's pick, as an attribute statement
  spelling that pick does: a `last` field's write succeeds the claim its
  cell holds, and is the no-op above when the cell already reads as the
  written value. `Attribution` carries the field's `pick` in place of its
  `cardinality`. Before, every concept write was an `all` write, so a
  cardinality-one field accumulated a claim per write; reads elected the
  newest, so they read right while the cell grew.
- The band and the identity carry a number of any size (dialog-number
  keys any decimal), but `Value` does not yet: it holds `u128`, `i128`
  and `f64`, so no wider number enters, and a stored number wider than
  `u128` reads back as the nearest float. A `Value` variant holding a
  `dialog_number::Number`, with the fixed-width types as views over it,
  is planned for the next cycle; it changes no key and no identity, so
  nothing stored now will need rewriting for it.
- `ValueDataType::holds` reads the same for every number type: a type
  holds a number its view reads unchanged, so `float:` holds the natural
  `3` and `natural:` the float `3.0`, as `float:64` and `natural:8`
  already did; `natural:` still refuses `2.5` and `-1`. Before, an
  unsized type held values of its own type only.
- `tree::rekey::rekey_tree` and `rekey` rewrite a tree or a key between
  encodings; `Branch::rekey_storage(0)` lays a branch out the earlier
  way, for tests of the migration.
- A pull that merges a head an earlier release wrote rewrites it in
  memory first, so both sides share one encoding and the old client's
  writes merge in. A pull that fast-forwards adopts such a head as it is,
  reading nothing, and the branch then needs migrating like any other.

Why: identity and storage should agree on what a number is, a numeric
range should be one scan, and the move should happen once, with the
rule and identity upgrades, rather than as a second migration later.

### A selection reads a bare constant as the type its field declares

[#593](https://github.com/dialog-db/dialog-db/pull/593)

`select(ConceptQuery)` now conforms each constant to the type its field
declares, as compiling a rule already did for a premise's constants: a
bare text `"home:"` under a `text:` field is the text, not an entity,
and a bare `5` under `integer:` is a signed integer. A constant `this`
is an entity.

What this changes for you:

- A query whose constant was written bare in JSON matches the claims
  the field holds. Before, `"url": "home:"` under a `text:` field read
  as the entity `home:` and matched nothing.
- Every evaluation of a `ConceptQuery` conforms its constants, through
  `select`, a plan's concept premise, or the query's own `evaluate`.
  Before, only `select` did, and a plan built by an embedder read `+41`
  under a `natural:` field as a signed integer that matched nothing.
- A constant in a field with no declared type still reads as the type
  its spelling suggests.
- A bare text constant shaped like a URL (`https://example.com`) is
  still read as an entity first, and comes back as the URL's normalized
  text (`https://example.com/`). Write such a constant tagged,
  `{"text:": "https://example.com"}`, until the reader takes every bare
  string as text.

Why: a constant written bare has no type of its own; the slot it fills
does, and reading it any other way makes a query miss what it names.

### Rule bodies store the canonical spelling

[#593](https://github.com/dialog-db/dialog-db/pull/593),
[identity, storage and notation](./notes/identity-storage-notation.md#body-format-3)

A rule's `dialog.rule/source` body is now written in format 3: the
rule's canonical spelling, the one its identity hashes, in the dag-cbor
envelope earlier formats used. The body holds exactly what the identity
holds, so every spelling of one rule stores the same bytes, and a
rule's body is found by encoding the rule.

What this changes for you:

- `DeductiveRule::decode` and `InductiveRule::decode` of a format 3
  body give the rule in its canonical spelling: locals and head fields
  named `~0`, `~1`, …, a premise's fields `#0`, `#1`, …, premises
  sorted, no descriptions. A query still binds the head by its own
  concept's field names. The names and descriptions an author wrote
  are not stored.
- Installing another spelling of an installed rule stores no second
  body, and retracting either spelling removes the rule's body.
  Before, two spellings stored two bodies under one entity, and
  retracting one left the other.
- A rule with a constant no body can carry is refused when it compiles
  with `TypeError::UnencodableConstant`, naming the constant: a NaN or
  infinite float, a natural above `u64::MAX` or an integer outside
  `i64`. Before, such a rule compiled and panicked when stored.
- `Branch::upgrade_rules()` also rewrites every body of an earlier
  format into format 3, and reports those already under their identity
  in `RulesUpgraded::rewritten`.

Why: a stored rule should be one record that is a function of the
rule, so equal rules store equal bytes and a retraction finds what an
install wrote. The authored spelling is display data, and storing it
beside every rule measured at 35% to 75% more instructions per
install; it waits on a cheaper form.

### NaN is not a value

[#593](https://github.com/dialog-db/dialog-db/pull/593),
[identity, storage and notation](./notes/identity-storage-notation.md#decided)

A NaN float is refused wherever a value enters dialog, rather than
stored as a number that is not equal to itself. Infinities stay
values.

What this changes for you:

- Deserializing a `Value` from a NaN fails with "NaN is not a value",
  bare or tagged (`{"float:": NaN}` in dag-cbor), as does parsing the
  string `float:NaN` into a `Value`. No type `holds` a NaN, so a typed
  write refuses it, and a commit that would write one by a raw assertion
  fails with `CommitError::Fact(InvalidValue("NaN is not a value"))`
  before anything lands.
- `float/parse` of `NaN` is no row.
- A float formula whose result would be NaN (`0.0 / 0.0`,
  `inf - inf`) yields no row, as integer division by zero already did.
- A rule constant of NaN is refused when the rule compiles (see above).

Why: a database value needs an equality it can join and retract by.
The absence of a claim already means "no number"; a value that exists
only to say so, and that IEEE says is unequal to itself, had to be
special-cased in equality, in the `float:32` view and in the number
encoding to behave at all.

### Attributes can declare `number:` and fixed-width number types

[#593](https://github.com/dialog-db/dialog-db/pull/593),
[identity, storage and notation](./notes/identity-storage-notation.md#number-types)

An attribute may declare `as: number:`, which holds every number, or a
fixed-width number type: `natural:8` to `natural:128`, `integer:8` to
`integer:128`, `float:32` and `float:64`, one for each Rust number.
`natural:`, `integer:` and `float:` stay as they were, without a width.
A fixed-width type is a view over the stored number. On read, it coerces
where it only loses precision and leaves out what it cannot hold:
through `natural:8`, a stored `9.75` reads as `9`, and `300` and `-1`
are not rows. A write refuses a value the type cannot hold. Values are
still stored as naturals, integers and floats, as before.

What this changes for you:

- `#[derive(Attribute)]` on a fixed-width Rust number declares its
  sized type: `struct Level(u8)` declares `natural:8`, and `f32`
  declares `float:32`. The identities of these attributes, and of the
  concepts and rules that use them, differ from those declaring
  `natural:`, `integer:` or `float:`. `usize` still declares `natural:`,
  because it has no width common to every target.
- `Typed::DECLARED` gives the type an attribute over a Rust type
  declares. `TypeDescriptor::TYPE`, and the kind of a `Term<u8>`, are
  unchanged.
- `ValueDataType` gains `Number`, `U8` to `U128`, `I8` to `I128`, `F32`
  and `F64`. No stored value has these types: they type attributes and
  query slots. `ValueDataType::holds(&value)` says whether a type admits
  a value, and `Value::viewed_as(kind)` reads a value through one.
- The query type system gains `Refinement::views`, sent as `"views"`
  on the wire.
- A view reads the same on every target: rounding to `f32` is pinned
  bit for bit on native and WebAssembly.

Why: a Rust field of `u8` cannot hold `300`, and an app should be able
to say so in the schema rather than fail on read. `number:` gives an
attribute that holds numbers of every type, which JSON already writes
as naturals, integers and floats.

### Rules are identified by merkle references

[#593](https://github.com/dialog-db/dialog-db/pull/593),
[identity, storage and notation](./notes/identity-storage-notation.md#plan)

A rule's identity is now the merkle reference of its canonical
spelling under `rule:`, not the BLAKE3 hash of its dag-cbor. The head
is its concept by reference with each field bound to its canonical
variable; `when` and `unless` are sets of premises; a concept premise
is its concept by reference with each binding keyed by the field it
binds (attribute and options), not by a field name; other premises
and reduce clauses are their wire form read as a merkle structure,
with constants identified by value.

What this changes for you:

- Every rule identity differs from 0.2.0's and from 0.3.0-rc.1's.
  `Branch::upgrade_rules()` re-installs stored rules under the new
  identities.
- An attribute's description no longer changes the identity of a rule
  that uses it, as it did when rules embedded their concepts' wire
  form.
- A rule's numeric constants are identified by value: a rule with the
  constant `5` written as a natural, an integer or a float is one
  rule.

Why: a rule's identity should depend on what it means, and the
concepts it uses should enter by reference, so a rule is the same
whether they are embedded or linked.

### Attributes and concepts are identified by merkle references

[#593](https://github.com/dialog-db/dialog-db/pull/593),
[identity, storage and notation](./notes/identity-storage-notation.md#identity-merkle-reference-v2),
[merkle-reference v2](./rust/merkle-reference/spec.md)

An attribute's and a concept's identity is now a merkle reference
(`merkle-reference`, a new crate in this workspace), not the BLAKE3
hash of their dag-cbor. Types are named by URI; the crate defines only
the shapes of composites (`list:`, `map:`, `set:`), and dialog names
its own scalar types (`text:`, `boolean:`, `number:`, `entity:`,
`symbol:`, `record:`). A definition is hashed as a map from field
names under its own type (`the:`, `concept:`), and a concept hashes its
attributes' and its conformance targets' references, so it is the same
whether they are embedded or linked. The entities keep their shape,
`the:<base58>` and `concept:<base58>`, with other digits.

What this changes for you:

- Every attribute and concept identity differs from 0.2.0's and from
  0.3.0-rc.1's. Rule identities change too (see above).
- `AttributeDescriptor::hash()` and `ConceptDescriptor::hash()` are
  `reference()`, returning a `merkle_reference::Reference`.
  `to_cbor_bytes()` is gone from both. `AttributeDescriptor::parse_uri`
  returns a `Reference`.
- `Value::reference()` gives a value's identity. Every number has one
  `number:` type and is identified by its value alone, in the encoding
  of the new `dialog-number` crate (SQLite4's decimal key encoding): a
  natural `5`, an integer `5` and a float `5.0` are one value, a float
  is the decimal it prints as (`1e23` is 10²³), and `-0.0` is `0`. An
  attribute's `as:` list hashes values this way.
  The value index still keeps naturals, integers and floats apart, so
  until it moves to one band, two attributes that differ only by
  listing `5` or `5.0` share an identity but read different claims.
- `dialog_corpus::identity` and `dialog_query::identity` hold the
  types dialog hashes under.

Why: identity should be a function of what a definition means, cheap
to compute, and independent of where its parts are stored. This is the
first step of moving every identity to merkle references in one
migration.

### Constants name their type by an entity

[notation](./notes/notation.md#constants)

A value in a binary encoding is written as `{"<type entity>": payload}`:
`{"text:": "foo:"}`, `{"entity:": "foo:"}`, `{"integer:": 5}`.

What this changes for you:

- Rule bodies and identities: text, an entity and a symbol of the same
  spelling, or a natural and a signed integer of the same number, are
  different constants. A committed rule matching text shaped like a URI
  derives again.
- Rule bodies are format 2. Formats 0 and 1 are still read, and a
  constant in a field with a declared type takes that type.
- `Changes` batches keep each value's type through dag-cbor. Integers
  used to come back as floats.
- JSON writes a value bare where the bare form reads back as the same
  value, and tagged otherwise. It reads both forms.
- `Value::untagged()` gives the bare form, for encodings that must keep
  an earlier spelling. `Value::conform(kind)` converts a value to a
  type that reads it.

Why: an encoding that leaves out a constant's type makes the meaning
depend on how its spelling looks, and lets two different rules share
one identity.

### Picks are named by entities

[glossary](./notes/glossary.md#pick)

A pick is named by an entity, as a type is: `last:`, `all:`, `top:`,
`max:`, `min:`.

What this changes for you:

- Descriptors write `"pick": "all:"`, and the 0.2.0 spelling `"all"`
  is still read. Batches serialize `Pick` the same way.
- Attribute identities hash the entity, so every attribute, concept
  and rule identity differs from 0.2.0's.
- `Pick::uri()` returns the entity. `name()` and `Display` are
  unchanged.
- The derive takes `#[pick(last|all|max|min)]`. `#[cardinality(..)]` no
  longer compiles, and the error names its replacement.

Why: a notation that resolves every bare word needs `pick: all` to name
something. Doing this before anything ships on 0.2.0 means identities
change only once.

### Compatibility and migration

- From pre-0.2: unchanged, `Branch::upgrade_rules()` lands on this
  release's identities.
- From 0.2.0 (nothing shipped on it): `upgrade_rules()` re-installs its
  rules but does not move its transient markers.
- 0.2.0 cannot read descriptors this release writes. Stored claims are
  not rewritten.
- Rule bodies from 0.2.0 or earlier wrote constants bare. On upgrade,
  each constant takes its field's declared type. A constant in an
  untyped field keeps the type its spelling suggests. Text shaped like
  a URL may come back with its URL normalization (`https://a` becomes
  `https://a/`).
- Every rule with a constant, and every attribute with an `as:` list,
  has a new identity. `upgrade_rules()` re-installs those rules.
- Every attribute and concept has a new identity, from 0.2.0 and from
  0.3.0-rc.1 alike. Nothing stored is rewritten: definitions recorded
  under their old entities (tonk's `db.attribute/*` and concept facts)
  need re-recording under the new ones, as tonk's `upgrade_definitions`
  does for pre-0.2 replicas.
- An attribute derived over a fixed-width Rust number (`u8` to `u128`,
  `i8` to `i128`, `f32`, `f64`) has a new identity, as do the concepts
  and rules that use it. Its stored claims are not rewritten, but they
  read differently: a stored number of another type now reads through
  the view (a float `9.75` under a `u8` field reads as `9`, where it was
  no row), and a value the Rust type cannot hold is left out, where it
  failed the read. 0.2.0 cannot read the sized types.
- Values in tonk's dag-cbor and IPLD conversions come out tagged. Use
  `Value::untagged()` where an identity minted from values has to stay
  as it was.
- Rule bodies are written in format 3, the canonical spelling. Bodies
  of formats 0 to 2 are still read, and `Branch::upgrade_rules()`
  rewrites them in the same pass that re-keys rules; until it runs, a
  body an earlier release wrote is read as before and a retraction of
  the rule it holds leaves it behind. 0.2.0 refuses format 3 bodies by
  name.
- A stored NaN from an earlier release is not rewritten. It reads as it
  did; nothing new can be written beside it.
- Every tree an earlier release wrote keys each number type in its own
  band. It is read as before, and `Branch::migrate` (or
  `migrate_storage`) rewrites it under the one band, facts and history
  alike, as a new revision; until then a commit on it fails with
  `NeedsMigration`. A pull that merges rewrites a legacy head in memory;
  one that fast-forwards adopts it as it is. 0.2.0 and earlier refuse a migrated
  tree: its manifest carries the critical field `value_encoding`
  (`0x05`), which they do not know. An embedder runs `Branch::migrate`
  once per branch when it opens it; it rewrites the whole tree, so the
  cost is one pass over the branch's entries.

## 0.2.0 (2026-10-09)

### Relations, types and picks have one name each

[#592](https://github.com/dialog-db/dialog-db/pull/592),
[glossary](./notes/glossary.md)

The words the code, the notation and the notes use are now the same. A
**relation** is the named set of claims `the` denotes. An **attribute**
is a relation qualified by a value type and a pick. A **pick** is which
of an entity's claims a read returns. A **type** is named by an entity,
`text:` rather than `Text`. Stored rule bodies name the format they are
written in.

What this changes for you:

- `dialog_corpus::Attribute` is `dialog_corpus::Relation`.
  `DialogCorpusError::InvalidAttribute` and `ReservedAttribute` are
  `InvalidRelation` and `ReservedRelation`, and `ATTRIBUTE_LENGTH` is
  `RELATION_LENGTH`.
- In `dialog_query`, the validated relation name the `the!` macro
  builds is `Relation` (it was `The`), and what an attribute's `the`
  holds, one relation or a keyed collection, is the enum `The`
  (`The::Relation(..)`, `The::Collection { .. }`; it was `Relation`,
  with an `Attribute` variant). `dialog_query::ArtifactsAttribute` is
  `ArtifactsRelation`, and `Reach::Attribute` is `Reach::Relation`.
- One type, `dialog_corpus::Pick` (`Last`, `All`, `Top(..)`, `Max`,
  `Min`), replaces both `dialog_corpus::Policy` and
  `dialog_query::Select`. `AttributeDescriptor::select()` and
  `with_select(..)` are `pick()` and `with_pick(..)`;
  `without_select()` and `select_error()` are `without_pick()` and
  `pick_error()`. `TypeError::SelectPolicy` is `TypeError::UnfitPick`
  and `CommitError::Policy` is `CommitError::Succession`.
- A descriptor writes `pick:` where it wrote `select:`. `select:` is
  still read.
- A value type is written as its entity: `text:`, `integer:`,
  `natural:`, `float:`, `boolean:`, `bytes:`, `entity:`, `symbol:`,
  `record:`. `Text`, `SignedInteger`, `UnsignedInteger` and the other
  earlier names are still read and never written. `ValueDataType::uri`,
  `legacy_name` and `named` convert between them. Its `Display` is
  unchanged.
- A stored rule body is `{ format: 1, rule: <descriptor> }`.
  `dialog_query::rule::body::FORMAT` is the format this release writes.
  A bare body reads as format 0, and a body in a later format is
  refused with an error that names its format.

Why: three names (attribute, `The`, `Relation`) were used for the set
of claims `the` names, and "attribute" also meant the typed, picked
read of it, so the code could not say which one it meant. Types spelled
as strings were the one identifier in a descriptor that was not an
entity. A stored rule body had no way to say what shape it was in, so a
later release could only guess.

### Writes succeed the claim the pick elects

[#583](https://github.com/dialog-db/dialog-db/pull/583)

A write through an attribute read under `last`, `max`, `min` or `top`
no longer replaces its cell. It succeeds one claim: the one a read under
the same pick returns. The tree elects that claim among the cell's
stored claims in the same descent that writes the value, retracts it,
and records the new claim with the elected claim's versions as its
cause, as a replacement did. Every other claim in the cell stays. Where
a rule derives the relation, the transactor settles the write first
against the derived candidates the tree cannot see, through the
commit's own view. A write under `all` appends, as before.

The guarantee this gives is transactional. A transaction is a commit
that has not been flushed: querying it returns what querying the
committed result would, every write on top is squashed into that one
commit, and an assertion succeeds whatever a reader at that point
would have observed. `all` is the one pick that asserts without
succeeding anything.

What this changes for you:

- A cardinality-one write used to retract every prior claim of its
  cell (the former `Instruction::Replace`). It now retracts the one a `last` read
  would have returned. An older concurrent claim that lost the
  election stays live. No `last` read can tell the difference; an
  `all` read over the same relation can, and will now see it.
- If the read elects a candidate a rule derives, nothing is retracted:
  a derived candidate is not a claim. The write lands beside it and
  competes under the pick.
- Writing a value a read under the pick already returns writes
  nothing: the revision's tree does not move. Writing a value the cell
  holds as a claim the read does not return succeeds the claim it does
  return, and folds the commit's version into the held claim, so the
  written value stands past the claim it succeeded and a read returns
  it. Under `last` the write is the newest fact of the cell, as a
  last-writer-wins write is.
- Every write carries its pick. `Change::Assert(Value, Pick)` and
  `Instruction::Assert(Fact, Pick)` are the one write form, beside
  `Retract`; `Change::Replace`, `Instruction::Replace`, `Change::Succeed`
  and `Instruction::Succeed` are gone. `dialog_corpus::Pick` is the
  pick an attribute is read under (`Last`, `All`, `Top(..)`, `Max`,
  `Min`); `Update::associate` takes it as its fourth argument, and
  `associate_unique` and `succeed` are gone with the variants they
  wrote. A write under `All` appends; any other pick succeeds the
  claim a read under it returns. A `Changes` batch serializes each
  assertion with its pick, a shape older readers do not know. Batches
  are not stored or sent between replicas today, so this bites only
  code that encodes a batch itself.
- The reset `Replace` performed, retracting every claim of the cell
  whatever a reader observed, has no spelling any more. A caller that
  wants it retracts what it observed under `all` and asserts.
- `Branch::commit` and `Snapshot::commit`, which took a stream of
  instructions, are no longer public: they ran no induction and saw no
  derived candidate, so a write through them could land a value
  without succeeding what a reader observed. Every write goes through
  a transaction. A caller holding instructions collects them into a
  batch (`Changes` implements `FromIterator<Instruction>`) and
  integrates it: `branch.transaction().integrate(changes).commit()
  .publish()`; an empty commit is `branch.transaction().commit()
  .allow_empty().publish()`.
- What a write observes is the line and the writes before it in its
  own transaction, in order. A cell's writes are replayed in that order
  at commit: a write under `all` after a write under `last` stands
  beside it, and a write under `max` after an `all` write succeeds the
  staged claim it elects. An inductive rule's head observes the round
  view it fired on.
- A transaction reads what its commit will leave. Reads and the commit
  share one settlement: the log is settled in order against the line
  and the writes before each one, the first read settles what is
  logged so far, a later read or the commit settles only the writes
  logged since, and the result is kept while the lines read stay the
  same. So the claim a write succeeds is already gone from
  `transaction.query()`, and what a read showed is what lands.
  Two `last` writes of one cell in one transaction leave the later one
  alone, never both and never a hash-decided one, and a staged claim a
  later write retires or retracts leaves no tombstone: it never
  reached the line.
  A staged write stands at the edition the commit will mint, equal to
  every other write of the transaction, as the claims of one commit
  are; what order the transaction wrote them in is settlement's
  business alone, never a reader's.
- One departure remains: commit-time induction runs at commit, so what
  an inductive rule would derive from the transaction's writes is not
  in `transaction.query()` yet. That was true before this change.
- The session overlay is the newest facts. An overlay row stands
  past the edition the next commit mints, above every committed claim
  and every staged write, so a `last` read returns it over a committed
  claim of the same cell (it used to lose to any committed claim, and
  could only shadow one by retracting it first), and `max`, `min` and
  `top` rank it with the rest. A commit never takes an overlay row
  back: a succession the read resolves to an overlay row retires
  nothing and stands beside it, as beside a candidate a rule derives,
  and a transaction reads the overlay above its own writes. A
  transaction that retracts an overlay row takes it off the overlay
  when the commit publishes, so the row stays gone after the commit as
  it was in the transaction's reads. A cell the overlay holds is
  settled by the transactor, not the tree.
- Concurrent `last` writes settle by commit. Candidates of equal
  edition order by version hash before value, in the tree, the
  transactor and every read alike, so when two replicas' commits meet,
  one commit's writes win every cell they share, never some cells each.

Why: `Replace` encoded one pick, last-writer-wins, in the write path,
while reads had grown four. A write is a claim that succeeds what the
attribute currently stands for, and what it stands for is the pick's
to say. Making the write follow the read is what lets a relation be
read one way and written another: declare two attributes over it.

### A derived value stands by the fact that bound it

[#583](https://github.com/dialog-db/dialog-db/pull/583)

Under `last`, a value a rule derives competes with stored claims by
standing. Its standing is now that of the fact that bound its value,
carried across every concept boundary with the value. It used to be
the newest fact the rule's body touched, so an unrelated input landing
could make a derived value look fresher than the stored claim it was
competing with. A value a formula computes cites no fact of its own
and keeps the old behaviour.

A recursive relation's values stand the same way. Each row of the
fixpoint stands as the newest of its derivations, carried from row to
row as the fixpoint runs; a row derived again from a newer fact
re-enters the next round, so what it derives stands as new. A
subscription that maintains the fixpoint across polls keeps the
standings too: a deletion re-derives a suspect row at the newest
derivation that survives it.

### `unless`, optional premises and elections are stratified; a rule closing a cycle through one is quarantined

[#583](https://github.com/dialog-db/dialog-db/pull/583), detail in
[`notes/attribute-heads.md`](./notes/attribute-heads.md).

A deductive rule admits `unless` and optional premises. A read under a
ranked pick (`top`, a relation chain, `max`, `min`) is treated the
same way: it returns a candidate *and nothing better*, which negates
the better candidates, so a ranked fallback is an absence test however
it is spelled. A read under `last` is too outside a cycle; inside one
it reads every candidate and elects at the cycle's exit (see below). Outside a recursive component all of these are stratified:
the premise reads a relation derived in full before the rule runs, and
rules can derive, decide and derive again from the decision.

Inside a component, such a premise would read a relation the cycle is
still deriving, which has no stratified meaning. Merging rule sets that
are each fine can close such a cycle, so the program is never refused.
Instead the program analysis *quarantines* one rule of the cycle, and
evaluation leaves it out:

- It sets aside the rule of the cycle installed last. Every read was
  well defined before that rule arrived, so setting it aside keeps
  them as they were. A committed rule is ordered by the commit that
  indexed it (edition, then version hash, as a `last` election orders
  claims); a rule not yet committed (a session's, a transaction's, a
  query's own) is newer than every commit. A `RuleRegistry` orders
  rules by registration.
- Among rules installed together, it takes the cycle's plainest
  absence test (an `unless` or an optional read first, then a ranked
  election) and sets aside the rule inside the cycle that
  derives what that test reads; when the test's own rule derives what
  it tests, that rule.
- Then the greatest rule identity.

The order comes from the commits, which every replica sees the same,
so replicas holding the same history quarantine the same rule, however
the rules reached them. A quarantine lifts by itself once a rule of
the cycle is retracted. A plain recursion under `all`, such as an
ancestor closure, is positive and unaffected.

What this changes for you:

- A query reads the rules a branch sets aside as
  `dialog.rule/quarantined`: one row per rule, of the rule's identity,
  valued with the concept it concludes. It is never stored; the branch
  answers it from the rules its layers hold (committed, session,
  staged and the query's own), so it changes as rules are installed
  and retracted. Facts written under the attribute are not read.
- `ProgramAnalysis::quarantined()` lists the rules set aside, each with
  the concept it concludes and the cycle it closed.
  `ConceptRules::without` is how a bundle leaves them out, and
  `ConceptRules::install_at` installs a rule with when it was
  installed (`Installed`).
- A recursive rule may read its own relation under `last`: inside the
  cycle the read sees every candidate the fixpoint derives, and its
  readers elect the newest once the cycle is derived in full. A
  notebook positioning a run of inserted blocks from each block's
  successor relies on this. A read under a ranked pick (`top`, a
  relation chain, `max`, `min`) inside its own cycle is an absence
  test and is quarantined: a default chain is "this, else the
  default", which has no stratified meaning while "this" is still
  being derived. Inheritance down a hierarchy through a ranked choice
  (a node's own value, else its parent's) is the case this rules out;
  lattice-valued recursion could admit it later.
- `EvaluationError::NegationThroughRecursion` is gone, and the cycle
  pick that replaced it on this branch is gone too.
  `ProgramAnalysis::absences()` now lists only what a cycle with no
  rule to set aside still holds.
- `TypeError::NegationInOpenRule` is gone. It existed on this branch
  only.
- `reduce` in a deductive rule is still refused
  (`TypeError::ReduceInOpenRule`). A fold has no reading over a set
  that is still growing. Put the fold in a query, a subscription or an
  inductive rule.

Why: rules are installed as facts and merged from several replicas, so
whatever set arrives has to be evaluable and mean one thing everywhere.
Refusing negation outright threw away every stratified negation to
prevent the unstratified ones; reading a negation inside a cycle as
holding (the cycle policy) answered, but answered wrongly, ignoring
even stored facts the negation was written against. Quarantine keeps
every query answering and every answer a stratified one, and reports
what it set aside.

What is guaranteed: every program evaluates; evaluation is
deterministic, and replicas with the same history agree; what a query returns
is the stratified answer of the program minus the quarantined rules.
What is not: that a rule's derived set only grows as rules land. A
negation can lose derivations when a rule starts deriving what it
tests; that is what negation means.

### Picks choose members; aggregators are gone from `pick`

[#583](https://github.com/dialog-db/dialog-db/pull/583)

`pick` is one of `last`, `all`, `top`, `max`, `min`. Each returns
members of the candidate set, which is what lets a rule inside a cycle
read the set and a reader outside read the choice without disagreeing
about what the relation holds. `sum`, `count`, `count-distinct` and
`avg` are not picks and have been removed, with the carrier
distinction (`PolicyInOpenRule`) that existed to fence them. They were
introduced on this branch and never released. Use `reduce` in a query,
subscription or inductive rule for folds.

Other changes to picks on the same branch, for a reader who did not
follow it:

- An attribute is a relation (what `the` names) read under a type and
  a pick. Two picks over one relation are two attributes, with
  distinct identities. A field is a concept slot holding an attribute,
  and can be optional. These are the words the code and the notes use.
- Cardinality is derived from the pick: `all` is many, every other
  pick is one. `cardinality: one` and `cardinality: many` are read as
  the older spellings of `last` and `all`, and never written. Tonk's
  notation emits `pick: all` where it said `many` and nothing where
  it said `one`.
- A list is a ranked choice. `as: [a, b]` ranks values, `the: [x, y]`
  ranks relations, best first; either implies `top`. With the entity
  bound, a `top` over listed relations stops at the first relation
  that offers a candidate. Tonk's `among:` is gone; write the list
  under `as:`.
- A rule body naming a derived relation through a raw attribute
  premise (Rust API only; the notation always writes concept premises)
  now reads the derived candidates as well as the stored facts,
  negated and optional premises included.

### Rules derive attributes; concepts select them

[#580](https://github.com/dialog-db/dialog-db/pull/580), detail in
[`notes/attribute-heads.md`](./notes/attribute-heads.md).

A deductive rule's head is a set of attribute triples, and a concept
head is sugar for one triple per field. A rule contributes to the
relation each attribute names, and any concept reading that relation
sees the derived values beside the stored ones. Before this, a rule
deriving `Employee { name, role }` was visible only to a query for
`Employee`; a query for `Named { name }` did not see the name.

What this changes for you:

- A subset concept now sees derivations. If a concept's result set
  grew after upgrading, this is why.
- Installing a rule writes `dialog.rule/derives` facts, one per head
  attribute, beside `source`, `conclusion` and `reads`. Discovery
  reads `derives`; `conclusion` is kept for tooling and for rules
  installed before the index existed, which keep resolving.
- A rule's identity is the hash of its canonical spelling, not of the
  bytes you wrote: variables are renamed by structure and premises are
  ordered. The field names a premise binds a concept's fields under
  are renamed by structure too, so two premises reading the same
  attributes under different field names are one premise. Two authors
  writing one rule under different names install one rule. A body
  stored under any other entity, the older byte-hash identity
  included, is inert on every read and at commit until
  `Branch::upgrade_rules` re-installs it (see below).
- Every rule has an identity, including one a program registers with a
  `RuleRegistry`: a rule whose premises cannot be spelled canonically
  (a raw `AttributeQuery` scan) is refused
  (`EvaluationError::RuleWithoutIdentity`). Write the premise as a
  concept or attribute read, as an installed rule would.
- The dependency graph, the fixpoint and the registry key an attribute
  concept by its relation, so every read of a relation, under any type
  or pick, meets the rules deriving it.

Why: whatever is true of an asserted fact must be true of a derived
one. Asserting `Employee` writes two attribute facts and nothing else;
deriving it must land in the same place.

### Compatibility and migration

What a replica holds from the release before this branch, and what
happens to it.

- Types are hashed as entities, so the attribute, concept and rule
  identities this release computes differ from the earlier release's
  for every typed attribute, beyond the change picks made.
  `Branch::upgrade_rules()` re-installs every rule under its identity
  and moves the transient markers, as below; `dialog_query::migration`
  still computes the earlier identities from the earlier type names.
  Nothing is rewritten until the upgrade runs.
- The earlier release cannot read a descriptor this one writes: it
  knows `Text`, not `text:`, and it does not know the rule body
  envelope. A body stored by the earlier release, bare and with the
  earlier type names, is read by this one.
- Stored claims are unchanged: a claim is its attribute, entity,
  value and cause, with the versions that carry it. A cell the older
  release wrote through a cardinality-one replacement holds one claim,
  and a `last` read returns it, as before. Nothing is rewritten.
- Stored rules decode. A rule is stored as the dag-cbor of its
  descriptor, and the older descriptor spells `cardinality: one` or
  `many` and a single relation under `the`; both read as `last` and
  `all` over that relation. Re-encoded, a rule never writes the older
  spelling back.
- Rules installed by the older release are inert until upgraded. Such
  a rule sits under the hash of its stored bytes, with its conclusion
  and its body but no `derives` fact. No read looks for it there, so
  no read pays for rules that may not exist. `Branch::upgrade_rules()
  .perform(env)` reads the branch's rule bodies, retracts the facts of
  every rule stored under an entity that is not its identity, and
  installs it again under its identity, in one commit. It is
  idempotent, and two replicas upgrading concurrently converge, since
  a rule's identity is a function of the rule. It needs the branch's
  `dialog.rule/` range, not a full replica. A replica still on the
  older release can write such rules again and sync brings them in;
  they stay inert until the upgrade runs again. When to run it, once
  or after every pull, is the embedder's decision.
- Every attribute and concept identity changes: an attribute's
  identity hashes the relations it ranks, its pick and its ranked
  values beside its domain, name and type, so two reads of one
  relation under different picks are two attributes. The upgrade
  moves the `dialog.concept/transient` markers keyed by the older
  identities, for the concepts the branch's rules conclude.
  `dialog_query::migration` reproduces the older identities, for an
  application that keyed facts of its own by them.
- Library YAML in the older spelling parses: `cardinality:` is read as
  `pick: all` for `many` and the default `last` for `one`, and a
  `pick:` beside it wins. tonk's standard libraries carry a seed
  version that is the hash of their text, so a worker on this release
  sees the mismatch on first start, retracts the installed library's
  facts by the provenance it recorded, and installs the new one.
- The older release cannot read what this one writes. A rule written
  here may list relations or values under `the` or `as`, which the
  older descriptor refuses, and carries `pick`, which the older
  descriptor ignores, reading a `max` as `last`. A batch of changes
  serializes each assertion with its pick. Upgrade every replica of
  a repository together, or upgrade readers before writers: a replica
  on the older release pulls such a branch, but a read that meets a
  rule it cannot decode fails with the decoding error.
- A descriptor's JSON no longer spells `cardinality`. It writes
  `pick` where the pick says more than the lists imply (a ranked
  `the` or `as` list reads as `top`, a plain attribute as `last`), so
  a plain `last` field carries neither key. A program that told a
  one-valued field apart by `cardinality: one` reads `pick` instead:
  a field is one-valued unless it says `pick: all`. tonk's template
  planner did this; a reader rebuilding a descriptor from stored facts
  has to keep the pick and the ranked list beside the cardinality,
  or a `top` field comes back as `last`.
- Programs the older release refused run. `unless` and optional
  premises inside a recursive component were an error
  (`NegationThroughRecursion`); the analysis now quarantines a rule of
  such a cycle and every query answers, without the rule.
