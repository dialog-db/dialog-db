# Stored definitions: one design

Status: a proposal, revised after four independent reviews. Nothing in
it is decided but what the maintainer decided himself, which is quoted
with its date. Every other choice in it is marked **proposed** and is
his to take or refuse. Nothing is built from it before he has read it.

It follows `design/macros/stored-definitions.md` on this branch, which
lays out four options and decides none. "The laid-out document" below
means that file. Requirement numbers R1 to R67 are those of
`design/notation-requirements.md` on `feat/notation-integration`. His
words are quoted from the dated record,
`design/macros/design-clauses.md` on `claude/spec-001-inner-forms` (at
`c6f960a1`), with the date of the entry. "Specification 001" is
`design/specification/001-rules-about-syntax.md` on that branch.

**What changed in this revision.** The centre. The first version stored
a rule about syntax as its author wrote it, in a new kind of pattern
inside the engine's body, with a labelling of its own. Three of four
reviewers found, from three sides, that what such a stored rule means
was not fixed by what was stored. That version is withdrawn, and the
reasons are in part 2.1. This version stores what the engine evaluates.
Part 14 answers every finding of the four reviews, one line each.

**Decided by him while this revision was written (2026-12-24)**, and
taken in:

- "Use at sign": a relation on a form is written `@key value` among the
  form's parts, and it is a fact about what the form defines (part 4).
- "On each definition": where a form gives several definitions, the
  fact is about each.
- "Outside identity": a name is no part of what identifies a
  definition. This reverses an effect's name inside its body (part 4,
  part 7).
- "identifying rule by name was wrong either way, we should have used
  canonical rule entity": so a stored rule about syntax no longer holds
  its name in what it concludes (part 2.5, measured).
- "Take the comma": `@doc/tag* :greeting, :lobby` is two facts.
- A rule about syntax may read a form's `@key value`: "allow reading
  them and if they read they become almost like decorators" (part 8).
- Two of the three features of #1465: "Take as spelled", of a list
  pattern that names its last items, and "Without each", of a pattern
  for each item of a run. The third, `collection/apart`, is not taken
  and his question about it is open (part 8, choice 5).

Raised by him and not decided: whether the entity of an inductive rule
and of a deductive rule should have different schemes. Part 4 takes a
position; it is choice 9.

What was measured for it is in
`rust/dialog-notation/tests/stored_definitions_design.rs` (lines
`DESIGN …` of `design/macros/stored-definitions/design-measurements.txt`,
bodies with their entities in `design-vectors.txt` beside it) and
`rust/dialog-notation/tests/stored_definitions_fetch.rs`. The laid-out
document's measurements are cited as `STORED …`
(`design/macros/stored-definitions/measurements.txt`).

## 1. The design in one page

**What a stored definition means, and what fixes it.** This is the
question the reviews put first, so it is answered first.

A stored definition is bytes under an entity. What the bytes mean is
fixed by the bytes and by three things that are stated, versioned and
pinned by vectors:

1. *The body format.* A format number fixes four functions for good:
   the decode, the canonical spelling, the reference (the entity a body
   is under), and the check that says whether a body compiles. A change
   to any of the four is a new number (part 7). This design adds no
   format: a rule about syntax is stored in the engine's body of today,
   format 6.
2. *The layout of a form.* A rule about syntax reads a form as facts:
   the word it applies and the value its tree is. That value is the one
   the notation already gives a quoted form kept as data
   (`Syntax::value`). The relations a rule reads name the layout, and a
   release says which it writes (part 2.3).
3. *The core.* What `deduce`, `induce`, `claim` and a fact mean is the
   release's, as for any source text.

Three things are **not** fixed by a stored rule's bytes. They are fixed
by the state a form is compiled in, and each is his to accept or change:

- *The other rules of the word.* "Every rule for one operator is in
  force at once" (specification 001). A rule added later changes what a
  later compile of that word gives. This is the worry he stated and did
  not decide (2026-12-23): "what happens if someone adds another rule
  could it break or behavior ? Ability to change behavior has benefits
  but also tradeoffs where detecting breakage can be non obvious."
- *What a name in a template means.* A template such as
  `` `(?t :todo/overdue true) `` holds the name `:todo/overdue`. The
  form it gives is compiled where the rule is used, with the claims in
  force there. Measured by a reviewer: one stored rule, one use, two
  claims in force, two compiled rules. His earlier words read the other
  way (2026-12-05): "we inline everything so references aren't
  something we depend on". This is choice 2 of part 12, shown both ways
  with bytes in part 2.6.
- *The release.* Two releases can differ in what they can read. Where a
  replica cannot be sure it reads a word's rules as every other replica
  does, it refuses forms of that word and compiles nothing for them
  (part 6). So no two replicas compile one form of one state two ways.

What a compile *gave* depends on none of these afterwards. A compiled
record is stored whole and "kept as it is" (specification 001): it reads
no rule about syntax again (R54, his words of 2026-12-14: "compiled
version inlines unambiguously so other forms added have no impact").

**The design, in twelve points.**

1. **A rule about syntax is stored as the ordinary rules it compiles
   to** (**proposed**; choice 1). The author writes
   ``(deduce (?f :syntax/expansion `…) (?f :syntax/form `…))``. The
   notation compiles it to rules the engine evaluates whole: a premise
   over the form's word, a pattern of the engine's own over the form's
   value, and a conclusion that is the expansion's value and nothing
   beside it. Those rules are stored, each under the entity the engine
   gives it, in format 6.
   The record says why: "What it means is what the engine gives for it
   … Whatever the engine cannot do is a gap in the engine, to fill as a
   feature of rules, not as a special case for syntax"
   (`design/macros/engine-gaps.md`, "The decision this serves", after
   his words of 2026-12-23).
2. **One authored rule is one to four stored rules today**, because of
   gaps in the engine's patterns: a set that may be empty, a key that
   may be absent, a fold. Measured: (a) is 1 rule of 827 bytes, (b) 2
   of 2,730 together, `app.do/induce` 4 of 4,238, (c) 4 of 6,208
   (`DESIGN nameless`; 876 to 6,420 as the lowering writes them today,
   with the rule's name in the conclusion). Each authored rule compiles to the same entities
   alone and with the others beside it, so the compile is a function of
   the one rule. As the engine's map and list patterns gain sets and
   closed matching, new rules compile to one rule each. Stored rules
   stay as they are: they are what was compiled.
3. **Identity is the engine's, unchanged.** No new labelling, no new
   atoms, no search over a form's nodes. The 11 bodies of the four
   example rules are in `design-vectors.txt` with their entities; each
   decodes with today's decoder, is stored as its entity (`stored_as`)
   and encodes again to the same bytes (asserted by the test). Each of
   the four rules written with other variable names, and with its
   premises, members and entries in another order, compiles to the same
   entities (`DESIGN lowered … respelled`). A stored rule does not hold
   its name: he decided on 2026-12-24 that a rule is told from another
   by its entity and never by its name. One rule under two names, or
   under none, is one entity (measured, part 2.5).
4. **What was written comes back from the source map.** His words
   (R66, 2026-12-05): "1. Store compiled form the most efficient
   representation for evaluating. 2. We store source mapping info that
   allow us to show original syntax user wrote". The map is one fact on
   an entity of the definition as written, `form:<hash>`, which names
   the records it gave. Only printing, diagnostics and the faster match
   read it (part 3).
5. **Rules about syntax are filed under attributes of their own**
   (**proposed**; choice 4): `dialog.syntax/source`, `/takes`,
   `/derives`. Only a compile evaluates them, over the facts of the
   forms it holds; no query of data does. Filed under `dialog.rule/*`,
   the engine as it is would hint every body, read the whole `derives`
   range in every session and rename the rules root on every change
   (part 5). The body, its format, its identity and its verdicts are
   the same as any rule's.
6. **Found by word, then to a fixpoint.** `(rule:<h> dialog.syntax/takes
   word:<w>)` finds the rules of a word in one range. The rules of the
   relations those rules read are found by `dialog.syntax/derives`, and
   so on until nothing is added. Each range is read whole or the
   compile is refused (part 5).
7. **A name is a fact, one relation for every kind of definition**:
   `(rule:<h> dialog.meta/name :app/overdue)`, written `@name
   :app/overdue` on the form, on each definition the form gives, and
   outside identity (decided by him, 2026-12-24). An effect's name
   leaves its body (part 4). Evaluating a definition under a name
   another definition of the same head holds as its only name retracts
   that one in the same commit (**proposed**, from his words of
   2026-12-05; choice 8). So an edited rule does not leave the rule
   before it in force.
8. **A claim is stored as a content of its own**, `claim:<hash>`, with
   the same name relation (**proposed**; choice 10). The engine's
   attribute declaration cannot hold a claim: measured, two record
   claims of other members are one declaration (part 2.7). The
   alternative he may prefer is not to store claims yet.
9. **What a replica cannot use is set aside and reported; what it
   cannot be sure of refuses the one word.** Three verdicts are the
   same on every release and only set a rule aside. Every other reason
   a rule cannot be put in force refuses forms of its word at the
   check, naming the rule (part 6; choice 3).
10. **An entity can hold several bodies.** The rule of an entity is any
    body under it, in a format the release keeps, whose reference in
    that format is the entity. Another body beside it is reported and
    changes nothing. A reviewer measured that today the first body in
    byte order decides.
11. **Nothing stored before this design moves.** Ordinary rules,
    concepts and attributes are stored as today, under the same
    entities, and `Branch::upgrade_rules` migrates v0.5.0 as built. A
    rule about syntax, a claim's content, a name fact and a map are
    first stored by this design.
12. **Costs, measured.** Stored bytes are larger than the withdrawn
    design's: 827 to 6,208 bytes of bodies for the four rules against
    301 to 703. Loading is cheaper: a stored rule is decoded, 0.7 to
    9.6 ms for the four, where the withdrawn design lowered at every
    load, 6 to 44 ms (part 9). A second replica holding no block finds
    the rule of a word and reads its body in 2 requests (`DESIGN synced
    as compiled`; the body there is the 876 bytes the lowering writes
    today).

**What must exist first** (part 10): both evaluators right about sets,
which they are not today (part 2.4); a way for the evaluation to say
which rule an answer came from, now that a rule does not write its name
(part 2.5, choice 7); nothing in the engine's body or its labelling.

**Where this design is weakest** (part 13): a stored rule depends on
the layout of a form staying readable; one authored rule is several
stored rules until the engine's gaps are filled; the authored rule is
in the map and nowhere else.

## 2. The stored form, exactly

### 2.1 What is stored for a rule about syntax, and why this

Four ways were weighed. The first version of this design took the
first. This version takes the third.

**W. The rule as written, as a new kind of pattern in the engine's body
(withdrawn).** One stored rule for one authored rule. A premise held
`{"match": {"form": NODE}}`, the form after the backtick in nine kinds
of node, in a next format. Identity came from a labelling extended into
the nodes. Bodies were small: 301, 385, 703 and 485 bytes for (a), (b),
`app.do/induce` and (c).

Why it is withdrawn, each point found or confirmed by a reviewer and
checked here:

- *Identity was decided by code no document stated.* The atoms a node
  gives the labelling were in a test file. Two rules that mean
  different things had one body: `#{}` and `#{?m}` with `?m` written
  once (reviewer's test, reproduced in the prototype). Repairs existed
  for that case, and each was one more rule to state and pin.
- *The search grew with the symmetries of a pattern.* Three alike sets
  of three members gave 1,296 spellings to compare, four gave 31,104 in
  3.7 s, three sets of four were refused after 65,536 leaves
  (reviewer's numbers; `SEARCH_LIMIT`,
  `rust/dialog-query/src/rule/canonical.rs:1070`). The cost was paid at
  every load, since a load checks a body against its entity.
- *The engine had to learn the notation.* About 36 places in the engine
  match on a pattern's kind, and each needed a case for a form. That is
  "a special case for syntax" in the engine, which the record rules out
  (`engine-gaps.md`, quoted in part 1). His words, 2026-12-23: "fixing
  it in the engine helps us here and everywhere else as opposed to
  having something here and not in the query engine."
- *It stored a rule nothing evaluated.* The first step stored a body the
  engine could not yet run, and lowered it at every load: 6 to 44 ms a
  rule, against 0.7 to 9.6 ms to decode what the lowering gives (part
  9). Requirement Q3 of the laid-out document, "the cheapest form to
  evaluate", was its stated weak point.

**C. The canonical core form, kept as the value a form is kept as.**
Every definition is one canonical `(deduce …)`, `(induce …)` or
`(claim …)` form stored as a value, named by that value's reference. It
is the smallest stored form (576, 956 and 1,128 bytes for (a), (b),
(c) before any canonical spelling exists). It needs a canonicalizer
over forms, which does not exist: measured in the laid-out document,
two spellings of one rule are two values today. That canonicalizer has
to solve what W's labelling had to solve, over the same nodes, and the
engine's labelling could not be reused for it. A stored definition
would also be read, checked and compiled at every load. Not taken, for
the reasons W is withdrawn, which it shares.

**E. The engine's own patterns over the value of a form (proposed).**
The stored rule is an ordinary rule. Its premise reads the form's value
with the engine's map and list patterns; its conclusion builds the
expansion's value. Nothing about syntax is in the engine. This is what
`rust/dialog-notation/src/syntax_rules/lower/whole.rs` compiles a rule
about syntax to today (`Eval::Engine`), and what a reviewer put as the
alternative to W's nodes: "the engine's own map and list patterns
gaining sets and closed matching".

What it gives for the three rules is measured, in part 2.7. In short:

| rule | as written | stored today under E | once the engine's patterns can say it in one rule |
|---|---|---|---|
| (a) `app/overdue` | 113 bytes | 1 rule, body 827 | the same |
| (b) `app/assert-each` | 185 | 2 rules, 1,369 and 1,361 | 1 rule, about 1.4 KB (estimate) |
| `app.do/induce` | 307 | 4 rules: 301, 302, 1,779, 1,856 | 3: the two folds stay rules of their own, as for any rule with a fold |
| (c) `app/assert-each` with pairs | 221 | 4 rules: 1,470 to 1,634 | 1 or 2, by how pairs are settled (part 8) |

Why it is taken:

- A stored rule means what the engine gives for it, with no second
  evaluator to agree with. The faster match before the engine "should
  be implementation detail like JIT to boost evaluation, but everything
  should still work without it that is to say we need to fill engine
  gaps" (his words, 2026-12-23, the whole sentence).
- Identity, the decode, the check and the verdicts are the engine's as
  built and as released. This design adds none.
- What the engine gains to say a pattern in one rule (a set pattern, a
  map pattern that is closed, a key that may be absent) is a feature of
  rules over any data.

What it costs, said in full in part 13: bodies three to thirteen times
larger; several stored rules for one authored rule until the gaps are
filled; the authored rule is not in the body, so printing it back needs
the map; and a stored rule depends on the layout of a form.

**L. The same rules, filed as rules are today.** E with the facts under
`dialog.rule/*`. Not taken, for what the engine does under those names
(part 5). It is choice 4.

### 2.2 The facts of a definition

Every name below is under `dialog.`, so an application's write of any
of them is refused at the commit today (`is_reserved`,
`rust/dialog-corpus/src/tree.rs:1761-1763`, error `ReservedRelation`).
They are written by the engine's own path, a method of `Transaction`,
as `dialog.rule/*` is.

**A rule about syntax** (all **proposed**):

| fact | cardinality | written by | read by |
|---|---|---|---|
| `(rule:<h> dialog.syntax/source <body>)` | one a format | the install | a compile, by entity |
| `(rule:<h> dialog.syntax/takes word:<w>)` | many | the install, from the body | a compile, by value |
| `(rule:<h> dialog.syntax/derives on:<relation>)` | many | the install, from the body, for each relation of a form it concludes that is not the core's own | a compile, by value |
| `(rule:<h> dialog.meta/name :<n>)` | many | the core, after expansion, where the form carried `@name` | by entity and by value |

`<h>` is the engine's reference of the rule, base58, as for any rule
(`DeductiveRule::this`,
`rust/dialog-query/src/rule/deductive.rs:884`). The word of a rule is
the text its premise over `syntax.form/operator` holds. The core's own
relations of a form are those the driver reads:
`syntax.rule/expansion`, `/induction`, `/deduction`, `/claim`, `/error`,
`/warning`. Rules that conclude them are found by word, never by
`derives`: every rule about syntax concludes one of them, so that index
would lead to all of them at once.

**An ordinary rule and a concept**: as today, under `dialog.rule/*`
(`RULE_STORAGE`, `tree.rs:1658-1667`). One fact is added where the form
carried a name: `dialog.meta/name`. An effect's body no longer holds
its name (part 4).

**A claim** (all **proposed**, part 2.7):

| fact | cardinality |
|---|---|
| `(claim:<h> dialog.claim/source <content>)` | one a format |
| `(claim:<h> dialog.meta/name :<short name>)` | many |

**A definition as written** (all **proposed**, part 3):

| fact | cardinality |
|---|---|
| `(form:<h> dialog.source/gives <record>)`, a record being a `rule:` or `claim:` entity | many |
| `(form:<h> dialog.source/map <bytes>)` | one |

`form:<h>` is the reference of the form's value, which the notation
computes today (`STORED a authored: … form:4Pyk2eT3…`). The value
itself is not stored under it.

**Answered when asked, never stored** (as `dialog.rule/invalid` is
today): `dialog.syntax/invalid` and `/error`, `dialog.claim/invalid` and
`/error`, `dialog.source/invalid`.

**What an earlier release does with these facts.** v0.5.0 and 0.6
without this design hold them as facts of names they do not know. None
is under `dialog.rule/`, so neither the settling of rule facts
(`settle_at`,
`rust/dialog-repository/src/repository/branch/transaction/withdraw.rs:245-343`)
nor `upgrade_rules`
(`rust/dialog-repository/src/repository/branch/upgrade.rs:745-778`,
which withdraws facts under `dialog.rule/` only) touches them. They
sync and are inert. Not run against a v0.5.0 store.

### 2.3 The body, and the layout of a form

**The body is the engine's, format 6**: the envelope
`{"format": 6, "rule": {…}}` in dag-cbor
(`rust/dialog-query/src/rule/body.rs`). This design changes no key of
it. Rule (a), ``(deduce (?f :syntax/expansion `(?t :todo/overdue true))
(?f :syntax/form `(app/overdue ?t)))``, compiles to one rule, printed by
the engine as

```clj
(deduce (?f :syntax-rule/expansion* {:rule "app/overdue" :is {:operator ?t :operand {:items [':todo/overdue 'true] :terms {} :type :parameters} :type :application}})
  (?f :syntax-form/operator "app/overdue")
  (?f :syntax-form/value {:operand {:items [?t] :terms ?terms1 :type :parameters}})
  (?terms1 = {}))
```

That is the rule as the lowering writes it today: 876 bytes, with the
rule's name beside the value it concludes, `{:rule "app/overdue" :is
…}`. He decided on 2026-12-24 that a name is outside what identifies a
definition, and that a rule is told from another by its entity and
never by its name (part 2.5). So what is **proposed** to be stored is
the same rule concluding the value alone:

```clj
(deduce (?f :syntax-rule/expansion* {:operator ?t :operand {:items [':todo/overdue 'true] :terms {} :type :parameters} :type :application})
  (?f :syntax-form/operator "app/overdue")
  (?f :syntax-form/value {:operand {:items [?t] :terms ?terms1 :type :parameters}})
  (?terms1 = {}))
```

stored as these 827 bytes, shown as JSON (`DESIGN nameless a body`; the
engine's decoder reads them and gives them the entity
`rule:5ewXUfZLpSi4tjsPgLZnmqBMHcNi5YW3tzRfNKYhAVvQ`):

```json
{"format": 6, "rule": {
  "deduce": [{"attribute": {"cardinality": "many", "the": "syntax.rule/expansion"},
    "is": {"match": {"map": [
      [{"text:": "operand"}, {"map": [
        [{"text:": "items"}, {"list": [{"composite:map": "<51 bytes>"}, {"composite:map": "<38 bytes>"}]}],
        [{"text:": "terms"}, {"map": []}],
        [{"text:": "type"}, {"entity:": "parameters:"}]]}],
      [{"text:": "operator"}, {"?": {"name": "~0"}}],
      [{"text:": "type"}, {"entity:": "application:"}]]}},
    "of": {"?": {"name": "~1"}}}],
  "when": [
    {"assert": {"cardinality": "one", "the": {"symbol:": "syntax.form/operator"}},
     "where": {"is": {"text:": "app/overdue"}, "of": {"?": {"name": "~1", "type": {"type": {"entity": {}}}}}}},
    {"assert": "==", "where": {"is": {"composite:map": "<6 bytes>"}, "this": {"?": {"name": "~2"}}}},
    {"assert": {"cardinality": "one", "the": {"symbol:": "syntax.form/value"}},
     "where": {"is": {"match": {"...": {"?": {}}, "map": [
        [{"text:": "operand"}, {"...": {"?": {}}, "map": [
          [{"text:": "items"}, {"list": [{"?": {"name": "~0"}}]}],
          [{"text:": "terms"}, {"?": {"name": "~2"}}],
          [{"text:": "type"}, {"entity:": "parameters:"}]]}]]}},
       "of": {"?": {"name": "~1", "type": {"type": {"entity": {}}}}}}}]}}
```

The lowering does not write this body yet. The test makes it from the
body the lowering gives, by taking the name out of the conclusion, and
has the engine read it and spell it again.

The two composites in `items` are the values of `:todo/overdue` and
`true` as forms. The conclusion's relation is stored with cardinality
many: he decided "Starred" for `dialog.syntax/expansion` (2026-12-22),
and the compiled rule has it so. The withdrawn body stored cardinality
one, which a reviewer found.

**The layout of a form** is what a rule's premises read:

| relation | holds | as built |
|---|---|---|
| `syntax.form/operator` | the word the form applies, as text | `Eval::Engine`, `rust/dialog-notation/src/syntax_rules/engine.rs` (`form`, five attributes) |
| `syntax.form/value` | the value the form's tree is: `{:type :application :operator … :operand {:type :parameters :items […] :terms {…}}}`, a set as `{:type :map :set true :entries […]}` | `Syntax::value`; the same value a quoted form is as data |
| `syntax.form/key` | the name of each named part | the same |
| `syntax.form/keyed`, `syntax.form/after-keywords` | the form with its keyword pairs as named parts; the parts after the pairs | an interim, `engine-gaps.md`; goes if relations on a form are taken (part 8) |

These relations are written by the driver for the forms of one compile
and are never stored. A stored rule reads them by name, so their names
and the shape of the value are a contract between a stored rule and
every later release.

**Proposed**: the first three are the layout, version 1, pinned by
vectors (a form's text, the facts the driver writes for it). A release
says which layouts it writes. A change to the value's shape is a new
relation name, and a release writes every layout that a rule in force
reads. A stored rule that reads a relation of a form the release does
not write cannot be evaluated by it: it is treated as a body of a
format the release does not keep (part 6). The two interim relations
are not part of version 1: **a rule that reads them is not stored by a
release** (refused where it is defined, with a specific error) until
part 8's question is settled. Of the four example rules that is (c).

The shape of the value is not new with this design. A quoted form kept
as data in any fact is this value already, and `form:<h>` is its
reference. So a release that changed it would change stored data
whether or not rules about syntax are stored.

**Layout 1 cannot be pinned yet.** The value is the reader's own tree:
a call is `{:type :application :operator … :operand {:type :parameters
:items […] :terms {…}}}`, where `terms` is "a map from parameter name
to node" (`rust/dialog-notation/src/syntax.rs:1046-1056`). His
decisions of 2026-12-24 change the reader, and none of it is built. So
layout 1 is the layout the reader gives after those changes land, and
no release stores a rule about syntax before then. What would move in
the value:

- *Labels are dropped.* A part written `name: value` is a named
  parameter in `terms` today. What fills `terms` afterwards, and
  whether a keyword among a call's parts is a part in order, is the
  record's reading and not yet his words. Every body that reads a form
  names `terms`: 18 of the 22 vectors, two or three times each. If the
  `:parameters` node loses `terms` or holds something else in it, all
  18 move.
- *`@key value`.* Today `@name` reads as a plain word, so the pair is
  two items in `items`. Afterwards it is taken out of the parts, by the
  reader or by the core, which is open; if by the reader, it is not in
  the value a pattern reads.
- *The comma.* Today it is part of a word: `:greeting,` is the keyword
  named `greeting,` and `[1, 2]` holds the word `1,`. Afterwards it is a
  blank in a map and a list, and a mark after `@key* value`.
- *A pattern for each item*, written `... PATTERN` and no longer
  `... (each PATTERN)`: this changes the value of a quoted pattern, so
  `written` in a map, and no ordinary form.

As far as I can see none of these touches what (a) and (b) read and
write, as long as the `:parameters` node keeps `items` and `terms` and
a struct argument still fills `terms`, as `(app/do {:effect … :when
…})` does today. The record does not say that it does. So the vectors
on this branch pin the engine's four functions over today's reader, and
are examples of the stored form. The vectors of layout 1 are recorded
when the reader's changes have landed, from a form's text to the facts
the driver writes for it.

### 2.4 Identity, and what is pinned

**The entity of a stored rule is the engine's reference of it**: the
hash of its canonical body, where the canonical body names variables by
the engine's labelling and orders premises by it
(`rust/dialog-query/src/rule/canonical.rs`; `labelling`, `:1032`).
Nothing is added to that code. A rule about syntax compiled today has
no pattern the labelling does not already read: a map, a list, a rest,
`each`.

**What a format fixes** (**proposed** as the stated rule, accepted from
a reviewer): four functions, for good.

| function | for format 6, it is |
|---|---|
| decode: bytes to a rule, strictly, refusing what the format does not have | `DeductiveRule::decode` (`deductive.rs:892`), with `check_pattern` and `check_shaped` (`body.rs:251-285`) |
| canonical spelling: a rule to bytes | `DeductiveRule::encode` (`deductive.rs:861`) over the labelling |
| reference: a rule to its entity | `DeductiveRule::this` (`deductive.rs:884`) |
| check: whether a decoded body compiles | the analysis that gives `IllTyped` (`rust/dialog-repository/src/rules/error.rs:372-374`) |

A release *keeps* a format when it has all four. A change to any of
them, for a body some release has written, is a new format number.
Format 6 is not released: v0.5.0 writes an earlier format. So the gaps
of part 10 can still be filled inside 6. After 6 is released they are
7.

A reviewer named two places where the code does not yet hold to this:
a type's spelling that is "still read, in every format", of which the
code says "No format number tells the two apart, and none needs to"
(`body.rs:45-49`), and constructs of which it says "format 6 is
unreleased, so it holds them in place" (`body.rs:14-19`). Whether each
needs a number before 6 is released is the engine's to answer, whatever
is decided here.

**Vectors.** `design/macros/stored-definitions/design-vectors.txt`
holds the bodies that (a), (b), `app.do/induce` and (c) compile to,
each as `VECTOR <rule> <entity> <length> <bytes in hex>`: the 11 as the
lowering writes them today, and the 11 as proposed, with the name out
of the conclusion (`VECTOR nameless-…`). For each of the 22 the test
asserts that today's decoder reads it, that the rule is stored as that
entity (`stored_as`, `deductive.rs:787`), and that it encodes again to
the same bytes. The entities:

| rule | as the lowering writes it today | as proposed, the name out of the conclusion |
|---|---|---|
| (a) | `rule:3QBNgwmfPTLYjXJH6bFaKKQhJty6CYdH3Kt6Q3c4yLcc` (876 bytes) | `rule:5ewXUfZLpSi4tjsPgLZnmqBMHcNi5YW3tzRfNKYhAVvQ` (827) |
| (b) | `rule:5xe8hQvn…` (1,422), `rule:BDxYDiZX…` (1,414) | `rule:4o86APwa…` (1,369), `rule:GKhYXSDV…` (1,361) |
| `app.do/induce` | `rule:5FPeeDuX…` (301), `rule:CYzqDZR7…` (302), `rule:6WsPf7YU…` (1,830), `rule:G4DkP86z…` (1,907) | `rule:5FPeeDuX…` (301), `rule:CYzqDZR7…` (302), `rule:3DiHbKba…` (1,779), `rule:qMw1f3KF…` (1,856) |
| (c) | `rule:4owKwfxX…` (1,531), `rule:37teQvL1…` (1,523), `rule:81n6QyDo…` (1,687), `rule:4geNG6Go…` (1,679) | `rule:58ieCBgG…` (1,478), `rule:EgC3Re2j…` (1,470), `rule:HwbutNTs…` (1,634), `rule:33FPV76Z…` (1,626) |

Two of the rules of `app.do/induce` are the same both ways: they
conclude a relation of the author's own, which holds no name.

They are the first entries of the file of part 7, which every release
runs. The atoms of the engine's labelling are not restated in this
document: they are `canonical.rs`, about 1,700 lines, pinned for these
rules by the vectors and for ordinary rules by the engine's tests. A
reviewer asked for the atoms in the document. For the withdrawn body
that was needed, since the atoms were new. Here none is new.

**The compile is a function of the one rule.** Measured
(`DESIGN lowered … among the other three`): each of the four rules
compiles to the same entities alone and with the other three beside
it, 11 rules in all. Written with other variable names and in another
order, each compiles to the same entities too. With the name out of the
conclusion, (a) under another name, under no name and in another
spelling is one entity (`DESIGN nameless a`).

**Sets, as compiled today. Measured**
(`what_a_set_in_a_pattern_compiles_to_today`), a rule
``(?f :syntax/form `(app/x PATTERN))`` on each evaluator, against four
forms:

| pattern | compiles to | `(app/x #{})` | `#{(item 1)}` | `#{(item 1) (item 2)}` | `#{(item 1) (other 2)}` |
|---|---|---|---|---|---|
| `#{}` | `rule:G7nJcB74…` | engine refuses; inverted takes | engine **takes**; inverted refuses | both refuse | both refuse |
| `#{?m}` | `rule:4D4W5uUN…` | engine refuses; inverted **takes** | engine takes; inverted **refuses** | both refuse | both refuse |
| `#{(item ?a)}` | `rule:BRAHXo5t…` | both refuse | both take | both refuse | both refuse |
| `#{(item ?a) (item ?b)}` | `rule:E7y1oyhS…` | both refuse | both refuse | both take | both refuse |
| `#{(item ?a) (other ?b)}` | `rule:GXtRFVub…` | both refuse | both refuse | both refuse | both take |
| `#{(other ?b) (item ?a)}` | `rule:9XxT7T24…` | both refuse | both refuse | both refuse | both take |

Three things follow.

- `#{}` and `#{?m}` are two rules under E. The collision a reviewer
  found in the withdrawn body does not exist here.
- **Both evaluators are wrong about the empty set today, each in its
  own way** (the cells in bold). On the engine a pattern `#{}` takes a
  set of one member and refuses the empty set. Before the engine, a
  pattern `#{?m}` takes the empty set and refuses one member. A rule
  stored today with either pattern would store a wrong rule. This is a
  fault in what exists, not in a design, and it is first in part 10.
- Two members written in two orders are two rules that mean the same.
  Both are in force and give equal expansions, which are one. It is a
  duplicate, not a divergence: no search is run, and none can be
  refused for its size. When the engine has a set pattern, its
  labelling has to order alike members, and the reviewer's finding on
  the search applies to that work: count the bound in spellings, name
  the variables that tie (his fix gave 12 spellings in 3.5 ms where
  1,296 were compared), and refuse at the check what passes the bound.

### 2.5 What a stored rule concludes, and which rule gave an answer

As built, a compiled rule concludes `{:rule "app/overdue" :is VALUE}`
(`lower/whole.rs:23-26`): the rule's name beside the value, or
`syntax/expansion#<six characters of the form's reference>` for a rule
with no name (`STORED a-unnamed`). The driver reads the name to tell
what one rule concluded from what two did (`engine.rs:1252-1275`). So
as built a name is inside the body and its identity: one rule under two
names is two entities, a rename is another rule, and a rule with no
name is another rule for each spelling (measured: `DESIGN lowered a
with no name, respelled: the same entity: false`).

**Decided by him, 2026-12-24.** Of a name written on a form: "Outside
identity". And: "identifying rule by name was wrong either way, we
should have used canonical rule entity to identify them and if two
rules have same entity then they are the same".

So a stored rule about syntax does not hold its name. **Proposed**: it
concludes the value and nothing beside it, `(?f syntax.rule/expansion
VALUE)`. Measured (`what_a_stored_rule_is_without_its_name_in_the_conclusion`):

- the engine reads each of the 11 bodies so made, and each is 49 to 53
  bytes smaller where it held a name;
- (a) under the name `app/overdue`, under `app/late`, under no name and
  in another spelling is one body and one entity. A name is then a fact
  and nothing else (part 4), and a rename changes no body.

**What is open, and not his to answer from this document alone**: how
the driver knows which rule an answer came from, to name the two rules
of a conflict. A rule cannot hold its own entity, since the entity is
the hash of its body. The record's interim, to confirm and "to be tried
and measured before anything is built on it": the evaluation supplies
the entity. Either the driver asks each rule of the word by itself, or
the engine says which rule a row came through. Neither is built or
measured here. The first costs one evaluation for each rule of a word
where today there is one for the word. It is choice 7.

Two things the name in the conclusion did, and what replaces each:

- *It told one rule's two answers from two rules' answers.* By entity
  instead, once the evaluation supplies it. Two rules with one entity
  are one rule, so the same rule met twice is no conflict.
- *It grouped the rules one authored rule compiles to.* Nothing groups
  them now: each is a rule of its own, told by its entity. That they
  came from one written form is in the map (`dialog.source/gives`, part
  3), which a conflict's message reads and no evaluation does. They are
  disjoint by how the lowering splits a rule (a set that is empty or
  not, a key that is there or not), so two of one group do not answer
  for one form.

**Withdrawn**: the earlier text of this section proposed a tag computed
from the compiled rules and written into each, so that a reader could
check a group was whole. It kept something of the rule inside what the
rule concludes, which his decision removes, and it is not needed for
replicas to agree: a group missing a rule is, for every replica that
holds that state, the same rules, and they compile alike. What is lost
is the report that a group is not whole (part 13, item 2).

### 2.6 A name inside a template: the two ways, with bytes

Rule (a)'s template is `` `(?t :todo/overdue true) ``. Rule (b)'s is
`` `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}}) ``.
The names in them: a relation, `:todo/overdue`, and a word, `app/do`.
(`assert` has no namespace, so it is the core's and no stored rule can
change it, R40.)

**Way A: a name is stored as the name** (as built; **proposed** for the
first steps). In (a)'s body the relation is the 51 bytes of the
keyword's value, and in (b)'s the word is 44 bytes. The form an
expansion gives is compiled where the rule is used: `:todo/overdue`
means what the claims in force there say, and `app/do` is expanded by
the rules of `app/do` in force there. Specification 001 says this of a
compile: "two replicas that compile the same text with different claims
in force can compile it to different records. Each compiled record is
kept as it is."

- Measured by a reviewer: (a) stored once; `(app/overdue :thing/one)`
  compiled with `:todo/overdue` claimed one way and then another gives
  two compiled records.
- The map's `refers` records what each name meant when the rule was
  stored (part 3). **Proposed**: a compile whose use of a stored rule
  resolves one of those names otherwise says so, as a warning that
  names the rule, the name, and both meanings. That makes the breakage
  he named detectable. It is read from the map, so it is a diagnostic
  and never changes what is compiled.

**Way B: a name is stored as what it meant when the rule was stored.**
His words, 2026-11-19: "macros should all be stored in db and
references resolved an inlined with source mapping capturing name it
had amd entity it pointed". And 2026-12-05: "we inline everything so
references aren't something we depend on. Because someone may delete
one of those and rule becomes broken. So we inline but capture
reference it came from."

- For a relation: the template holds, where the keyword is, a reference
  to the claim, `claim:<h>` (part 2.7). The reader has a node for a
  reference. Not built: the core does not compile a reference where a
  fact's relation stands, and the value of such a node was not
  measured; it is about 50 bytes more than the keyword's 51. (a) would
  then be about 925 bytes, under another entity, and would be another
  entity again whenever it is stored against another claim.
- For a word: there is no one thing a word means. Its meaning is every
  rule in force for it. So B has to pin a set: the entities of the
  rules of `app/do` in force when (b) was stored, 45 bytes each, and a
  use expands the template's `app/do` form with exactly those. A rule
  for `app/do` added later then does not reach forms written through
  `app/assert-each`, and one retracted later still does, so B has to
  keep a retracted rule's body while a stored template pins it.
- Under B a stored rule means the same wherever it is used, and the
  first of the three things in part 1 that its bytes do not fix is
  gone, with the second.

**Why A is proposed and B is not built first.** A is what specification
001 states and what runs. B for a relation needs claims stored (choice
7) and a reference the core compiles. B for a word needs pinned sets
and a rule about retracting what is pinned, neither of which any
requirement states. What would make the proposal wrong: if his words of
2026-11-19 and 2026-12-05 were meant of a template's names too. They
read that way, which is why this is his choice and is second in part
12. Two reviewers weighed it differently: one as a must-change against
"nothing stored follows a name", one as a question for him, since the
specification has a compile follow the claims in force.

The same question holds of an ordinary rule today, outside this design:
a rule that uses a concept stores the relation's name,
`{"the": {"symbol:": "concept.todo/pending"}}` (a reviewer's test,
`what_a_use_of_a_concept_holds`), and reads whatever derives it. That
is not inlined, and a recursive concept cannot be. It is reading 5 of
part 12.

### 2.7 Six definitions as stored

Each is shown as written and as its facts. Lengths count the entity,
the attribute and the value once.

**(a) The smallest rule about syntax**, 113 bytes as written
(`tests/syntax_rules_engine.rs`, `OVERDUE`):

```clj
(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t)))
```

The name is written `:name :app/overdue` here, as the tests have it.
By his decision of 2026-12-24 it is to be written `@name :app/overdue`;
that is not built, and the stored facts are the same.

```
(rule:5ewXUfZL…  dialog.syntax/source  <827 bytes, part 2.3>)     896 bytes
(rule:5ewXUfZL…  dialog.syntax/takes   word:app/overdue)           84
(rule:5ewXUfZL…  dialog.meta/name      :app/overdue)               about 76
(form:4Pyk2eT3…  dialog.source/gives   rule:5ewXUfZL…)            117
(form:4Pyk2eT3…  dialog.source/map     <map, part 3>)              66 and the map
```

Four facts and a map, about 1.2 KB before the map. No `derives`: it
concludes an expansion, which is found by word.

**(b) A rule whose pattern has a set that repeats**, 185 bytes:

```clj
(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise)))
```

Two rules today, one for a set with members and one for the empty set
(`DESIGN lowered b`). The first, as the engine prints it:

```clj
(deduce (?f :syntax-rule/expansion* {:rule "app/assert-each" :is {:operator 'app/do :operand {:items [] :terms {:effect {:entries [... (each {:operator 'assert :operand {:items [?fact] :terms {} :type :parameters} :type :application})] :set true :type :map} :when {:entries ?premise :set true :type :map}} :type :parameters} :type :application}})
  (?f :syntax-form/operator "app/assert-each")
  (?f :syntax-form/value {:operand {:items [{:entries [... (each [_ ?fact])] :type :map} ... ?premise] :terms ?terms1 :type :parameters}})
  (unless (?fact = ['_]))
  (?terms1 = {}))
```

The second differs in the set, `{:entries [[_ '_]] :type :map}`, and
binds `?fact` to the empty list. Facts: a `source` and a `takes` for
each rule, the name on each ("On each definition"), one `form:` entity
that gives both. Seven facts and a map; bodies 1,369 and 1,361 bytes
with the name out of the conclusion (1,422 and 1,414 as printed above).

**(c) The same with keyword pairs**, 221 bytes: four rules today,
1,470 to 1,634 bytes, for the set empty or not, times pairs or none.
They read the two interim relations, so (c) is not stored until part 8
is settled (part 2.3).

**`app.do/induce`**, 307 bytes: four rules. Two are the folds: each
`(distinct ?x)` in the authored rule is a rule of its own that derives
a relation named by the engine, as for any rule with a fold
(`dialog.n.f.<hash>/distinct`, 301 and 302 bytes; the other two are
1,779 and 1,856). They take no word,
so each has a `dialog.syntax/derives` fact for the relation it
concludes and is found from the two rules that read it.

**An ordinary rule**, 46 bytes, and **a concept**, 78 bytes: stored as
today, 4 facts of 546 bytes and 5 facts of 808 bytes
(`STORED ordinary-rule`, `STORED concept`), under the same entities.
Where the form carried a name, one `dialog.meta/name` fact more; where
it came from a document, a `form:` entity with `gives` and a map.

**A claim.** `(claim (:chat/say {:text text :at natural}) :xyz.chat/say)`.

The first version stored a claim as the engine's attribute declaration.
That is refuted by measurement (`richer_claims_as_attribute_declarations`):

| two claims | as engine declarations (`ATTRIBUTE_STORAGE`, `tree.rs:1704-1710`) | as contents |
|---|---|---|
| `{:text text :at natural}` and `{:text natural}` | the same 2 facts on the same entity | two contents, 112 and 91 bytes, `claim:cmvw3L…` and `claim:7qc6dx…` |
| `(:badge/tag* keyword)` and `(:badge/tag* entity)` | the same 3 facts | two contents, 68 and 67 bytes |
| the two members of a record written in the other order | the same | one content |

So a declaration cannot hold a claim. **Proposed**: a claim is stored
as a content of its own, under `claim:<hash of the content>`:

```json
{"format": 1, "claim": {"the": "xyz.chat/say", "cardinality": "one",
  "is": {"struct": [[{"word": "at"}, {"word": "natural"}], [{"entity:": "text:"}, {"word": "text"}]]}}}
```

```
(claim:cmvw3L…  dialog.claim/source  <112 bytes>)       181 bytes
(claim:cmvw3L…  dialog.meta/name     :chat/say)           about 75
```

`the` is the relation in full, `cardinality` is `one` or `many`, and
`is` is the type as the claim wrote it, a record's members sorted by
key. The format number is the content's own and starts at 1. Seven
claims were stored and printed back this way, and each printed back
and checked again is the same content (`DESIGN claim … printed from its
content and checked again is that content`): a text, a record, a
record with an option, a list of keywords, a keyed collection, and the
two of the second row above. `(list text)` is refused by the check
today ("not supported yet"), so no content exists for it.

Three warts, each stated:

- The star of `(:badge/tag* keyword)` is `cardinality: many` in the
  content and is printed back as a star. Nothing else records it.
- A member's key is spelled as the type writes it, a keyword in a
  record and a word in a keyed collection. The two are told apart in
  the content.
- The engine's declaration (`dialog.attribute/*` on `the:<reference>`)
  is still written where the engine needs one, by `Transaction::declare`
  (`rust/dialog-repository/src/repository/branch/attributes.rs:605`) as
  today. A claim's content does not write it (**proposed**): the two
  can then never disagree about which is the claim.

**A concept's own claim.** A concept gives a claim of the relation it
concludes, inferred from its head (`Claim::inferred`,
`rust/dialog-notation/src/phase/claim.rs:993-1034`, kept under
`concept.<name>`). **Proposed**: it is stored as a claim, so a use of
the concept on another replica is checked against the same claim. The
first version recorded "written as a concept" in the map and read the
claim from there, which made a meaning depend on a map.

**The alternative for claims: not yet.** Whether claims are stored at
all is open decision 11 of the requirements ("Whether claims are stored
and synced … none on record", `design/notation-requirements.md:1696` on
`docs/notation-requirements`). A plan accepted by a coordinator, not by
him, stores them as `dialog.attribute/*` facts on the attribute's
reference (the same file, line 1900, D2); the measurement above is
against that plan for any claim richer than a plain type. Nothing above
is needed to store a rule about syntax under way A. What is lost without it: a
second replica compiles a form with the claims of its own source text
only, so "a claim in force" differs by replica, and way B of part 2.6
has nothing to refer to. It is choice 10.

## 3. The source map

R66, as the requirements state it: a definition is stored "with a
source map from which what the author wrote can be derived: the names as written and the entities they
resolved to, the order of parameters and premises as written,
`start-column` and `end-column`, and every macro expansion, so the
pre-expanded form can be printed back".

**What exists.** #1185, on `feat/notation-integration` and not on this
branch: one fact `dialog.source/names` on the rule's own entity, one
value a spelling, dag-cbor `{names: [{stored, written}]}`; a decode
passes over keys it does not know; a map that does not decode, or names
a variable the body does not have, is reported under
`dialog.source/invalid`, answered and never stored
(`rust/dialog-query/src/rule/source.rs` there).

**Proposed: the map is on the definition as written.** A form in a
document that defines something gets an entity, `form:<reference of the
form's value>`. Two facts hang on it: `dialog.source/gives`, once for
each record the form compiled to, and `dialog.source/map`. The first
version put the map on the rule's entity. Three findings of one
reviewer are answered by moving it: one form gives several records (a
concept gives a rule and a claim; a rule about syntax gives one to four
rules), an entity can hold several bodies and a map did not say which
it described, and a map under a rule's entity lies in the body's leaf.

The map is dag-cbor with these keys. Every key is optional and decodes
apart, so a key a release cannot read costs that key and no other.

| key | holds | serves |
|---|---|---|
| `written` | the form as written, as the value the reader gives it, variables by their written names | R66 "every macro expansion, so the pre-expanded form can be printed back" |
| `names` | for each record: its entity, the hash of the body bytes described, and each stored variable with its written name; a blank that was written as a name, with its place | R66 "names as written" |
| `order` | each premise as written, with the place of the stored premise it became. Several written may share one place | R66 "the order of parameters and premises as written" |
| `refers` | each name written, with what it resolved to: a claim's entity, or the entities of the rules of a word | R66 "the entities they resolved to"; `<name>#<hash>` (part 4) |
| `expanded` | each rule about syntax applied to this form, outermost first: its entity and the name it had | R66 "every macro expansion" |
| `spans` | for each place a check can refuse, keyed by its path in the record's body or a claim's content: `line`, `end-line`, `start-column`, `end-column` | R66 |

`written` is present in two cases: the definition is a rule about
syntax, or a rule about syntax was applied to the form. In both, the
records alone cannot give the form back: a compiled rule does not hold
the pattern as its author wrote it, and a record made by an expansion
does not hold the call. Otherwise the form is given back from the
record with `names` and `order`, as #1185 does.

`written` is the form as a value: no layout, no comments. It is more
than names, and close to the source. His words (R66, 2026-12-04): "I
thought there was an agreement that we would not store source but
rather store source mapping info so that original source could be
derived from the definition". And (2026-12-05): "It implies storing
whatever all the expansion mapping that takes place so it can be
shown." Where an expansion happened, the second covers storing the form
it was applied to. For a rule about syntax itself, `written` is stored
only because nothing un-compiles a rule yet: with an un-compile, its
map would hold names and order as any rule's does. Until then this
stores more of the source than his words of 2026-12-04 allow. It is a
cost of the centre, named in part 13 and in reading 10 of part 12.

**When a map is used.** A reviewer showed that a peer's map could make
the text printed for a rule another rule. So (**proposed**):

1. Where `written` is present, its reference must be the `form:` entity
   it is on. Checked by hashing.
2. Before a text built with a map is shown as "what was written", it is
   read and compiled by the release that prints it, and must give
   exactly the records that `gives` names, each body the hash `names`
   says. If it does not, the record is printed from its body with its
   stored names, and the map is reported under `dialog.source/invalid`.

Check 2 costs a compile for each print. Printing is on the way to a
person. A map written by a release whose compile differs fails check 2
on this one, and the record is then printed from its body: true, and
less like what was written.

**What may read the map, and what must never.** Never: identity, the
index, what a form matches and expands to, a verdict, a plan or the key
it is cached under (#1198 is that fault in the plan cache today). May:
printing, a diagnostic, the warning of part 2.6, and the faster match
before the engine, which may use `written` after check 2 and must give
what the engine gives (the differential test that exists compares
them: 37 of 447 parts differ today, `engine-gaps.md`).

One more reader has to be named: **a release that stops writing a
layout** (part 2.3) can carry a stored rule about syntax to the new
layout only by compiling it again from `written`. Where no valid map
exists, the rule stays as stored and is evaluated only by releases that
write the layout it reads. So the map is needed for that migration and
for nothing else that changes what runs. A test deletes every map and
asserts that every compile gives what it gave (part 11, case 22).

**Spans.** `line` counts from the first line of the definition's own
form, columns from the start of that line, so a map does not change
when text above the form does. Which document, and which line of it, is
known while a document is being checked and is not stored. A refusal on
a peer says "lines 1 to 2, columns 2 to 38 of the rule as written".
This reads the milestone's "the same names and location" more narrowly
than written, as the first version said; it is choice 11.

One form laid out two ways is one `form:` entity with two possible
maps. **Proposed**: `dialog.source/map` is written with cardinality
one. A check that writes a map for a form retracts every other map
value on it in the same commit. Two replicas that laid it out two ways
at once leave two values; a reader takes the valid one whose bytes sort
first, and the next check replaces both. The first version let maps
pile up and showed the smallest, which a reviewer found.

**It is synced** (**proposed**; the milestone lists this as open). A
replica that sets a peer's rule aside did not write it, so a map kept
by each replica alone could not report the names as written.

**What is not given back.** Comments. The layout beyond the spans. How
a number or a text was spelled. `'x` against `(quote x)`. For a
definition stored without `written`: whether two facts were written as
one form, `(?t :todo/text ?x :todo/state :open)`. A reviewer's test
(`what_a_canonical_body_forgets`) lists these; `names` and `order`
above were changed to cover the others it found (a blank written as a
name, two written premises stored as one).

**Bytes.** The first version cited 234, 268 and 498 bytes for the maps
of (a), (b), (c). A reviewer measured the map that version described:
477 and 1,343 bytes for (a) and (c). The cited numbers were of a
smaller map. For this version's map nothing is built. Its largest part
is measured: `written` is 576, 956 and 1,128 bytes for (a), (b), (c),
320 for an ordinary rule had it one (`STORED … as the value of its
form`).

## 4. Names

R67: "A definition is addressed by its hash and never changed: a new
one is defined and the name moved." And: "a definition goes when its
last name does. Alternatives are by head."

**What he decided on 2026-12-24**, each in his words:

- "I would not like syntax rule to be aware of all relations user may
  want to assign to the expanded form. Name on rules kind of meant to be
  like that and a simple way to then find rule / concept etc... with
  that additional name relation to retract it or what not."
- "Use at sign": a relation on a form is written among the form's parts
  as `@key value`: `(effect (:greet/member! ?name) @name :hello/world
  …)`. Labels (`name:`) are dropped.
- "On each definition": when one form gives more than one definition,
  the relation is a fact about each.
- "Outside identity": a name written `@name` is a fact about the
  definition and no part of what identifies it.
- "To clarify rules are identified by relation, and name metadata can
  just be used in case where there are multiple rules for the same
  relation and mostly there to find them in order to print or retract
  or replace".
- "identifying rule by name was wrong either way, we should have used
  canonical rule entity to identify them and if two rules have same
  entity then they are the same".
- "Take the comma": `@doc/tag* :greeting, :lobby` is the short way to
  write the relation twice. A relation that holds several values is
  starred.

Nothing of it is built: the reader reads `@name` as a plain word today.

**The stored form under it.** For
`(effect (:greet/member! ?name) @name :hello/world @doc/tag* :greeting, :lobby …)`:

```
(<definition>  dialog.meta/name  :hello/world)
(<definition>  doc/tag           :greeting)
(<definition>  doc/tag           :lobby)
```

- `@name` with no namespace gives `dialog.meta/name`; `@my/name` gives
  `my/name`, a fact of an application's relation on the definition's
  entity. The record lists this as carried from his proposal and to
  confirm.
- One relation, `dialog.meta/name`, for a rule, a rule about syntax, an
  effect, a concept and a claim.
- The facts are written in the commit that stores the definition, by
  the core, after expansion: the definitions do not exist before (the
  record's reading, to confirm). No rule about syntax takes part, and
  no stored pattern holds such a pair. So no stored rule changes with
  how the pair is taken out of the parts, which is open in the record
  (the reader, or the core).
- "On each definition" covers what this design does with one rule about
  syntax that compiles to several rules: (b) compiles to two, and each
  holds the name. A name can therefore hold several definitions, and
  nothing here assumes one name is one rule.
- A rule need not have a name. It is found by the relation it concludes;
  a rule about syntax, by its word (part 5).

**The value of a name** (**proposed**): the keyword he wrote,
`:hello/world`, so that `(?d dialog.meta/name :hello/world)` finds it as
written. The revision before his decision stored an entity,
`name:hello/world`, after a reviewer's finding that a name stored as
text "sorts among every text on the branch" in the order read by value,
so a replica that asks for one name fetches leaves of unrelated text.
A keyword sorts among keywords, beside the other names of its
namespace, and all names are one range in the order read by attribute.
That is less apart than an entity under `name:` and it matches his
words. The alternative is the entity. What would make the proposal
wrong: a measurement showing that finding by name on a partial replica
fetches much that is not a name. Not measured.

**An effect's name leaves its body.** Today an effect's name and
trigger are fields of its `induce` body and so inside its hash: "part
of what it is, so two effects of one body under two names are two
rules" (`rust/dialog-query/src/rule/canonical.rs:122-124`). That was a
call of a session accepted by a coordinator on 2026-12-20, not his
(`design/notation-requirements.md:1892` on `docs/notation-requirements`),
and its reason was that "a peer cannot rename a rule". His decision
reverses it for the name, and his words of 2026-12-23 answer the
reason: "I don't think there is real defense available besides not
giving write access to untrusted peers". The first version of this
document proposed the same and the revision before this one withdrew
it for that recorded reason; it is now his decision. What follows
(**proposed**, each to confirm):

- The body's `label` holds the trigger only. The trigger stays: it
  changes what the rule does (the record's reading, to confirm).
- A body without a name is already a body of format 6: "neither is set
  for a rule written without them, whose identity is what it was"
  (`canonical.rs:128-131`). So no format changes. A body that holds a
  name is refused by the strict read once 6 is released without it.
- `dialog.rule/name` (`rust/dialog-corpus/src/tree.rs:1665`) is no
  longer written. It was derived from the body, and the body no longer
  holds it. `dialog.rule/trigger` stays.
- Revoking an effect by name reads `dialog.meta/name` by value, one
  range, and then retracts each definition found. Today it reads the
  name from each decoded body. Not measured either way.
- Bytes: in the body a name costs its text and the key that holds it;
  as a fact it is one fact of about 76 bytes, held in three orders. So
  a named effect is a little larger stored, and one body under two
  names is stored once where it was stored twice. Not measured for an
  effect.
- One body under two names is one rule with two name facts. It goes
  when its last name does (R67).
- The migration is in part 7. No release has written a name into a
  body: v0.5.0 is of 2026-11-19 and the name came on 2026-12-20.

**The scheme of an entity.** Raised by him, 2026-12-24, and not
decided: "BTW perhaps entity URI schemes between inductive rule and
deductive rule should be different also". Today both are `rule:<hash>`.
The kind is inside what is hashed, "so an inductive rule never collides
with the deductive rule of the same body"
(`rust/dialog-query/src/rule/inductive.rs:255-257`), and the entity
does not say which it is.

What it would give: with a name on each definition a form gives, the
two holders of one name could be told apart without reading a body or
an index fact.

**Proposed**: `induce:<hash>` for an inductive rule, and `rule:` stays
for a deductive one. Every named effect's entity moves anyway, since
its name leaves its body, so the inductive side pays for the change
once. A deductive rule's entity is left alone: nothing about it
changes, and its entity is what its index facts, its name facts and a
map's `gives` are keyed on. A rule about syntax is a deductive rule and
keeps `rule:`.

The alternative is for the scheme to name the core form: `deduce:`,
`induce:`, `claim:`. It reads better and it moves every stored
deductive rule, in every store, for a rename: one more migration of
v0.5.0's rules, with their index facts written again. The other
alternative is to change nothing: the kind is read from the index
facts (`dialog.rule/trigger` for an effect, `dialog.syntax/takes` for a
rule about syntax), which a peer can write wrongly and the body
corrects. What would make the proposal wrong: if he wants the scheme to
say the core form for every kind, at that cost. The reference is one of
the four functions a format fixes (part 2.4), so either change is made
before format 6 is released or it is a new format. It is choice 9.

**Displacement.** His words, 2026-12-05: "if you have a concept with
same name and canonicalized head it retracts existing one and asserts
new one". Of a rule: "If you define rule with same head but different
body that I don't think should displace existing rule unless it has
same name & it's the only name". And 2026-12-24: a name is "mostly
there to find them in order to print or retract or replace".

**Proposed**: when a definition is evaluated under a name, then in the
same commit every other definition of the same head that holds that
name loses it, and one that is left with no name is retracted, with its
index facts. The head of a rule about syntax is the word it takes and
the relation it concludes. The first version stored the name facts and
left this for later; a reviewer showed what that meant: an edited rule
about syntax left the rule before it in force, and both expanded every
form.

- *An edit.* `app/overdue` is changed and evaluated again. The new
  rules are asserted with the name. The old ones lose their only name
  and are retracted. A rule the edit did not change is the same entity
  and stays.
- *Two replicas edit at once.* Each retracts the old rule and asserts
  its own. Merged: the old is gone and both new rules hold the name.
  Both are in force, as "alternatives by head". If they conclude
  different expansions of one form, that is a conflict, reported by
  entity on both replicas alike (#1235).
- *Another head under the same name* is not displaced. What several
  definitions under one name mean is R14.
- *A peer's name fact.* A name is a fact any writer can add. A peer can
  name another's unnamed rule, and the next evaluation under that name
  then retracts it. The peer could have retracted it directly.
- *A rule with no name* stays until it is retracted by its entity, as
  today. Written again in an edited form, it stands beside the edit as
  an alternative by head.

**How a rule is shown.** By its current name fact, so a rename shows:
"if I say renamed concept / claim projected source should be reflecting
new name" (R66, 2026-12-05). Where it has none now, by the name the map
says it had: "still can display `<original name>#<hash_segment>`"
(R67). A conflict names each rule by its name and a segment of its
hash, and by its relation and the segment where it has no name (the
record, 2026-12-24).

**A concept's name** is the relation it concludes
(`concept.todo/pending`), inside its body, as built. Renamed, it is
another rule, and a rule that uses it by the old name reads a relation
nothing derives. That is how the engine composes rules today and is
not changed here (part 12, reading 5). It agrees with his words: "rules
are identified by relation".

## 5. Finding and fetching on a partial replica

His words, 2026-12-23: "syntax rules that are not used should not be
replicated"; "Sure we need to index them"; "we do want those
definitions to fall in the same tree region so we'll often end up
bringing more definitions once fetching some and avoid roundtrip for
each"; "we need to ensure that design works with partial replication
because it's fundamental".

**Why not under `dialog.rule/*`.** A reviewer read what the engine does
with facts under those names. Checked here against the code:

- a cold lookup of any rule hints the whole `dialog.rule/*` region to
  be fetched (`rust/dialog-repository/src/repository/branch/session.rs:2702-2722`);
- a session's first read of a derived relation reads the whole
  `dialog.rule/derives` range, whatever the relation
  (`gather_derivations`, `session.rs:3179-3201`);
- a commit scans `dialog.rule/on` and `dialog.rule/reads`
  (`transaction/induce.rs:1058-1066`);
- any change to a rule fact renames the rules root
  (`rust/dialog-repository/src/rules.rs:526-528`), which every session
  keys its rules by;
- the report of what is set aside reads every rule (`every_rule`,
  `session.rs:3724-3760`).

Each is right for rules that queries of data evaluate. With 4,000 rules
about syntax stored there, a replica that only reads data would pay for
all of them. So (**proposed**) rules about syntax are filed under
`dialog.syntax/*`, which none of the five reads. The alternative is to
file them as rules and change those five places in the engine first
(choice 4). The spike had recommended the same: "Not under
`dialog.rule/*`" (`design/macros/partial-replication.md`).

**What a compile reads.** A compile holds forms. For each word a form
applies, and to a fixpoint:

1. `dialog.syntax/takes` by the value `word:<w>`: the rules of the
   word. One range of keys in the order by value
   (`rust/dialog-corpus/src/key.rs:203-222`).
2. `dialog.syntax/source` on each entity found: the bodies.
3. For each relation of a form that a body reads and that is not
   written by the driver: `dialog.syntax/derives` by the value
   `on:<relation>`, then step 2 for what it finds, then this step
   again.
4. For each short name a form writes: `dialog.meta/name` by value, then
   `dialog.claim/source` on each entity found.
5. When an expansion gives a form of a word not yet read, steps 1 to 4
   for that word.

Specification 001: "A replica fetches the rules of the operators that a
source text applies, and the rules of the relations those rules read."
The first version stopped at step 2 and refused by word only; a
reviewer showed that the rules of a relation read were outside both the
fetch and the refusal. Step 3 is that.

**A range is read whole or the compile is refused.** A block of a range
that is neither held nor reachable is an error of the read, never a
shorter answer. The compile is refused and names the word or the
relation. It never goes on with the rules a replica happens to hold,
which is what the specification proposes for its open point. Not tested
(part 11, case 30).

**The index is checked against the body.** A rule is in force for a
word only if a `takes` fact says so and its body has that word in its
premise over `syntax.form/operator`. The same for `derives`. A fact the
body does not bear out is not used and is reported. A body no index
fact leads to is in force for no compile on any replica, so replicas
agree; it is reported when the rules about syntax are asked for whole,
which reads them all and is paid by who asks.

**Measured, with what is stored under this design**
(`it_syncs_the_ordinary_rule_a_rule_about_syntax_compiles_to`): one
replica stores the 7 rules that (a), (b) and (c) compile to, each with
its `takes` fact, and two `takes` facts for `app/overdue` that no body
bears out, and pushes to a local S3 server. A second replica pulls the
head, holding no block. It finds 3 index facts for `app/overdue`, sets
2 aside, and reads the one body of 876 bytes (as the lowering writes
it today), in 2 requests. The engine
decodes it, its identity is its entity, and it encodes again to the
bytes written. The facts are under `design.` names and plain selects;
the second replica does not compile a form with the rule, since the
driver has no entry that takes a compiled rule (part 10).

**Measured at size, with smaller bodies** (`stored_definitions_fetch.rs`,
bodies of 301 to 703 bytes, sixteen rules of the word asked for):

| rules on the branch | find by the index | then the 16 bodies, each on its entity | every body, cold |
|---|---|---|---|
| 400 (187 KB of bodies) | 2 requests | 8 more: 10 | 14 |
| 4,000 (1.87 MB of bodies) | 3 requests | 15 more: 18 | 134 |

A reviewer reproduced these numbers. They are not this design's at
size: its bodies are 827 to 1,856 bytes, two to three times larger, so
fewer lie in a leaf and the counts in the third column rise toward one
request a body. Not measured again. What does hold from it: the index
is 2 to 3 requests, and the bodies of other words are not fetched.

**Bodies under their word.** A copy of each body under its word,
`(word:<w> dialog.syntax/body <body>)`, made the 16 bodies one range: 2
requests at 400 rules and 2 to 3 at 4,000 over the runs, for one more
fact a rule holding the body a second time. **Not proposed for the first steps**; it can be added with
no change to a body or an identity (choice 12). His bar, 2026-12-23:
"we should only consider this if it would make a real difference",
said of a separate index partition. No requirement states what a cold
compile may cost, so "a real difference" cannot be judged here.

## 6. Convergence, and what a replica cannot read

His words, 2026-12-23: "all replicas must converge that's the primary
goal of dialog and we can't make decisions undermining it". In the same
entry he narrowed it: "I don't expect others evaluating same source l,
but if two replicas evaluated same forms from same state they should
converge and not diverge". R2: "Data a replica did not write … never
stops it opening, reading, committing or syncing; what it cannot use is
set aside and reported where a query can see it."

(The first version cited the first sentence as R26. R26 is "Layers
converge", 2026-12-13. A reviewer found it.)

**What has to converge, as read here.** Stored facts merge as facts and
are not this design's to make converge. What this design must hold is:
*two replicas that compile the same forms at the same root never
compile one of them two ways.* "The same state" is read as the root of
the branch. The release a replica runs is not part of it
(**proposed**; choice 3). So where two releases could differ in what
they take a word's rules to be, the one that cannot be sure compiles
nothing for that word.

**One meaning of "in force", for every path.** A rule about syntax is
in force for a compile when all four hold:

1. An index fact leads to its entity, from a word of a form being
   compiled or from a relation that a rule already in force reads (part
   5), and the range was read whole.
2. Under the entity there is a body in a format the release keeps (part
   2.4), which decodes strictly in that format, and whose reference in
   that format is the entity. If several bodies do, they are one rule,
   and any is taken.
3. The body bears the index fact out.
4. The format's check accepts the body, and every relation of a form it
   reads is one the release writes (part 2.3).

A reviewer found that the first version had two paths that could
disagree about a body no index led to. There is one path now: the
index.

**What happens when one of the four fails.** The rule the reviews asked
for is this: *a failure every release must judge alike sets the rule
aside; any other refuses the forms of the word.*

| what is found | reported as | alike on every release? | the compile |
|---|---|---|---|
| an index fact, and no body under the entity | `misfiled` | yes: the same facts at the same root | goes on without it |
| a body that is not the envelope `{"format": N, "rule": …}` | `undecodable` | yes: the envelope never changes | goes on without it |
| a body in a format the release keeps, whose reference in that format is not the entity | `forged` | yes, among releases that keep the format; one that does not keep it refuses the word, below | goes on without it |
| a valid body that does not bear the index fact out | `misfiled` | the same | the fact is not used |
| a body in a higher format than the release keeps | `newer` | no | **refuses forms of the word** |
| a body in a format the release no longer evaluates | `older` | no | read through its migration in memory, where the release still has the format's decode and reference; else refuses the word |
| a body labelled with a format it does not decode strictly in | `undecodable` | only once strict reading is pinned (part 7) | refuses the word |
| a body the check refuses (`ill-typed`, `needs`, `cycle`, `unlike`, `reserved`, `placed`, `channel-conclusion`, or a premise that reads a fact that is not of a form) | the code it has today (`rust/dialog-repository/src/rules/error.rs:145-160`) | no: the analysis is a release's code, and three of these depend on the other rules | refuses the word |
| a body that reads a relation of a form the release does not write | `layout` (**proposed**) | no | refuses the word |
| a range of the index, or a body, that cannot be reached | not a verdict | no | the compile is refused, naming the word (part 5) |
| a second body under the entity, of any kind, beside one that satisfies 2 | reported with its own code | it changes nothing | goes on with the rule |

"Refuses forms of the word" means: the check refuses each form of that
word, naming the rule and the reason, and every other word compiles.
For a rule found through `derives`, the words refused are those whose
rules read the relation. The replica opens, reads, commits and syncs as
before. The refusal says what to do: upgrade, or retract the rule.

The first version said that `forged`, `undecodable` and an unfiled rule
were "set aside alike on every release" and refused the word only for
`newer` and `older`. A reviewer showed four ways that was false of the
code it built on, `judge` (`error.rs:315-377`): a body under the wrong
entity is `Forged` only when its format is the release's latest and
`Older` otherwise (`:358-371`); a body that decodes and does not
compile was no row of the table; strict reading is done by hand for two
constructs and not stated as a rule; and the reference was not tied to
the format. The table above is not `judge`. It is the verdict of the
`dialog.syntax/*` family, a function of the bytes, the entity and the
format's four functions. `judge` as it is stays the engine's for
ordinary rules, where the same four points hold today and are the
engine's to answer; they are listed in part 10.

**Two bodies under one entity.** A reviewer measured it on the engine
as it is (`second_body_tests.rs` on his branch): a body
`{"format": 999}` written beside a real one makes the real rule `newer`
and inert when its bytes sort first, and is reported nowhere when they
sort last, because the first value is taken
(`rust/dialog-repository/src/rules.rs:168-173`). The last row above
answers it for this family: the rule of an entity is any body that
satisfies point 2. No release can compile differently by the other
body, as long as the bytes a reference is taken over mean one rule in
every format (part 7, rule 4). Two bodies can both satisfy it: measured
here, the decoder reads a body whose variables are numbered otherwise
than the canonical spelling numbers them, and gives it the entity of
the canonical spelling (`DESIGN nameless`, "already the canonical
bytes: false"). They are then one rule spelled twice, and either is the
rule.

**Every way two replicas could differ**, shorter than the first
version's table, with what holds now:

| # | the case | what is stored | what each replica does |
|---|---|---|---|
| 1 | One rule written in two spellings | the same rules (measured for the four, part 2.5); two `form:` entities, each with a map | the same |
| 2 | Two releases compile one authored rule to different rules | both sets, under one name; the later evaluation displaces the earlier where one follows the other (part 4) | both are in force where both remain. If both compiles are right, they give equal expansions. If one is wrong, they differ and it is a conflict, reported by entity (#1235): seen, not silent |
| 3 | Two releases read one text as two forms | two rules, each valid | both in force on both replicas |
| 4 | Two releases evaluate one stored body differently | nothing differs | a fault in one of them. The file of part 7 holds bodies with forms and what each expands to, and every release runs it |
| 5 | A peer stores a body that is not spelled canonically | the peer's bytes | the rule is taken from the decoded body and its reference computed from that. Measured for format 6: a body with `~0` written `x0` decodes, its identity is the entity, and it encodes again to the canonical bytes (`DESIGN respelled body`) |
| 6 | Two replicas each move a name to another rule | the name on both new rules | the same on both; two alternatives by head |
| 7 | Two claims under one short name | two contents, each with the name | both, on both replicas: R14's case, and seen |
| 8 | A rule whose expansion does not end | nothing differs | found by a compile, not by a reader of the body. The bound has to be counted in steps and be the same number in every release that keeps a format (#1466). It is part of what a format means |

**What a peer with write access can do.** Stop one word, with a body of
a format no release keeps and an index fact for the word. Write many
index facts for a word on entities with no body: each costs a cold
compile of that word one read. Name another's unnamed rule (part 4).
His words, 2026-12-23: "I don't think there is real defense available
besides not giving write access to untrusted peers". The report names
the rule and the commit names who wrote it. A word with no namespace is
the core's (R40): an index fact for `deduce` or `claim` is not used and
is reported.

**A claim is treated as a rule is**: its content has a format, a
decode, a reference and a check; the same table holds with the short
name in the place of the word, reported under `dialog.claim/invalid`.

**The alternative to refusing**, which is choice 3: set aside only, as
#1189 says today. Then an older release compiles a form without a rule
a newer one applies, both commit, and nothing in either store says the
two differ. It is right if "the same state" includes the release, so
that two releases are not expected to agree. What would make the
proposal wrong is exactly that reading of his correction.

## 7. Versioning and migration

His words, 2026-12-23: "We should absolutely version things so we have
path to migrations when necessary"; and "define a good canonical form
that makes most sense for us and migrate everything to it".

**What carries a version.**

| thing | its version | how it grows |
|---|---|---|
| The envelope `{"format": N, "rule": …}` | none. It never changes | it does not |
| A rule's body | `format`: four functions, fixed for good (part 2.4) | a new number for a change to any of the four |
| The layout of a form | the names of the relations a rule reads (part 2.3) | a changed shape is a new relation name |
| A claim's content | its own `format`, from 1 | a new number for each type added |
| An index fact, a name fact | the attribute's name | a changed meaning is a new attribute |
| The source map | none | new keys; each key decodes apart; a key never changes meaning. Nothing that runs reads it, but the one migration of part 3 |

**Rules for formats** (**proposed**; 1 to 3 accepted from reviewers):

1. A body is written in the lowest format whose four functions give
   this rule these bytes under this entity. So a format that only adds
   a construct leaves other rules written as before, and a format that
   spells otherwise is written for every rule from then on. The first
   version said "the lowest format that can say it" and "a changed
   spelling is a new format" without this, and a reviewer showed they
   could not both hold.
2. A release reads a format strictly: a construct the format does not
   have is refused under that label, even if the release knows it from
   a later one.
3. A release that stops evaluating a format keeps its decode and its
   reference, and reads such a body through the migration in memory.
   `upgrade_rules` then rewrites bodies when an embedder chooses to,
   and no word waits for it.
4. The bytes a reference is taken over mean one rule in every format. A
   later format never gives an existing spelling another meaning.
5. **A file of vectors in the repository, run by every release against
   every format it keeps**: each entry a body in hex, its entity, its
   verdict (a rule, `forged`, `undecodable`, the check's code), and for
   a rule about syntax some forms with what each expands to. It holds a
   body labelled N with a construct of N+1, and a body one analysis
   would refuse. A change that alters a line for a format some release
   has written is a new format. `design-vectors.txt` on this branch is
   its first 22 entries, with entity and length and no verdict or form
   yet.

**What 0.6 migrates from v0.5.0.** What `Branch::upgrade_rules` does
today (`rust/dialog-repository/src/repository/branch/upgrade.rs`):
bodies of earlier formats reinstalled in format 6 under their canonical
identity, a concept's `dialog.concept/transient` marker, attributes
under their earlier identities. v0.5.0 stored no rule about syntax, no
claim content, no name fact and no map, so this design adds nothing to
that run for them.

**An effect's migration**, after his decision "Outside identity" (part
4). The record names this design as where it is said.

- *A store written by a release.* v0.5.0 is of 2026-11-19; an effect's
  name went into its body on 2026-12-20. A reviewer showed that v0.5.0
  stores no named effect. So no released store holds a body whose
  entity moves for the name.
- *A store written by a build since 2026-12-20* can hold an effect with
  its name in its body. **Proposed**: `upgrade_rules` reads such a body,
  writes `(… dialog.meta/name :<name>)`, stores the body again without
  the name under the entity it then has, and withdraws the old entity's
  facts, `dialog.rule/name` among them. The alternative is to do
  nothing: the strict read refuses the body, the effect is set aside as
  `dialog.rule/invalid`, and it is back when its source is evaluated
  again. That is cheaper and loses effects silently for whoever ran
  such a build. Which stores exist was not looked for.
- *If inductive rules take the scheme `induce:`* (part 4, choice 9),
  every stored inductive rule moves, named or not, v0.5.0's among them.
  `upgrade_rules` already withdraws and writes again the `dialog.rule/`
  facts of a rule it reinstalls; here it does so for each inductive
  rule. In a v0.5.0 store nothing else is keyed on a rule's entity. An
  earlier release reads a format 6 body as `newer` under either scheme.

**A migration that moves an identity.** `upgrade_rules` withdraws, from
an entity whose rule it reinstalled under another identity, every fact
under `dialog.rule/` and nothing else (`upgrade.rs:745-778`). A
`dialog.meta/name` fact on the old entity, and a `dialog.source/gives`
that names it, would be stranded; a reviewer found it. **Proposed**: a
migration that moves an identity moves the name facts and rewrites
`gives` in the same run, and leaves one fact on the old entity,
`(rule:<old> dialog.meta/moved rule:<new>)`, so that what a peer writes
about the old entity afterwards can be led to the new. In 0.6 this
covers nothing stored, since no ordinary rule has such a fact before
format 6. It is the rule for the next format.

**Rules about syntax** are not under `dialog.rule/`, so `upgrade_rules`
as built never reads them. They need no migration while releases keep
format 6 and write layout 1. When a layout is dropped, a rule is
compiled again from `written` in its map (part 3).

**"Migrate everything to it", as steps.** Ordinary rules and concepts
are in format 6 after `upgrade_rules`, as today. Rules about syntax,
claims, names and maps are first stored by this design, and nothing
earlier exists to migrate. An embedder runs `Branch::upgrade_rules`
once, as for 0.6 without this design. Whether format 6 *is* the "good
canonical form" he asked for is a reading and is listed in part 12
(reading 2). The first version leaned on "his plan of 2026-12-06";
that document, `design/stored-definitions/plan.md`, is a build plan
written for him, to which he agreed.

## 8. What is open in stage A, and whether this depends on it

**Relations on a form (#1464).** Decided by him on 2026-12-24, after
the reviews:

- Pairs left to the rule of the word are ruled out: "I would not like
  syntax rule to be aware of all relations user may want to assign to
  the expanded form."
- Labels (`name:`) are dropped: "I'd like to ditch labels".
- Not `^name v`: "I did not realize it misaligned with what clojure
  did so I don't like it".
- "Use at sign": `@key value` among the form's parts.
- `:in` on a fact stays as it is: "It's just a keyword / named
  parameter." Decided by it (R45, R46).

- A rule about syntax may read them: "I would say allow reading them
  and if they read they become almost like decorators in other
  languages, however if exposing that is a lot of work I'm ok with
  leaving it out or deferring until core parts are done".

Still open in the record, none of it his words yet: who takes `@key
value` out of a form's parts, the reader or the core; whether `:name`
in a core form is from now on written `@name`; what a form that gives
no definition does with it. A back-link, which he wished for the same
night, is deferred in the record as an interim to confirm; nothing
stored here stands in its way, since it would be one more fact, about
another entity. And the record's reading, to confirm: a
keyword among a call's parts is a part in order and no pair, so the
pattern `... {?key ?value}` and the interim relations
`syntax.form/keyed` and `syntax.form/after-keywords` fall away.

The first version's part 8 offered "pairs read by the rule of the
word" as an open way, the same day he ruled it out. A reviewer found
it.

**What is stored**, for (a), whose template writes a fact; (c), whose
pattern asks for pairs with `... {?key ?value}`; and a template
`` `(app/do #{(assert ?x)} @name :x (p)) ``:

| | under his decision | what an open point would change |
|---|---|---|
| (a) | the 827 bytes of part 2.3 | nothing |
| (c) | not needed in this shape: a rule no longer has to carry pairs. The four rules of the port that read `... {?key ?value}` do so only for that (`tests/fixtures/core-form.clj:62-73`) | if a keyword among a call's parts stays a pair after all, (c) is the four rules of part 2.7 and reads the interim relations |
| the `app/do` template | if the reader takes the pair out, the template's value holds a node for it beside the parts; if the core does, `@name` and `:x` are two parts in order and the core takes them out of the form the template gives | which of the two nodes a stored template holds. So a rule whose template writes `@key value` is not stored before that is settled |

So (a) is the same whatever is still open, and so is every stored rule
whose pattern asks for no pairs and whose template writes no `@key`.
**This design depends on the open points in two places**: a rule that
reads the interim relations, which under the record's reading go; and a
template that writes `@key value`. Neither is stored until its point is
settled (part 2.3), and nothing else waits. No pattern is given such a
pair, so no stored pattern moves.

All of that holds only while a call's value keeps the shape it has
today, which is the reader's to keep or change (part 2.3, "Layout 1
cannot be pinned yet").

**A rule that reads a form's `@key value`** reads it as a fact about
the form, `(?f dialog.meta/name ?n)`, among the facts of the form the
driver writes for one compile. So the layout gains one fact of the form
for each `@key value`, under the relation the key names. The form's
value does not change by it, if the pair is taken out of the parts
before the value is made.

Whether that is layout 1 or later (**proposed**): either, safely, and
his words allow later. What makes later safe is already a row of part
6's table: a release refuses the word of a rule that reads, of a form,
a relation the release does not write and no rule in force derives. So
a release without this meets a newer release's rule with a refusal
that names the rule, and never compiles the form as if the rule were
not there. The condition is that the commit's check and the reader of a
peer's rule both go by a list of the relations of a form the release
writes, not by a name's prefix: `dialog.meta/name` and `my/name` do not
say by their names that they are read of a form. What would make this
wrong: if he wants a rule that reads a relation nothing gives to stay
inert without refusing its word, as an ordinary rule does today
(`DeductiveRule::needing`). Then a read of a form's `@key` has to be
stored under a relation whose name says it is the layout's.

A stored rule that reads one is larger by one premise, and its word
still finds it. It is not stored before the reader's change is built.

`:in` in a template, `` `(?e :foo/bar ?v :in :session) ``, is two more
parts of the fact in the value, as it is read today. Nothing moves.

**A comma** (#1497) is a blank inside a map and a list by his words
("We could also ignore , in the map and list"), and after `@key* value`
it gives another value. Today a comma is part of a word: `:greeting,`
reads as the keyword named `greeting,` (the record's read of the
reader). So the value of a form that writes a comma changes when this
is built. No rule shown here writes one. A stored rule whose template
holds one would hold the word as read today, which is one more reason
that the reader's change comes before rules are stored.

**`...` as one node (#1408).** A stored pattern's rest is the engine's
own, `{"...": X}` beside `list` or `map`, and holds nothing of the
reader's node. The reader's node is in a stored value only where a
template gives a form that itself writes `...`, which is a rule about
syntax that writes a rule about syntax. Such a rule should not be
stored before #1408's open calls are confirmed
(`design-clauses.md`, 2026-12-23). No other stored rule depends on it.

**The three features of #1465.** Here the dependence is new with this
version. Specification 001 lists `after`, `each` and `collection/apart`
as "features added to rules to get there, each open until Irakli
confirms it as a feature of rules". Under the withdrawn design no
stored rule held them. Under this one a stored rule does. He answered
two of the three on 2026-12-24:

- *A list pattern that names its last items*, `[?first ... ?between
  ?last]`: "Take as spelled". Its stored key is `after`
  (`rust/dialog-query/src/pattern.rs:1089-1092`).
- *A pattern for each item of a run*: "Without each". It is written
  `[?head ... [?id ?qty]]`: the one form right after `...` describes
  every item, and `... ?rest` is its plain case. The record: "the
  notation's reading changes; the engine's side does not". Its stored
  key is `each`, "in place of `...`" (`pattern.rs:1094-1096`). Six of
  the 11 proposed bodies hold it: those of (b) and (c).
- For both the record says that taking the feature is not approving
  the code: the engine's change "has had no independent review; that
  review comes before a merge".

**The stored key `each`** (**proposed**: keep it). His decision is of
what an author writes. A body is not read by authors, the engine's side
is said not to change, and a rename moves six entities for no change in
what runs. One thing has to hold with it, and belongs to the review
that code is owed: a run whose pattern is a plain variable has one
stored spelling. By his rule `... ?rest` is the plain case of `...
PATTERN`, so `each` over a bare variable would say what `...` over it
says. Either the strict read refuses that, or the canonical spelling
writes it as `...`. Whether today's decoder accepts it was not checked.
The alternative is one key: a run is `{"...": PATTERN}` always, and
`each` goes. That is one construct fewer in the body, a change to an
unreviewed part of the engine, and the six entities move. What would
make keeping it wrong: if the review finds the two keys cannot be kept
from saying one thing twice.

**`collection/apart` is not taken.** His words: "I think I'm still not
sure I understand why we need such formula and specifically why do we
need it to produce every possible variant. Would making element order
in set deterministic provide a better solution here e.g. order could be
by the element hash and taking apart would be more like taking apart a
list". The question put back to him, whether a set pattern's plain
variables take the members in the set's own order, is not answered.

The order he asks for is already in the layout. The value of a set
node keeps its entries "in the order of its members", by the bytes each
member has as a value, "and not as written"
(`rust/dialog-notation/src/syntax.rs:1094-1113`). It is the same for
every spelling of the form and on every replica. What his proposal
would make of what is shown here:

- *(b)'s two rules*: nothing. `#{... ?fact}` names no member. It is
  compiled today to a list pattern over the set's entries with `each`,
  and none of the 22 bodies holds `collection/member` or
  `collection/apart` (checked in `design-vectors.txt`). Its two rules
  come from the set that may be empty, which is step 0's fault and step
  6's work, not from taking members apart.
- *`#{?m}`, and `#{?first ... ?rest}`*: a list pattern over the
  entries, one match, no formula. `?first` is the first member by
  content. Not measured.
- *`#{(item ?a) (other ?b)}` in two orders*: unchanged. A member
  written with a shape still has to be looked for among the members,
  since the order says nothing of where it sits. The two orders are two
  stored rules with the same answers today (measured, part 2.4), and
  stay so until the canonical spelling orders a set pattern's shaped
  members, which is the identity work a reviewer described.
- *Two plain variables*, `#{?a ?b}` and `#{?b ?a}`: two rules that
  mean two things, as `[?a ?b]` and `[?b ?a]` do. `?a` is the first
  member by content in one and the second in the other. That is the
  cost the record names: which member a variable takes is fixed by
  content, not by anything the author sees.
- *Step 6* gets smaller. A set pattern of plain variables needs no new
  kind of pattern and no new identity work: it is a list pattern, which
  the labelling reads, and alike variables are told apart by their
  place, so the search a reviewer measured for alike members does not
  arise for them. What stays in step 6: shaped members, a map pattern
  that is closed, a key that may be absent.

One authored rule compiles to other bytes before and after such a
change, so it is settled before a release stores a rule whose pattern
names a set's members. All of this is in format 6, which is not
released: **each feature a stored body uses is confirmed, and its code
reviewed, before a release stores a rule that uses it.** What is left
of it for him is choice 5.

**The engine's gaps (#1407) and the bound on a match (#1466).** A gap
decides which rules a release can compile whole, and so which it can
store. A rule the engine cannot evaluate whole is refused where it is
defined, with the error that exists ("not yet supported on the
engine"). It is not stored in some other form. The port of the core
form runs on the engine alone today, with 37 of 447 compared parts
differing from the faster match in 23 listed entries (`engine-gaps.md`).
Those 23 are where a stored rule would mean something the faster match
does not give, and each has to be closed or listed as a refusal before
rules are stored. The bound is part of what a format means (part 6,
case 8).

## 9. What it costs

**Bytes.** Entity, attribute and value counted once. Bodies are
measured (`DESIGN nameless`, `VECTOR nameless-…`); the other facts are
computed
from the lengths of their parts.

| definition | as written | stored bodies | facts, before the map | bytes, before the map | the withdrawn design |
|---|---|---|---|---|---|
| (a) | 113 | 1 of 827 | 4 | about 1,180 | 5 facts, 740 |
| (b) | 185 | 2: 1,369 and 1,361 | 8 | about 3,430 | 5 facts, 828 |
| `app.do/induce` | 307 | 4: 301, 302, 1,779, 1,856 | 16 | about 5,680 | 5 facts, about 1,150 |
| (c) | 221 | 4: 1,470 to 1,634; not stored yet (part 2.3) | 16 | about 7,620 | 5 facts, 928 |
| ordinary rule | 46 | as today: 4 facts, 546 (body 185) | and a name where named | | the same |
| concept | 78 | as today: 5 facts, 808 (body 362) | and its claim, a name | | the same |
| claim | 40 to 76 | a content of 67 to 139 | 2 | about 220 to 290 | 1 fact |

The facts counted are a `source`, an index fact, a name and a `gives`
for each compiled rule. The map is one fact more, on the `form:` entity
the `gives` facts are on. Its size is not measured; where it holds `written`, that part is
576, 956 and 1,128 bytes for (a), (b), (c) (part 3).

A fact is written in three orders with its value in the key up to 4,096
bytes (`rust/dialog-corpus/src/key.rs:203-222`), so each body is held
three times: (a)'s 827 bytes are about 2.5 KB at rest. This design
makes that cost three to thirteen times what the withdrawn one made
it.

**Facts.** One more fact cost `rule-install` 9.3%, about 148 thousand
instructions, for each rule that carries it: "Almost all of that cost
is the tree write of the extra fact, which no smaller encoding avoids"
(`design/notation-requirements.md:1847-1859`). A compiled
rule about syntax writes a `source` and an index fact, where the same
rule under `dialog.rule/*` writes 5 or 6 (`STORED`: 5, 10 and 24 facts
for the rules of (a), (b), (c)): it writes no `conclusion`, `reads` or
`derives` fact of the engine's, since no query of data evaluates it.

**Instructions to install.** Not measured: the install is not built.

**To load. Measured as time** (`what_lowering_at_load_costs`, 200
rounds, this machine; the least and the most of six runs of the test;
on the bodies as the lowering writes them today, each about 50 bytes
larger than what is proposed):

| rule | decode its stored bodies (this design's load) | read its text, compile it and check it (the withdrawn design's load, and the cost of defining it) |
|---|---|---|
| (a) | 0.7 to 1.3 ms (1 body) | 6.1 to 10.0 ms |
| (b) | 2.6 to 4.2 ms (2) | 13.7 to 21.9 ms |
| `app.do/induce` | 3.9 to 6.5 ms (4) | 21.3 to 34.3 ms |
| (c) | 5.8 to 9.6 ms (4) | 27.2 to 43.9 ms |

It is wall time and moves by a third between runs; the measurements
file holds the last run. Read as: loading a stored rule about syntax
costs a tenth to a quarter of compiling it from its text. That reverses
the withdrawn design's weak point, where every load compiled. The
decode includes the engine's analysis of the body. Building the
driver's queries over loaded rules is not built and not in the time.

**To fetch.** Part 5: 2 requests for one rule of one word among 7
rules; at 400 and 4,000 rules the index is 2 and 3 requests, and the
bodies were measured only at a third of this design's size.

**Perf and replication gates.** By design none moves: no scenario
installs a rule about syntax or compiles on a cold replica
(`rule-install` installs rules built in Rust, with no name and no form,
`rust/dialog-perf/src/scenario.rs:232-234`); no fact is added under
`dialog.rule/*`; and the engine's decode of a body is not changed,
where the withdrawn design added a branch to it. Adding a scenario is a
change to what a gate compares and is the maintainer's. The gates were
not run for this document. It changes no crate's source: it adds two
test files to `dialog-notation`.

## 10. How it is built

Nothing below is built before he has read this design. The record says
so (`design-clauses.md`, 2026-12-24: "Not his, not decided, and nothing
is built from it"; #1189). The first version had a column "before he
answers: yes" for some steps, which contradicted that; a reviewer found
it. Each step names the choices of part 12 it waits for.

**Step 0. What is owed whatever is decided here.** These are faults or
open points in what exists that a stored rule would make permanent.

- *Sets.* Both evaluators answer the empty set wrongly, each in its own
  way (part 2.4). Fix both, with a differential test over the six
  patterns and four forms of that table.
- *Where the engine and the faster match differ*: 23 listed entries, 37
  of 447 compared parts (`engine-gaps.md`). Each is closed, or the rule
  that meets it is refused where it is defined.
- *Format 6 before it is released*: strict reading stated and tested;
  the two places where one format number covers two spellings or holds
  new constructs in place (`rust/dialog-query/src/rule/body.rs:14-19`,
  `:45-49`); `judge`'s `Forged` against `Older` by the release's latest
  format (`rust/dialog-repository/src/rules/error.rs:358-371`); the
  first body taken where an entity holds two
  (`rust/dialog-repository/src/rules.rs:168-173`). Reviewers found
  these in the engine as it is. They hold for ordinary rules today.
- *The features of #1465*: the two he took reviewed before a merge,
  with one stored spelling for a run over a plain variable (part 8);
  the third settled (choice 5).
- *Which rule an answer came from* (part 2.5, choice 7). The record's
  interim is tried and measured both ways, the driver asking each rule
  by itself and the engine saying which rule a row came through, before
  piece 1e is built on either.
- *The reader*: `@key value` and the comma (#1464, #1497), with the
  open points of part 8. A stored rule holds forms as the reader reads
  them.

**Step 1. Store a rule about syntax on one replica and compile with it
on another.** Waits for choices 1 to 7.

| piece | where | what it is |
|---|---|---|
| 1a | `dialog-corpus`, `tree.rs` | the names `dialog.syntax/source`, `/takes`, `/derives`, `dialog.meta/name`; a storage list beside `RULE_STORAGE`. Already reserved by `is_reserved` |
| 1b | `dialog-repository`, `Transaction` | install and withdraw of a compiled rule about syntax. The commit refuses, each with its own error variant: a body that does not decode; one not under its entity; one that reads a fact that is not of a form; one that reads an interim relation; an index fact its body does not bear out |
| 1c | `dialog-repository`, a read on a branch | the rules in force for a set of words: the fixpoint of part 5 with whole-range reads, and the verdicts of part 6 |
| 1d | `dialog-notation`, `syntax_rules/engine.rs` | `Rules` built from compiled rules. Today it is built from forms and keeps the authored patterns and templates beside the compiled rules (`Lowered`, `lower.rs:573-595`). Read here: on the engine-alone path a conclusion with no `:by` key is turned into a form directly and the kept templates are not read (`engine.rs:1415-1426`); the kept patterns are read only by the faster match (`:640-680`). So a constructor from compiled rules and their words looks possible. Not tried |
| 1e | `dialog-notation`, `lower/whole.rs` and the driver | a conclusion that holds the value alone (part 2.5), and the driver told by the evaluation which rule an answer came from |
| 1f | `dialog-notation`, the driver's rounds | each round asks 1c for the words its forms apply |

Tests: the two-replica test through the real install and the real
compile, as a cross-target test (a native-provisioned S3 server, the
client on native and wasm); each refusal of 1b performed as a writer
and asserted by its variant; each row of part 6's table written as a
peer's data, through the path a peer's data takes, with the assertion
that the replica still opens, other words compile as before, and the
rule is reported.

*Against a reviewer's finding that the first version's step 1 needed
more of the engine than it listed.* That step needed: a labelling over
a form's nodes, with a compile to check an identity; about 36 places
that match on a pattern's kind; `UnboundVariable`
(`rust/dialog-query/src/rule.rs:793-833`) for a template's own
variable; `judge` changed. This step needs none of them: the engine's
`Pattern`, body, labelling and `judge` are not touched. What it does
need is the table above, six pieces, and I estimate it at five pull
requests. The pieces I am least sure of are 1d, which was read and not
tried, and 1e, which since his decision of 2026-12-24 rests on
something not built. If the driver asks each rule by itself, 1e is a
change to the driver alone and the estimate holds. If the engine has to
say which rule a row came through, that is a change to what the engine
answers, which is the kind of work the reviewer's finding warned of,
and I cannot estimate it from what I have read. One point of the reviewer's list still stands: the relations of
a form (`syntax.form/*`, `syntax.rule/*`) are not under `dialog.` and
so are not reserved. Whether a fact of one of them written into a
branch can reach a compile was not read. Specification 001 has
conformance cases for it ("A fact of an expansion is refused", "A
peer's fact of an expansion is set aside"), and they belong in this
step's tests.

*What of step 1 was run.* A prototype outside the engine
(`it_syncs_the_ordinary_rule_a_rule_about_syntax_compiles_to`): real
compiled bodies stored by plain asserts under `design.` names, found by
the index on a replica holding no block, decoded and checked by the
engine's own functions (part 5). Not run: the install and its
refusals, the fixpoint, the verdicts, a compile with loaded rules.

**Step 2. Names and displacement** (part 4). Waits for choices 8 and
9. `@key value` taken out of a form's parts and written as facts on
each definition the form gives; an effect's body without its name,
`dialog.rule/name` no longer written, and the migration of part 7; the
commit's displacement; retract by name.

**Step 3. The map** (part 3). Waits for choice 11. `form:` entities
with `gives` and `map`; checks 1 and 2; printing; `dialog.source/invalid`.
It replaces #1185's `dialog.source/names`, to which no migration is
owed (R3: "nothing landed after it is migrated"); a reader can take an
old fact as a map of names alone.

**Step 4. Claims** (part 2.7). Waits for choice 10.

**Step 5. The warning** when a name in a stored template resolves
otherwise than when the rule was stored (part 2.6). Waits for choice 2;
under way B this step is the larger work of that way instead.

**Step 6. The engine's patterns gain what makes one authored rule one
rule**: a set pattern, a map pattern that is closed, a key that may be
absent. If a plain variable in a set pattern takes members in the set's
own order (choice 5), that part is a list pattern and needs nothing new
(part 8). Each is a feature of rules with its own design and its own
identity work, where the reviewer's findings on sets and on the search
apply (part 2.4). New rules then compile to one rule. Nothing stored
moves.

**Step 7. With the next format**: the forwarding fact of a migration
(part 7), and the vectors file grown to verdicts and forms.

**His to add later**: bodies under their word (choice 12); way B
(choice 2).

## 11. Conformance cases

Each is a setup and what passes. **M** is measured on this branch, with
the test; **B** is to build with the step named. Refusals are asserted
by their specific variant, never by "is an error".

*The stored form.*

1. **M** (a) compiles to one rule. With the name out of its conclusion
   its body is the 827 bytes of `design-vectors.txt` under
   `rule:5ewXUfZL…`; as the lowering writes it today, 876 bytes under
   `rule:3QBNgwmf…` (`what_one_rule_lowers_to_alone_and_among_others`,
   `what_a_stored_rule_is_without_its_name_in_the_conclusion`).
2. **M** Each of the 22 bodies of the four rules, 11 either way,
   decodes with the engine's decoder, is stored as its entity, and
   encodes again to the same bytes (the same tests).
3. **M** Each of the four rules compiles to the same entities alone and
   with the other three beside it.
4. **M** Each of the four rules written with other variable names and
   another order of premises, members and entries compiles to the same
   entities.
5. **M** (a) with the name out of its conclusion is one entity under
   the name `app/overdue`, under `app/late`, under no name and in
   another spelling. **B, step 1**: the lowering writes it so. (Today a
   rule with no name is another rule for each spelling, measured.)
6. **B, step 2** The same rule under two names is one entity with two
   name facts.
7. **M** `#{}` and `#{?m}` compile to two rules
   (`what_a_set_in_a_pattern_compiles_to_today`).
8. **B, step 0** On both evaluators: a pattern `#{}` takes `(app/x #{})`
   and refuses a set of one member; `#{?m}` takes a set of one member
   and refuses the empty set. (Today each evaluator fails one half,
   measured.)
9. **M** `#{(item ?a) (other ?b)}` written in either order takes the
   same forms on both evaluators. It is two stored rules today.
10. **B, step 1** A rule the engine cannot evaluate whole is refused
    where it is defined, and nothing is stored.
11. **B, step 1** A rule that reads `syntax.form/keyed` or
    `syntax.form/after-keywords` is refused for storing, by its own
    variant, and works for the source text that defines it.
12. **M** A stored compiled rule's conclusion has cardinality many
    (`"cardinality": "many"` in the body of case 1).

*Finding and fetching.*

13. **M** A second replica holding no block finds the rule of
    `app/overdue` among 7 by its index fact and reads its body in 2
    requests (`it_syncs_the_ordinary_rule_…`).
14. **M** An index fact on an entity with no body, and one on a rule of
    another word, are not used (the same test: 2 of 3 set aside).
15. **B, step 1** Both are reported under `dialog.syntax/invalid` as
    `misfiled`, and the compile gives what it gives without them.
16. **B, step 1** A rule of `app/do` that reads `:app.do/assert*` brings
    the rules that conclude it, found by `derives`, and theirs.
17. **B, step 1** A replica that reads data only, opens a session and
    asks one derived relation fetches no block of `dialog.syntax/*`,
    with 4,000 rules about syntax stored.
18. **B, step 1** A compile of one word among 4,000 rules, with real
    names and the real install: the count of requests is recorded.
19. **B, step 1** A rule that concludes one of the core's relations of
    a form and reads no form by a pattern is refused where it is
    defined (choice 6).

*Convergence and what cannot be read.*

20. **B, step 1** For each of: no body, not the envelope, a body under
    the wrong entity in format 6: written as a peer's data, the rule is
    set aside and reported, forms of its word compile without it, and
    every other word compiles as before.
21. **B, step 1** For each of: a body `{"format": 999}`, a body the
    check refuses, a body labelled 6 that holds a construct format 6
    does not have: forms of its word are refused at the check, naming
    the rule; every other word compiles; the replica opens, reads,
    commits and syncs.
22. **B, step 3** With every map deleted, every compile gives what it
    gave.
23. **B, step 1** An entity with a real body and a body
    `{"format": 999}`, in each order of their bytes: the rule is in
    force, and the other body is reported. (On the engine as it is,
    for ordinary rules: inert in one order, unreported in the other,
    measured by a reviewer.)
24. **B, step 1** A body spelled otherwise than canonically, under its
    entity: it is that rule. (**M** for an ordinary rule of format 6,
    `DESIGN respelled body`.)
25. **B, step 1** Two releases' vectors: every body of the vectors file
    gives its entity and its verdict on the release under test.
26. **B, step 1** A fact of `syntax.rule/expansion` written into the
    branch by a peer reaches no compile.

*Names.*

27. **B, step 2** A rule about syntax is edited and evaluated again
    under its name: after the commit the old rules are not stored, the
    new are, and a form of the word expands once.
28. **B, step 2** Two replicas edit one named rule at once: merged,
    both new rules hold the name, the old is gone, and a form both
    match with different expansions is reported as a conflict naming
    both entities, on both replicas alike.
29. **B, step 2** A rule with two names loses one by an evaluation
    under it: it stays.
30. **B, step 1** A compile that cannot reach a block of a word's index
    range is refused, naming the word, and writes nothing.
31. **B, step 2** A rule that was renamed is printed with its name now;
    one with no name now is printed as `<name it had>#<hash segment>`.

*The map.*

32. **B, step 3** A map whose `written` does not hash to its `form:`
    entity is not used and is reported under `dialog.source/invalid`.
33. **B, step 3** A peer's map whose text, compiled, gives other
    records than `gives` names: the record is printed from its body
    with stored names, and the map is reported.
34. **B, step 3** (a) is printed back as written, from its compiled
    rule and its map, on a replica that did not write it.
35. **B, step 3** A form laid out two ways is checked twice: one map
    value remains.
36. **B, step 3** A map with a key the release cannot decode: the other
    keys are used.

*Claims.*

37. **M** Two record claims of other members are one engine declaration
    and two contents; the members in another order are one content
    (`richer_claims_as_attribute_declarations`).
38. **M** Each of seven claims printed from its content and checked
    again is the same content.
39. **B, step 4** A claim's content of a format the release does not
    keep: forms that write its short name are refused, naming the
    claim.

*Versions.*

40. **B, step 7** A migration that moves a rule's identity moves its
    name facts, rewrites `gives`, and leaves the forwarding fact; a
    name a peer writes on the old entity afterwards is reported with
    the new entity.
41. **B, step 1** A v0.5.0 store, upgraded as today, then synced with a
    replica that stores rules about syntax: `upgrade_rules` on either
    touches no fact of this design.

*His decisions of 2026-12-24.*

42. **B, step 2** `@name :todo/finish` on a form that gives an `induce`
    and a `deduce`: each holds `(… dialog.meta/name :todo/finish)`.
    `@my/name :hello` gives `(… my/name :hello)` on each.
43. **B, step 2** `@doc/tag* :greeting, :lobby` gives two facts, the
    same two as the relation written twice.
44. **B, step 2** One effect written under two names is one entity with
    two name facts, and its body holds no name. Retracting one name
    leaves it in force; retracting the last retracts it.
45. **B, step 2** A store that holds an effect with its name in its
    body, upgraded: the name is a fact, the body is stored without it
    under the entity it then has, and no fact is left on the old
    entity.
46. **B, step 1** Two rules of one word that give different expansions
    of one form are refused as a conflict that names both, each by its
    name and a segment of its hash, or by its relation and the segment
    where it has no name. The same rule stored by two authors is one
    entity and no conflict.
47. **B, step 2**, if choice 9 is taken: an inductive rule is stored
    under `induce:<hash>`, a deductive rule under `rule:<hash>`, and a
    v0.5.0 store upgraded holds no inductive rule under `rule:`.

## 12. For the maintainer

### The choices that are his, in the order they block

Each is one question that can be answered without reading anything
else, a case, the two answers with what each gives, what is proposed,
and what he has said before. Choices 1 to 7 have to be answered before
a release stores a rule about syntax, since each changes what the
stored bytes are or what a replica does with them. The rest block one
later step each.

**No longer choices here**, since he decided them on 2026-12-24 (part
4): how a relation on a form is written ("Use at sign"); what it is a
fact about ("On each definition"); whether a name is part of a
definition's identity ("Outside identity"); what tells two rules apart
("canonical rule entity"); several values of one relation ("Take the
comma"); whether a rule about syntax may read a form's `@key value`
("allow reading them"); and two of the three features of #1465 ("Take
as spelled", "Without each"). The revision before those decisions listed the second as a
choice and proposed what he then decided.

**1. What is stored for a rule about syntax.** *When a rule about
syntax is stored, is what is stored the ordinary rules it compiles to,
which the engine runs as they are, or the rule as its author wrote it,
which every replica compiles each time it loads it?*

- The case: `app/assert-each`, 185 bytes as written.
- Compiled (**proposed**): two rules, 2.7 KB; a load decodes them, 3 to
  4 ms; identity and every check are the engine's as it is; printing
  the rule back needs the source map.
- As written: one stored rule of 0.4 to 1 KB; each load compiles it, 14
  to 22 ms; the engine, or a new canonicalizer, has to learn the kinds
  of node a form has; printing needs no map.
- He said: "1. Store compiled form the most efficient representation
  for evaluating. 2. We store source mapping info that allow us to show
  original syntax user wrote so that we can show on search or when we
  quarantine rules" (R66, 2026-12-05). "inversion should be
  implementation detail
  like JIT to boost evaluation, but everything should still work
  without it that is to say we need to fill engine gaps" (2026-12-23).
  "fixing it in the engine helps us here and everywhere else as opposed
  to having something here and not in the query engine" (2026-12-23).
  And, not decided: "I think my main concert with "authored" is what
  happens if someone adds another rule could it break or behavior ?"
  (2026-12-23). Under either answer a rule added later for a word
  changes what later forms of that word compile to, and never what was
  compiled before. Choice 2 is the rest of that worry.

**2. A name inside a stored rule's template.** *After a rule about
syntax is stored, a relation or a word that its template names comes
to mean something else on the branch. Does a form compiled with the
rule afterwards get the new meaning, or the meaning the name had when
the rule was stored?*

- The case: ``(deduce (?f :syntax/expansion `(?t :todo/overdue true))
  (?f :syntax/form `(app/overdue ?t)))`` is stored while
  `:todo/overdue` is claimed to hold one value. Later it is claimed to
  hold many. Then `(app/overdue :thing/one)` is compiled.
- The new meaning (**proposed** for the first steps): a fact of the
  many-valued relation, with a warning that the rule was written
  against another claim. It is what the specification states and what
  runs. A rule added for a word the template names also reaches forms
  written through the stored rule.
- The meaning it had: a fact of the one-valued relation, whatever is
  claimed now. For a word, the rules it had: a rule added later for
  `app/do` does not reach forms written through `app/assert-each`, and
  one retracted later still does. It needs claims stored, a reference
  the core compiles, and pinned sets of rules; none is built (part
  2.6).
- He said: "macros should all be stored in db and references resolved
  an inlined with source mapping capturing name it had amd entity it
  pointed" (2026-11-19). "we inline everything so references aren't
  something we depend on. Because someone may delete one of those and
  rule becomes broken. So we inline but capture reference it came from"
  (2026-12-05). Specification 001, which he has not confirmed in every
  part: "two replicas that compile the same text with different claims
  in force can compile it to different records."

**3. A rule a replica cannot be sure of.** *When a replica finds a
stored rule for a word and cannot read it, or cannot be sure it reads
it as every other replica does, should it refuse to compile forms of
that one word, or compile them without that rule?*

- The case: a newer release stores a rule for `app/do`. A replica on an
  older release compiles `(app/do …)`.
- Refuse (**proposed**): the older replica says "upgrade, or retract
  rule X" for forms of `app/do` and compiles every other word. Nothing
  is ever compiled two ways. A peer with write access can stop a word.
- Without it: the older replica compiles the form as if the rule were
  not there, the newer applies it, both commit, and nothing stored
  shows that they differ.
- He said: "all replicas must converge that's the primary goal of
  dialog and we can't make decisions undermining it … I don't expect
  others evaluating same source l, but if two replicas evaluated same
  forms from same state they should converge and not diverge"
  (2026-12-23). The question under it: does "the same state" include
  the release a replica runs? If it does, the second answer is enough.
  And: "I don't think there is real defense available besides not
  giving write access to untrusted peers" (2026-12-23).

**4. Where rules about syntax are filed.** *Are stored rules about
syntax kept under attributes of their own, which only a compile reads,
or among the rules that queries of data use?*

- The case: a branch holds 4,000 rules about syntax. A replica only
  reads data and asks one derived relation.
- Their own (**proposed**): it fetches none of them.
- Among the rules: as the engine is today, that first read reads 4,000
  `derives` facts and hints their bodies for fetching, and every edit
  of a rule about syntax renames the root all sessions key their rules
  by. Five places in the engine change first (part 5).
- He said: "syntax rules that are not used should not be replicated"
  (2026-12-23). "define a good canonical form that makes most sense for
  us and migrate everything to it" (2026-12-23): the body is the same
  form under both answers; what differs is the name of the attribute
  it is under.

**5. A plain variable in a set pattern.** *Does a plain variable in a
set pattern take the set's members in the set's own order, one match,
as a list pattern takes a list? Or does a set pattern give every way
its members can be taken?*

- The case: `#{?first ... ?rest}` on a set of three members.
- The set's own order: one match. `?first` is the first member by
  content, the same on every replica; the author cannot see which it
  will be. No formula, and step 6 gets smaller (part 8).
- Every way: three matches, and a rule that treats `?first` unlike the
  rest is refused as ambiguous. It needs `collection/apart`, which he
  has not taken.
- Nothing is proposed here: it is his question, put back to him and
  open. What is stored for the rules shown here is the same under both;
  a rule whose pattern names a set's members is not stored before it is
  settled.
- He said: "Would making element order in set deterministic provide a
  better solution here e.g. order could be by the element hash and
  taking apart would be more like taking apart a list" (2026-12-24).
  Decided by him the same day, and no longer part of this choice: "Take
  as spelled" for a list pattern that names its last items, and
  "Without each" for a pattern for each item of a run. The code of
  both has had no independent review.

**6. A rule that concludes an expansion and reads no form.** *May a
rule conclude an expansion or an error of a form without reading the
form by a pattern?*

- The case: ``(deduce (?f :syntax/error* "writes nothing") (?f
  :app.do/writes* false))``. It names no word.
- No (**proposed**): it is refused where it is defined, so every rule
  that concludes one of the core's relations has a word and is found by
  it.
- Yes: it has to be in force for every compile, so every replica
  fetches every such rule always, or a second index by what a rule
  reads is added.
- He said: open; the handover lists it for him (as a reviewer cites
  it, item 5: refused, or an ordinary rule).

**7. Which rule an answer came from.** *Now that a rule does not write
its name into what it concludes, how does a compile know which of a
word's rules gave an expansion, so that a conflict can name its two
rules?*

- The case: two rules for `app/overdue` give different expansions of
  one form. The error has to name both.
- The driver asks each rule of the word by itself: no change to the
  engine; one evaluation for each rule of a word where there is one for
  the word today.
- The engine says which rule each answer came through: one evaluation;
  a new thing in what the engine answers.
- Nothing is proposed: neither is tried or measured. The record's
  interim is that the evaluation supplies the entity and the rule does
  not write it, "to be tried and measured before anything is built on
  it". What is stored is the same under both (part 2.5).
- He said: "identifying rule by name was wrong either way, we should
  have used canonical rule entity to identify them and if two rules
  have same entity then they are the same" (2026-12-24). Of the
  mechanism, when it was put to him as a choice: "I'm bit lost here".

**8. Displacement by name.** *When a definition is evaluated under a
name that another definition with the same head holds as its only
name, is that other one retracted in the same commit?*

- The case: `app/overdue` is edited and evaluated again.
- Yes (**proposed**): one rule is stored afterwards.
- No: both are in force, and every form of the word expands twice until
  someone retracts the old rule by its hash.
- He said: "if you have a concept with same name and canonicalized head
  it retracts existing one and asserts new one"; "If you define rule
  with same head but different body that I don't think should displace
  existing rule unless it has same name & it's the only name"
  (2026-12-05). "a definition goes when its last name does.
  Alternatives are by head" (R67). A name is "mostly there to find them
  in order to print or retract or replace" (2026-12-24). Not said by
  him: what the head of a rule about syntax is (proposed: its word and
  the relation it concludes), and what holds for the same name on
  another head (proposed: nothing is displaced).

**9. The scheme of a rule's entity.** *Should the entity of an
inductive rule begin otherwise than the entity of a deductive rule?*

- The case: `app/do` with both `:assert` and `:deduce` gives an
  `induce` and a `deduce`, and `@name :todo/finish` is on each. Asked
  what is called `:todo/finish`, a replica gets two entities.
- `induce:<hash>` for an inductive rule, `rule:` kept for a deductive
  one (**proposed**): the two are told apart by reading no body. Every
  inductive rule's entity moves, once, in the migration that already
  moves every named effect.
- A scheme for each core form, `deduce:`, `induce:`, `claim:`: the same
  and it reads better; every deductive rule in every store moves too.
- No change: both are `rule:`; the kind is read from an index fact or
  the body.
- He said: "BTW perhaps entity URI schemes between inductive rule and
  deductive rule should be different also" (2026-12-24). Not decided.

**10. Claims.** *Is a claim stored now, as a content of its own, or not
stored yet?*

- The case: a second replica compiles `(?m :chat/say {:text "hi"})`
  and does not hold the source text that claimed `:chat/say`.
- Stored (**proposed**): the form is checked against the claim, on
  every replica alike.
- Not yet: no claim is in force there, and the form is checked against
  nothing or refused. Rules about syntax can still be stored.
- He said: nothing decided. The requirements list it as open decision
  11: "Whether claims are stored and synced … none on record". Not
  said by him either: what two claims under one short name mean
  (proposed: both are stored and seen; which is in force is R14's).

**11. The source map.** *Is the source map synced to other replicas,
with positions counted from the start of the definition's own form and
not from its document?*

- The case: a peer's rule is set aside on a second replica.
- Yes (**proposed**): it is reported with the names as written and
  "lines 1 to 2, columns 2 to 38 of the rule as written".
- Kept by each replica: the second replica reports stored names,
  `?~1`, and no position.
- Positions in the document as well: a map changes whenever text above
  a definition changes, and a document needs an identity no requirement
  gives it.
- He said: R66, quoted in part 3. The milestone's demo says "the same
  names and location" on the second replica; this reads "location" as
  the place within the definition. One thing to weigh: the map is on an
  entity of the form as written. Asked on 2026-12-24 where a relation
  written on a form lands, he chose "On each definition" over "a stored
  entity for the form with each definition pointing at it". That was
  said of relations, not of the map, and the map describes the one form
  that was written; but if he wants no entity for a form at all, the
  map is one fact on each definition instead.
- The bytes of that, counting the map's `written` part alone (576, 956
  and 1,128 bytes for (a), (b), (c), part 3) with the facts that carry
  it: (a) 759 on the form's entity against 642 on its one definition;
  (b) 1,256 against 2,044 on its two; (c) 1,662 against 4,776 on its
  four. Each is held in three orders. The rest of the map is not
  measured and repeats in the same way. With no entity for the form,
  nothing says that two definitions came from one form but their maps
  holding the same `written`, and the first check of part 3 has
  nothing to hash against.

**12. Bodies under their word.** *Should each stored rule's body be
stored a second time under its word, so that a cold compile reads all
the rules of a word in one range?*

- The case: 16 rules of one word among 4,000 rules, on a replica
  holding nothing.
- Yes: 2 to 3 requests. Every body is stored twice.
- No (**proposed** for the first steps): 18 requests, measured with
  bodies a third of this design's size, so more with real ones. It can
  be added later with no change to a body or an identity.
- He said: "we do want those definitions to fall in the same tree
  region so we'll often end up bringing more definitions once fetching
  some and avoid roundtrip for each" (2026-12-23). That is a stated
  preference for the first answer, and the proposal goes against it
  for the first steps only because nothing else depends on it.

### Where this reads him in a way he may not have meant

1. *"Store compiled form the most efficient representation for
   evaluating" (R66, 2026-12-05)* is read as covering a rule
   about syntax itself: its compiled form is the engine rules it
   compiles to. He may have meant the compiled form of a use only.
2. *"A good canonical form … migrate everything to it" (2026-12-23)* is
   read as satisfied by the engine's body, format 6, for every kind of
   rule. He did not name format 6. The build plan that calls it the
   canonical form (`design/stored-definitions/plan.md`) was written for
   him, and he agreed to go ahead with it.
3. *"From same state" (2026-12-23)* is read as the root of the branch,
   without the release. Choice 3 turns on it.
4. *"Inversion should be implementation detail like JIT"* is read as:
   the engine's answer is the meaning, and what is stored is what the
   engine runs. The first version quoted half the sentence for storing
   a rule the engine did not run; a reviewer found it.
5. *"We inline everything" (2026-12-05)* is not done for a use of a
   concept, in the engine as it is: a rule that uses a concept stores
   the relation's name and reads whatever derives it, and a recursive
   concept could not be inlined. A concept's name is the relation it
   concludes, inside its identity, so R67's "a new one is defined and
   the name moved" does not hold of a concept today. This design does
   not change either, and does not decide them: they are his, and
   larger than stored rules about syntax. His words of 2026-12-24,
   "rules are identified by relation", fit a concept as built.
6. *"If I say renamed concept / claim projected source should be
   reflecting new name" (R66, 2026-12-05)* is met for a rule and a
   claim by reading the name fact when printing. For a concept it is
   not met, by reading 5.
7. *"I imagined :pattern to be quasi quoted form not a string"
   (2026-12-23)* holds of what an author writes and of `written` in the
   map. The stored rule holds the pattern as the engine's patterns over
   the form's value: data, and not the quasi-quoted form.
8. *Parsing, analysing and compiling "kind of like eval in lisps"
   (2026-12-23)*, a query that produces the compiled form, is not
   designed here. The first version filed a relation that goes the
   other way under those words; a reviewer found it, and it is dropped.
9. *"Ideally yes, but I might be able to compromise"*, of an expansion
   being expanded again: the rounds as built do it, and nothing stored
   depends on it.
10. *"We would not store source but rather store source mapping info"
    (2026-12-04)*: the map of a rule about syntax holds the rule as
    written, as a value, because the stored rules cannot yet be printed
    back as the rule their author wrote (part 3). That is nearer to
    storing the source than he said. An un-compile removes it; the
    withdrawn design did not need it.
11. *"Outside identity" (2026-12-24)* was said of a name written
    `@name`. It is read here as also deciding that a compiled rule
    about syntax does not hold its name in what it concludes, with his
    words of the same day that a rule is told by its entity and never
    by its name. The record says the same of the lowering's wrapper;
    he has not seen the stored body without it.
12. *"On each definition" (2026-12-24)* was said of a form that gives
    an `induce` and a `deduce`. It is read here as also covering the
    several rules one rule about syntax compiles to, each of which
    holds the name.
13. *`@name` with no namespace gives `dialog.meta/name`* is carried
    from his proposal of the same thing under `#`, and the value is
    stored as the keyword he wrote. The record lists the first as to
    confirm.

## 13. The strongest case against this design

1. **A stored rule depends on how a form is a value.** It reads
   `{:type :application :operand {:items […] …}}` by shape. If a later
   release changes that shape, stored rules read a layout nobody
   writes, unless releases go on writing old layouts or compile the
   rule again from `written` in its map. Then the map, which "nothing
   that runs reads", is needed for one migration. The withdrawn design
   stored the form the author wrote and needed nothing else to migrate.
   What stands against the objection: the value of a form is stored
   data already, wherever a quoted form is kept.
2. **One authored rule is several stored rules.** Nothing stored ties
   them but the map's `gives`, and a name where there is one. A peer,
   or a careless retraction by entity, can remove one of the two rules
   of `app/assert-each` and leave the half that handles a set with
   members; the word then has no rule for the empty set and nothing
   says why. Replicas still agree, since each holds the same half. The
   revision before his decisions of 2026-12-24 proposed a check that a
   group is whole, by a reference written into each rule's conclusion;
   a rule no longer writes anything of itself there (part 2.5), so the
   check is gone. What could bring it back is a fact, `(rule:<h>
   dialog.syntax/with rule:<other>)`, which a peer can also leave out.
   The weakness goes away for new rules when step 6 makes one rule of
   one rule, and never for rules stored before.
3. **It is large.** Three to thirteen times the withdrawn design's
   bytes,
   each held in three orders.
4. **The authored rule is in the map and nowhere else**, and it is
   there nearly as source (reading 10). A map is used
   only after the release that prints it has compiled its text to the
   same records. A release whose compile differs cannot verify another
   release's maps, and prints the compiled rule, which is the layout of
   a form and not what anyone wrote. His words allow some of this
   (2026-12-05: "If I had to compromise I'd probably compromise on
   closeness to written form"), not necessarily this much.
5. **What can be stored is what the engine can evaluate whole.** A rule
   the faster match accepts and the engine cannot run whole works in
   its own source text and is refused for storing. Until the 23 listed
   differences are closed, authors meet that refusal.
6. **Two releases' compiles of one authored rule can both be stored.**
   With names, displacement clears them. Without, they pile up as
   duplicates that mean the same.
7. **Refusing a word gives a peer with write access a way to stop
   it.** Under "set aside only" it has none.
8. **Under the proposed answer to choice 2, a stored rule's meaning
   still follows names**, and his words of 2026-11-19 and 2026-12-05
   read the other way.
9. **Telling which rule gave an answer is not built** (choice 7). The
   name in the conclusion did it, and his decision removes the name.
   If asking each rule by itself is too slow for a word with many
   rules, and the engine cannot say which rule a row came through, the
   stored form has to carry something again, and the entities here
   move once more.

What would send this back to the rule as written: his saying that the
stored thing must be the quasi-quoted form itself, or that a definition
must print back exactly as written with no map. Then the work the
reviewers listed for the withdrawn design is owed: the atoms stated and
pinned, the empty set, the search bounded, and the engine or a
canonicalizer that knows a form's nodes.

## 14. Review findings and what was done

Four reviewers read the first version, one lens each. Their files are
on their own branches. Each finding was checked here against the code
or a test before it was answered; what I took from a reviewer's own
test without running it again is listed under "What was not verified".

No finding turned out to be mistaken. Of 37 findings, 35 are accepted
and 2 are accepted in part (decisions 1, replication 7). Three requests
inside accepted findings are not done, each with its reason: restating
the engine's atoms in this document (identity 2), repairing the
prototype of the withdrawn body (identity 3 and 7), and making resolved
names the proposal (decisions 1).

His decisions of 2026-12-24 came after the findings were answered and
changed parts 2.3 to 2.5, 4, 7 and 8 again. They are listed at the head
of the document. Two answers below were overtaken by them and say so:
decisions 10 (an effect's name) and replication 7 (a name's value). One
proposal made in answer to a finding is gone with them: the check that
a group of compiled rules is whole (part 13, item 2).

**Engine and identity** (`review/stored-definitions-identity`,
`22cdb5bd`, read at `4a39d6d0`). Verdict: "does not hold as written".

| # | finding | what was done |
|---|---|---|
| 1 | `#{}` and `#{?m}` named once are one body | Accepted. The body it breaks is withdrawn (part 2.1). Settled by a test for what is now stored, as asked: they compile to two rules (`what_a_set_in_a_pattern_compiles_to_today`, part 2.4). The same test found both evaluators wrong about the empty set: step 0, case 8 |
| 2 | What decides the names is not in the document | Accepted in substance. No new atoms exist now: identity is the engine's, pinned by 11 vectors of text, body and entity (part 2.4), and "a format fixes four functions" is stated (parts 2.4, 7). Not done: the engine's own atoms are not restated here; they are `canonical.rs` and nothing in them is new |
| 3 | The search grows with symmetries and is paid at every load | Accepted. No search over a form's nodes remains. His numbers and his fix are recorded as what step 6's set pattern has to meet (part 2.4) |
| 4 | Step 1 needs more of the engine than it lists | Accepted. Step 1 is replaced and estimated again against his list (part 10) |
| 5 | Stored nodes are not the reader's tree; one form has several stored spellings | Accepted; the nodes are withdrawn. What it asked for in general, one stored spelling and a strict read, is rule 2 of part 7 |
| 6 | A form pattern under `unless` is not covered | Accepted; the rule it concerns is withdrawn. A compiled rule's `unless` is the engine's, with the engine's scope |
| 7 | Cases and measurements claim more than was measured | Accepted. Every case is marked measured, with its test, or to build (part 11); entities are computed and asserted (part 2.4); the load table says what its times include (part 9). Not done: the assertion his finding names in the prototype's generator is left as it was, since the prototype is the withdrawn body's and is kept only as the record of it (the test file's header says which tests those are) |
| A | Is format 7 needed while format 6 is unreleased? | No format is added (part 2.4) |
| B | The engine learns the notation's nodes, or its own map and list patterns gain sets and closed matching? | The second is taken. It is this version's centre (part 2.1), with the stored form of the three rules in part 2.7 |
| C | The two evaluators disagree on `#{}` today | Confirmed and extended to `#{?m}` (part 2.4); step 0 |

**Fidelity to his decisions** (`review/stored-definitions-decisions`,
`8903ca06`, read at `4f49400f`). Verdict: "does not yet hold".

| # | finding | what was done |
|---|---|---|
| 1 | Names inside a template are stored unresolved | Accepted in part. It is shown to him as choice 2, both ways with bytes (part 2.6), and stated on the first page as something a stored rule's bytes do not fix. Not done: resolved names are not made the proposal, for the reasons in part 2.6. A warning that makes the difference visible is proposed |
| 2 | A claim stored as an attribute's declaration is not the claim | Accepted, and confirmed by measurement before the review arrived (part 2.7). On the first page (point 8); the alternative of not storing claims yet is choice 10; seven claims are stored and printed back |
| 3 | His undecided worry about storing the authored rule is absent | Accepted. Quoted on the first page and in choice 1, with what an added rule changes and what it does not |
| 4 | R67's displacement is deferred | Accepted. Proposed from his words (part 4), choice 8, cases 27 to 29 |
| 5 | `:syntax/expansion` is stored with cardinality one | Accepted. The stored compiled rule has cardinality many (part 2.3, case 12) |
| 6 | "Implementation detail like JIT" quoted for the opposite | Accepted. The whole sentence is quoted where it is used (part 2.1, choice 1), and the design now does what it says |
| 7 | Part 12 leaves out questions that are his | Accepted. A rule with no pattern is choice 6; whether the state includes the release is choice 3; the "before he answers" column is gone (part 10); his findings 1 and 4 are choices 2 and 8; reading 5 no longer decides |
| 8 | Part 8 offers a way he ruled out | Accepted. Part 8 is written again from the record of 2026-12-24 |
| 9 | Four statements misfiled or cut | Accepted. R26 (part 6); "his plan" (part 7, reading 2); "where his words land" is dropped (reading 8); "a real difference" is quoted with what it was said of, and his preference before it (part 5, choice 12) |
| 10 | Requirements not mentioned | Accepted. A rename shows, and `<name>#<hash>` (part 4, reading 6); "Alternatives are by head" (part 4); the quasi-quoted pattern (reading 7); "fixing it in the engine" (part 2.1, choice 1); why an effect's name is in its identity (part 4: the reason is shown; he has since decided, on 2026-12-24, that a name is outside identity, and his words of 2026-12-23 answer the reason) |
| 11 | Whether each question can be answered in a line | Accepted. Part 12 is written again: a question, a case, the answers, his words |

**Source maps, names, migration**
(`review/stored-definitions-source-maps`, `09e5eccc`, read at
`4f49400f`). Verdict: "in part".

| # | finding | what was done |
|---|---|---|
| 1 | An edited rule leaves the rule before it in force | Accepted. Displacement (part 4). The name is now `dialog.meta/name`, outside the rule facts that `settle_at` settles; that a peer's name fact is trusted is said, with his words on it |
| 2 | A map does not say which body it describes | Accepted. `names` holds the hash of the body bytes (part 3) |
| 3 | A migration that moves an identity strands names and maps | Accepted. The migration moves them and leaves a forwarding fact (part 7, case 40) |
| 4 | `expands` assumes one form gives one definition | Accepted. The map is on a `form:` entity that names every record it gave, and holds the form as written where an expansion happened (part 3) |
| 5 | Inside a body a concept, an attribute and an operator are named, not hashed | Accepted as his question: part 2.6, choice 2, readings 5 and 6 |
| 6 | A peer's map can make the text printed back another rule | Accepted. Checks 1 and 2 (part 3), cases 32 and 33 |
| 7 | Each layout is a spelling; maps pile up | Accepted. One map value a form, replaced at each check; `end-line` added; spans keyed by place (part 3) |
| 8 | The bytes cited for the map measure another map | Accepted. Corrected, with his numbers (part 3) |
| 9 | Versions: four smaller things | Accepted. Rule 1 of part 7; the last row of part 6's table; the effect's migration is withdrawn; every key of a map is optional and decodes apart |
| 10 | What cannot be given back | Accepted. Listed (part 3); `names` and `order` changed for two of them; a keyword on a definition is a relation on the form (part 4) |
| 11 | Choice 14 changes no stored rule | Accepted. It is no longer a choice: what a template's own variable is called is the printer's |

**Replicas and hostile data**
(`review/stored-definitions-replication`, `dda04096`, read at
`9cbea4bb`). Verdict: "does not hold as written".

| # | finding | what was done |
|---|---|---|
| 1 | "Set aside alike on every release" is not alike | Accepted. A format fixes four functions (part 2.4); the verdicts are a table with a row for each of the check's codes and one rule for which refuse the word (part 6); the vectors file carries entities and verdicts (part 7); `judge` is left as it is and its four points are listed as the engine's in step 0 |
| 2 | The refusal stops at the word | Accepted. The fetch and the refusal follow the relations read to a fixpoint (parts 5, 6; case 16) |
| 3 | The cold fetch measured is not the design's | Accepted. Rules about syntax are filed apart, which he offered as one of two ways (part 5, choice 4). Measured again with real compiled bodies for 7 rules; not at size (part 5) |
| 4 | Nothing says which body is the rule when an entity holds two | Accepted. Point 2 of "in force" and the last row of the table (part 6), case 23 |
| 5 | `older` refuses the word | Accepted. Read through its migration in memory (part 6; part 7, rule 3) |
| 6 | An unfiled body is found one way and not the other | Accepted. One path, the index (part 6); a body no index leads to is reported to one who asks for the family whole (part 5) |
| 7 | A name is text; a map lies in the body's leaf | Accepted in part. The map is on the `form:` entity (part 3). For the name, the revision made it an entity under `name:`; after his words of 2026-12-24, which write the fact with a keyword, it is the keyword, with the entity as the alternative. A keyword lies among the names of its namespace and not among all text; that this is near enough is argued and not measured (part 4) |
| 8 | Two choices made for him or not shown | Accepted. Choice 3; two claims under one short name are in choice 10 |

**Where reviewers differ.**

- On a name in a template: one reviewer has it as a must-change
  against his words, another as a question for him, since the
  specification has a compile follow the claims in force. It is shown
  as his choice.
- On the engine's reads under `dialog.rule/*`: one reviewer counts the
  changes into step 1; another offers filing apart as the other way.
  Filing apart is proposed.
- On pinning identity: one asks for the atoms in the document, another
  for a file of bodies with entities and verdicts. The file is what is
  done.

## What was not verified

- **Reviewers' tests were read and not run again**: the counts for
  nested alike sets (1,296; 31,104 in 3.7 s; refused after 65,536
  leaves; 12 in 3.5 ms with the fix); one rule, one use, two claims,
  two compiled records; what a canonical body forgets; the map bytes
  477 and 1,343; the second body under an entity on the engine as it
  is.
- **Not built**: the install, its refusals, the fixpoint and the
  verdict table; the map; displacement; way B, whose sizes are
  estimates; `@key value` and the comma; an effect's body without its
  name, and its migration; the scheme `induce:`.
- **The stored body without the rule's name** is made in the test by
  rewriting the body the lowering gives. The lowering does not write
  it, and no driver has evaluated it.
- **Which rule an answer came from** (choice 7): neither way was tried
  or measured.
- **Finding by name** with a keyword as the value, on a partial
  replica: not measured.
- **Whether any store holds an effect with its name in its body**: not
  looked for.
- **Whether today's decoder reads `each` over a bare variable**, and
  what entity it gives beside `...` over the same variable: not
  checked.
- **A set pattern of plain variables** as a list pattern over the
  set's entries: reasoned from the layout
  (`rust/dialog-notation/src/syntax.rs:1094-1113`), not compiled or
  run.
- **The layout** is today's reader's. None of the reader's changes of
  2026-12-24 is built, so no vector here is a vector of layout 1.
- **Read and not tried**: `Rules` built from compiled rules (part 10,
  1d).
- **Not read**: whether a stored fact of a relation of a form can reach
  a compile; the 23 entries where the engine and the faster match
  differ, one by one; which of the port's rules read the interim
  relations beyond the four the record names.
- **Fetch at size** with this design's bodies, real names, the real
  install and hints on: not measured. The numbers at 400 and 4,000
  rules are with bodies a third of the size, under `design.` names.
- **An earlier release** against these facts: reasoned from the code,
  not run against a v0.5.0 store.
- **Times** are wall time on one machine and move by a third between
  runs. No instruction count was taken.
- **Gates**: the perf and replication gates and the workspace-wide
  lint were not run. The two test files pass with and without
  `integration-tests`, and `cargo clippy -p dialog-notation
  --all-targets --all-features -- -D warnings` is clean.
- **The record** is quoted from `design-clauses.md` at `c6f960a1` and
  from `design/notation-requirements.md` on `docs/notation-requirements`
  (lines 1696, 1892, 1900). Specification 001 is quoted from its text on
  `claude/spec-001-inner-forms`; he has not confirmed every part of it.
