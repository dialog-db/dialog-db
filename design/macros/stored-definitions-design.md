# Stored definitions: the design

- Date: 2026-12-24
- Status: a design for review, then for the maintainer to decide. Nothing
  here is decided by being written here.
- The requirements, the options and what is stored today are laid out in
  [`stored-definitions.md`](stored-definitions.md) (called "the laid-out
  document" below). This document chooses one design and carries it
  through. It can be read without the other.
- Every statement of how things are today has a file and line, a
  requirement number (`R…`, in `design/notation-requirements.md` on the
  branch `docs/notation-requirements`), or a test line. Every choice of
  this document is marked **proposed**, with the alternative and what
  would make it wrong.
- "He" is the maintainer, Irakli. His words are quoted with their date.
- Measured means run for this document on this branch
  (`design/stored-definitions`), by two tests:
  `rust/dialog-notation/tests/stored_definitions_design.rs` (lines that
  start `DESIGN`) and `rust/dialog-notation/tests/stored_definitions_fetch.rs`
  (lines that start `DESIGN fetch`). Their whole output is
  [`stored-definitions/design-measurements.txt`](stored-definitions/design-measurements.txt).
  Lines that start `STORED` are the laid-out document's measurements
  (`tests/stored_definitions.rs`,
  [`stored-definitions/measurements.txt`](stored-definitions/measurements.txt)).
- The body this document proposes is not built in the engine. The tests
  build its bytes from the rules' text, with the engine's own labelling,
  and change no crate. Sizes of bodies and what the labelling does are
  measured. A prototype in the test reads a rule back from its body
  alone, and carries one from a replica to a second that held no block,
  which compiles a form with it (part 10). Entities of the proposed
  bodies are not computed and are written `rule:<h>`.

Words used:

- A **form** is one thing the reader reads: `(app/overdue ?t)`.
- A **rule about syntax** is a `deduce` whose premise reads a form by a
  **pattern**, ``(?f :syntax/form `PATTERN)``, and whose conclusion holds
  a **template**, ``(?f :syntax/expansion `TEMPLATE)``.
- A rule's **body** is the one fact that holds what the rule says
  (`dialog.rule/source`).
- **Lowering** is turning a pattern over a form into what the engine
  evaluates today: patterns over the value a form is kept as, and
  premises over facts of the form (`rust/dialog-notation/src/syntax_rules/lower/whole.rs`).

## 1. The design in one page

1. **One shape for every definition.** An entity that is the hash of the
   definition's canonical content. The content. Index facts that dialog
   derives from the content and every reader checks against it. Name
   facts. One source-map fact for each spelling. A rule, a concept and a
   rule about syntax have that shape today under `rule:<hash>`, with the
   content in one body fact. A claim gets it under `claim:<hash>`, with
   a content of its own in one fact: measured, the declaration the
   engine stores for an attribute cannot hold what a claim says (part
   2.7).
2. **A rule about syntax is one stored rule for the one rule its author
   wrote.** Not the one to four rules it lowers to.
3. **Its body is the engine's rule body, with one new kind of pattern: a
   form pattern.** A form pattern says the form the author wrote after
   the backtick. The pattern of the premise and the template of the
   conclusion are both form patterns. This is body format 7. Format 6
   bodies do not change by a byte.
4. **A form pattern is written in the body's own encoding, not as the
   value a form is kept as.** Its nodes are application, word, tuple,
   set, struct and rest. The rule's variables stand in it as the body's
   own variables, and constants as the body's own constants. Nothing in
   it says how a form is laid out as a value, and nothing says how a
   pattern is matched.
5. **Its meaning is the specification's** (specification 001, "Patterns
   and expansions"), **and the engine owns it.** Lowering it to patterns
   over values, or matching it before the engine ("like JIT", his words),
   is planning. Nothing of either is stored.
6. **Identity is the reference of the canonical body, as today.**
   Canonical means: variables named by the engine's labelling, which now
   reads into form patterns; a variable written once is a blank; premises
   are a set; the members of a set and the entries of a struct are in the
   order of their bytes. Names, the source map, the order things were
   written in and the format number are not in identity. Measured: every
   pair of spellings tried gives one body, byte for byte, including two
   set members alike but for their variables, and so does each of 400
   generated rules written twice.
7. **The format number of the body is the version of the pattern
   language.** A body is written in the lowest format that can say it. A
   release evaluates everything of every format it reads. What a release
   cannot evaluate is refused at the check and is in no format it writes.
8. **A name is a fact, never part of a body** (`dialog.rule/name`). A
   conflict names its rules by entity, shown as `<name>#<hash segment>`.
9. **The source map is one fact for each spelling on the definition's own
   entity** (`dialog.source/map`). Only printing depends on it. Identity,
   matching, planning and migration never read it.
10. **A rule about syntax is found by its word**, through an index fact
    (`dialog.rule/takes word:<w>`) that a reader checks against the body.
    Measured on a replica holding no block: finding and reading the 16
    rules of one word takes 10 requests among 400 rules and 18 among
    4,000, where reading every body takes 14 and 134.
11. **What a replica cannot read never stops it.** It is set aside and
    reported. Where another release could read it and so compile a form
    differently (a body in a newer or an older format), forms of that one
    word are refused at the check, naming the rule. Every other word
    compiles as before.

What it costs, in one line: one authored rule is one stored rule of 301
to 703 bytes of body (measured), where lowered rules are 876 to 6,420;
a load that evaluates on the engine alone pays the lowering then, 2.5 to
25 ms a rule on this machine (measured), which a stored lowered rule
would not pay.

## 2. The stored form, exactly

### 2.1 The vocabulary, and why this one

Three vocabularies were worked through on the rules of part 2.7.

| | 1. Engine patterns over the value of a form | 2. The author's form, inside the engine's body (**proposed**) | 3. The whole definition as the value of a form |
|---|---|---|---|
| What the pattern is stored as | `{"match": {"map": …, "list": …}}` over the tree `{type: :application, operator, operand}`, plus premises over `syntax.form/*` facts | `{"match": {"form": …}}`: the form as written, nodes of the body's encoding | a composite value: the canonical `(deduce …)` form |
| Stored rules for one authored rule | 1 to 4 (measured: (a) 1, (b) 2, (c) 4) | 1 | 1 |
| Body bytes, rules (a), (b), (c) | 876; 1,422 + 1,414; 1,531 + 1,523 + 1,687 + 1,679 (`STORED a/0`, `b`, `c`) | 301; 385; 485 (`DESIGN a`, `b`, `c`) | 576; 956; 1,128 as written, before any canonical spelling (`STORED … authored`) |
| Identity depends on | the lowering of the release that stored it; the layout of a form's value; how keyword pairs are read; which gaps of the engine are filled | the form the reader read | the form the reader read, and the layout of a composite |
| Two spellings one identity | names: yes. Set members in another order: no (#1480, measured). The rule's name: in identity (#1481, measured) | yes (measured, part 2.5) | not built; the labelling of part 2.5 would serve |
| A fix to the lowering | changes stored bodies and identities; the authored form is gone | changes nothing stored | changes nothing stored |
| The engine must | already does | know what a form is | read forms as its rule bodies |
| Ordinary rules | unchanged | unchanged | every body and identity changes |

Two questions are tangled in "which vocabulary", and they come apart:

- **At what level is the pattern said**: as the author's form (2 and 3),
  or as what a release's translator made of it (1)?
- **In what encoding is the definition written**: the engine's body, a
  dag-cbor descriptor in one bytes value (1 and 2), or a composite value
  (3)?

**Proposed: the author's form, in the engine's body.** The reasons, in
the order they weigh:

1. **What is stored should be the thing whose meaning is specified.**
   Specification 001 says what a pattern over a form means. Nothing says
   what the lowered rules must be: they are the output of a translator
   that is a week old, differs from the notation's matcher in 37 of 447
   parts of the differential test (`design/macros/engine-gaps.md`), and
   has gaps left. Under 1, every bug fixed in that translator changes
   stored bodies and their identities, and the form to translate again is
   no longer stored. Under 2 and 3 a fix changes nothing stored.
2. **Convergence.** "All replicas must converge" (2026-12-23, R26). Under
   1, two releases whose lowerings differ store two sets of entities for
   one authored rule, and each holds the other's as rules it would not
   have written. Under 2 the stored body is a function of the form the
   reader read and of nothing else.
3. **It is not a custom form.** His words, 2026-12-23: "I do not think we
   should make custom forms for the syntax rules which increases
   decoherence, on the contrary if we find a need for a thing in syntax
   rule we probably have a need for it in regular rules". A regular rule
   already holds a quoted form as a constant (the measured body of (a)
   under 1 holds two, `composite:map`). A form pattern is that constant's
   counterpart with variables in it, as a map pattern is the counterpart
   of a map constant ("A pattern stands where a value does",
   `rust/dialog-query/src/pattern.rs`). Any rule may hold one, over any
   relation whose value is a form.
4. **Size, measured**: 301, 385 and 485 bytes of body for (a), (b), (c),
   in one rule each, against 876, 2,836 and 6,420 in one, two and four.
5. **Against 3: the encoding.** 3 says the same thing as 2 in a composite
   value. It costs what #1185 measured ("building a composite and its
   reference for every rule installed cost a rule install a third of its
   instructions", `rule/source.rs` on `feat/notation-integration`), it
   ties every identity to the layout of a composite, and it changes the
   bytes and identity of every ordinary rule. What it buys, a query
   reading into a definition with ordinary patterns, part 2.6 gives
   another way.

**Where the second vocabulary is wrong as it was first put.** It was put
to this document as "the pattern held as the quoted form", a form's
value inside the rule body, "variables renamed by the same labelling".
With the pattern as the *value* of a form (the bytes a `quote` constant
holds), three things break:

- The labelling cannot rename a variable inside a constant's bytes
  without decoding the composite and encoding it again. The layout of a
  form's value (`rust/dialog-notation/src/syntax.rs:1042-1157`) then
  becomes part of every rule's identity.
- A set inside a form's value is in the order of its members' bytes
  (`syntax.rs`, near line 1103), and a member's bytes hold its variables'
  names. The order would follow the names, and the names are what the
  labelling is choosing. It is circular unless sets are handled apart,
  as part 2.5 does.
- A pattern is not a value. ``(?f :syntax/form '(app/x ?t))`` means the
  form that is literally `(app/x ?t)`. ``(?f :syntax/form `(app/x ?t))``
  means any form `(app/x …)`. If both were stored as a constant, a
  constant's meaning would depend on the premise around it.

So the vocabulary of 2 is right and its carrier was wrong. The carrier
has to be a kind of pattern, with the rule's own variables in it.
Measured, the same patterns as values come to more bytes than the whole
proposed body: the two quoted forms of (c) are 927 bytes as values, and
the body that holds both is 485 (`DESIGN c`).

**The alternative, and what would make this choice wrong.** If the
engine must not know what a form is, the choice is vocabulary 1 with the
lowering fixed by specification and versioned by the format number. That
is wrong for the reasons above unless the engine's patterns over values
are expected to be complete and stable soon. If "a good canonical form
that makes most sense for us" (2026-12-23) means one encoding for every
definition, readable by a query as stored, the choice is 3 and part 12
says what changes.

### 2.2 The facts of a definition

A rule, a concept or a rule about syntax, on the entity
`rule:<base58 of the reference of its canonical body>`:

| attribute | value | today |
|---|---|---|
| `dialog.rule/source` | bytes: the body, part 2.3 | yes (`RULE_STORAGE`, `rust/dialog-corpus/src/tree.rs:1658-1667`) |
| `dialog.rule/conclusion` | the concept entity it concludes | yes |
| `dialog.rule/derives` | `on:<relation>`, each relation it writes | yes |
| `dialog.rule/reads` | `on:<relation>`, each relation it reads | yes |
| `dialog.rule/induces`, `/on`, `/trigger` | for an inductive rule and an effect | yes |
| `dialog.rule/takes` | `word:<operator>`, the word of each form pattern in a premise; one fact for each | **new** (the laid-out document's S1; the spike's index) |
| `dialog.rule/name` | the name, as text; one fact for each name | exists for an effect only (`tree.rs:1665`); **new** for every named rule |
| `dialog.source/map` | bytes: one source map, part 3; one fact for each spelling | `dialog.source/names` on `feat/notation-integration` (#1185); **grown and renamed** |

Every fact but the body is derived from the body, or is a name or a map.
A reader checks each derived fact against the body: an index fact the
body does not bear out is not used and is reported (part 6).

A claim, on the entity `claim:<base58 of the reference of its content>`,
all **new**:

| attribute | value |
|---|---|
| `dialog.claim/source` | bytes: the content, dag-cbor, part 2.7 |
| `dialog.claim/name` | the short name a use writes, as text, such as `todo/text` or `badge/tag*`; one fact for each name |
| `dialog.source/map` | as for a rule |

**Who writes these facts.** Every name here is under `dialog.`, and such
a name is reserved in this release and in every earlier one: an
application's write of one is refused at the commit with
`ReservedRelation` (`is_reserved`,
`rust/dialog-corpus/src/tree.rs:1761-1763`). The engine writes a rule's
facts as its own (`RULE_STORAGE`, `tree.rs:1658-1667`). The release that
builds this adds `dialog.rule/takes`, `dialog.source/map` and a claim's
two names to what the engine writes. So a local writer cannot forge an
index fact or a name through the checked API, and a peer can, since its
data arrives written (part 6).

**What an earlier release does with them.** It holds them as facts it
does not read. As read here, it loads a rule by `dialog.rule/derives`
and then `dialog.rule/source`
(`rust/dialog-repository/src/repository/branch/session.rs:3179-3201`)
and does not list a rule entity's other facts; this was not run against
a v0.5.0 build. When it retracts a rule it withdraws the rule's storage
and leaves what it does not know: "A fact under `dialog.rule/` that is
no rule's storage, a peer's `dialog.rule/x`, is no index of a rule: a
commit does not withdraw it"
(`rust/dialog-repository/src/repository/branch/transaction/withdraw.rs:304-308`).
So it leaves the index fact and the map. Those are then facts on an
entity with no body: not used, and reported as `misfiled` (part 5). A
branch that two releases write collects such facts, and nothing reads
them wrongly.

### 2.3 The body

The envelope is today's (`rust/dialog-query/src/rule/body.rs:1-6`):

```
{ "format": 7, "rule": { "deduce": writes, "when": [premise, …] } }
```

in dag-cbor, as one bytes value. Today every body is written in format 6
(`WRITES_FORMAT`, `body.rs:118`). Formats 4 and 5 lived side by side:
"A body is written in the lowest format that can say it, so a rule that
holds a pattern is written in format 5 and every other rule in format 4
… byte for byte as the release before wrote it" (`body.rs:32-36`).
**Proposed**: formats 6 and 7 live side by side the same way. A rule
with no form pattern is written in format 6 as today, byte for byte, and
only a rule that holds a form pattern is in format 7.

**What format 7 adds.** Where format 5 and 6 allow a pattern under
`match` (a premise's `is`, a write's `is`, a formula's cell;
`body.rs:15-17`), format 7 allows one more kind:

```
{ "match": { "form": NODE } }
```

| node | as written | as stored |
|---|---|---|
| variable | `?t` | `{"?": {"name": "~1"}}`, the body's variable |
| blank | `_`, or a variable written once | `{"?": {}}` |
| constant | `:todo/overdue`, `true`, `"x"`, `7` | the body's constant: `{"entity:": "todo/overdue:"}`, `{"boolean:": true}` |
| word | `app/overdue`, `assert` | `{"word": "app/overdue"}` |
| application | `(op a b)`, named parts `{k v}` | `{"apply": NODE, "items": [NODE, …], "terms": {"k": NODE}}`; `items` and `terms` are left out when empty |
| tuple | `[a b]` | `{"tuple": [NODE, …]}` |
| set | `#{a b}` | `{"set": [NODE, …]}`, members in the order of their bytes |
| struct | `{k v}` that is not an application's named parts | `{"struct": [[NODE, NODE], …]}`, entries in the order of their bytes; with `... rest` among its keys, `"...": NODE` beside `struct` |
| rest | `... form` | `{"...": NODE}` |

Nine kinds. A node is the reader's tree
(`rust/dialog-notation/src/syntax.rs:640-667`), said in the body's
encoding. The keys of constants end in `:` and the keys of nodes do not,
so no node reads as a constant.

Two things the reader does today show in the stored form, and are the
reader's, not this design's (measured, `DESIGN b`, `DESIGN c`):

- A struct whose keys are all keywords, written as a part of an
  application, is read as the application's named parts.
  `(app/do {:effect … :when …})` is stored with `terms`.
- A struct with a rest in it stays a struct. `(app/do {:when … ... ?keys})`
  is stored with one item, a `struct` with `"..."`.

**What a form pattern means.** In a premise, ``(?f :r `P)``: the value of
`:r` on `?f` is a form, and it matches `P` as specification 001 says a
form matches a pattern, binding `P`'s variables. In a write,
``(?f :r `T)``: the value written is the form `T` filled from the
bindings, as the specification says a template is filled. The relation
is any relation whose value is a form. `:syntax/form` is one.

**What a body may hold.** A release writes in format 7 only what its
engine evaluates. A construct of the pattern language the engine cannot
evaluate yet is refused at the check with a specific error (R1), and is
not in format 7. When the engine gains it, it enters a later format
(part 7). So for every release: if it reads format N, it evaluates every
body in a format up to N.

The canonical spelling of part 2.5 is part of the format too. A release
that would spell a rule of format 7 otherwise (keep a variable written
once, sort members another way) would give one rule two bodies, so such
a change is a new format and never a new way to write an old one.

### 2.4 What the hash is taken over

Today a rule's identity is the reference, under `RULE`, of a map: its
kind with `{assert: set of writes, retract}`, `when` as a set of the
premises' references, `unless`, `needs`, and for an effect `name` and
`trigger` (`rust/dialog-query/src/rule/reference.rs`,
`rule/canonical.rs:121-138`). A premise is referenced by its wire form
read as a structure, a constant by its own reference.

**Proposed**: a form pattern is referenced the same way, node by node. A
`set`'s members are referenced as their references in sorted order, and
a `struct`'s entries likewise, so the order of members is not in the
identity even in principle. A member that stands twice counts twice:
they are not referenced as a set of references, which would make two
members one (part 2.5, rule 4). An application's items and a tuple's
items are a list: their order is meaning.

| in the identity | not in the identity |
|---|---|
| every node, word and constant of every pattern | the names of variables |
| which variable stands where, after labelling | the order of premises |
| the relations read and written, and their cardinalities | the order of a set's members and a struct's entries |
| `unless`, `needs`, an effect's `trigger` | whether a variable written once was `_` or a name |
| | the rule's name (**proposed** for an effect too, part 4) |
| | the source map, the index facts |
| | the format number, and the bytes of the body as such |

The format number is not in the identity today either: `reference.rs`
reads the rule, not its envelope. A reader checks a body against its
entity by computing the identity from the decoded rule (`stored_as`,
`rust/dialog-query/src/rule/deductive.rs:787`).

### 2.5 The canonical spelling of a pattern and a template

The rules, in the order they are applied when a rule is stored:

1. **A variable written once in the whole rule is a blank.** It binds
   nothing anything reads. The engine does this for a premise today
   (`canonical.rs`, `once_used`). So `{:when … ... ?keys}` and
   `{:when … ... _}` are one body (measured, `DESIGN b-induce` and its
   respelling).
2. **Variables are named `~0`, `~1`, … by the engine's labelling**
   (`dialog_query::rule::canonical::labelling`, `canonical.rs:1032`), over
   the whole rule: its conclusion, its premises and the inside of every
   form pattern. The labelling looks at where each variable stands.
   Where parts have an order, a variable's place is its position: the
   third item of an application, the named part `when`. A member of a
   set has no position. So each member is given to the labelling as a
   thing of its own, tied to its set and to nothing else, and the order
   the members were written in is nowhere the labelling looks. The same
   holds for an entry of a struct whose key has a variable in it.
3. **Where nothing tells two variables apart, the labelling tries each
   naming, spells the body under each, and keeps the smallest**
   (`canonical.rs`, `search`). It skips a naming that a symmetry already
   found makes the same as one tried.
4. **The members of a set and the entries of a struct are sorted by
   their bytes** under the names chosen. The reader refuses a set
   written with two equal members. Two members can still come out equal
   after rule 1: in `#{(item ?a) (item ?b)}` with neither variable named
   again, both are `(item _)`. Both are kept, since the pattern asks for
   two members, and the rule is not the rule that asks for one
   (measured, `two-blank-members`: 330 bytes against 301).
5. **Premises are sorted by their bytes, one of each**, as today.

The function is public and was written to be given such things: "Anything
that names variables apart from their spelling may give it atoms of its
own" (`canonical.rs:147-152`). It is not changed.

Measured, each pair one body byte for byte (asserted by
`the_three_rules_about_syntax_as_proposed` and
`members_and_keys_in_either_order_are_one_body`):

| spellings | result |
|---|---|
| (a) with `?f ?t`, and with `?form ?todo` | one body, 301 bytes |
| (a) with `:name :app/overdue`, and with no name | one body: the name is not in it |
| (b) with its named parts and variables in another order | one body, 385 bytes |
| `app.do/induce` with other names, its four premises and its named parts in the opposite order | one body, 703 bytes |
| (c) with other names and its struct's entries in another order | one body, 485 bytes |
| `#{(first ?a) (second ?b)}` and `#{(second ?y) (first ?x)}` | one body (`set-order`). Under the lowered rules these are two entities (#1480) |
| `{:when ?w :effect ?e}` and `{:effect ?effect :when ?when}` | one body (`key-order`) |
| a template's own variables under other names | one body, 381 bytes (`own`, below) |

**Over generated rules.** The pairs above were chosen by hand. Measured
over 400 generated rules (`generated_rules_in_two_spellings_are_one_body`):
patterns of calls and tuples with and without a rest at their end, sets
with and without a rest, and structs with and without a rest and an
entry whose key is a variable, two levels deep, with sets whose members
are alike but for their variables, and templates that name some of the
pattern's variables in places with an order and in sets, and a variable
of their own. Each rule written twice, the second time with
other names for every variable and with every set's members and every
struct's entries in another order. Every pair is one body, byte for
byte. The 400 rules hold 397 rests and give 370 different bodies (the
other 30 are small rules the generator made twice), 7 needed a search,
the most bodies the search spelled for one rule was 3, and none was
refused (`DESIGN generated`; under another seed, 16 needed a search and
every pair was again one body). The generator does not keep its rules meaningful:
the property is of the labelling and the spelling. The other direction,
that two rules that differ never share a body, needs no search for a
counterexample: the body is a spelling from which the rule is read back,
whole but for the names of its variables and the order of parts that
have none. Two rules that share a body are read back as one rule.

**Two members alike but for their variables.** Three cases, all
measured:

- *The template tells them apart.* Pattern `#{(item ?a) (item ?b)}`,
  template `(app/both ?a ?b)`, and the same with template
  `(app/both ?b ?a)`. These are one rule: swapping the two names turns
  one into the other with its members in the other order. One body
  (`set-alike`). The labelling settles it with no search, since `?a` and
  `?b` differ by their place in the template.
- *Nothing tells them apart.* Pattern `#{(item ?a) (item ?b)}`, template
  `(app/both #{?a ?b})`. One body in both spellings (`set-tied`), after
  the search spelled 3 bodies.
- *Two rules that differ in meaning stay two.* Pattern
  `#{(first ?a) (second ?b)}` with template `(app/both ?a ?b)`, and with
  `(app/both ?b ?a)`: two bodies (`set-apart`).

How the search grows (`many_members_alike`): with n members alike that
nothing tells apart, it spells n + 1 bodies, not n factorial. At 64
members it spells 65 bodies in 72 to 82 ms and labels the rule. Where the
template tells the members apart it spells none (2.4 ms at 64). The
labelling refuses a rule past 1,024 spellings (`SEARCH_BOUND`,
`canonical.rs:73`), alike in every spelling of it; no rule tried here
came near. A refused rule is refused at the check (R1).

**A template's own variables.** Specification 001, "Variables an
expansion introduces": "A variable in an expansion that the pattern
binds is replaced by what it bound. Any other variable in an expansion
is the expansion's own." Both are stored as variables of the body, and
nothing marks which is which: a reader tells them apart as the
specification does, by whether a premise binds it. They are named by the
same labelling. Measured (`a_templates_own_variables`): the
specification's rule

```clj
(deduce
  (?f :syntax/expansion* `(concept (?t ?name ?x) (?t :memo/text ?x)))
  (?f :syntax/form `(app/memo-kind ?name)))
```

written with `?todo ?kind ?text`, and written with its own `?t` and `?x`
exchanged throughout, is one body of 381 bytes, in which `?t` is `~3`
and `?x` is `~0` (`DESIGN own`). With `?t` and `?x` exchanged in the
second part only, it is another rule and another body.

A blank in a template is the blank its author wrote, "a part where any
value will do". The specification refuses a template's own variable that
is named once, so rule 1 above never makes a blank of one in a rule a
check accepted.

The specification derives the name each use gives such a variable from
"the entity of the form being expanded, the path of that form in the
top-level form, and the name that the rule gives the variable", and
leaves open: "renaming a variable in a rule changes the name that each
use derives, and so the identity of every rule that the expansion gave."
**Proposed**: the name the rule gives is the stored name, `~3`, and not
the written one. It is the same in every spelling of the rule, so
renaming a variable in a rule about syntax changes nothing that a use
derives. It changes only when the rule is another rule, or when a format
labels otherwise, which part 2.3 makes a new format. The alternative
keeps the written name, from the map, and then what a compile gives
depends on the map, which part 3 forbids.

### 2.6 Data, not strings, and reading into a definition

His words, 2026-12-23: "We should be storing data not strings that we
then need to parse".

The body holds no text of the notation. A reader of it decodes dag-cbor
into the engine's types and parses nothing. A word (`app/overdue`) and a
relation's name are text in it as `"the": "xyz.todo/text"` is in every
body today: names of things, not syntax. A quote inside a pattern is an
application of `quote`, a node like any other.

It is one bytes value, as today. A query's pattern cannot take it apart
as stored. **Proposed**: a query reads into a definition through a
relation the engine answers from the body when asked, and never stores:
`(?rule :dialog.rule/form ?form)` gives the definition as the value of
its canonical form, `(deduce …)`, which ordinary patterns then take
apart. `dialog.rule/invalid` and `dialog.rule/error` are answered so
today and "never stored". This is where his words of 2026-12-23 land, "I
want to be able to show with a queries and formulas parsing, analyzing
and compiling as query producing compiled form kind of like eval in
lisps". It is step 9 of part 10 and nothing before it waits on it.

What "data, not strings" buys is not time. Measured (`DESIGN decode`):
taking the proposed body apart as dag-cbor takes 8 to 21 µs for the four
rules, and reading the same rules' text into nodes takes 15 to 46 µs.
Both are small beside the milliseconds a rule costs to check and plan
(part 9). What it buys is that a stored rule does not depend on which
release's reader reads it, and that its identity is taken over what it
says and not over how it was written.

The alternative is the body as a composite value, readable as stored
(vocabulary 3's encoding). What it costs is in part 2.1. What would make
this choice wrong: if definitions are read by queries often enough that
decoding on demand costs more than building a composite at every
install.

### 2.7 Six definitions as stored

Bytes of a fact are its entity, attribute and value, each counted once,
as in the laid-out document. An entity `rule:<h>` is 49 bytes.

#### (a) The smallest rule about syntax

As written, 113 bytes:

```clj
(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t)))
```

As stored, one rule:

| attribute | value | bytes |
|---|---|---|
| `dialog.rule/source` | 301 bytes, below | 49 + 18 + 301 = 368 |
| `dialog.rule/conclusion` | `concept:<h>` | 123 |
| `dialog.rule/derives` | `on:syntax/expansion` | 49 + 19 + 19 = 87 |
| `dialog.rule/reads` | `on:syntax/form` | 49 + 17 + 14 = 80 |
| `dialog.rule/takes` | `word:app/overdue` | 49 + 17 + 16 = 82 |
| `dialog.rule/name` | `app/overdue` | 49 + 16 + 11 = 76 |
| `dialog.source/map` | about 234 bytes (part 3) | 49 + 17 + 234 = 300 |

Five facts and 740 bytes without the name and the map, seven facts and
1,116 with them. The lowered rule is five facts and 1,333 bytes with no
name fact and no map (`STORED a/0`).

The body, 301 bytes (`DESIGN a`):

```json
{"format": 7, "rule": {
  "deduce": [
    {"attribute": {"cardinality": "one", "the": "syntax/expansion"},
     "is": {"match": {"form": {"apply": {"?": {"name": "~1"}}, "items": [{"entity:": "todo/overdue:"}, {"boolean:": true}]}}},
     "of": {"?": {"name": "~0"}}}
  ],
  "when": [
    {"assert": {"cardinality": "one", "the": {"symbol:": "syntax/form"}},
     "where": {"is": {"match": {"form": {"apply": {"word": "app/overdue"}, "items": [{"?": {"name": "~1"}}]}}},
               "of": {"?": {"name": "~0"}}}}
  ]}}
```

Its bytes:

```
a26472756c65a2647768656e81a2657768657265a2626973a1656d61746368a1
64666f726da2656170706c79a164776f72646b6170702f6f7665726475656569
74656d7381a1613fa1646e616d65627e31626f66a1613fa1646e616d65627e30
66617373657274a263746865a16773796d626f6c3a6b73796e7461782f666f72
6d6b63617264696e616c697479636f6e656664656475636581a3626973a1656d
61746368a164666f726da2656170706c79a1613fa1646e616d65627e31656974
656d7382a167656e746974793a6d746f646f2f6f7665726475653aa168626f6f
6c65616e3af5626f66a1613fa1646e616d65627e3069617474726962757465a2
637468657073796e7461782f657870616e73696f6e6b63617264696e616c6974
79636f6e6566666f726d617407
```

Printed back from the body alone:

```clj
(deduce (?~0 :syntax/expansion `(?~1 :todo/overdue true))
  (?~0 :syntax/form `(app/overdue ?~1)))
```

Printed back with the name fact and the map, which hold `f`, `t`, the
name and where each part stood: the text as written, in the printer's
layout.

Measured (`a_rule_read_back_from_its_body_expands_alike`): the test
prints (a), (b) and (c) from their bodies alone, with a printer of about
ninety lines, naming a variable `?v1` where the body has `~1`. Each text
read back and stored again is the same body, byte for byte (part 11,
case 26, on the prototype). The driver that exists, given the rule read
back, expands a form as it does with the rule as written:
`(app/overdue :thing/one)` to `(:thing/one :todo/overdue true)`, and a
call of `app/assert-each` with and without keyword pairs to the same
`app/do` form (`DESIGN read back`).

#### (b) A rest, and a template written once for each member

As written, 185 bytes:

```clj
(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise)))
```

As stored, one rule: `source` 49 + 18 + 385 = 452, `conclusion` 123,
`derives on:syntax/expansion` 87, `reads on:syntax/form` 80,
`takes word:app/assert-each` 86. Five facts, 828 bytes, and a name and a
map as (a). Lowered, it is two rules, ten facts and 3,750 bytes
(`STORED b sum`).

The body, 385 bytes (`DESIGN b`; its bytes are in the measurements file):

```json
{"format": 7, "rule": {
  "deduce": [
    {"attribute": {"cardinality": "one", "the": "syntax/expansion"},
     "is": {"match": {"form": {"apply": {"word": "app/do"}, "terms": {"effect": {"set": [{"...": {"apply": {"word": "assert"}, "items": [{"?": {"name": "~0"}}]}}]}, "when": {"set": [{"...": {"?": {"name": "~1"}}}]}}}}},
     "of": {"?": {"name": "~2"}}}
  ],
  "when": [
    {"assert": {"cardinality": "one", "the": {"symbol:": "syntax/form"}},
     "where": {"is": {"match": {"form": {"apply": {"word": "app/assert-each"}, "items": [{"set": [{"...": {"?": {"name": "~0"}}}]}, {"...": {"?": {"name": "~1"}}}]}}},
               "of": {"?": {"name": "~2"}}}}
  ]}}
```

Printed back from the body alone:

```clj
(deduce (?~2 :syntax/expansion `(app/do {:effect #{... (assert ?~0)} :when #{... ?~1}}))
  (?~2 :syntax/form `(app/assert-each #{... ?~0} ... ?~1)))
```

#### (c) Keyword pairs

As written, 221 bytes:

```clj
(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)))
```

As stored, one rule: `source` 49 + 18 + 485 = 552 and the same four
other facts as (b): five facts, 928 bytes. Lowered, it is four rules, 24
facts and 8,610 bytes (`STORED c sum`).

The body, 485 bytes (`DESIGN c`):

```json
{"format": 7, "rule": {
  "deduce": [
    {"attribute": {"cardinality": "one", "the": "syntax/expansion"},
     "is": {"match": {"form": {"apply": {"word": "app/do"}, "items": [{"...": {"struct": [[{"?": {"name": "~3"}}, {"?": {"name": "~2"}}]]}, "struct": [[{"word": "when"}, {"set": [{"...": {"?": {"name": "~0"}}}]}], [{"word": "effect"}, {"set": [{"...": {"apply": {"word": "assert"}, "items": [{"?": {"name": "~4"}}]}}]}]]}]}}},
     "of": {"?": {"name": "~1"}}}
  ],
  "when": [
    {"assert": {"cardinality": "one", "the": {"symbol:": "syntax/form"}},
     "where": {"is": {"match": {"form": {"apply": {"word": "app/assert-each"}, "items": [{"set": [{"...": {"?": {"name": "~4"}}}]}, {"...": {"struct": [[{"?": {"name": "~3"}}, {"?": {"name": "~2"}}]]}}, {"...": {"?": {"name": "~0"}}}]}}},
               "of": {"?": {"name": "~1"}}}}
  ]}}
```

Printed back from the body alone:

```clj
(deduce (?~1 :syntax/expansion `(app/do {:effect #{... (assert ?~4)} :when #{... ?~0} ... {?~3 ?~2}}))
  (?~1 :syntax/form `(app/assert-each #{... ?~4} ... {?~3 ?~2} ... ?~0)))
```

The pattern's `... {?key ?value}` is a rest over a struct of one entry
whose key and value are variables. It says "each keyword pair", and it
does not say how a pair is found in a form. Part 8 follows this.

The port's `app.do/induce`, with three premises beside the pattern, is
one rule with a body of 703 bytes (`DESIGN b-induce`). Its three
ordinary premises are spelled there approximately, since format 6's own
spelling of `distinct` was not reproduced. Lowered, it is four stored
rules.

#### An ordinary rule

As written, 46 bytes: `(deduce (?t :todo/loud ?x) (?t :todo/text ?x))`.

As stored: **unchanged**. Four facts and 546 bytes on
`rule:GM8nZ8HHZxBxFTAU6Bqda4pY59oRpjBRHgdXKwhttLZQ`, a body of 185 bytes
in format 6 (`STORED ordinary-rule`):

```json
{"format": 6, "rule": {"deduce": {"~0": {"the": "xyz.todo.loud/text"}},
  "when": [{"assert": {"cardinality": "one", "the": {"symbol:": "xyz.todo/text"}},
            "where": {"is": {"?": {"name": "~0", "type": {"type": {"text": {}}}}},
                      "of": {"?": {"name": "this", "type": {"type": {"entity": {}}}}}}}]}}
```

It gains a map fact where the map adds something (here `x` for `~0` and
`t` for `this`), and no name fact, since it is written with no name.
Printed back from the body alone:
`(deduce (?this :todo/loud ?~0) (?this :todo/text ?~0))`, with the
relations by their full names until the map gives the short ones.

#### A claim

As written: `(claim (:todo/text text) :xyz.todo/text)`.

It says three things. Facts are kept under the attribute
`xyz.todo/text`. A cell holds one value, of text. And the short name
`todo/text` stands for it.

As stored today by the notation: nothing (measured, the laid-out
document, part 2). The engine has a stored form for an attribute's
declaration, written through its API (`Transaction::declare`,
`rust/dialog-repository/src/repository/branch/attributes.rs:605`): for
this claim, three facts and 241 bytes on
`the:EDqtYycQXerUXH2PpX3F4TZ4pmt6umCqJKSTkQQYfuR1`,
`dialog.attribute/identifier`, `/type` and `/cardinality`
(`DESIGN claim`). The first draft of this document proposed to store a
claim as exactly that.

**That is refuted by a measurement.** A declaration holds an identifier,
a cardinality, one of the engine's value types, listed values and a
description (`ATTRIBUTE_STORAGE`,
`rust/dialog-corpus/src/tree.rs:1704-1710`). A claim says more
(`Type`, `rust/dialog-notation/src/phase/claim.rs:75-101`): a record and
its members, a member that may be left out, a collection and the type of
its key, and `keyword` apart from `entity`. The test declares, through
the engine's API, the descriptor the notation compiles each claim to
(`richer_claims_as_attribute_declarations`):

| claim | the engine's declaration | a content of its own |
|---|---|---|
| `(claim (:chat/say {:text text :at natural}) :xyz.chat/say)` | 2 facts, 166 bytes: identifier and cardinality, no type | 112 bytes |
| `(claim (:chat/say {:text natural}) :xyz.chat/say)` | **the same entity and the same 2 facts** | 91 bytes |
| `(claim (:grocery/card {:note (option text) :title text}) :xyz.grocery/card)` | 2 facts, 170 bytes, no type | 139 bytes |
| `(claim (:account/status [:suspended :active]) :xyz.account/status)` | 3 facts, 248 bytes: type `entity:`, the two values not held | 103 bytes |
| `(claim (:doc/index {text entity}) {:the :xyz.doc.index :cardinality :one})` | 3 facts, 252 bytes: identifier `xyz.doc.index/[symbol]`, type `entity:` | 87 bytes |
| `(claim (:badge/tag* keyword) :xyz.badge/tag)` | 3 facts, 244 bytes: type `entity:` | 68 bytes |
| `(claim (:badge/tag* entity) :xyz.badge/tag)` | **the same entity and the same 3 facts** | 67 bytes |

So two claims that differ in what a record holds are one declaration,
fact for fact, and neither prints back from it. Specification 001 has a
compile start from "the stored rules and claims that are in force", so a
stored claim has to be enough to check a form against, and the
declaration is not.

**Proposed: a claim has a content of its own**, in one fact, and its
entity is the hash of that content:

```
{ "format": 7,
  "claim": { "the": "xyz.chat/say",
             "cardinality": "one",
             "is": {"struct": [[{"word": "at"}, {"word": "natural"}],
                               [{"entity:": "text:"}, {"word": "text"}]]} } }
```

`is` is the type as the form a claim writes it. The notation has that
form already (`Type::form`, `claim.rs:114`) and names a claim by a
reference taken of it today (`Claim::refers`, `claim.rs:546`). It is
spelled in the nodes of part 2.3. No variable stands in it, so its
canonical spelling is one rule: a record's members are sorted by their
bytes. Listed values keep their order, which a ranking reads. Measured:
the record written with its members in either order is one content, 112
bytes; and each of the seven claims above, printed from its content and
the name and checked again, is the same content.

The short name is not in the content. It is a fact,
`(claim:<h> dialog.claim/name "chat/say")`, as R67 says of every name.
Today's `Claim::refers` takes its reference of a form that holds the
name, so a claim renamed is another claim. The name is the one a use
writes, star and all: `badge/tag*`. The star then repeats what the
content's `cardinality` says, and a peer can write the two so that they
disagree. **Proposed**: such a name fact is not used and is reported, as
an index fact that its body does not bear out is. What exactly a star
has to agree with is the notation's rule of today
(`claim.rs:960-991`), which was not read closely.

**One wart the content inherits.** The notation writes a record's member
as a word, and as a keyword where the member's name is a type word, so
that the record `{:text text}` is told from the collection keyed by
text, `{text entity}` (`claim.rs:122-128`). So in the content above the
member `at` is `{"word": "at"}` and the member `text` is
`{"entity:": "text:"}`. The alternative is a spelling of types of its
own, with a kind for each (`record`, `keyed`, `among`, `option`), which
needs no such rule and is a second vocabulary to keep and to version.
**Proposed**: the form, since it exists, reads back with the reader that
exists, and is what a claim is named by today. What would make that
wrong: if a claim's type is to be read by anything that does not have
the notation's reader of types, such as a query over a definition
(part 2.6).

The content shares the format number of a rule's body, since it is
spelled in the same nodes. A type the notation gains later (`(list
text)` is refused today as "a later step") is a new format, as a new
kind of pattern is (part 7).

**What it costs.** One fact of 136 to 208 bytes for the seven claims
above, a name fact and a map, where the notation stores nothing today.

**What this design does not settle: the engine's declaration.** It
stays what it is, the engine's record of an attribute, written through
the engine's API. Whether a `claim` in a document also writes it is
**proposed: no, as today**. A host that lists `Branch::attributes` sees
what was declared through the API and not what documents claim. The
alternative is to write both, the declaration derived from the claim: 2
or 3 more facts for each claim, and one more thing a reader has to check
against the content. What would make the proposal wrong: if something
the engine does for a declared attribute (listing it, holding it
revoked) has to apply to what a document claims. That was not read here.

The other alternative is to grow the engine's declaration until it holds
a record's members, an optional member, a key's type and `keyword`. That
is shaping a claim into an attribute, which his words of 2026-12-23 set
aside: "I don't think we should try and shape claims into attributes".

A rule about syntax that has to ask for a claim ("Macros as data",
criterion 4: "a macro refuses a payload whose type does not fit the
command's declared claim, by asking for that claim") asks through a
relation the engine answers from the content, as `dialog.rule/form` is
for a rule (part 10, step 9). How it is written is that milestone's open
decision.

A claim's content that does not decode, does not hash to its entity, or
is of a format the release does not read is set aside and reported, as a
rule's body is (part 6).

#### A concept

As written, 78 bytes:

```clj
(concept (?t :todo/pending {:text ?x})
  (?t :todo/text ?x :todo/state :open))
```

Its rule as stored: **unchanged**. One rule, five facts and 808 bytes, a
body of 362 bytes in format 6 whose write is
`{"attribute": {"the": "concept.todo/pending"}, "is": {"match": {"map": [[{"text:": "text"}, {"?": {"name": "~0"}}]]}}, "of": …}`
(`STORED ordinary-rule`, the first of the two). It gains a map fact.
Printed back from the body alone:

```clj
(deduce (?~1 :concept.todo/pending {:text ?~0})
  (?~1 :xyz.todo/text ?~0 :xyz.todo/state :open))
```

A concept is a rule whose conclusion is a relation named after it. That
name, `concept.todo/pending`, is inside the body and so in the identity.
Part 12 says why that is left as it is.

**The claim a concept infers for itself is stored as a claim**
(**proposed**). A concept does two things: it defines a rule, and it
makes `:todo/pending` a short name a use can write, of a record with a
member `text`. The notation holds the second as a claim it infers
(`Claim::inferred`, `rust/dialog-notation/src/phase/claim.rs:993-1034`:
kept under `concept.todo/pending`, of the type the check works out, and
built as the form of a `claim`). A replica that has only the rule cannot
check a use: the body holds the member's engine type and not what the
claims it read said of it. So the inferred claim is written as any claim
is, a content under `claim:<hash>` and a name fact, in the commit that
writes the rule. A use of `:todo/pending` is then resolved as every
short name is, through `dialog.claim/name`, and the rule is found as
every rule is, by the relation it derives. Printed back as
`(concept …)` where a claim's `the` is a relation under `concept.` that
a stored rule concludes.

The first draft had the map record that the rule was written as a
concept. That made what a replica accepts depend on a map, which part 3
forbids.

The alternative is to store only the rule and work the claim out again
on each replica, from the rule printed back and the claims in force
there. It stores one fact less, and it gives two replicas two answers
when the claims a concept read have since been given other names. What
would make the proposal wrong: if a concept's own claim must follow
later changes to the claims it read. Under R67 nothing stored changes,
so it need not.

**Not checked**: the content of an inferred claim was not built here,
since the check does not hand it out; and a reader's check of it against
the rule that concludes its relation (that the members it names are the
ones the rule concludes) is proposed and not specified.

## 3. The source map

R66: a definition is stored "with a source map from which what the
author wrote can be derived: the names as written and the entities they
resolved to, the order of parameters and premises as written,
`start-column` and `end-column`, and every macro expansion, so the
pre-expanded form can be printed back".

**What exists.** #1185, on `feat/notation-integration` and not on this
branch: one fact `dialog.source/names` on the rule's own entity,
cardinality many, one value a spelling; the value is bytes, dag-cbor
`{names: [{stored, written}]}`; a decode passes over keys it does not
know; a map that does not decode, names a variable the body does not
have, or sits on an entity with no body is reported under
`dialog.source/invalid`, which is answered and never stored; no fact is
written when the map would add nothing (`rust/dialog-query/src/rule/source.rs`
there). It holds one thing today, the variable of a head's layer.

**Proposed: the same fact, grown, named `dialog.source/map`.**

| key | holds | serves |
|---|---|---|
| `names` | each stored variable with its written name, and each blank that was written as a name | R66 "names as written"; criterion 1 of the milestone (`?layer`, not `?~1`) |
| `name` | the name the definition was written under, if any | R67 "what was a name at that point", for `<name>#<hash segment>` |
| `order` | the premises as written, as places in the stored body; the same for each set and each struct whose order as written differs from the stored order | R66 "the order of parameters and premises as written" |
| `refers` | each name written short, with the entity it resolved to | R66 "the entities they resolved to"; criterion 2 |
| `spans` | for the conclusion, each premise and each node the check can refuse: its place in the stored body, with `line`, `start-column`, `end-column` | R66; criteria 1 and 4 |
| `expands` | each rule about syntax that was applied to give this definition, outermost first: its entity, and the form it was applied to, in the nodes of part 2.3 with the definition's variables by their stored names | R66 "every macro expansion"; criterion 7 |

A place in the stored body is the path of keys and indexes from `rule`,
such as `when/0/where/is/items/1`.

For (a), the map holds `names` (`~0` as `f`, `~1` as `t`), `name`
(`app/overdue`), no `order` (one premise), `refers` (none: both
relations are written in full), `spans` for the conclusion and the
premise, and no `expands`. The laid-out document built maps of this
content by hand: 234, 268 and 498 bytes for (a), (b) and (c)
(`STORED … proposed source map`). `expands` is the part that grows: it
holds a whole form for each rule applied.

**Where it is.** On the definition's own entity, one fact a spelling.
Two spellings of one definition are one entity with two map facts
(criterion 3). The same spelling in two documents is one fact. Not a
separate `source:` entity: #1185's first build, two more facts for each
rule on a `source:` entity, cost `rule-install` +27.5%. One fact on the
rule's own entity cost +14.5%, then +9.3% with the smaller map, for a
rule that carries one, and nothing for a rule that writes none
(`design/notation-requirements.md:1847-1859`). Where several maps are on
one entity, #1185 shows the smallest valid one. Retracting a rule
retracts its maps.

**It is synced** (**proposed**; the milestone lists this as open). A map
kept by each replica cannot meet criterion 4, "a peer's rule set aside
is reported with the names and location as written": the replica that
sets it aside is not the one that wrote it.

**What a span counts from.** No text is stored, so a span cannot count
from the start of a file nobody else has. **Proposed**: `line` counts
from the first line of the definition's own form as its author wrote it,
and the columns count characters from the start of that line. Which
document the form stood in, and at which of its lines, is not in the
map. Two reasons:

- A map that held the form's line in its document would change whenever
  anything above the definition was edited. Every check of an edited
  document would then retract and assert a map fact for every definition
  below the edit, at about 148 thousand instructions each (part 9), and
  "the same spelling is one fact" would hold only for definitions that
  never move.
- A path on the author's disk means nothing to a peer, and tells it
  something the author did not choose to share.

So a map is a function of the definition's own text and of nothing
around it. A refusal raised while a document is being checked has the
document at hand, and adds the document and the form's first line from
the check that is running: criterion 1, and the first step of the
milestone's demo ("the refusal names `?layer` and the line and column
where it was written"). A refusal of a rule that came from the branch,
on a peer or in the author's own later session, reports "line 1, columns
2 to 38 of the rule as written" beside the form printed back.

**This reads the milestone's demo more narrowly than it is written.** Its
second step: "Sync the rule to a second replica and ask why it was set
aside. Expect: the same names and location." Here the second replica
gives the same names and the same place within the definition, and no
line of a document. Criterion 7 says a diagnostic in an expansion
"points back to the macro call as written (the file, line and form)":
here the form is stored (`expands`), and the file and line are known
only while the document that holds the call is being checked, which is
when such a diagnostic is raised.

The alternatives: store the form's line and column in its document, in
the map or in a fact of its own, and pay the rewrites above; or spans
that count in the text the printer gives back, which needs no stored
line at all. What would make the proposal wrong: if he wants a refusal
on a peer, or in a later session, to name a line of a document. Then the
position has to be stored and rewritten when it moves, and to point
*into* a document the document needs an identity of its own, which no
requirement gives it yet.

**A map that does not decode** is set aside and reported under
`dialog.source/invalid`, and the definition works and prints with its
stored names (R2; criterion 5). The same for a map that names a variable
or a place the body does not have.

**What must never depend on the map.** Identity. The index facts. What a
form matches and expands to. The plan of a rule, and the key it is
cached under (#1198 is this fault in the plan cache today). Which rule a
conflict names. Migration: a rule is migrated from its body alone. A
migration that changes a body's places or its variables' names rewrites
the map's `names`, `order` and `spans` where it can decode the map, and
where it cannot it leaves the map, which is then reported and not used.
So the answer to "can a rule be migrated and matched the fast way
without its map" is yes, and a test deletes every map and asserts that
every compile gives what it gave (part 11, case 22).

## 4. Names

R67: "A definition is addressed by its hash and never changed: a new one
is defined and the name moved."

**A name is a fact on the definition it names**: `(rule:<h>
dialog.rule/name "app/overdue")`, cardinality many. The attribute exists
for an effect today (`rust/dialog-corpus/src/tree.rs:1665`). The fact is
read "what is this rule called" on the entity and "which rules are
called this" by value. Moving a name is retracting it from one rule and
asserting it on another, in one commit. What several definitions under
one name mean is R14 and is not changed here.

**The name inside a rule about syntax's conclusion goes** (#1481). Today
the lowering wraps what a rule concludes as `{:rule "name" :is value}`
(`lower/whole.rs:24-27`), so that two rules' conclusions about one form
can be told apart, and the name is inside the lowered body and its
identity. Measured in the laid-out document: one rule written under two
names is two entities. **Proposed**: the stored body concludes the value alone.
Where an evaluation needs to tell conclusions apart, it tags each with
the rule's entity when it plans the rule. The entity is known by then,
and the tag is not stored.

**An effect's name and trigger.** Both are in an effect's identity
today: "part of what it is, so two effects of one body under two names
are two rules" (`rust/dialog-query/src/rule/canonical.rs:121-138`), and
both are also facts (`dialog.rule/name`, `dialog.rule/trigger`).
**Proposed**: the trigger stays in the identity, since the attribute a
rule fires on is what it does. The name leaves it and stays a fact, as
R67 says of every name. Then two effects of one body under two names are
one rule with two names, and it goes when its last name does. The
alternative is to leave an effect as it is. What would make the proposal
wrong: if anything runs an effect once for each name it has, the name is
meaning and belongs in the identity. As read here, the engine does not:
the name and the trigger are "what a writer finds it by to revoke it"
(`canonical.rs:128-131`), which a fact serves. What a host does with an
effect's name was not read. This was a call accepted by a
coordinator and not by him, so it is his (part 12, choice 6).

**What holds a definition.** R67: "a definition goes when its last name
does". This design stores the name facts that rule needs and builds no
collection. A rule with no name stays until it is retracted by its
entity, as today (`(retract rule:<hash>)`). When collection is built it
has to say what holds a rule that was never named. Most rules about
syntax are named; an ordinary `deduce` seldom is.

**How a conflict names its rules.** By entity. A report shows
`<name>#<hash segment>` where a name fact exists and `#<hash segment>`
where none does. Two rules that conclude different expansions of one
form (#1235) are then named the same on every replica, whatever either
is called and whichever arrived first.

**A concept's name** is in its body today, as the relation it concludes
(`concept.todo/pending`). This design leaves that (part 12, reading 5).

## 5. Finding and fetching on a partial replica

His words, 2026-12-23: "syntax rules that are not used should not be
replicated"; "Sure we need to index them"; "we do want those definitions
to fall in the same tree region so we'll often end up bringing more
definitions once fetching some and avoid roundtrip for each"; "We also
could explore creating separate index partition for definitions so we
don't have to store everything in several layouts, but we should only
consider this if it would make a real difference."

**The index.** `(rule:<h> dialog.rule/takes word:<w>)` for the operator
of each form pattern in the rule's premises. Specification 001 refuses a
pattern whose operator is a variable ("A pattern whose operator is a
variable refuses the rule"), so every rule about syntax has at least
one. A compile of a form whose operator is `w` asks for the facts with
that attribute and that value. That is one range of keys in one order of
the tree (`rust/dialog-corpus/src/tree.rs:1572-1647`).

It is the general index of rules by the constant of a guard, with the
word as the constant: #1410 asks for the same thing for ordinary rules,
whose dispatch by guard is kept in memory today and whose bodies are all
fetched (1,024 rules deriving one relation took 2,008 requests in the
spike, `design/macros/partial-replication.md`). **Proposed**: one
attribute for both. For an ordinary rule the value would name the
relation and the constant. That half is #1410's to specify.

**It is checked against the body.** A rule is in force for a word only
if its index fact says so and its body bears it out. A reader that finds
an index fact reads the body, checks it against its entity
(`stored_as`), and checks that a premise's form pattern has that word.
An index fact with no body, or one the body does not bear out, is not
used and is reported. A body with no index fact is found on the branch
by no compile on any replica, so all replicas agree. (A source text's
own rules are in force for that text whatever the branch holds, as
specification 001 says.)

Where it is reported: with the other reasons a rule is set aside, under
`dialog.rule/invalid` and `dialog.rule/error`, which are answered when
asked and never stored. Today's reasons are `older`, `newer`, `forged`,
`undecodable`, `ill-typed`, `reserved`, `channel-conclusion`, `placed`,
`needs`, `cycle`, `reads-itself` and `unlike`
(`rust/dialog-repository/src/rules/error.rs:145-160`). **Proposed**: two
more, `misfiled` for an index fact that its entity's body does not bear
out or that has no body, and `unfiled` for a rule with a form pattern in
a premise and no index fact for its word. Neither sets the rule's body
aside for what else reads it: they say that the index and the body
disagree, and which word a compile will not find it by.

**What else a compile needs.** Specification 001: "A replica fetches the
rules of the operators that a source text applies, and the rules of the
relations those rules read." The second half is a premise beside a
pattern that reads a derived relation. Those rules are found as any
rule's are, by `derives` for the relation (below). A claim in force is
found by the short name a form writes: `dialog.claim/name` read by its
value is one range, as a rule's word is. A name fact on an entity that
holds no content is not used and is reported.

**A range is read whole or the compile fails.** The specification leaves
open "a compile on a replica that cannot reach the rules it has not
fetched", and proposes: "the compile fails, and never goes on with the
rules that the replica happens to hold". This design needs that and gets
it from how the index is read: the facts of one word are one range of
keys, and a block of that range that is neither held nor reachable is an
error of the read, never a shorter answer. A compile that cannot read
the whole range of a word, or a body the range names, is refused and
names the word. Not tested here (part 11, case 41).

**What ordinary queries pay for stored rules about syntax.** A rule
about syntax has `derives` and `reads` facts like any rule, so that the
engine's analysis of rules sees it (a premise beside its pattern may
read a relation another rule derives). Every rule about syntax derives
one of a handful of relations, so `derives` finds nothing by word. And
today a session's first read of a derived relation reads the whole
`dialog.rule/derives` range, whatever the relation
(`gather_derivations`,
`rust/dialog-repository/src/repository/branch/session.rs:3179-3201`:
"One range read of the index per line"). With 4,000 rules about syntax
stored, that read is 4,000 facts longer for every session, though no
body is fetched. #1410 names this read. It has to be fixed, by reading
`derives` for the relation asked, before a branch holds many rules
about syntax. This is a cost of storing rules about syntax as rules
under any of the three vocabularies.

**Where a body lies.** On its own entity, `rule:<hash>`, as today. All
rules are then one region of the tree in the order by entity, and
scattered within it by their hashes.

**What a cold compile of one form fetches. Measured**
(`stored_definitions_fetch.rs`): a writer commits rules and pushes to a
local S3 server; a reader pulls the head with no block and reads. Each
rule is five facts with a body of 301 to 703 bytes. Sixteen rules take
the word asked for. A request is one block the reader did not hold.

| rules on the branch | find by the index | then read the 16 bodies, each on its entity | every body, cold | the 16 bodies as one range under the word |
|---|---|---|---|---|
| 400 (187 KB of bodies) | 2 requests | 8 more: 10 | 14 | 2 |
| 4,000 (1.87 MB of bodies) | 3 requests | 15 more: 18 | 134 | 2 |

So with bodies under their hashes, a compile of one word among 4,000
rules makes 18 requests where reading every body makes 134, and after
it reading every body makes 118 more: the other blocks stayed on the
remote. At 400 rules it makes 10 where every body makes 14, which is his
"bringing more definitions once fetching some". The spike measured the same shape with bodies of
text: 5 to 6 requests at 408 rules and 15 at 4,020, against 34 to read
every body (`partial-replication.md`).

In round trips: the test reads one body after another, so its 10 and 18
requests are 10 and 18 round trips as run. The 16 reads do not depend
on each other. Issued together, the count would be the index's path (2
and 3) and then about one round for the bodies, since the 15 requests
for 16 bodies at 4,000 rules are close to one leaf each. That is an
estimate: no test here issues them together.

**The last column is a copy of each body under its word**,
`(word:<w> dialog.word/rule <body>)`. The bodies of one word then lie
together and are one range: 2 requests at both sizes. It costs one more
fact for each rule about syntax, holding the body a second time.

**Proposed: not in the first steps, and his to choose (part 12, choice
9).** It can be added later with no change to any body or identity: it
is one more fact derived from the body and checked against it. The
measured difference is 18 requests against 2, once for each word in a
session, since a block fetched is kept. Whether that is "a real
difference" depends on what a cold compile is allowed to cost, which no
requirement states. What it costs is known: the body again, and one more
fact at install (part 9).

**A separate partition is not proposed.** Nothing measured here shows
what it would change in round trips. What it would save is bytes at
rest: a fact is written in three orders with its value in the key up to
4,096 bytes (`rust/dialog-corpus/src/key.rs:125-159`, `:196-224`, as the
laid-out document reads them), so a body of 485 bytes is held three
times, and nothing looks a rule up by the bytes of its body. At 4,000
rules that is about 3.7 MB of 5.6 MB. This was not measured, and by his
bar it is a reason to consider a partition only if definitions come to
be a large part of a branch.

## 6. Convergence, and what a replica cannot read

R26: replicas converge. R2: "Data a replica did not write … never stops
it opening, reading, committing or syncing; what it cannot use is set
aside and reported where a query can see it."

Every way two replicas could store or mean different things, and what
happens:

| # | the case | what is stored | what each replica does |
|---|---|---|---|
| 1 | Two replicas of one release store the same rule in two spellings | one entity, one body, two maps | the same |
| 2 | Two releases store the same rule, and both read the text as the same form | one entity, one body: the body is a function of the form and not of the release | the same |
| 3 | Two releases whose readers read one text as two forms (a change such as #1464, part 8) | two entities, each a valid rule that means what its body says | both rules are in force on both replicas. A form both match is #1235's case. The migration of part 7 brings them to one |
| 4 | Two releases lower or match a pattern differently | nothing differs | **they can compile one form two ways from one stored rule.** That is a fault in one of them, found by the conformance cases of part 11 and the file of stored bodies of part 7, which every release runs. A change of meaning made on purpose is a new format, never a new reading of an old one |
| 5 | A peer stores a body that is not spelled canonically: other variable names, members unsorted, a variable written once kept | the peer's bytes, under the entity | a reader takes the rule from the decoded body and computes its identity from that (`stored_as`), never from the bytes. If the identity is the entity, it is that rule and means the same everywhere. Measured for format 6: an ordinary rule's body with `~0` written `x0` decodes, its identity is the entity, and it encodes again to the canonical bytes (`DESIGN respelled body`). `Branch::upgrade_rules` rewrites it in the canonical bytes. If the identity is not the entity it is `forged` |
| 6 | A body that does not hash to its entity | the bytes | `forged`: set aside and reported, on every replica of every release alike |
| 7 | A body that is not the envelope, or does not decode in a format the release reads | the bytes | `undecodable`: set aside and reported. Every release that reads that format agrees |
| 8 | A body in a format newer than the release reads | the bytes | `newer`: set aside and reported. A newer release reads it. **See below** |
| 9 | A body in a format the release no longer evaluates | the bytes | `older`: set aside and reported until `upgrade_rules` runs. An older release reads it. **See below** |
| 10 | A forged index fact: `takes` on a rule whose body has no such word, or on an entity with no body | the fact | not used, reported. Every replica reads the same facts and decides the same. It costs each cold compile of that word one wasted read |
| 11 | A real rule with no index fact | the body | found by no compile on any replica; reported when the rule is read some other way |
| 12 | A map that does not decode, or one of two replicas does not hold the map yet | the map | the definition means the same. It prints with stored names where the map is not used |
| 13 | A replica that cannot reach the rules of a word it has not fetched | nothing differs | the compile is refused and names the word (part 5). It never goes on with the rules it happens to hold |
| 14 | Two replicas each move one name from a rule to another, to two different rules | the name on both new rules, and on the old one no longer | the same on both, whichever arrived first: a name is a fact with many values and nothing reads the order. What two rules under one name mean is R14 |
| 15 | Two replicas claim one short name two ways, such as two records of other members | two entities, each with the name | both claims on both replicas, under one name: R14's case, and seen, where the engine's declaration would have held one fact for both (part 2.7) |
| 16 | A rule whose labelling the engine refuses (past the bound of part 2.5) | not stored locally: refused at the check | a peer's is set aside and reported, alike on every replica, since the bound is counted in spellings and not in time |

One more case is not about what is stored: **a rule whose expansion
does not end** ("Macros as data", criterion 3: "A peer's macro that does
not parse, or that expands forever, is set aside and reported"). Whether
an expansion ends depends on the rule, the form and the other rules, so
it is found by a compile and not by a reader of the body. For replicas
to agree, the bound has to be counted in steps and never in time
(#1466), and it has to be the same number in every release that reads a
format: a bound is part of what a format means. A release that raises it
compiles a form another refuses, and writes nothing the other would have
written otherwise. Which rule is then reported as set aside is #1466's
to say. This design adds that it is named by entity.

**Where "replicas converge" and "data never stops a replica" pull
apart: cases 8 and 9.** A release that cannot read a rule of the word
`app/do`, beside a release that can. If the first compiles a form of
`app/do` without that rule, the two replicas compile one form two ways
and write different things. If it refuses, a rule it did not write has
stopped it compiling that form.

**Proposed: the rule is set aside and reported, and forms of that one
word are refused at the check, naming the rule.** The index fact is
outside the body, so the replica knows the word without reading the
body. It cannot check that fact against a body it cannot read, so it
takes the fact at its word. That can only make it refuse a word a newer
release compiles, never compile a form otherwise than the newer release
does. Every other word compiles as before, the replica opens, reads,
commits and syncs, and the refusal says what to do: upgrade, or retract
the rule. So for the one word, convergence wins. For cases 6, 7, 10 and
11 nothing is refused: every release agrees that the rule is not one, so
setting it aside cannot make two replicas differ.

**A claim is treated as a rule is.** Cases 6 to 9 hold of a claim's
content with the short name in the place of the word: a content that is
forged or does not decode is set aside on every release alike, and one
of a format the release does not read is set aside and forms that use
its short name are refused at the check, naming the claim. It is
reported under `dialog.claim/invalid` and `dialog.claim/error`
(**proposed**), answered when asked and never stored, with the codes a
rule has.

The alternatives: set aside only, which is what #1189 says today and
lets two releases diverge without a sign; or refuse the whole compile,
which the spike did and which lets one rule stop every word. What would
make the proposal wrong: if a compile on an older release is expected to
give something, even something different, the choice is to set aside
only, and then a compiled record must name the rules it was compiled
under so that the difference can be seen (part 12, choice 12).

A peer with write access can use this: a body `{"format": 999}` with an
index fact for `app/do` stops every older replica compiling `app/do`
until it is retracted. His words, 2026-12-23: "I don't think there is
real defense available besides not giving write access to untrusted
peers". The report names the rule, and the commit that wrote it names
who did. Such a peer can also write many index facts for one word on
entities that hold no body. Each costs a cold compile of that word one
read that finds nothing, and a line in the report. It stops no one, and
it costs no more than what the peer wrote. A word with no namespace is the core's alone (R40), so no
stored rule can take `deduce` or `claim`: an index fact for such a word
is not used and is reported.

## 7. Versioning and migration

His words, 2026-12-23: "We should absolutely version things so we have
path to migrations when necessary"; and "define a good canonical form
that makes most sense for us and migrate everything to it".

**What carries a version.**

| thing | its version | how it grows |
|---|---|---|
| The envelope `{"format": N, "rule": …}` | none: it never changes. Anything else is `undecodable` in every release, for good | it does not |
| The body, and with it the pattern language | `format` | a new number for each thing added |
| A claim's content | `format`, the same numbers as a rule's body | a new number for each type added |
| An index fact, a name fact | the attribute's name | a changed meaning is a new attribute |
| The source map | none | new keys, which an older reader passes over (#1185). A key never changes meaning |

**What 0.6 migrates from v0.5.0.** What `Branch::upgrade_rules` migrates
today (`rust/dialog-repository/src/repository/branch/upgrade.rs`): every
body in formats 0 to 5, reinstalled in format 6 under its canonical
identity; a concept's `dialog.concept/transient` marker moved to the
concept's identity now; attributes under their earlier identities
(`dialog_query::migration`). v0.5.0 stored no rule about syntax, no name
fact but an effect's and no map (the laid-out document, part 2). So this
design adds one case and only if choice 6 is taken: an effect, whose
identity loses its name, is reinstalled under its identity now, in the
same run. An ordinary rule written by 0.6 before and after this design
is the same bytes under the same entity.

**What it migrates from `feat/notation-integration` today.** Nothing is
owed: "nothing landed after it is migrated" (R3). In practice one thing
there is replaced: `dialog.source/names` becomes `dialog.source/map`.
The new map's `names` key is the old value's, so a reader can take an
old fact as a map of names alone. That is cheap and not owed.

**When the pattern language gains a feature after rules are stored.**

1. The feature gets a spelling in the body and the next format number.
2. A body that does not use it is still written in its lower format, and
   every stored body stays as it is, under its entity.
3. A release without the feature reports a body that uses it as `newer`
   and refuses forms of that word (part 6).
4. A feature never changes what an existing spelling means. If a meaning
   must change, the new meaning gets a new spelling in a new format and
   the old spelling keeps the old meaning. **Proposed**, so that this is
   checked and not only said: a file of stored bodies in the repository,
   each with forms and what the form compiles to under it, which every
   release's tests run byte for byte. A change that alters a line of
   that file for a format a release has written is refused in review; it
   is a new format. Specification 001's conformance cases are the first
   entries. This is what stands against case 4 of part 6.
5. A release may stop evaluating an old format only by shipping its
   migration in `upgrade_rules`: decode the old body, build the rule in
   the current format, retract the old body, assert the new, and where
   the identity moved, move the name facts and rewrite the maps (part
   3). Today's `upgrade_rules` withdraws, from an entity whose rule it
   reinstalled under another identity, every fact under `dialog.rule/`
   and nothing else
   (`rust/dialog-repository/src/repository/branch/upgrade.rs:745-778`),
   so a map would be left behind on the old entity: step 8 changes that.
   The pattern is stored as the form the author wrote, so a migration
   needs nothing but the body. Under stored lowered rules it would need
   the authored form, which is not stored.

**"Migrate everything to it", as steps.**

1. Ordinary rules and concepts: they are in the canonical form now.
   Format 6 is the form his plan of 2026-12-06 names, "A head is a set
   of writes … the primitive forms `deduce` and `induce` are its
   spelling" (`design/stored-definitions/plan.md`, step 3).
   `upgrade_rules` brings formats 0 to 5 to it.
2. Rules about syntax: first stored in format 7. Nothing earlier exists.
3. Claims: first stored in format 7, each with a name fact (part 10,
   step 7). Nothing earlier exists. The engine's declarations of 0.5 are
   not claims, and migrate as they do today.
4. Names: a fact for every named rule; an effect reinstalled if choice 6
   is taken.
5. Maps: `dialog.source/map`.
6. An embedder runs `Branch::upgrade_rules` once, as for 0.6 without
   this design. The changelog's compatibility entry says so.

## 8. What is open in stage A, and whether this depends on it

**Keyword pairs (#1464).** The issue's three ways: pairs are parts in
order (the reader today: `(app/call 1 :k 3)` is three parts), named
parts, or facts about the form. It is not decided. His words of
2026-12-24, as the lead of this design relayed them: "I did imagine that
when you define some form unqualified keywords could be metadata on that
form kind of like how ^{:name :x} works in clojure." "I'm not convinced
it should be read level thing handled before syntax rules get to chime
in or if it should be something that syntax rules themselves do." "It
also seems to conflict I think with `(?entity :foo/bar ?value :in
:session)` as in does `in` here represents metadata on the election form
there or is it a parameter." "Specifically in `(app/do #{(assert ?f)}
:name :x (p))` seems very ambiguous, is `:name :x` a pair or is it a
`:name` and `:x` as operands of the `app/do` operator ?"

**What a stored node holds.** The parts of an application in the order
they were written, a keyword as the constant it is. It does not say
whether a keyword and the part after it are a pair. Measured
(`pairs_written_outside_braces`), his two examples as templates:

```json
{"apply": {"word": "app/do"}, "items": [{"set": [{"apply": {"word": "assert"}, "items": [{"?": {"name": "~0"}}]}]}, {"entity:": "name:"}, {"entity:": "x:"}, {"apply": {"word": "p"}}]}
```

```json
{"apply": {"?": {"name": "~1"}}, "items": [{"entity:": "foo/bar:"}, {"?": {"name": "~0"}}, {"entity:": "in:"}, {"entity:": "session:"}]}
```

Four items each (`DESIGN pair-in-call`, `pair-in-fact`). So the question
he asks of `:name :x` is not answered by what is stored, and does not
have to be answered before it is stored. It is answered by whatever
reads the form the template gives.

**What is stored under each way the question may go.** Three stored
things: (c), whose pattern asks for pairs with `... {?key ?value}`; (a),
whose template writes a fact, `(?t :todo/overdue true)`; and his
`(app/do #{(assert ?x)} :name :x (p))` as a template.

| the way | who pairs a keyword with the part after it | (c) | (a) | `(app/do … :name :x (p))` |
|---|---|---|---|---|
| Parts in order (today) | the pattern, where it is matched | 485 bytes, part 2.7 | 301 bytes, part 2.7 | four items, above |
| Something rules about syntax do: the rule of the word reads its own pairs, and the reader changes nothing (put to him 2026-12-24, open) | the rule's pattern | the same | the same | the same |
| Facts about the form, beside it | the reader, into facts; the form is unchanged | the same | the same | the same |
| Read level, unqualified keywords only ("like ^{:name :x}") | the reader, into the form | the same, while a pattern asks as it does | the same: `:todo/overdue` has a namespace | **another body**: two items, and `name` where the node carries what is attached |
| Read level, every keyword and the part after it | the reader, into the form | the same, while a pattern asks as it does | **another body**: no items, one named part | **another body** |

His `(?entity :foo/bar ?value :in :session)` moves in the same two rows
as his `app/do`, which is the conflict he names: under a read-level way
the reader has to say whether `:in` is attached to the fact or is a part
of it, and what is stored follows its answer.

So this design depends on #1464 in exactly the ways in which the reader
comes to read one text as another form. No stored form can be
independent of those, since they decide what form a text *is*. In the
first three ways nothing stored depends on pairs at all: what differs is
how a pattern's `... {?key ?value}` is evaluated against a form, and
that is planning. Under stored lowered rules, (c) is four rules of 8,610
bytes that read `syntax.form/keyed` (`STORED c`), and is something else
under each way.

The last way is the one specification 001 already rules out for the
reader: it "cannot be the reader's as it is, since it pairs the
attribute and value of every fact, `(?e :name ?n)`". (a) is such a fact.
So (a) moves only under a way the specification has set aside.

Under either read-level way, the application node needs a place for
what is attached. `terms` is that place if what is attached is the
form's named parts, and a new key if it is kept apart from them. A new
key is a change to format 7, which costs nothing before a release has
written format 7.

Where the reader does change, the change is mechanical to migrate: the
stored node holds its items in the order written with the keywords as
constants, so `upgrade_rules` applies the reader's new rule to each
stored application and needs no text (part 7).

**Proposed**: decide #1464 before a release stores a rule whose pattern
or template writes a keyword and a part after it outside braces. On a
branch, before release, such rules may be stored and stored again (R3).
If he takes the second way, this dependency is gone.

**`...` as one node (#1408).** Independent. The stored rest is
`{"...": NODE}` and holds nothing of the node the reader gives for
`... form` as a value. The calls of #1408 still to confirm (what `...`
with nothing after it reads as; whether `...` among a struct's entries
stays a key; whether the node keeps the shape `(... form)`;
`design/macros/design-clauses.md`, 2026-12-23) change what the reader
gives, not what is stored: a `...` with nothing after it is a rest over
a blank, and a `...` among a struct's entries is the struct's `"..."`,
under each. Under stored patterns over the value of a form, "a stored
pattern with a rest changes identity when the node changes" (the
laid-out document, part 8).

**The engine's gaps (#1407), the three features to review (#1465) and
the bound on a match (#1466).** Independent for what is stored: none of
`after`, `each`, `collection/apart`, the optional key or the bound on
named members is in a stored body. They decide which patterns a release
can evaluate, and so which it writes (part 2.3), not how any is
written.

For #1465 this has a consequence he may want. Specification 001 lists
the three as "features added to rules to get there, each open until
Irakli confirms it as a feature of rules". Under this design no stored
rule about syntax holds any of them, so they can stay how the engine
evaluates a form pattern, and none has to be confirmed as something a
rule may write for rules about syntax to be stored and run. Whether a
rule may write them over lists and collections of data is then a
question about data alone.

## 9. What it costs

**Bytes.** Entity, attribute and value counted once. Bodies under "this
design" are measured (`DESIGN`); their other facts are computed from
the lengths in part 2.7.

| definition | text | stored today | this design | as the value of its form (vocabulary 3, before a canonical spelling) |
|---|---|---|---|---|
| (a) | 113 | lowered: 1 rule, 5 facts, 1,333 (body 876) | 1 rule, 5 facts, 740 (body 301) | 576 |
| (b) | 185 | lowered: 2 rules, 10 facts, 3,750 | 1 rule, 5 facts, 828 (body 385) | 956 |
| (c) | 221 | lowered: 4 rules, 24 facts, 8,610 | 1 rule, 5 facts, 928 (body 485) | 1,128 |
| ordinary rule | 46 | 4 facts, 546 (body 185) | the same | 320 |
| concept | 78 | 5 facts, 808 (body 362) | the same | 419 |
| claim | 40 to 76 | nothing | 1 fact, 136 to 208 (content 67 to 139) | 295 for `(claim (:todo/state [:open :done]) :xyz.todo/state)` |

A name fact is about 76 bytes where a definition is named. A map fact is
66 bytes and the map: 234 to 498 for the three rules, as the laid-out
document built them.

**Facts.** One more fact cost `rule-install` 9.3% for each rule that
carries it, about 148 thousand instructions a rule; "Almost all of that
cost is the tree write of the extra fact, which no smaller encoding
avoids" (`notation-requirements.md:1847-1859`). Against a rule as stored today:

| definition | facts today | this design | more |
|---|---|---|---|
| ordinary rule, no name, built in Rust | 4 | 4 | 0 |
| ordinary rule from a document | 4 | 4, and a map where it adds something | 0 or 1 |
| concept | 5 | 5 and a map; its inferred claim, 1 and a name | 3 |
| rule about syntax | not stored; lowered it would be 5 to 24 | 5, a name where named, a map | |
| claim | 0 | 1, a name and a map | |

**Instructions to install.** Not measured: nothing is built. An
estimate with its basis: an install of a rule about syntax is an install
of one rule today with a body of 301 to 703 bytes, the labelling over
its form patterns, and one to three more facts at about 148 thousand
instructions each. The labelling and spelling of each rule of part 2.7,
with reading its text, took 0.1 to 0.4 ms in the test (`DESIGN alike …
2 members`, of the same size).

**To load. Measured as time** (`what_lowering_at_load_costs`, 200
rounds, this machine, the optimized test profile; each read includes
five claims and reading the text):

| rule | read, lower and compile on the engine alone | read for the match before the engine | decode its lowered bodies |
|---|---|---|---|
| (a) | 6.1 to 7.6 ms | 3.7 to 4.2 ms | 0.7 to 1.1 ms (1 body) |
| (b) | 13.7 to 15.0 ms | 3.8 to 4.0 ms | 2.6 to 2.7 ms (2) |
| `app.do/induce` | 21.3 to 22.2 ms | 8.8 to 9.7 ms | 3.9 to 4.5 ms (4) |
| (c) | 27.2 to 30.8 ms | 4.1 to 5.6 ms | 5.8 to 7.7 ms (4) |

Each cell is the least and the most of three runs of the test. It is
wall time, and it moves by a quarter between runs. The measurements file
holds the last run.

Read as: lowering and compiling the lowered rules costs about the
difference of the first two columns, 2.5 to 25 ms a rule. A replica that
loads a stored rule about syntax and evaluates it on the engine alone
pays that at load under this design. Under stored lowered rules it would
pay the third column, 0.7 to 7.7 ms. So on that path this design costs
three to four times as much to load. On the path that matches before the
engine there is nothing to lower. This design then pays for taking one
body apart, 8 to 21 µs for the four bodies (`DESIGN decode`), and for
checking it against its entity, which is a labelling: 0.1 to 0.4 ms for
rules of this size (`DESIGN alike … 2 members`). Building the matcher
from the nodes is not built and not timed. A replica may keep what it lowered,
under the rule's entity, as it keeps a plan: derived, never synced.
These are times and not instruction counts. The gate's instrument was
not run.

**Perf gate scenarios.** By design none moves:

- `rule-install` ("one transaction committing `size` rules, then the
  first read of the last one", `rust/dialog-perf/src/scenario.rs:232-234`)
  installs rules built in Rust with no name and no form pattern. They
  write the facts they write today.
- `rule-scan`, `rule-point`, `rule-recursive`, `rule-ranked`,
  `rule-pinned`, `rule-overlay`, `rule-session`, `rule-dispatch` read
  ordinary rules, whose bodies and decode do not change. The decode of a
  pattern gains one branch for `form`.
- No scenario measures the install of a rule about syntax or a compile
  on a cold replica. Adding one is a change to what the gate compares
  and is the maintainer's.

The gates were not run for this document. It changes no crate.

## 10. How it is built

Each step ends in something that runs and is tested. "Before he
answers" means the step can be built on a branch now, since nothing
stored before a release is owed a migration (R3).

| # | the step | ends in | depends on | before he answers |
|---|---|---|---|---|
| 1 | **Rule (a), stored and synced.** In `dialog-query`: the form pattern (variable, blank, constant, word, application, tuple), its wire form under `match`, format 7 as the lowest format of a body that holds one, its reference and its atoms for the labelling. In `dialog-notation`: a checked rule about syntax installs as that rule with `takes` and `name`; a compile finds the rules of a form's word by the index, checks each against its body, and gives them to the driver that exists | a test with a local S3 server and two replicas (`#[dialog_common::test]`, as `tests/retract_rule.rs`): A checks a document that defines `app/overdue` and pushes; B, holding no block, compiles `(app/overdue todo:1)` to `(todo:1 :todo/overdue true)`; the entity is the same from two spellings; an index fact with no body is set aside and other words compile | nothing open. Rule (a) has no set, no rest, no pair written in its pattern. Uses the spike's reads (#1410) | yes |
| 2 | **Sets, structs and rests.** The other three nodes; a member as an atom of its own; members and entries in the order of their bytes | the assertions of `stored_definitions_design.rs` as tests of the engine's own body: every pair of part 2.5 one entity. Rules (b), (c) and the port's twenty stored and synced. Closes #1480 | #1408's calls confirmed, for what the reader gives. #1464 before a release stores a rule that writes a keyword and a part after it outside braces (part 8) | yes |
| 3 | **Names.** `dialog.rule/name` for every named rule; the name out of what a rule about syntax concludes; a conflict named by entity | an unnamed rule and a named one of one body are one entity; a rename moves a fact and no entity. Closes #1481 | choice 6 for effects. #1235 for what a conflict gives | the part that is not effects |
| 4 | **What a replica cannot read.** `newer` and `older` refuse forms of the word; the rest is set aside only | peer tests on the volatile and the filesystem provider, each asserting the variant with `matches!`, that nothing was written, and that another word compiles | choice 5 | no |
| 5 | **The source map grown.** `order`, `refers`, `spans`, `expands`; printing back from the body and the map | milestone criteria 1 to 5 and 7 as tests; a test that deletes every map and compiles the same | #1185's code, which is on `feat/notation-integration`; #1198; choice 8 | `order` and `refers`, yes |
| 6 | **The engine evaluates a form pattern itself.** The lowering moves below the notation, into the engine's planning | the differential test (193 cases, 447 parts) run through stored rules; a query outside a compile reads what a rule about syntax derives | #1407's gaps, #1465, #1466, #1421 | no |
| 7 | **Claims and concepts.** The notation's `claim` writes its content and a name fact; a concept writes the claim it infers the same way; the analyzer's definitions are rebuilt from the branch on open, pull and merge | a claim and a concept read back by a new analyzer and by a second replica | #1167; choice 7 | no |
| 8 | **Migration and the changelog.** `upgrade_rules` covers step 3's effects; the compatibility entry | an upgrade test from a v0.5.0 store | steps 3 and 7 | no |
| 9 | **Reading into a definition.** `dialog.rule/form`, answered from the body | a query that takes a stored rule apart with a form pattern | step 6 | no |
| 10 | **Bodies under the word**, if chosen | the fetch test of part 5 on the real store | choice 9 | no |

Where each open issue lands:

- #1189 is this whole table. #1410 is step 1's finding and the read of
  `derives` (part 5). #1480 closes at step 2 and #1481 at step 3.
- #1464 gates the release, not the build, of rules that write a keyword
  and a part after it outside braces (part 8).
  #1408 gates what the reader gives step 2, not what is stored.
- #1407, #1465, #1466 and #1421 gate step 6 and nothing before it.
- #1461, the expander's tests on the driver and the expander removed, is
  stage A and independent of every step here: steps 1 to 5 use the
  driver that exists.
- #1462, what reading rules and a first compile cost, is where part 9's
  load cost is judged. A rule loaded from the branch is not read from
  text, so its numbers have to be taken again on stored rules at step 2.
- #1055, a stored rule that concludes a fold's helper relation, applies
  to a rule about syntax with `distinct` beside its pattern as to any
  rule: the fold is stored as format 6 stores it today. It goes with
  step 5, as the milestone puts it with the source map.
- #1235 decides what step 3's conflict gives. #1198 and #1185 are step
  5's. #1167 is step 7's.

**Step 1 was run as a prototype outside the engine** (`synced`, in
`stored_definitions_design.rs`, with `integration-tests`). One replica
stores rules (a), (b), (c) and the `app/memo-kind` rule as their
proposed bodies, each with an index fact for its word, and two index
facts for `app/overdue` that no body bears out (one on an entity with no
body, one on the entity of a rule that takes another word), and pushes
to a local S3 server. A second replica pulls the head, holding no block.
It reads the index for `app/overdue` and finds three facts, sets aside
the two that no body bears out, reads the one body back, and compiles
`(app/overdue :thing/one)` to `(:thing/one :todo/overdue true)`, in 2
requests (`DESIGN synced`). What the prototype does not do is what step
1 has to build: the facts are under `design.` names, the entity is not
the body's reference, the body is not checked against its entity, and
nothing is installed through the engine.

**Step 1 is the first thing to build, and is a day or two.** It is small
because the engine does not have to evaluate a form pattern yet: the
notation's driver evaluates the rule, as it evaluates every rule about
syntax today, and the engine stores it, hashes it, checks it and syncs
it. Until step 6 a rule that holds a form pattern is run by a compile
and by nothing else. The engine decodes it, checks its identity and
types a form pattern's cell as a form's value. A query outside a compile
that reads a relation such a rule derives is refused when it is planned,
with a specific error that names the relation, and is not answered as if
the rule were not there. An ordinary query cannot read what it derives,
since the relations of syntax are reserved and "Only the reader writes
`:syntax/form`, into the layer that is dropped when compilation ends"
(specification 001, "The relations of syntax are reserved"), so such a
query has nothing to read today either. A rule that holds a form pattern
over any other relation is refused at the check until step 6 (R1). So
what step 1 accepts runs every way it can be used, and the one use it
cannot serve is refused where its author can act. This order is his words of 2026-12-24, "It can be two stages but I
don't care about syntax rules if users can't define them and sync them":
defining and syncing come first.

The prototype of step 1's labelling, of reading a body back and of the
path between two replicas is `stored_definitions_design.rs` (about 300
lines for the nodes, the atoms and the spelling, 90 for the printer). The
prototype of its finding and loading is the spike's
`syntax_rules/store.rs` on `spike/syntax-rules-partial-replica`, whose
stored text is replaced by the body.

## 11. Conformance cases

Each is one test. "One entity" means one body, byte for byte, and so one
identity.

Identity:

1. A rule about syntax written with other names for its variables is one
   entity.
2. Written with its premises in another order, one entity.
3. Written with a set's members in another order, one entity.
4. Written with a struct's entries in another order, one entity.
5. Written with and without a name, one entity; the name is a fact.
6. Two set members alike but for their variables, where the template
   tells them apart, are one entity in either order.
7. The same where nothing tells them apart: one entity.
8. Two rules whose templates use the members differently are two
   entities.
9. A variable written once and a blank in its place are one entity.
10. A rule with 64 members alike is labelled, not refused; a rule the
    labelling refuses is refused at the check in every spelling of it,
    with a specific error.
11. An ordinary rule's body and entity are byte for byte what they were
    before format 7 existed.
12. A body that holds a form pattern is format 7; one that holds none is
    format 6.

The stored form:

13. `` '(app/x ?t) `` and `` `(app/x ?t) `` in a premise are two
    entities: a constant and a pattern.
14. Rule (a) installs as one rule with `source`, `conclusion`,
    `derives`, `reads`, `takes` and `name`, and nothing else.
15. Rule (c) is one stored rule.
16. A construct the engine cannot evaluate is refused at the check with
    an error that names it, and nothing is written.
17. A local write of `dialog.rule/takes`, `dialog.rule/name`,
    `dialog.claim/source` or `dialog.claim/name` by a statement that is
    not the engine's is refused at the commit with `ReservedRelation`,
    and nothing is written.

Sync and a partial replica:

18. A rule about syntax defined on one replica compiles a form on a
    second that held no block, to the same forms.
19. Two replicas that received the same rules in opposite orders expand
    a document to the same forms.
20. A cold compile of one word among 4,000 rules fetches fewer blocks
    than reading every body, and afterwards reading every body still
    fetches.
21. A compile of a word fetches no body of a rule of another word that
    lies in another block.

The source map:

22. With every map deleted, every compile gives what it gave.
23. Two spellings of one definition are one entity with two maps.
24. A refusal of a stored rule names its variables as written and its
    line and columns as written.
25. A peer's map that does not decode leaves the definition working and
    is reported under `dialog.source/invalid`.
26. A rule printed back from its body and map is, read again, the same
    entity.
27. A definition that a rule about syntax expanded to prints back as the
    form before expansion.
28. A document edited above a definition, and checked again, writes no
    map fact for that definition.

What a replica cannot read, each written as a peer writes it and not
through the checked API, on the volatile and the filesystem provider:

29. A body that does not hash to its entity is `forged`; forms of its
    word compile as without it.
30. A body in a format the release does not read is `newer`; a form of
    its word is refused at the check, naming the rule; a form of another
    word compiles.
31. An index fact with no body, and one whose body has no such word, is
    not used and is reported as `misfiled`; the word compiles as without
    it.
32. A body with no index fact is used by no compile, and is reported as
    `unfiled`.
33. A body spelled otherwise than canonically, whose identity is its
    entity, means what the canonical body means.
34. An index fact for a word with no namespace is not used and is
    reported.
35. With any of these on the branch, the replica opens, reads, commits
    and syncs.

Versions and migration:

36. A store written by v0.5.0 upgrades with one run of `upgrade_rules`,
    and every rule answers as it did.
37. A body in an earlier format than the release evaluates is `older`
    until the upgrade runs, and is then the rule it was.
38. The stored body of rule (c) is the same bytes under each reading of
    keyword pairs (#1464), and a template that writes `:name :x` after a
    part is stored as its parts in the order written.
39. Until the engine evaluates form patterns: a query outside a compile
    that reads a relation a format 7 rule derives is refused when
    planned, with a specific variant; a rule with a form pattern over a
    relation that is not one of syntax is refused at the check.
40. A rule whose template has variables of its own is one entity under
    other names for them, and the name a use derives for each is the
    same from every spelling of the rule.
41. A compile of a word on a replica that holds part of that word's
    index range and cannot reach the rest is refused, names the word,
    and writes nothing.
42. A claim defined on one replica is found on a second by the short
    name a form writes, with no other claim fetched from another block.
43. The file of stored bodies: each body of a format a release has
    written compiles each of its forms to the bytes the file holds.
44. Two claims of one attribute that differ only in what a record holds,
    or only in `keyword` against `entity`, are two entities. A record
    with its members in another order is the same entity. A claim
    written under another short name is the same entity with another
    name fact.
45. A claim printed from its content and its name, checked again, is the
    same entity, for a record, an optional member, listed values, a
    keyed collection and a starred name.
46. A peer's claim in a format the release does not read is set aside
    and reported, a form that uses its short name is refused at the
    check and names the claim, and every other form compiles as before.
47. A concept defined on one replica is used on a second that holds no
    map: a form that reads it by its short name is checked there against
    the same record, and is refused there for a member the concept does
    not have.

## 12. For the maintainer

### The choices that are his, in the order they block

1. **At what level a rule about syntax is stored.** Chosen: one rule for
   the one authored, its pattern and template as the author's forms
   inside the engine's body (part 2.1). The alternatives: engine
   patterns over the value of a form, one to four rules (the laid-out
   document's A and B); the whole definition as the value of a form (its
   C). What changes: under the first, identities follow each release's
   lowering and how forms are laid out; under the second, every ordinary
   rule's bytes and identity change and an install builds a composite.
2. **The engine knows what a form is.** Chosen: the nine nodes of part
   2.3 are part of the engine's body format, and the engine owns what a
   form pattern means. From step 6 it also knows how a form is laid out
   as a value, to match one and to build one; that layout is the
   engine's and the notation's to keep in step, and is in no stored
   rule. The alternative: the notation supplies the
   meaning, which is the formula refused inside a stored rule today, or
   choice 1 goes to engine patterns over values. What changes: a new
   kind of node in the notation is then a new body format.
3. **Whether a dag-cbor body in one bytes value is "data".** Chosen: yes,
   and a query reads into a definition through a relation answered from
   the body (part 2.6). The alternative: the body as a composite value.
   What changes: an install pays for the composite (#1185 measured a
   third of an install's instructions), and identity follows the
   composite's layout.
4. **Whether the first step may store a rule that only a compile
   evaluates.** Chosen: yes; the engine itself evaluates form patterns
   at step 6 (part 10). The alternative: store nothing until then. What
   changes: users define and sync rules about syntax after #1407, #1465
   and #1466 and not before.
5. **A rule of a word that a release cannot read.** Chosen: set aside
   and reported; and for `newer` and `older`, forms of that word refused
   at the check (part 6). The alternatives: set aside only (#1189
   today); refuse the whole compile (the spike). What changes: whether
   two releases can compile one form two ways without a sign, and how
   much one rule can stop.
6. **An effect's name.** Chosen: out of its identity, a fact like every
   name; its trigger stays in (part 4). The alternative: as today. What
   changes: effects are reinstalled once by `upgrade_rules`, and two
   effects of one body under two names become one rule with two names.
7. **A claim and a concept.** Chosen: a claim has a content of its own
   in one fact under `claim:<hash>`, with a name fact and a map, and
   does not write the engine's declaration of the attribute; a concept
   is its rule and a map, and the claim it infers for itself, stored as
   a claim with the name (part 2.7). The first draft
   chose the engine's declaration for a claim. A measurement refuted it:
   two claims that differ in what a record holds are one declaration.
   The alternatives: grow the engine's declaration until it holds all a
   claim says; or write both, the declaration derived from the claim.
   What changes: whether there is one stored thing for an attribute or
   two, and whether `Branch::attributes` lists what documents claim.
   This is still the part this document is least sure of: a claim's
   content was built and printed back in a test, and never stored on a
   branch; and what the engine does for a declared attribute was not
   read.
8. **The source map.** Chosen: synced; one fact a spelling on the
   definition's entity; a span counts lines from the first line of the
   definition's own form and names no document (part 3). The
   alternatives: kept by each replica; the form's line in its document
   stored too; spans that count in the text printed back. What changes:
   whether a peer can report where a rule was written, whether an edit
   above a definition rewrites its map, and whether a map says anything
   of the author's files.
9. **Where a body lies.** Chosen: on its entity, as today, with a copy
   under the word not built in the first steps. Measured: 18 requests
   against 2 to read the 16 rules of a word among 4,000 (part 5). The
   alternative: the copy from the start. What changes: one more fact and
   the body again for each rule about syntax.
10. **Keyword pairs (#1464)** before a release stores a rule that writes
    a keyword and a part after it outside braces (part 8). The stored
    form depends on it only if the reader comes to read such a text as
    another form. If pairs are something the rule of a word reads, and
    the reader does not change, nothing stored depends on it. Rule (a)
    moves only if the reader pairs every keyword, which specification
    001 has set aside.
11. **The names of the relations of syntax**, once and for all, before a
    release stores a body: specification 001 puts them in `dialog.syntax`
    and leaves open whether the short spelling stands for the full name.
    They are in every stored body. The bodies measured here use the
    short names; the full names add seven bytes for each.
12. **Whether a compiled record names the rules about syntax it was
    compiled under** (specification 001, open). This design makes it
    cheap: a set of entities. It matters most if choice 5 goes to "set
    aside only".
13. **A compile that cannot reach the rules of a word.** Chosen: it is
    refused and names the word, as specification 001 proposes (part 5).
    The alternative: go on with the rules held. What changes: whether a
    replica that is offline can compile a word whose rules it has only in
    part, and give something another replica would not.
14. **The name a use derives for a template's own variable.** Chosen:
    from the variable's stored name, the same in every spelling of the
    rule (part 2.5). The alternative: from the written name, as the
    specification says today. What changes: whether renaming a variable
    in a rule about syntax changes what each use of the rule gives.

### Where this departs from what he has said, or reads it in a way he may not have meant

1. **R66, "stored in its compiled form, the form cheapest to evaluate".**
   For a rule about syntax this design stores the canonical rule and not
   the rules it lowers to, which are cheaper to load on the engine alone
   (part 9: a third to a quarter of the time). It reads "compiled" as resolved,
   canonical and in the engine's body, and takes the lowered rules to be
   what his words of 2026-12-23 call an "implementation detail like
   JIT". If "cheapest to evaluate" is meant strictly, the choice is the
   laid-out document's B, and what is lost is in part 2.1.
2. **"I don't think we should try and shape claims into attributes or
   rules into something else, what we should do is define a good
   canonical form that makes most sense for us and migrate everything to
   it"** (2026-12-23). This design gives a claim a content of its own
   and does not shape it into an attribute's declaration (part 2.7). It
   migrates almost nothing: an ordinary rule keeps its bytes. It reads
   "a good canonical form" as the form his plan of 2026-12-06 already
   names and format 6 already is, extended by one kind of pattern and by
   a claim's content. If he meant one new form for rule, claim and
   concept alike, with everything migrated to it, that is vocabulary 3. Part 2.5
   measured the part of it that the laid-out document thought dear, the
   canonical naming of a form's variables, and it is the engine's
   labelling given other atoms. What remains against it is the cost of a
   composite at install and the change of every identity.
3. **"We should be storing data not strings."** The body is data in
   dag-cbor, and it is one bytes value that a query does not read as
   stored (choice 3).
4. **"Syntax rules should be regular rules not something made to look
   like them"** (2026-12-23). A rule about syntax is a regular rule here
   and holds a kind of pattern that no rule held before. This design
   reads that as within his words, since the kind is open to every rule.
   Until step 6 only a compile evaluates it (choice 4), and until then
   it is a regular rule in what is stored and not yet in how it runs.
5. **R67, "a name is a fact".** A concept's name stays inside its body,
   as the relation it concludes, `concept.todo/pending`, and so a concept
   renamed is another rule. This design reads that relation as the
   identifier of data, as an attribute's `xyz.todo/text` is, and not as
   a name in R67's sense. The short name a use writes, `todo/pending`,
   is a fact, on the claim the concept infers (part 2.7). If a concept must be renamed without a new
   entity, its relation has to be named by the concept's hash, which
   changes what every stored fact of a concept is written under. That is
   larger than this design and is not proposed.
6. **The earlier topic's entities** (`design/stored-definitions.md`,
   2026-12-03 to 2026-12-07): `definition:<hash>`, `source:<hash>` and
   `binding:<hash>`. This design keeps `rule:<hash>` and `the:<hash>`,
   puts the map on the definition's own entity as #1185 built it, and
   makes a name a fact on the definition. What that topic decided as
   direction holds: identity is the canonical form, a name is a fact,
   nothing stored follows a name, everything is under `dialog.`, a
   stored form can be taken back.
7. **An effect's name in its identity** was a call accepted by a
   coordinator. Choice 6 reverses it.
8. **The source-map milestone's demo, step 2**: "Sync the rule to a
   second replica and ask why it was set aside. Expect: the same names
   and location." This design gives the second replica the same names
   and the same place within the definition, and no line of a document
   (part 3). If the location must be a line of the author's document,
   choice 8's alternative is the one to take.
9. **Specification 001, "Rules about syntax are stored"**, was written
   before this and should be read against part 2 once he decides.

## 13. The strongest case against this design

Written as its opponent would write it.

**It stores a third thing.** A form already has one spelling as data:
the value the notation keeps it as, with an identity (`form:<hash>`), a
reader and a printer. The engine already has one language of patterns.
This design adds a second spelling of a form, nine node kinds in the
engine's body format, that is neither. Two spellings of a form must now
be kept in step for as long as dialog lives. Every new thing the reader
learns to read is a change to the engine's body format and a new format
number. The engine, which knew values, now knows syntax. That is the
coupling the split between `dialog-query` and `dialog-notation` exists
to prevent.

**It gives the engine two pattern languages.** One over values, which
has maps and lists and, if #1465 is confirmed, a rest. One over forms,
which has applications, sets, structs and a rest of its own. His words
were that a need found in a syntax rule is probably a need of regular
rules. The honest reading of that is one pattern language that grows,
not a second one beside it for the one kind of value that is a form.

**It does not store the compiled form.** R66 is plain: "the form
cheapest to evaluate". This design stores a pattern nothing can evaluate
as stored, and every replica translates it at every load. Measured here,
that is three to four times the load cost of the lowered rules on the
engine alone, 25 ms for one rule with keyword pairs. A library of two hundred
such rules is seconds of lowering on a cold start, on a phone. The
answer given, a local cache of what was lowered, is a second copy of
every rule that this design then does not count.

**Its stability is borrowed.** It says a fix to the lowering changes
nothing stored. True, and the price is that two releases can compile one
form two ways from the same stored rule, with nothing in what is stored
to show it (part 6, case 4). Stored lowered rules would at least be the
same rules on both. The design answers with a conformance suite. A
suite finds the differences someone thought to test.

**"Regular rule" is a courtesy.** No ordinary rule needs a form pattern.
The one use offered for it outside a compile is a relation that does not
exist yet (`dialog.rule/form`), at step 9. Until step 6 the
engine cannot run the rules it stores. For those weeks a rule about
syntax is exactly "something made to look like" a regular rule. And if
step 6 slips, that is what ships.

**The version rule will partition a team.** Every feature of the pattern
language is a format number, and a replica that meets a newer format
refuses the word. A team that upgrades one machine at a time will find
that the first rule written with a new feature stops `app/do` for
everyone else. The design calls this convergence winning. The team will
call it an outage, caused by data a peer wrote, which is what R2 says
must not happen.

**It sidesteps the migration he asked for.** "Define a good canonical
form … and migrate everything to it." This design migrates nothing,
gives a claim a second envelope beside a rule's and leaves the engine's
declaration of the same attribute standing next to it, keeps a concept's
name inside its body, and calls the result one shape. A reader of his words could fairly
say the question was answered by leaving everything where it was and
adding a pattern kind.

**What the opponent would build instead.** Either the lowered rules with
the lowering written into the specification and versioned, so that what
is stored is what runs. Or the definition as the value of its canonical
form for everything, so that there is one spelling of a form, queries
read definitions as they read data, and the engine's body is a cache
that is never synced.

**What this document says back, briefly.** The second spelling exists
because a pattern is not a value (part 2.1), and its nine kinds are the
reader's own tree and no more. Two pattern languages are what the
notation has today, one for data and the backtick for forms; this design
stores the second as it is written and does not add one. The load cost is real and is the price of
storing what is specified, not what one translator produced; the path
that matches before the engine does not pay it. Case 4 exists under
every design in which two releases run different code. The partition by
word is the smallest refusal that keeps two releases from writing
different things, and choice 5 is his. On the last point the opponent
may be right, and readings 1 and 2 of part 12 say so.

## What was not verified

- **Nothing of the proposed body is built in the engine.** Its bytes and
  its labelling are measured by a test that builds them from text, for
  the rules of part 2 and for 400 generated ones. The generator does not
  cover premises beside the pattern, several conclusions, or a rest over
  anything but a variable. The body's reference, and so any entity, is
  not computed. The prototype that reads a body back and syncs one (part
  10) is test code beside the crates: it shows that the body is enough
  to rebuild a rule that works and that it is found by its word on a
  second replica, not that the engine stores, checks or installs one.
- **A claim's content was built and printed back in a test, and never
  stored on a branch.** Measured: seven claims (records, an optional
  member, listed values, a keyed collection, `keyword` and `entity`,
  starred names). Not covered: `(list …)`, which the check refuses
  today; a layer; the content of the claim a concept infers for itself
  (part 2.7); what the engine does for a declared attribute that a claim
  would then lack.
- **The premises beside a pattern are spelled approximately** in the
  measured body of `app.do/induce` (703 bytes): format 6's own spelling
  of `distinct` and of typed variables was not reproduced. The bodies of
  (a), (b) and (c) hold nothing but form patterns and mirror format 6's
  keys.
- **Round trips are not measured**, only requests, issued one after
  another.
- **The fetch test writes under `design.` names** of the same length as
  the `dialog.` names, with bodies of noise of the measured sizes. It
  does not run a compile.
- **Load cost is time on one machine**, not instructions, and each read
  includes five claims and reading the text.
- **The bytes a partition would save** are computed from the key code as
  the laid-out document reads it, not measured.
- **`feat/notation-integration`'s source map** was read from its file
  there (`rust/dialog-query/src/rule/source.rs`), not run.
- **The four calls of #1408** are named in the handover as four; the
  three listed in part 8 are those `design-clauses.md` records.
- **A body that is not spelled canonically** (part 6, case 5) is
  measured for one respelling of one format 6 body, a variable's name.
  Members out of order and a variable written once kept, in a format 7
  body, wait on the body being built.
- **The perf and soak gates were not run.** No crate changes.

## Calls taken, to confirm

1. The proposed format is called 7. It is the next number after the
   format this branch writes.
2. The index fact keeps the spike's name, `dialog.rule/takes`. The
   alternative is `dialog.rule/guards`, if #1410 gives ordinary rules
   the same index under one name. The two reasons an index and a body
   disagree are called `misfiled` and `unfiled`.
3. The map is renamed `dialog.source/map`. The alternative is to keep
   `dialog.source/names` and let it hold more than names.
4. A variable written once is stored as a blank, as the engine spells a
   premise. The alternative keeps it a variable, and then `?keys` and
   `_` in one place are two rules.
5. The measured bodies write the relations of syntax by their short
   names and `syntax/form` with cardinality one. Choice 11 decides the
   names.
6. The two tests are on this branch beside the laid-out document's. The
   alternative was to extend that document's test file.
