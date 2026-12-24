# Review of the stored form: identity and the engine

Reviewed: `design/macros/stored-definitions-design.md` at `8d96808f`
(branch `design/stored-definitions`). The reviewer did not write it.

The lens: the engine as it is, and identity. How a body is encoded,
decoded, versioned and checked against its entity. What the canonical
spelling guarantees. What the engine would have to know.

Every experiment is a test in
`rust/dialog-notation/tests/stored_definitions_review_identity.rs`, on
this branch. It holds the design's prototype, copied, and drives it and
the two evaluators that exist. Run it with:

```
cargo test -p dialog-notation --test stored_definitions_review_identity -- --nocapture --test-threads=1
```

It prints lines that begin `REVIEW`. They are quoted below. 11 tests
pass. The design's own test (`stored_definitions_design`) was run too:
6 pass, and every size in part 2.5 and 2.7 reproduces.

Assumptions, since nobody could be asked. "The specification" is
`design/specification/001-rules-about-syntax.md` at commit `5fd44817`.
The maintainer's words are those in
`design/macros/design-clauses.md` at the same commit. "The prototype" is
`rust/dialog-notation/tests/stored_definitions_design.rs`.

## Verdict

1. The design does not hold as written. Renaming and reordering give
   one body in every shape tried, but two pairs of rules that mean
   different things get one body or one identity (finding 1).
2. The thing most likely to sink it: identity is decided by code that
   the document does not specify. The spelling rules are five sentences;
   what names a variable `~0` is the atoms of a test file, and the
   breaks found are all in what those sentences leave out.
3. To be convinced: the form pattern built in `dialog-query`, entities
   computed by `DeductiveRule::this`, and findings 1 to 3 as tests of
   that code, with the atoms written in the document and pinned by
   bodies and entities given as vectors.

## Findings

### 1. Two rules that mean different things get one identity where a set holds a variable written once. *Breaks the design.*

**What the document says.** Part 2.5, rule 1: "A variable written once
in the whole rule is a blank. It binds nothing anything reads." Rule 4:
"A set with two equal members is refused by the reader today." Part 2.4:
"A `set`'s members are referenced as a set". Part 1, point 6:
"Measured: every pair of spellings tried gives one body, byte for byte,
including two set members alike but for their variables." Part 11, case
9: "A variable written once and a blank in its place are one entity."

**What is the case.** Rule 1 is applied before the members are compared.
It makes members equal that the author wrote apart, and it makes a set
of one member into the reader's spelling of the empty set. Two cases.

*(i) The empty set and a set of one member.* The reader gives `#{}` as a
set with one blank member:

```
REVIEW empty reader `(app/x #{}): … Map([(Reference(""), Blank)]) …
REVIEW empty reader `(app/x #{?m}): … Map([(Reference(""), Variable("m"))]) …
REVIEW empty stored pattern of `(app/x #{}): {"apply": {"word": "app/x"}, "items": [{"set": [{"?": {}}]}]}
REVIEW empty `(app/x #{}) and `(app/x #{?m}) are one body, byte for byte: true
```

(test `one_member_named_once_is_spelled_as_the_empty_set`). The
specification gives them two meanings: "A pattern is closed. A form
matches only when the pattern accounts for every part of it" (lines
203-204). `#{}` matches the empty set only. `#{?m}` matches a set of one
member only. This needs no assumption about how the body is referenced:
it is the prototype's own bytes.

*(ii) Two members and one member.* With `?a` and `?b` written once:

```
REVIEW once two members, stored set: [{"apply": {"word": "item"}, "items": [{"?": {}}]}, {"apply": {"word": "item"}, "items": [{"?": {}}]}]
REVIEW once bodies 312 and 283 bytes; members as a set of references equal: true; as a list: false
REVIEW once inverted two-member pattern: ["[\"(app/hit)\"]", "refused: nothing says what (app/alike #{(item 1)}) is"]
REVIEW once inverted one-member pattern: ["refused: nothing says what (app/alike #{(item 1) (item 2)}) is", "[\"(app/hit)\"]"]
```

(test `two_members_named_once_are_one_member_to_a_set_of_references`;
the engine evaluator answers the same). The stored set of
`#{(item ?a) (item ?b)}` holds two members of the same bytes. The
engine's set of references sorts and removes repeats
(`rust/merkle-reference/src/lib.rs:323-324`). So "referenced as a set"
gives this rule the reference of the rule with pattern `#{(item ?a)}`.
Both evaluators say the two rules match different forms.

The engine removes a repeated premise today, and that is sound: saying a
premise twice says it once. It is not sound for members of a closed
pattern, where two members mean two.

The canonical spelling also cannot be written back:

```
REVIEW read-back … `(app/alike #{(item _) (item _)}) => read; refused as a rule: #{(item _) (item _)} says the member (item _) twice
REVIEW read-back … `(app/alike #{_ _}) => the reader refuses: cannot read: a blank member of a set …
```

(test `the_canonical_spelling_of_two_members_named_once_is_read_back_or_not`).
So a rule the check accepts has a canonical form the check refuses.

**Why it matters.** Replica A checks and stores

```
(deduce (?f :syntax/expansion `(app/hit)) (?f :syntax/form `(app/alike #{(item ?a) (item ?b)})))
```

Replica B stores the same with `#{(item ?a)}`. Under part 2.4 both are
entity E, with two bodies, 312 and 283 bytes. Each body passes
`stored_as` on every replica (`deductive.rs:787`), since the identity is
computed from the decoded rule. After sync a replica holds one of the
bodies under E, or both. `(app/alike #{(item 1) (item 2)})` compiles to
`(app/hit)` on a replica that holds A's body and is refused on one that
holds B's. Neither is `forged`. Case (i) is the same with one body: A
means "the empty set", B means "one member", and nothing stored says
which.

**What would resolve it.** Three things, all small. Store the empty set
as `{"set": []}`, never as the reader spells it. Reference a set's
members so that two members of the same bytes stay two (a sorted list;
the bytes already keep both). Say what rule 1 does inside a set: either
it does not apply to a variable that is a whole member, or the document
says why a blank member is not the empty set. Then add both pairs to
part 11 as "two entities".

The evidence for (ii) rests on reading "referenced as a set" as the
engine's set. No entity is computed by the prototype. (i) rests on
nothing but the prototype's bytes.

### 2. What decides the names is not in the document. *Must change.*

**What the document says.** Part 2.5: "Variables are named `~0`, `~1`, …
by the engine's labelling … The function is public and was written to
be given such things … It is not changed." Part 6, case 2: "one entity,
one body: the body is a function of the form and not of the release".
Part 2.4: "The format number is not in the identity".

**What is the case.** The labelling names variables in the order of
their colours. A colour is a hash of the bytes of the atoms a variable
stands in and of the keys of its slots (`canonical.rs:1648-1669`). Where
nothing is tied the body is never spelled, so those bytes alone decide
which variable is `~0`. The document gives no atom. The prototype's
atoms are in the test file only: a kind byte string, `["member", shape]`
for a member, a slot named `"^"`, a tie variable `#k`.

The same atoms with one byte put before each shape name the document's
own rules otherwise:

```
REVIEW atoms a: of four other encodings of the same atoms, 3 give another body: [0, 1, 2]
REVIEW atoms b: of four other encodings of the same atoms, 4 give another body: [0, 1, 2, 3]
REVIEW atoms c: of four other encodings of the same atoms, 4 give another body: [0, 1, 2, 3]
```

(test `the_bytes_of_an_atom_decide_the_names`).

Three more things decide the body and are not said:

- The engine does not give a write to the labelling the way the
  prototype does. `canonicalize_writes` (`canonical.rs:447-653`) has its
  own atoms for a write. The prototype has one atom kind, `conclude`.
  Nothing ties the names in the tables of part 2.7 to what the engine
  would give.
- Format 6 writes the type it inferred for a premise's variable into the
  body (`design/macros/stored-definitions/measurements.txt:12`,
  `"type": {"type": {"text": {}}}`). The proposed bodies show none. The
  document does not say whether a variable of a format 7 body is typed.
  This is an observation, not a measured difference.
- A reader checks a body by compiling it and spelling it again with its
  own code (`stored_as`, `deductive.rs:787`; `judge`,
  `rust/dialog-repository/src/rules/error.rs:315`). So the reader's
  atoms decide, whatever the format number is.

**Why it matters.** Release X builds step 1 with one set of atoms.
Release Y builds step 2 ("a member as an atom of its own") and one shape
gains a byte. A replica on X stores rule (a) under E1. A replica on Y
checks the same text and stores E2. On Y, X's body does not spell to E1
and is set aside; on X, Y's is. Case 2 of part 6 says this cannot
happen. It is how formats 4 and 5 became inert under format 6
(`body.rs`, "which is not the entity the earlier release stored it
under, so it is inert until `Branch::upgrade_rules` reinstalls it"). A
second implementation, written from the document, cannot agree with the
first at all.

**What would resolve it.** Write the atoms in the document: the shape of
each node, the key of each slot, the tie. Give bodies and entities for
the rules of part 2.7 as vectors. Say in part 7 that a change to an atom
changes every identity that holds a form pattern, and is a migration,
because the format number does not protect it.

### 3. The search does not grow as the document says, and its cost is paid at every load. *Must change.*

**What the document says.** Part 2.5: "with n members alike that nothing
tells apart, it spells n + 1 bodies, not n factorial … no rule tried
here came near" the bound. Part 6, case 13: "alike on every replica,
since the bound is counted in spellings and not in time".

**What is the case.** n + 1 holds for one flat set. It does not hold
where the members alike are themselves sets:

```
REVIEW nested 3 sets of 3: 26 atoms, 1296 bodies spelled, 119.977827ms, labelled
REVIEW nested 4 sets of 3: 34 atoms, 31104 bodies spelled, 3.716323348s, labelled
REVIEW nested 3 sets of 4: 32 atoms, 65536 bodies spelled, 7.422826202s, refused
REVIEW nested 3 sets of 4, ties named: 12 bodies spelled, 3.516992ms, labelled
```

(test `sets_of_members_alike_inside_a_set`). The count is the number of
ways the rule maps onto itself: 3!·(3!)³ = 1,296 and 4!·(3!)⁴ = 31,104.
For three sets of four it is 3!·(4!)³ = 82,944, past the limit of
65,536 leaves (`SEARCH_LIMIT`, `canonical.rs:1070`). That pattern is
twelve variables: `#{#{?a ?b ?c ?d} #{…} #{…}}`.

The cause is one line of the prototype. The engine finds a symmetry
from two namings only when both "name every local"
(`permutation`, `canonical.rs:1540-1556`). The prototype's naming skips
the tie variables (`stored_definitions_design.rs`, the closure with
`if !local.starts_with('#')`). So no symmetry is ever found at a leaf.
Naming the ties gives 12 bodies in 3.5 ms and the same body where both
label.

**Why it matters.** Two things. First, which rules are refused is part
of what replicas must agree on. A release that names the ties accepts
the rule of twelve variables; one built as the prototype refuses it as
unlabellable. One stores it, the other sets it aside. Second, the cost
is not paid once. A reader spells a body again to check it against its
entity, so a peer's rule of this shape costs every replica the full
search at every load before it is set aside: 7.4 s here, in this
workspace's test profile, for one rule. "Counted in spellings and not in
time" is true of the answer and not of the price.

**What would resolve it.** Name the ties in the naming. Add nested sets
alike to part 11, with the count of spellings asserted. State the worst
case a peer can make a replica pay for one body, and test it.

### 4. Step 1 needs more of the engine than it lists. *Must change.*

**What the document says.** Part 10, step 1, in `dialog-query`: "the
form pattern …, its wire form under `match`, format 7 as the lowest
format of a body that holds one, its reference and its atoms for the
labelling." And: "Step 1 is the first thing to build, and is a day or
two. It is small because the engine does not have to evaluate a form
pattern yet … the engine stores it, hashes it, checks it and syncs it."

**What is the case.** To check a body against its entity the engine
compiles it. `judge` hydrates the rule, and hydrating decodes and then
compiles and plans (`deductive.rs`, `read_stamped`; `rule.rs`,
`compile_writes`). There is no path that hashes a rule without
compiling it. So at step 1:

- A template names variables no premise binds: the expansion's own
  (specification, lines 358-383). The engine refuses a write whose
  variable the body does not bind (`TypeError::UnboundVariable`,
  `rule.rs:793-833`). Step 1 must exempt a form pattern in a head, and
  say so.
- The pattern must pass typing and planning, or be passed over there.
  About 36 places match on the two kinds of pattern that exist
  (`pattern.rs`, `rule/types.rs`, `rule/reference.rs`,
  `planner/feasibility.rs`, and three files outside the crate). A third
  kind touches each. `pattern.rs:68` asserts a pattern is the size of a
  term, so the new kind is boxed.
- The engine's blanking is not the prototype's. `canonicalize_writes`
  blanks a variable "used once, and named by no write"
  (`canonical.rs:464-473`): never one in a head. The prototype counts
  uses over head and premises and blanks in the template too. The rule
  the specification refuses (an own variable named once) and the rule
  with `_` in its place are one body there (`REVIEW misspelt: … are one
  body: true`). In a template a blank is not "binds nothing": it writes
  `_` into the expansion. Rule 1 needs to say which.
- The reservation. `judge` sets aside a stored rule that concludes a
  `dialog.` relation outside `dialog.n.` (`error.rs:315-330`,
  `403`), and the commit refuses it (`error.rs:479`). The measured
  bodies use `syntax/form`, which is not reserved
  (`rust/dialog-corpus/src/tree.rs:1761`), so any document may assert
  it. Choice 11 moves the names to `dialog.syntax`. Then every stored
  rule about syntax is `reserved` on every replica until
  `dialog-repository` learns the exception the specification leaves
  open (lines 499-501). Step 1 does not list that crate.
- The name of an expansion's own variable is "derived from … the name
  that the rule gives the variable" (specification, lines 379-383).
  From text that name is `due`. From a stored body it is `~3`. The
  document does not say which a compile uses when it holds the map and
  when it does not. The canonical name is the safe one, since every
  replica has it. Also `?~0` reads as a variable today
  (`REVIEW canonical name (app/x ?~0) => read as … Variable("~0")`),
  against "The name must be one that a reader cannot read".

The first two and the fourth are read from the code. The size of the
work is an opinion: it is not a day or two.

**Why it matters.** Build step 1 as listed, with the names of choice 11.
A replica checks rule (a) and the commit refuses it as reserved; a
peer's copy is set aside as `reserved` on read. With the short names it
stores, and then a rule of the port whose template has a variable of
its own does not compile on read: unbound. Either way what the check
accepted does not load.

**What would resolve it.** List these in step 1. Decide the names of
the relations before step 1, not before a release (choice 11), since the
reservation decides whether a stored rule loads.

### 5. The stored nodes are not the reader's tree, and one form has more than one stored spelling. *Should change.*

**What the document says.** Part 2.3: "Nine kinds. A node is the
reader's tree (`rust/dialog-notation/src/syntax.rs:640-667`), said in
the body's encoding." Part 6, case 5 covers "other variable names,
members unsorted, a variable written once kept".

**What is the case.** The reader's tree has seven kinds
(`syntax.rs:638-659`): application, variable, blank, constant,
reference, map, tuple. It has no set, no struct, no rest and no word. A
set is a map whose keys are the empty reference. A rest is an
application of the word `...`:

```
REVIEW reader `(app/x ... ?r) and `(app/x (... ?r)): one tree: true
```

The nine nodes are a classification the prototype's `node()` makes. So
a body can say one form several ways: `{"...": X}` or
`{"apply": {"word": "..."}, "items": [X]}`; `{"set": [X]}` or a struct
with an empty word for a key; `{"set": []}`, `{"set": [{"?": {}}]}` or
`{"struct": []}` (`#{}` and `{}` are two trees: `one tree: false`).
Recomputing the identity (case 5) does not bring these together, since
each decodes to another rule.

**Why it matters.** A peer writes rule (a) with its rest as an
application of `...`. It decodes, hashes to its own entity, and is a
second valid rule for the same form on every replica. Finding 1 (i) is
the case where this already happens with no peer.

**What would resolve it.** Say which spelling is the stored one for each
form. Have the strict read refuse the others as `undecodable`. One
conformance case for each.

### 6. A form pattern under `unless` is not covered. *Should change.*

**What the document says.** Part 2.4 lists `unless` as in the identity.
Rule 1 counts "in the whole rule". Nothing else is said.

**What is the case.** The specification: a variable of a negated
pattern "is its own, and binds nothing in the rule" (line 269). So the
same name in the pattern and in a negated pattern is two variables.
Rule 1 as written counts it as one written twice, and the labelling
would tie them. Today the check refuses the shared name in both
evaluators (`REVIEW unless … is not yet supported on the engine`, test
`what_a_variable_of_a_negated_pattern_is`), so no local writer can make
the case. A peer can. The prototype cannot read `unless` at all.

**What would resolve it.** Say that a negated form pattern is a scope:
rule 1 and the labelling count its variables apart. Say what a body
that shares a name across the two is on read.

### 7. The conformance cases and the measurements claim more than was measured. *Should change.*

- Part 11: "'One entity' means one body, byte for byte, and so one
  identity." Finding 1 (ii) is two bodies and one identity. The cases
  need to assert entities, computed by the engine, and "two entities"
  needs a case for every "one entity".
- The prototype skips its own assertion at the size the document
  quotes: `if kind == "tied" || count != 64 { assert_eq!(one.body,
  other.body); }` (`stored_definitions_design.rs:941-943`). The property
  does hold: 64 members the template tells apart give one body under
  six orders (`REVIEW placed 64 members …: true`). The skip has no
  reason given and should go.
- Part 9's load times are the driver reading text. The load a stored
  rule pays is `judge`: decode, compile, spell again, hash. It is not
  measured, and it includes the labelling of finding 3.

## Questions for the maintainer

**A. Is a new format number needed?** The document rests format 7 on
"A body is written in the lowest format that can say it" (`body.rs:32-33`).
That sentence is about formats 4 and 5. Of format 6 the same file says:
"Every rule an author compiles is written in it, a rule that holds a
pattern or not", and "format 6 is unreleased, so it holds them in
place". If 6 is still unreleased when step 1 lands, the form pattern can
go into 6 by the file's own practice. If 6 has shipped, 7 is right. The
document does not say which is the case.

**B. Should the engine learn the notation's nodes?** `word`, `apply` and
`rest` are the notation's ideas. `dialog-query` does not depend on
`dialog-notation` and knows nothing of forms. At step 6 the engine must
also know how a form is laid out as a value, which is the notation's
today. His words: "if we find a need for a thing in syntax rule we
probably have a need for it in regular rules" (`design-clauses.md:721`).
The engine has patterns over maps and lists with rests already
(`pattern.rs`). The other design is to give those sets and closed
matching, and keep the form's layout in the notation. The document's
part 2.1 argues against it; the argument is about identity, and finding
2 says identity is not yet settled by this design either. This is a
judgement, not a measurement.

**C. Outside the lens, one paragraph.** The two evaluators that exist
disagree today on the empty set. The default one matches `(app/x #{})`
with pattern `#{}` and refuses `(app/x #{1})`. The engine one does the
reverse (`REVIEW empty inverted …`, `REVIEW empty engine …`). Each
treats `#{}` and `#{?m}` alike. So part 6's case 4, "they can compile
one form two ways from one stored rule", is not only between releases.
Whether the differential test lists this as a known gap was not checked.

## What was checked and found sound

- **Renaming.** Every rule tried gives one body under other names:
  rules (a), (b), (c) and `app.do/induce` (the design's test), entries
  with variable keys, bare members, nested rests, own variables in a
  template (`REVIEW entries …`, `REVIEW bare members …`,
  `REVIEW nested rests …`, `REVIEW own-renamed 379 bytes`).
- **Order of members and entries.** One body in every order tried,
  including 64 placed members under six orders, and nested sets in two
  orders at every size that labels.
- **Rules that differ stay two** where the template uses the members
  differently (`crossed another body: true`, three shapes).
- **The same pattern in two premises.** `P(?a), P(?b)` with template
  `(app/y ?a ?b)` is another body than `P(?a)` with `(app/y ?a ?a)`.
  They mean the same. This is the ordinary limit of a spelling and not a
  fault: no spelling finds every equal meaning.
- **The format number is not in the identity.** True:
  `reference.rs` reads the rule, and `stored_as` compares
  `self.this()`.
- **Existing bodies do not change.** As the design is written, a rule
  with no form pattern is encoded by the path that exists (`encode`
  writes format 6). Nothing proposed touches it. This holds only if the
  build leaves the atoms and blanking of ordinary rules alone; case 11
  of part 11 is the right test.
- **The citations.** `canonical.rs:147-152`, `:1032`, `:73`, `:121-138`,
  `deductive.rs:787`, `rust/dialog-perf/src/scenario.rs:232-234` say
  what the document says they say. The cost figures (+27.5%, +14.48%,
  +9.3%, about 148 thousand instructions a fact) are as the requirements
  record them.
- **The maintainer's words** quoted in parts 1 and 2.6 are in
  `design-clauses.md` as quoted (lines 706, 718).
- **The gate.** No perf scenario uses the notation or holds a form
  pattern, so no gate sees the install or load of a rule about syntax,
  as part 9 says. `rule-install` would see a change to the engine's
  spelling of ordinary rules.

## What was not checked

- No entity of a format 7 body. Nothing is built, so every statement
  here about identity is about bodies, or about part 2.4 as written.
- No count of instructions or allocations for install or load. The perf
  and soak gates were not run.
- The fetch numbers and partial replication (part 5), the source map
  (part 3), names (part 4), `upgrade_rules` and part 7's migration.
- Whether format 6 is in a tagged release (no tag is in this clone).
- Whether a named part's key, which the author chooses and which is a
  map key under `terms`, can end in `:` and so read as a constant where
  the body is referenced. Part 2.3 says "no node reads as a constant";
  that covers the nodes' keys and not these.
- The cardinality of `dialog.rule/source`, and so whether two bodies
  under one entity are both kept.
- `design/composite-value.md`, the earlier `design/stored-definitions.md`,
  `design/macros/partial-replication.md`, specification 000 and
  `feat/notation-integration`'s `rule/source.rs` were not read.
