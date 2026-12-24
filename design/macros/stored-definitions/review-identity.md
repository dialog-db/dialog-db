# Review of the stored form: identity and the engine

Reviewed: `design/macros/stored-definitions-design.md` at `4a39d6d0`
(branch `design/stored-definitions`). The reviewer did not write it.

It was read first at `8d96808f`. The author then pushed fourteen
commits, `78006afe` and `4f49400f` among them. Every finding below was
checked again against `4f49400f`. The one commit after it, `4a39d6d0`,
changes the rule generator and the three sentences that describe it; it
was read and its test run. What the newer text settled is said in each
finding and listed at the end.

The lens: the engine as it is, and identity. How a body is encoded,
decoded, versioned and checked against its entity. What the canonical
spelling guarantees. What the engine would have to know.

Every experiment is a test in
`rust/dialog-notation/tests/stored_definitions_review_identity.rs`, on
this branch. It holds the design's prototype, copied, and drives it and
the two evaluators that exist. The copied lines are the same at all
three commits. Run it with:

```
cargo test -p dialog-notation --test stored_definitions_review_identity -- --nocapture --test-threads=1
```

It prints lines that begin `REVIEW`. They are quoted below. 11 tests
pass. The design's own test (`stored_definitions_design`) was run at
`4f49400f` and at `4a39d6d0`: 12 pass, and its sizes and its
`DESIGN generated` line reproduce.

Assumptions, since nobody could be asked. "The specification" is
`design/specification/001-rules-about-syntax.md` at commit `5fd44817`.
The maintainer's words are those in `design/macros/design-clauses.md`
at the same commit. "The prototype" is
`rust/dialog-notation/tests/stored_definitions_design.rs`.

## Verdict

1. The design does not hold as written. Renaming and reordering give
   one body in every shape tried, but two rules that mean different
   things still share one body (finding 1), against the document's new
   claim that none can.
2. The thing most likely to sink it: identity is decided by code that
   the document does not specify. What names a variable `~0` is the
   atoms of a test file, and the breaks found are all in what the five
   spelling rules leave out.
3. To be convinced: the form pattern built in `dialog-query`, entities
   computed by `DeductiveRule::this`, findings 1 to 3 as tests of that
   code, and the atoms written in the document and pinned by bodies and
   entities given as vectors.

## Findings

### 1. The empty set and a set of one member named once are one body. *Breaks the design as written; the repair is local.*

**What the document says.** Part 2.5, rule 1: "A variable written once
in the whole rule is a blank. It binds nothing anything reads." Part
2.5, new at `4f49400f`: "The other direction, that two rules that differ
never share a body, needs no search for a counterexample: the body is a
spelling from which the rule is read back, whole but for the names of
its variables and the order of parts that have none. Two rules that
share a body are read back as one rule." Part 11, case 9: "A variable
written once and a blank in its place are one entity."

**What is the case.** The reader gives `#{}` as a set with one blank
member. Rule 1 gives `#{?m}`, with `?m` written once, the same node:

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
member only. This is the prototype's own bytes and rests on no reading
of the text.

So the new argument does not hold. The body is not a spelling from which
the rule is read back whole: rule 1 drops what told these two apart, and
the stored nodes are not one-to-one with forms (finding 5). The 400
generated rules cannot meet the case. The generator's sets hold calls
over a variable, never a bare variable and never no member
(`stored_definitions_design.rs`, `part`; so too at `4a39d6d0`).

**Why it matters.** Replica A checks and stores

```
(deduce (?f :syntax/expansion `(app/hit)) (?f :syntax/form `(app/x #{})))
```

Replica B stores the same with `#{?m}`. One body, so one entity E, and
nothing stored says which was meant. `(app/x #{1})` must compile on B
and be refused on A; `(app/x #{})` the reverse. Whatever a release does
with E is wrong for one of the two authors, and both replicas hold E as
valid.

**What would resolve it.** Store the empty set as `{"set": []}`, never
as the reader spells it, and say that a blank member is a member. Add
the pair to part 11 as two entities. Add a bare variable as a member,
and the empty set, to the generator.

**Settled since the first reading.** At `8d96808f` part 2.4 said "A
`set`'s members are referenced as a set". Two members made equal by rule
1 then fell together, and `#{(item ?a) (item ?b)}` took the identity of
`#{(item ?a)}`. Part 2.4 now says: "A member that stands twice counts
twice: they are not referenced as a set of references". That closes it,
as text. The test `two_members_named_once_are_one_member_to_a_set_of_references`
still shows why it has to be built so: the engine's set of references
removes repeats (`rust/merkle-reference/src/lib.rs:323-324`).

One thing of it remains, small. The canonical spelling of such a rule
cannot be written back:

```
REVIEW read-back … `(app/alike #{(item _) (item _)}) => read; refused as a rule: #{(item _) (item _)} says the member (item _) twice
```

A rule printed from its body alone (part 6, case 12, "It prints with
stored names where the map is not used") is then a text the check
refuses. *Should change*: say so, or let the check take two equal
members that hold a blank.

### 2. What decides the names is not in the document. *Must change.*

**What the document says.** Part 2.5: "Variables are named `~0`, `~1`, …
by the engine's labelling … The function is public and was written to
be given such things … It is not changed." Part 6, case 2: "one entity,
one body: the body is a function of the form and not of the release".
Part 2.3: "The canonical spelling of part 2.5 is part of the format too
… such a change is a new format and never a new way to write an old
one." Part 2.4: "The format number is not in the identity". Part 7,
"When the pattern language gains a feature": "every stored body stays
as it is, under its entity."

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
  atoms decide, whatever the format number is. "A new format" for a
  changed spelling keeps old bodies valid only if a release keeps the
  old format's spelling code and picks by the number. The engine does
  not do that today.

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
each node, the key of each slot, the tie. The file of stored bodies that
part 7 now proposes pins what a body compiles a form to. It needs a
second half: for a rule's text, the body and the entity. Say in part 7
that a change to an atom changes every identity that holds a form
pattern, and is a migration, unless each format's spelling is kept and
chosen by the number.

### 3. The search does not grow as the document says, and its cost is paid at every load. *Must change.*

**What the document says.** Part 2.5: "with n members alike that nothing
tells apart, it spells n + 1 bodies, not n factorial … no rule tried
here came near" the bound. Of the generated rules: "the most bodies the
search spelled for one rule was 3". Part 6, case 14: "alike on every
replica, since the bound is counted in spellings and not in time".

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
twelve variables: `#{#{?a ?b ?c ?d} #{…} #{…}}`. The generator makes no
set of sets, so its "3" says nothing here.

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
entity (part 9 now says so: "checking it against its entity, which is a
labelling"). So a peer's rule of this shape costs every replica the
full search at every load before it is set aside: 7.4 s here, in this
workspace's test profile, for one rule. "Counted in spellings and not in
time" is true of the answer and not of the price.

**What would resolve it.** Name the ties in the naming. Add sets of sets
alike to the generator and to part 11, with the count of spellings
asserted. State the worst case a peer can make a replica pay for one
body, and test it.

### 4. Step 1 needs more of the engine than it lists. *Must change.*

**What the document says.** Part 10, step 1, in `dialog-query`: "the
form pattern …, its wire form under `match`, format 7 as the lowest
format of a body that holds one, its reference and its atoms for the
labelling." And: "Step 1 is the first thing to build, and is a day or
two. It is small because the engine does not have to evaluate a form
pattern yet". New at `4f49400f`: "The engine decodes it, checks its
identity and types a form pattern's cell as a form's value." And part
2.5: a template's own variable and a bound one "are stored as variables
of the body, and nothing marks which is which: a reader tells them apart
as the specification does, by whether a premise binds it."

**What is the case.** To check a body against its entity the engine
compiles it. `judge` hydrates the rule, and hydrating decodes and then
compiles and plans (`deductive.rs`, `read_stamped`; `rule.rs`,
`compile_writes`). There is no path that hashes a rule without
compiling it. So at step 1:

- The engine refuses a write whose variable no premise binds
  (`TypeError::UnboundVariable`, `rule.rs:793-833`). A template's own
  variable is exactly that. Part 2.5 now relies on the engine reading
  "no premise binds it" as "the expansion's own", which is the reverse
  of what that check does today. Step 1 does not list it. Rule (a) has
  no such variable; the specification's own example
  (`a_templates_own_variables`) has two.
- The pattern must pass planning, or be passed over there. About 36
  places match on the two kinds of pattern that exist (`pattern.rs`,
  `rule/types.rs`, `rule/reference.rs`, `planner/feasibility.rs`, and
  three files outside the crate). A third kind touches each.
  `pattern.rs:68` asserts a pattern is the size of a term, so the new
  kind is boxed.
- The reservation. `judge` sets aside a stored rule that concludes a
  `dialog.` relation outside `dialog.n.` (`error.rs:315-330`, `403`),
  and the commit refuses it (`error.rs:479`). The measured bodies use
  `syntax/form`, which is not reserved
  (`rust/dialog-corpus/src/tree.rs:1761`), so any document may assert
  it; step 1's "the relations of syntax are reserved" is not true of
  those names. Choice 11 moves them to `dialog.syntax`. Then every
  stored rule about syntax is `reserved` on every replica until
  `dialog-repository` learns the exception the specification leaves
  open (lines 499-501). Step 1 does not list that crate.

These are read from the code. The size of the work is an opinion: it is
not a day or two.

**Why it matters.** Build step 1 as listed, with the names of choice 11.
A replica checks rule (a) and the commit refuses it as reserved; a
peer's copy is set aside as `reserved` on read. With the short names it
stores, and then a rule whose template has a variable of its own does
not compile on read: unbound. Either way what the check accepted does
not load.

**What would resolve it.** List these in step 1. Decide the names of
the relations before step 1, not before a release (choice 11), since the
reservation decides whether a stored rule loads.

**Settled since the first reading.** The name a use derives for a
template's own variable is now proposed to come from the stored name
(part 2.5, choice 14). That is the safe choice, since every replica has
it. What a blank in a template is, is now said.

### 5. The stored nodes are not the reader's tree, and one form has more than one stored spelling. *Should change.*

**What the document says.** Part 2.3: "Nine kinds. A node is the
reader's tree (`rust/dialog-notation/src/syntax.rs:640-667`), said in
the body's encoding." Part 13: "its nine kinds are the reader's own tree
and no more." Part 6, case 5 covers "other variable names, members
unsorted, a variable written once kept".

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
second valid rule for the same form on every replica. Finding 1 is the
case where this already happens with no peer.

**What would resolve it.** Say which spelling is the stored one for each
form. Have the strict read refuse the others as `undecodable`. One
conformance case for each.

### 6. A form pattern under `unless` is not covered. *Should change.*

**What the document says.** Part 2.4 lists `unless` as in the identity.
Rule 1 counts "in the whole rule". Nothing else is said, at either
commit.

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
  identity." No entity is computed. The earlier text of part 2.4 gave
  two bodies one identity (finding 1, settled), which this sentence
  could not have caught. The cases need to assert entities, computed by
  the engine, and every "one entity" needs a "two entities" beside it.
- The prototype skips its own assertion at the size the document
  quotes: `if kind == "tied" || count != 64 { assert_eq!(one.body,
  other.body); }` (`stored_definitions_design.rs:984-986`). The property
  does hold: 64 members the template tells apart give one body under
  six orders (`REVIEW placed 64 members …: true`). The skip has no
  reason given and should go.
- `members_equal_once_blanked_are_both_kept` asserts that two bodies
  differ. They always did (312 and 283 bytes at `8d96808f`). The fault
  was in the reference, which that test does not compute.
- Part 9 now counts the labelling in what a load pays. It does not
  count the compile and plan that `judge` runs first.

## Questions for the maintainer

**A. Is a new format number needed?** The document now proposes that
"formats 6 and 7 live side by side" as 4 and 5 did. Of format 6 the
engine says: "Every rule an author compiles is written in it, a rule
that holds a pattern or not", and "format 6 is unreleased, so it holds
them in place" (`body.rs`, module documentation). If 6 is still
unreleased when step 1 lands, the form pattern can go into 6 by the
file's own practice, and one number fewer is kept alive for good. If 6
has shipped, 7 is right. The document does not say which is the case.

**B. Should the engine learn the notation's nodes?** `word`, `apply` and
`rest` are the notation's ideas. `dialog-query` does not depend on
`dialog-notation` and knows nothing of forms. At step 6 the engine must
also know how a form is laid out as a value, which is the notation's
today. Part 13 now puts this against itself: "It gives the engine two
pattern languages", with his words that a need found in a syntax rule
is probably a need of regular rules (`design-clauses.md:721`). The
answer it gives, that the notation has two already, is about what an
author writes and not about what `dialog-query` holds: the engine has
one today (`pattern.rs`, maps and lists with rests). Finding 2 bears on
it: part 2.1 prefers the form pattern for the sake of identity, and
identity is not yet settled by it. This is a judgement, not a
measurement.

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
  `REVIEW nested rests …`, `REVIEW own-renamed 379 bytes`). The
  design's 400 generated rules agree, within what its generator makes.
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
- **A body spelled otherwise is the same rule**, for format 6 and a
  variable's name (`DESIGN respelled body`, run here).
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
- Parts outside the lens, in the newer text as in the older: the source
  map and its spans (part 3), names (part 4), finding, fetching, index
  ranges and how a claim is found (part 5), keyword pairs (part 8),
  `upgrade_rules` and part 7's migration. His words of 2026-12-24 in
  part 8 are "as the lead of this design relayed them" and are in no
  record read here.
- Whether format 6 is in a tagged release (no tag is in this clone).
- Whether a named part's key, which the author chooses and which is a
  map key under `terms`, can end in `:` and so read as a constant where
  the body is referenced. Part 2.3 says "no node reads as a constant";
  that covers the nodes' keys and not these.
- `design/composite-value.md`, the earlier `design/stored-definitions.md`,
  `design/macros/partial-replication.md`, specification 000 and
  `feat/notation-integration`'s `rule/source.rs` were not read.

## What changed between `8d96808f` and `4a39d6d0`, for these findings

| finding at `8d96808f` | at `4a39d6d0` |
|---|---|
| 1 (i) the empty set and one member named once | stands |
| 1 (ii) two members named once take one member's identity | settled by part 2.4; printing back remains |
| 2 the atoms | stands; part 7's file of bodies is half of the answer |
| 3 the search | stands; the generator makes no set of sets |
| 4 step 1 | stands for the unbound variable, planning and the reservation; the name of an own variable and a blank in a template are settled |
| 5 the nodes | stands |
| 6 `unless` | stands |
| 7 the cases | stands; the load cost is partly answered |
| A the format number | now a stated proposal; still his |
| B the engine's nodes | now in part 13; still his |
