# Review of the stored form: source maps, names, versions

- Date: 2026-12-24
- Reviewed: `design/macros/stored-definitions-design.md` at `4f49400f`
  (called "the design" below). It was read whole at `d58f3b3`; the
  twelve commits from there to `4f49400f` were then read as a diff, and
  every finding was checked again against the new text. "What changed
  between the two readings" at the end says what moved. This branch
  holds `4f49400f` merged in, so the text beside this file is the text
  reviewed. One commit came after, `4a39d6d0`: it changes the paragraph
  on generated rules in part 2.5 and one item of "What was not
  verified". It was read as a diff, no finding quotes either place, and
  its test was not run.
- Lens: the source map, names, printing back, versions and migration.
- Read beside it: `design/notation-requirements.md` on
  `docs/notation-requirements` (R1, R2, R3, R14, R40, R66, R67, R76 and
  the milestone "Stored definitions with source maps");
  `design/macros/design-clauses.md` from "Direction, Irakli (2026-12-23)"
  on, and `design/specification/001-rules-about-syntax.md`, both on
  `claude/spec-001-inner-forms`; the source map as built, on
  `feat/notation-integration` at `3141aca8`
  (`rust/dialog-query/src/rule/source.rs`,
  `rust/dialog-repository/src/rules/source.rs`); the engine on this
  branch; `v0.5.0`.
- Run for this review: the design's own test
  (`tests/stored_definitions_design.rs`, 12 passed at `4f49400f`) and a
  new one,
  `rust/dialog-notation/tests/stored_definitions_review_source_maps.rs`,
  whose lines start `REVIEW`. It changes no crate. Its whole output is
  [`review-source-maps-measurements.txt`](review-source-maps-measurements.txt).
- "As built" means the code on `feat/notation-integration` for the map,
  and on this branch for everything else.

## Verdict

1. **In part.** The body, its identity and the rule that nothing but
   printing reads the map hold under this lens. The map, the names and
   the migration are not yet a design: as written they give reports that
   point at the wrong variable, and an edit that refuses its own word.
2. **Most likely to sink it:** a name decides nothing. A rule is in force
   by its index fact and its body. So an author who edits a rule about
   syntax and evaluates the document again has both rules in force, and
   the next form of that word is refused as ambiguous (finding 1).
3. **To be convinced I would need three tests:** the edit of a named rule
   about syntax on two replicas, ending with one rule in force; a map
   read against a body it was not written for, refused; a migration that
   moves an identity while another replica writes a name and a map to
   the old entity, ending with both on the new one.

## Findings

### 1. An edited rule about syntax leaves the rule before it in force. *Must change.*

**The design says.** Part 4: "Moving a name is retracting it from one
rule and asserting it on another, in one commit." And: "This design
stores the name facts that rule needs and builds no collection. A rule
with no name stays until it is retracted by its entity, as today". Part
5: "A rule is in force for a word only if its index fact says so and its
body bears it out."

**What is the case.** Nothing in parts 4 or 5 lets a name take a rule
out of force. Nothing says what moves a name: whether evaluating a
document that defines `:name :app/overdue` again moves the name, adds a
second holder of it, or is refused. Specification 001 ("Operators and who
may define them"): "Every rule for one operator is in force at once. A
second rule for an operator is never refused for being a second." Its
conformance case "A rule added after compilation changes no compiled
record" ends: "Compiling the form again refuses it as ambiguous."

He has said what he expects. R14's sources record his words of
2026-12-05, 20:40Z (`design/notation-requirements.md:625-630`): "if you
have a concept with same name and canonicalized head it retracts
existing one and asserts new one", and of a rule, "If you define rule
with same head but different body that I don't think should displace
existing rule unless it has same name & it's the only name". The design
cites R14 ("What several definitions under one name mean is R14 and is
not changed here") and does not carry this.

**The case.** Ana stores rule (a), named `app/overdue`, entity `E1`. She
changes its template to `(?t :todo/late true)` and evaluates the document
again. That stores `E2`. If the name moves, `E1` has no name, a body and
a `takes` fact, and is in force. If the name does not move, two rules
hold it and both are in force. Either way `(app/overdue todo:1)` now has
two expansions that differ, on her replica and on every replica she
syncs with. To compile again she must find `E1`'s hash and write
`(retract rule:<E1>)`. Bo, who edited the same rule at the same time,
adds `E3`: three rules in force.

**Two more things follow from a name that nothing checks.**

- As built, `dialog.rule/name` is a fact a body bears out. A commit that
  retracts a body under an entity withdraws every rule-storage fact there
  that no body left writes (`settle_at`,
  `rust/dialog-repository/src/repository/branch/transaction/withdraw.rs:245-343`;
  `dialog.rule/name` is in `RULE_STORAGE`). Under the design no body
  writes a name. So a body rewritten in place (an upgrade, or a peer's
  other spelling replaced) drops the rule's names unless that code
  changes. The design does not list it.
- As built, `(retract (effect … :name …))` finds an effect "by the name
  the body holds, never by a `dialog.rule/name` fact: a peer may have
  written one the body does not hold"
  (`rust/dialog-notation/src/compile.rs:97-101`;
  `apply.rs:492-560`, `Stray::Name`). Choice 6 takes the name out of the
  body, so that check goes and a revoke by name trusts a fact any peer
  can add or remove. The design gives choice 6 to him without saying so.
  The design also writes the name "as text" (part 2.2); as built it is a
  symbol (`rule/statement.rs:361-366`). By the design's own part 7, "a
  changed meaning is a new attribute".

The text at `4f49400f` adds to part 4 only what the engine does with an
effect's name. Nothing was added on a definition evaluated again.

**What would resolve it.** Say what an evaluation of a definition under a
name already held does, for each kind. His words give it: where the
earlier rule has that name and no other, it is retracted in the same
commit. Then say what two replicas that do this at once end with (two
rules under one name, both in force), and how the report names them.
Put it in part 11 as a test on two replicas.

### 2. A map says places and stored names, an entity holds several bodies, and the map does not say which. *Must change.*

**The design says.** Part 3: "A place in the stored body is the path of
keys and indexes from `rule`, such as `when/0/where/is/items/1`." `names`
holds "each stored variable with its written name". Part 7: the source
map carries a version of "none". Part 2.4: "The format number is not in
the identity". Part 6, case 5: a body "not spelled canonically" under
the right entity "is that rule and means the same everywhere". Part 2.3:
a changed canonical spelling "is a new format".

**What is the case.** One entity is not one sequence of bytes, so a
place and a stored name are not properties of the entity.

Run on this branch, an ordinary rule of three premises
(`one_entity_holds_bodies_whose_places_and_names_differ`):

```
REVIEW places premises reversed (437 bytes): decodes; its identity is the entity: true; encodes again to the canonical bytes: true
REVIEW places when/0 reads {"symbol:": "xyz.todo/text"} in the canonical body and {"symbol:": "xyz.todo/note"} in the other
REVIEW names ~0 and ~1 exchanged (4 names): decodes; its identity is the entity: true; encodes again to the canonical bytes: true
REVIEW names ~0 is the value of ["{\"symbol:\": \"xyz.todo/text\"}"] in the canonical body and of ["{\"symbol:\": \"xyz.todo/tag\"}", "{\"symbol:\": \"xyz.todo/note\"}"] in the other
REVIEW names the rule read from the exchanged body describes itself with the names of the canonical body: false
```

So `when/0` is two premises and `~0` is two variables, under one entity.
And the rule the engine reads from the second body keeps that body's
names: only its identity and what it encodes to are spelled again.

As built the map already meets this and settles it by guessing. "An
entity may hold two [bodies] … and a map describes one of them, so it
reads if it reads against any"
(`rust/dialog-repository/src/rules/source.rs:81-102` on
`feat/notation-integration`, `read_against`). The test is that the map's
names are among a body's variables. Two bodies of one rule have the same
variables and the same shape, so every map passes against both.

**The case.** Replica A, release N, stores rule R from Ana's document
with map `M`: `order` and `spans` by place. Release N+1 changes how
members are sorted, which the design calls a new format and which keeps
the identity (part 2.4). B upgrades: the body is rewritten under the
same entity and `M` is rewritten. C, still on N, checks Carl's document,
which holds R in another spelling: it writes the old body again and a
map `M2` in the old places. After sync the entity holds two bodies and
two maps. On B, `M2` names only places and variables the new body has,
so it is used. A refusal of the premise at `when/0` is reported at
Carl's line for another premise. Nothing reports the map as wrong. The
same is reached today, with no new format, by a peer that stores a body
with its premises in another order.

**What would resolve it.** A map names the body it describes, by the
hash of that body's bytes, and is read only against it. A map whose body
is gone is orphaned, as `SourceMapError::Orphaned` is today. Then the
rule of part 3, "a map that names a … place the body does not have",
has one body to mean. If instead places are meant in the canonical
spelling and not in the bytes held, say so, and give the map the format
whose spelling they are in.

### 3. A migration that moves an identity strands what is written to the old entity, and nothing leads from old to new. *Must change.*

**The design says.** Part 7: a migration will "retract the old body,
assert the new, and where the identity moved, move the name facts and
rewrite the maps". Part 3: "Migration: a rule is migrated from its body
alone." The design expects such migrations: #1464 gives "another body
and another entity for the same text" (part 8); choice 11, the names of
the relations of syntax, "are in every stored body"; choice 6 moves
every named effect.

**What is the case.** `upgrade_rules` reads "every rule body the branch
holds" (`upgrade.rs:11`). An entity with no body is not visited. Names
and maps are facts of cardinality many, so a write to the old entity by
a replica that has not yet seen the migration merges in beside the
retraction.

**The case.** A relation of syntax is renamed after release. A upgrades:
`E1`'s body, index facts, names and maps go, and `E2` holds them. Before
it syncs, B (the same release, not yet upgraded, or the one before) adds
a second name to `E1`, and C checks a document holding the rule in
another spelling and writes a map on `E1`. After sync `E1` holds a name
and a map and no body. B's own upgrade finds no body there and moves
nothing. The name is lost to the rule for good: "which rules are called
this" answers an entity that is no rule, and nothing reports it (a map
is reported as orphaned; a name has no such report in the design).

The same migration breaks `expands` in other definitions' maps. An
ordinary rule that `E1` expanded holds `E1` in its map. That map is on
another entity, the migration is "from its body alone", and finding it
means reading every map on the branch, which a partial replica does not
hold. R67's order of fallbacks ("opens by hash, then history, then from
the inlined form") still gives the form, so nothing breaks; but "opens
by hash" fails for every definition a migrated rule expanded.

**What would resolve it.** The migration leaves one fact on the old
entity that names the new one, and does not retract it. A reader that
finds a name or a map on an entity with that fact follows it; a later
upgrade moves them. `expands` then resolves through it too.

### 4. `expands` is specified for one form giving one definition whose variables are the form's. Neither holds. *Must change.*

**The design says.** Part 3: `expands` holds "each rule about syntax
that was applied to give this definition, outermost first: its entity,
and the form it was applied to, in the nodes of part 2.3 with the
definition's variables by their stored names". Part 11: "26. A rule
printed back from its body and map is, read again, the same entity.
27. A definition that a rule about syntax expanded to prints back as
the form before expansion."

**What is the case.**

- *One form gives several records.* Specification 001: "A concept gives
  a claim and a rule"; "one rule can give several forms". As built, on
  this branch (`records_one_form_gives`):
  `REVIEW records deduce with a fold (150 bytes of text): 2 steps: ["deduce", "deduce"]`.
  The map is on each definition's own entity, so a form that gives K
  records is stored K times, once in each map, each time with another
  renaming. The design says `expands` "is the part that grows" and
  gives no number. By arithmetic and not measured: a view of 5 KB
  that gives 30 records is 150 KB of maps.
- *The form's variables are not all the definition's.* A variable of
  the call that this record does not use, or uses once (part 2.5, rule
  1 makes it a blank), has no stored name in this record. The design
  gives no way to write it. As built, a map that names a variable the
  body lacks is refused whole (`SourceMap::check`, `source.rs:257-268`,
  `Unknown`).
- *26 and 27 contradict each other* once the rule about syntax has
  changed. Rule D was written `(app/overdue ?t)` and stored expanded.
  The rule for `app/overdue` is then edited. D prints back as
  `(app/overdue ?t)` (27). Read again it expands by today's rule to
  another body and another entity (26 fails), or is refused if the rule
  was retracted. R67 has this case: the use "shows as
  `<name>#<hash segment>`". The design uses that form only for a
  conflict (part 4), not for a use.
- *Where the call was written has no key.* `spans` are keyed by places
  in the stored body. Criterion 7 asks that a diagnostic "points back to
  the macro call as written". A node the template gave has no place in
  the author's text, and the call has no place in the stored body.
- *"Its entity"* for a rule of Dialog's own (`concept`, `effect`) is not
  on the branch and differs by release. The design leans on `expands`
  to print a concept "as `(concept …)`" (part 2.7).

**What would resolve it.** Store the form before expansion once, under
its own entity (the reader already gives one, `form:<hash>`), with its
own names, order and spans. Each record's map holds that entity and the
rule's. Say that 26 holds for a definition with no `expands`, and what a
use prints as when its rule is gone or no longer holds the word.

### 5. Inside a body a concept, an attribute and an operator are named, not hashed. So "a rename shows" and "`<name>#<hash>`" cannot hold as he said them. *Question for the maintainer.*

**The design says.** Part 12, reading 6: "What that topic decided as
direction holds: … nothing stored follows a name". Reading 5: a concept
"renamed is another rule", read as "the identifier of data". Part 3:
`refers` holds "each name written short, with the entity it resolved
to".

**What is the case.** His words (R66, 2026-12-05T16:57Z): "if I say
renamed concept / claim projected source should be reflecting new
name". And (R67, 19:13Z): "concept is hash addressed form and source map
captures that hash and what was a name at that point … rendering rule
whose concept is no longer named … still can display
`<original name>#<hash_segment>`".

A rule that uses a concept holds its name. Run on this branch
(`what_a_use_of_a_concept_holds`), the premise of
`(deduce (?t :todo/both ?x) (?t :todo/pending {:text ?x}))` is stored as
`{"assert": {"cardinality": "one", "the": {"symbol:": "concept.todo/pending"}}, …}`.
A rule that uses a claim holds `xyz.todo/text`, the identifier, not
`the:<hash>`. A template holds `{"word": "app/do"}` and
`{"entity:": "todo/overdue:"}`: the operator and the short name as
written, resolved each time a form is compiled, against whatever rules
and claims are then in force.

**The cases.**

- The concept `todo/pending` is defined again with another body. Every
  rule that uses it reads the new one at once, since it reads the
  relation. Its map's `refers` says it resolved to the old rule's hash.
  Printed by R67, the use shows `todo/pending#<old>`, "no longer named",
  while it runs against the definition that is named. What is printed
  and what runs disagree.
- The concept is renamed. The users keep reading
  `concept.todo/pending`, which nothing derives once the old rule is
  retracted, and answer nothing.
  Their printed source shows the old name. That is the opposite of his
  sentence of 16:57Z.
- A claim's short name `todo/overdue` is moved to another attribute.
  Stored rule (a) is the same entity and the same bytes, and now expands
  every form to a write of the other attribute. No rename "shows": the
  template holds the name itself, and `refers` cannot say otherwise.

At `4f49400f` part 5 says how the third case is reached: "A claim in
force is found by the short name a form writes: `dialog.attribute/name`
read by its value is one range". So for a claim the name fact is not
only what a person reads. It decides what every stored template that
writes the short name compiles to. Part 4's rules for a name (many
holders, moved in one commit, no check against a body) then let any
writer change what rule (a) writes, by one fact on another attribute.
The design does not say what a compile does when two attributes hold
one short name. Specification 001 leaves the nearest question open
("what holds when two claims of one relation differ").

**The choice that is his.** Either a use inside a body holds the hash
(R67 as he said it: a concept's relation and an attribute named by hash,
which reading 5 calls "larger than this design"), or a use follows the
name, and then R66's "a rename shows" and R67's `<name>#<hash>` for a
use apply to `expands` alone and should be struck for the rest. The
design shows him the first half of this in reading 5 and asserts the
opposite in reading 6. For a template the specification has already
chosen ("two replicas that compile the same text with different claims
in force can compile it to different records"); the design should say
that a stored rule about syntax follows the names in its template.

### 6. A peer's map can make the text printed back another rule. *Must change.*

**The design says.** Part 3: "Only printing depends on it." A map that
does not decode, or "names a variable or a place the body does not
have", is set aside.

**What is the case.** As built a map is refused for "a stored name given
twice" (`SourceMap::new`, `source.rs:199-206`). It is not refused for a
written name given twice. A map `{~0: "x", ~1: "x"}` decodes, checks
against the body and is used. The design adds no check. Read there, not
run.

**The case.** A peer stores such a map beside Ana's rule
`(deduce (?t :todo/both ?x) (?t :todo/text ?x) (?t :todo/note ?y) (?t :todo/tag ?y))`.
Bo opens the rule by its printed source (R66: "on search … and for LSP
features"). He reads `?x` in all three premises: a join the rule does
not make. He changes nothing of substance and saves. He has stored
another rule than the one that was running, and never saw the one that
was. Maps are read "by their bytes, smallest first"
(`rules/source.rs:60-70`), so the peer chooses which is shown.

**What would resolve it.** A map is valid only if the rule printed with
it, read again, is the entity it sits on. That is conformance case 26
used as the check, for every map and not only an honest one. A map that
fails it is reported under `dialog.source/invalid` and not used.

### 7. Each layout is a spelling: maps pile up, none is ever taken back, and the one shown is the smallest. *Should change.*

**The design says.** Part 3: "One source-map fact for each spelling";
`spans` hold `line`, `start-column`, `end-column`; "It is synced". "The
same spelling in two documents is one fact."

At `4f49400f` it adds: "Where several maps are on one entity, #1185
shows the smallest valid one. Retracting a rule retracts its maps." And:
"So a map is a function of the definition's own text and of nothing
around it." Its first reason for storing no line of the document: every
check of an edited document "would then retract and assert a map fact
for every definition below the edit, at about 148 thousand instructions
each".

**What is the case.** With spans in it, a map differs when a line inside
the form is broken or indented otherwise. Each such save of Ana's
document adds a map fact to the rule on every replica, at the cost the
design counts against the other choice, and takes none back: the design
says what retracts a map (retracting the rule) and nothing else does.
New case 28 tests an edit above a definition. No case tests an edit
inside one. Which map a report uses is now said: the smallest. As built
that is the first in the order of bytes that names the variable (`pick`,
`rules/source.rs:104-117`). So in Ana's next session a stored rule that
is set aside is reported at "line 1, columns 2 to 38 of the rule as
written" in whichever layout sorts first, beside a form printed back in
that layout, which need not be the text she has. Criterion 1 asks for
"the location in the source where it was written".

The new sentence is also not so. `refers` holds "the entity it resolved
to" and `expands` holds the entity of each rule applied. Both depend on
what is in force where the text is checked. One text checked on two
replicas, or twice on one, gives two maps, and "the same spelling in two
documents is one fact" holds only while every name resolves alike.

Also unsaid:

- A span has one `line`. A premise or a template written over several
  lines, as rules (b) and (c) are, has no end.
- A claim "has no body fact" (part 2.7) and a place is a path "from
  `rule`". So a claim's spans, and the order of `[:open :done]` as
  written, have nothing to be keyed by. As built a map on an entity
  with no rule body is `Orphaned`.
- Criterion 7 says "the file, line and form". At `d58f3b3` the design
  did not show him that the criterion as written is not met. At
  `4f49400f` it does (part 3, "This reads the milestone's demo more
  narrowly than it is written", and reading 8 of part 12). Answered.
- The map cannot be taken back by its author, and it is synced.
  Specification 001 notes it "can reveal what the author called
  things".

**What would resolve it.** Keep spans out of what makes a spelling: one
map for each set of names and order, and the spans beside it in a part
a later check of the same document replaces. Or keep spans on the
author's replica alone and sync the rest. Say which map a report uses.
Give a span an end line.

### 8. The bytes cited for the map measure another map. *Should change.*

**The design says.** Part 3: "The laid-out document built maps of this
content by hand: 234, 268 and 498 bytes for (a), (b) and (c)". Part 2.7
counts rule (a) with its map at 1,116 bytes on that.

The same sentence stands at `4f49400f`, and part 9 repeats it: "234 to
498 for the three rules".

**What is the case.** The maps measured
(`tests/stored_definitions.rs:396-442`) have a key `"format": 1`, one
pair of offsets for each premise and conclusion, no `line`, no place, no
`order` inside a pattern, and two `references` for (a), where part 3
says (a) has none. The labels are wrong: 268 is (c) and 498 is
`app.do/induce`; (b) was not measured
(`stored-definitions/measurements.txt:242-244`).

Built from part 3's own table, with spans for the conclusion, each
premise and each variable and operator (the nodes specification 001 has
a check refuse at), and no `expands` (`the_map_the_design_describes`):

```
REVIEW map a: 477 bytes as part 3 describes it, with no `expands`; the design cites 234; the body it describes is 301
REVIEW map c: 1343 bytes as part 3 describes it, with no `expands`; the design cites 268; the body it describes is 485
```

So the map is 1.6 to 2.8 times its body, for each spelling, before any
expansion. And part 9's "a map where it adds something | 0 or 1" is 1
for every rule written in a document, since a span always adds
something: one more fact at an install, which #1185 measured at 9.3%.

**What would resolve it.** Measure the map of part 3 in the design's own
test and carry the number into parts 2.7 and 9. If it is too much, a
place can be an index into a list of the body's nodes in a fixed order
and not a path of text.

### 9. Versions: four smaller things. *Should change.*

- **"The lowest format that can say it" and "a changed spelling is a new
  format" cannot both hold** (parts 2.3 and 7). A rule that format 7 can
  say is written in format 7 (part 7: "A body that does not use it is
  still written in its lower format"), so a format 8 that only spells
  otherwise is never written until 7 is retired. Retiring it rewrites
  every body at once, and every older release then reports every rule
  about syntax as `newer` and refuses every word (part 6). At `d58f3b3`
  the design also cited the rule of formats 4 and 5 as today's; at
  `4f49400f` part 2.3 says that format 6 writes every body and proposes
  the rule again for 6 and 7. That part is answered. The contradiction
  is not.
- **An entity that holds one body a release reads and one it does
  not.** The design refuses the word for a `newer` or `older` body (part
  6) and does not say what holds when the same entity also has a body
  that reads and is that entity's rule. Identity does not hold the
  format (part 2.4), so the other body is the same rule or is forged,
  and no release can compile differently by it. Using the body that
  reads would let an upgrade keep the old body beside the new one, and
  older releases keep compiling. This is reasoned from the design's own
  rules, not run.
- **The effect migration is not a migration from v0.5.0** (part 7: "this
  design adds one case"). v0.5.0 writes format 3 and stores no
  `dialog.rule/name` or `dialog.rule/trigger`
  (`git grep` at `v0.5.0`: none). Named effects exist only after it, and
  R3 owes them nothing. Step 8's "upgrade test from a v0.5.0 store"
  would cover no effect.
- **The map has no version and holds things that have one.** A form in
  `expands` is "in the nodes of part 2.3", which grow by format. A
  release that meets a node it does not know cannot pass over a key: the
  map does not decode and is set aside whole, names and spans with it.
  Let each key decode apart, and let every key be optional (as built,
  `names` is required and may not be empty, `source.rs:183-190`).

### 10. What cannot be given back, beyond what the design says. *Should change.*

The design says the layout is the printer's. He allowed that
(2026-12-05: "If I had to compromise I'd probably compromise on
closeness to written form"). These are lost too, and the design does not
list them. Run on this branch (`what_a_canonical_body_forgets`):

| as written | as stored | lost unless the map gains it |
|---|---|---|
| `(?t :todo/note ?unused)`, `(?t :todo/note _)`, and `(?t :todo/note ?a) (?t :todo/note ?b)` | one entity, `4k858PYx…`, two stored premises | a blank has no stored name, so `names` needs a place for it; two premises written are one stored, so `order` cannot be a permutation |
| the same premise twice | one stored premise | the same |
| `(?t :todo/text ?x :todo/state :open)` and the two facts as two forms | one entity, `Bqj2tKF8…` | which were written as one form |
| named parts `{:when … :effect …}` | `terms`, a map in the order of its keys | `order` covers "each set and each struct" and not an application's named parts. R66 names "the order of parameters" |
| a keyword on the definition other than `:name` | nowhere | R40: "A keyword written on a form is a relation asserted on the form itself" |
| a comment; a number's or a text's spelling; `'x` against `(quote x)` | nowhere | opinion: say so and leave them |

### 11. Choice 14 asks him to decide something that changes no stored rule. *Should change.* New at `4f49400f`.

**The design says.** Part 2.5, "A template's own variables", quoting
specification 001: "renaming a variable in a rule changes the name that
each use derives, and so the identity of every rule that the expansion
gave." Then: "**Proposed**: the name the rule gives is the stored name,
`~3`, and not the written one … The alternative keeps the written name,
from the map, and then what a compile gives depends on the map, which
part 3 forbids." Choice 14: "What changes: whether renaming a variable
in a rule about syntax changes what each use of the rule gives." Case
40: "the name a use derives for each is the same from every spelling of
the rule".

**What is the case.** A rule that a use gives is labelled by the engine
like any other, and "the names of variables" are not in the identity
(part 2.4). Run on this branch with the expander as built
(`what_a_uses_own_variables_reach`): one rule about syntax whose
template is a `deduce` with two variables of its own, written with
`?t ?x` and then with `?a ?b`, each used once.

```
REVIEW own the rule a use gives under other names for the template's own variables: the same entity: true; the same bytes: true
```

So the specification's "and so the identity" does not hold as built,
and neither alternative of choice 14 changes the entity or the bytes of
a rule an expansion gives. What the derived name can still reach, read
and not run: the map of the definition given, whose `names` then holds
a name nobody wrote and no reader can read; a report raised between
expansion and labelling; and any place a variable is kept as data
without being labelled, such as a form held as a constant. The design
names none of these.

**Why it matters.** He is asked to depart from the specification on a
ground ("what each use of the rule gives") that the engine has already
removed. Case 40 as written passes under both alternatives, so it pins
nothing. And the one real dependency is left unsaid: a rule read from a
peer's body keeps that body's stored names (finding 2, the last `REVIEW
names` line), so "the same in every spelling of the rule" holds only if
the stored name is taken after the reader labels the rule again.

**What would resolve it.** Say that the derived name is in no stored
rule's identity, list where it does show, and put the choice to him as
a choice about what is printed. Make case 40 assert the thing that can
differ: the map and the printed form of a definition given, from the
canonical body and from a peer's body of exchanged names.

## What I checked and found sound

- **The design's measurements reproduce.** `stored_definitions_design`
  ran here at `4f49400f`: 12 passed, and every `DESIGN` line it prints
  but the timings equals `design-measurements.txt` (the `fetch` lines
  are another test's and were not run). The timings are a machine's:
  here the first column of part 9's table ran 4.9, 13.3, 23.1 and
  21.5 ms, two of them outside the ranges given, and "three to four
  times" came out as 2.7 to 5.6 times.
- **A template's own variables named by the labelling** (part 2.5, new):
  `DESIGN own`, `own-renamed`, `own-swapped` and `own-other` ran as the
  design says: other names for a template's own variables are one body.
  Finding 11 is about what the design builds on that.
- **Its account of #1185 is right.** One fact on the rule's entity,
  cardinality many, bytes, dag-cbor `{names: [{stored, written}]}`, keys
  not known passed over (`it_passes_over_a_key_it_does_not_know`), a bad
  map reported under `dialog.source/invalid` and never stored, no fact
  where nothing is added. Read at `3141aca8`, not run.
- **"Only printing depends on it" holds as built.** "The map is read
  only on the way to a person: never to resolve, dispatch or evaluate a
  rule" (`rules/source.rs:12-13` there). The design's list of what must
  never depend on the map is the right list. Finding 6 adds one thing to
  it.
- **The format is not in the identity, and a body in other bytes is the
  same rule.** `stored_as` compares the identity computed from the
  decoded rule (`deductive.rs:787`). The design measured one respelling.
  This review ran two more, premises reversed and stored names
  exchanged: both decode, both are the entity, both encode again to the
  canonical bytes. So case 5 of part 6 holds for format 6. Finding 2 is
  what follows from it for the map.
- **A synced map is needed for criterion 4.** The replica that sets a
  peer's rule aside is not the one that wrote it.
- **Not a separate `source:` entity.** The numbers are as recorded
  (`notation-requirements.md:1847-1859`).
- **v0.5.0 stored no name fact and no map**, so nothing of either is
  lost walking a v0.5.0 store forward. One thing is: formats 0 to 2
  "wrote the authored descriptor" (`body.rs:71-72`), with the names as
  written, and `upgrade_rules` rewrites them canonically; as built "a
  rule decoded from its stored body has no map"
  (`it_maps_nothing_of_a_decoded_body`). The upgrade could write the map
  from those names. Opinion: worth one line in step 8.
- **A store written by the integration branch today** holds
  `dialog.source/names` on few rules. Taking it as a map of names alone
  works, since its names are format 6's. R3 owes it nothing, as the
  design says.
- **A concept is one stored rule today** (`REVIEW records concept …: 1
  steps: ["deduce"]`), as part 2.7 says.
- **The quotations.** R66, R67, the milestone's criteria and his words
  of 2026-12-23 and 2026-12-24 are as recorded
  (`design-clauses.md:589`, `:663-665`, `:706`, `:718`, `:826`).

## What I did not check

- Nothing was run on `feat/notation-integration`: its source map was
  read, not built.
- No two replicas were synced. The cases of findings 1, 2 and 3 rest on
  facts of cardinality many merging as a set, on the code read, and on
  the one-replica experiments above. None is a failing test of the
  design, since the design is not built.
- `stored_definitions_fetch.rs`, the perf and soak gates, the browser.
- The labelling and the search of part 2.5 beyond running the design's
  test. Partial replication, convergence of what is compiled, cost: the
  other reviewers' lenses.
- Whether a v0.5.0 replica that receives `dialog.rule/takes`,
  `dialog.rule/name` or `dialog.source/map` still opens.
- `design/composite-value.md`, `design/stored-definitions.md` (the
  earlier topic), `design/macros/engine-gaps.md` and
  `design/macros/partial-replication.md` were not read whole.
- The line numbers in the design outside those cited above.

## What changed between the two readings

The design moved from `d58f3b3` to `4f49400f` while this review was
written. Checked against the new text:

| finding | at `4f49400f` |
|---|---|
| 1 | stands; nothing was added on a definition evaluated again |
| 2 | stands; one experiment added (a rule read from a peer's body keeps that body's names) |
| 3 | stands |
| 4 | stands; cases 26 and 27 keep their numbers |
| 5 | stands; part 5 now says a claim is found by its name fact, which sharpens the third case |
| 6 | stands |
| 7 | the bullet on criterion 7 is answered (part 3 and reading 8 now show him); which map is shown is now said; the rest stands, and one new sentence of part 3 is not so |
| 8 | stands; the sentence and the numbers are unchanged |
| 9 | the citation in the first bullet is answered; the rest stands |
| 10 | stands |
| 11 | new: part 2.5's proposal for a template's own variables, and choice 14 |

New parts read and left alone as outside this lens: the table of keyword
pairs (part 8), the refusal of a query outside a compile (part 10), a
range read whole (part 5), the file of stored bodies (part 7), the
second pattern language (part 13).

## Outside the lens, one paragraph

The bodies of part 2.7 write `syntax/expansion` with cardinality `one`
and no star. Specification 001 names the relation `:syntax/expansion*`:
"Every expansion, error and warning of a form must be seen: an ambiguity
is found only when both expansions are." At `4f49400f` the design holds
both: the rule of part 2.5 is measured writing
`{"cardinality": "many", "the": "syntax/expansion*"}` (`DESIGN own
body`), and rules (a), (b) and (c) are still measured writing
`{"cardinality": "one", "the": "syntax/expansion"}`. The relations a
rule writes, "and their cardinalities", are in the identity (part 2.4),
and part 2.2's `derives on:syntax/expansion` is the index a compile
reads. So the entities and bytes of part 2.7 are not those of a rule the
specification allows, two rules in one document derive two relations,
and choice 11 (the names of these relations) should carry the star with
it.
