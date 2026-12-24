# Review of the stored form: fidelity to what the maintainer decided

Reviewed: `design/macros/stored-definitions-design.md` at `4f49400f`
(branch `design/stored-definitions`). I first read it at `d58f3b30`. The
text moved while I worked, so I read the difference and checked every
finding again against `4f49400f`. "The design" below is that file at
that commit; "part N" and line numbers are its own. This branch holds
that text beside the review.

Where his words are quoted, the record is:

- `design/notation-requirements.md` on `docs/notation-requirements`
  (`2af68291`), cited as "requirements" with its line.
- `design/macros/design-clauses.md` at commit `e570fd50` (the branch of
  specification 001), cited as "clauses" with its line.
- `design/macros/handover-2026-12-23.md` and
  `design/specification/001-rules-about-syntax.md` at the same commit,
  cited as "handover" and "specification 001".
- `design/stored-definitions/journal.md` on this branch, cited as
  "journal".

The experiments are in
`rust/dialog-notation/tests/stored_definitions_review_decisions.rs`, on
this branch. Run them with
`cargo test -p dialog-notation --test stored_definitions_review_decisions -- --nocapture`.
Each prints lines that begin `REVIEW`. All five pass on `4f49400f`.

## 1. Verdict

Under this lens the design does not yet hold. It follows his words of
2026-12-23 on the surface (one regular rule, canonical, found by word)
and leaves three things he decided earlier and never withdrew: nothing
stored follows a name, a claim is not an attribute, and a definition is
displaced when its name moves.

The one thing most likely to sink it: what a stored rule about syntax
means is not settled by what is stored. It is settled again at each use,
by the names in force there, by the other rules there, and by the
release. That is the worry he wrote down about storing the authored rule
and left undecided, and the design never shows it to him.

To be convinced I would need: his answer to finding 1 and finding 3 in
his own words; a stored claim that a record, a list of choices and a
keyed collection can be printed back from (finding 2); and the
two-replica case of finding 4 worked through in the design with a result
he accepts.

## 2. Findings

### 1. Names inside a template are stored unresolved, against "nothing stored follows a name" — *must change*

**What the design says.** Part 12, reading 6 (line 1693): "What that
topic decided as direction holds: identity is the canonical form, a name
is a fact, nothing stored follows a name". Part 12, reading 1 calls the
body "resolved, canonical and in the engine's body". The stored bodies of
part 2 hold a template's relation as the name the author wrote, for
example `{"entity:": "todo/overdue:"}`, and a word as `{"word":
"app/do"}`. The design's own measurement prints it:
`DESIGN a body: {"format": 7, "rule": {"deduce": [{"attribute":
{"cardinality": "one", "the": "syntax/expansion"}, "is": {"match":
{"form": {"apply": …}, "items": [{"entity:": "t…` (run of
`stored_definitions_design`, 7 passed).

**What is the case.** His words, three times:

- 2026-11-19: "Like concepts, rules, queries, macros should all be stored
  in db and references resolved an inlined with source mapping capturing
  name it had amd entity it pointed" (requirements, line 1501).
- 2026-12-05: "I think we inline everything so references aren't
  something we depend on. Because someone may delete one of those and
  rule becomes broken. So we inline but capture reference it came from"
  (journal, line 285).
- R54: the compiled version "inlines unambiguously so other forms added
  have no impact" (requirements, line 1197).

A template's names are resolved where the rule is used, not where it was
written. Experiment `a_template_resolves_its_names_where_it_is_used`:
one rule text, one use `(app/late ?todo ?flag)`, compiled once with
`:todo/overdue` claimed as `xyz.todo/overdue` and once as
`abc.todo/overdue`:

```
REVIEW template names, claim xyz.todo/overdue in force: the use compiles to ["rule:Pr2U8gFpydxVRm8qd2csLYeBmkpbEmACvey237YiwtW"]
REVIEW template names, claim abc.todo/overdue in force: the use compiles to ["rule:5h7xqs7jRfqaKwcSpWjPFxvaW6GejZDL5LGygs4TVZMp"]
REVIEW template names: one rule text, one use, two claims in force: the same rule: false
```

So the stored rule follows a name. The design's sentence that this
direction "holds" is wrong for a rule about syntax. The text added to
part 5 says the same in its own words (lines 956-957): "A claim in force
is found by the short name a form writes".

**Why it matters.** Replica A defines `app/late` beside the claim
`(:todo/overdue boolean) :xyz.todo/overdue` and pushes. Replica B
fetches the stored rule and uses it in a document whose claim of
`:todo/overdue` is `abc.todo/overdue`, or where that claim was since
revoked. On B the same stored entity writes another attribute, or the
use is refused. The rule A stored did not carry what A meant. This is
the case his 2026-12-05 words name: "someone may delete one of those and
rule becomes broken".

**What would resolve it.** Put it to him as a choice in part 12, with
this case. Either a template's names are resolved when the rule is
stored (the entity in the body, the written name in the map, as he said
for every other definition), or they stay names and he says so. There is
a real tension to show him: on 2026-12-23 he answered "Ideally yes, but
I might be able to compromise" to an expansion being expanded again
(clauses, line 372), and a template that names a word
(`app/do`) cannot be inlined the way an attribute can. Remove the claim
in reading 6 until he has answered.

### 2. A claim stored as an attribute's declaration is not the claim — *must change*

**What the design says.** Part 1, point 1 (line 45): "One shape for
every definition." Part 2.7, "A claim" (line 675 on; the sentence is at 694): "a claim is stored
as exactly that, written by the notation's `claim` through the same API
… Printed back: `(claim (:todo/text text) :xyz.todo/text)`, from the
three facts and the name." Part 12, choice 7 offers one alternative, a
body `{"format": N, "claim": {…}}`.

**What is the case.** His words, 2026-12-23 (clauses, line 706): "I
don't think we should try and shape claims into attributes or rules into
something else, what we should do is define a good canonical form that
makes most sense for us and migrate everything to it … It feels like
you're sidestepping it all and I don't think I agree with that". The
laid-out document's own table judged these three shapes "Not met" (its
Q2). The design admits the departure in reading 2 and in part 13 ("It
sidesteps the migration he asked for"). Both stand at the far end of
the document from point 1, which states the opposite as the summary.

Where the shape comes from is not said either. Claims "stored as
machinery `dialog.attribute/*` facts on the attribute's reference" is
decision D2 of a plan "accepted by the coordinator" on 2026-12-19
(requirements, line 1900), four days before his words above. The design
names the coordinator for the effect's name (choice 6) and not here.

The measurement behind "exactly that" is a descriptor built by hand in
Rust, of text with one value
(`stored_definitions_design.rs`, `a_claim_as_an_attribute_declaration`).
It never reads a `claim`. Experiments
`what_a_claim_is_as_an_attribute_descriptor` and
`two_claims_that_differ_in_their_fields_are_one_descriptor` read real
ones:

| claim | what the notation holds | the descriptor the engine declares |
|---|---|---|
| `(:todo/text text)` | `Word("text")` | `content_type: Some(String)` |
| `(:todo/state [:open :done])` | `Enum(["open", "done"])` | `content_type: Some(Entity), rare: None` |
| `(:item/add {:name text})` | `Record([("name", …)])` | `content_type: None` |
| `(:item/retag {:item entity :from text :to text})` | `Record([…3 fields…])` | `content_type: None` |
| `(:channel/log {text entity})` | `Keyed { key: "text", … }` | `the: Collection { domain: "xyz.channel.log", keyed: Dictionary }` |

```
REVIEW two claims that differ in a record's fields: one descriptor: true
REVIEW two claims that differ in a list's choices: one descriptor: true
```

A record's fields and a list's choices are not in the declaration. A
keyed claim is not one attribute: the notation refuses
`:xyz.channel/log` for it with "a collection's entries are each kept
under `<domain>/<key>`, so `:the` names the domain".

**Why it matters.** Replica A claims `(:item/add {:name text})` and
pushes. Replica B fetches the three facts. B cannot print the claim
back, and B's check has no fields to check `{:nmae "x"}` against, so B
accepts a write A refuses. If A later changes the claim to `{:name text
:note text}`, the descriptor is the same, so the stored entity is the
same and the change does not sync. (The descriptors are measured; the
two consequences are inferred from them and not run.) The map cannot carry the fields, since the design
says deleting every map must compile the same (part 10, step 5).

**What would resolve it.** Say on page one that claims are an open
question and what he said. Give choice 7 its real alternatives: his own
(one canonical form for claim, concept and rule, everything migrated),
and not storing claims yet (requirements, open decision 11, which choice
7 presupposes is answered). Whatever is chosen, measure it on a record,
a list of choices, a keyed collection and a starred claim, written
through `claim`.

### 3. His undecided worry about storing the authored rule is absent — *question for the maintainer*

**What the design says.** Part 12, choice 1: "Chosen: one rule for the
one authored … What changes: under the first, identities follow each
release's lowering and how forms are laid out". Part 6, case 4 (line
1054): two releases "can compile one form two ways from one stored rule.
That is a fault in one of them".

**What is the case.** Clauses, line 590, his words of the morning of
2026-12-23: "I think my main concert with "authored" is what happens if
someone adds another rule could it break or behavior ? Ability to change
behavior has benefits but also tradeoffs where detecting breakage can be
non obvious." The record marks it "Not decided." His only later word on
it is "I assume canonicalization if not we should discuss this" (line
666), which is about spelling, not about this. The answer he was given
then, that lowering one rule reads no other rule, was withdrawn in the
handover ("Mistakes made": a survey of every rule given decides whether
an `unless` is refused). The design does not quote the worry anywhere. I
searched it for "concert" and for the sentence; "authored" appears only
as a word for the rule the author wrote.

**Why it matters.** Choice 1 is the choice the worry is about, and what
the choice costs is stated there as "identities follow each release's
lowering". What he asked is different: whether behaviour changes when
someone adds a rule. Under the design it does, in three ways the
document shows in separate places: another rule of the word arrives
(part 6, cases 8 and 9), the names in force differ (finding 1), the
release differs (case 4). He cannot weigh choice 1 without seeing his
own question beside it.

**What would resolve it.** Quote the worry in choice 1 and answer it in
one paragraph: which additions change what an already stored rule does
to an already written form, and how each is detected.

### 4. R67's displacement is deferred, and the consequence is not shown — *must change*

**What the design says.** Part 4 (lines 888-891): "This design stores
the name facts that rule needs and builds no collection. A rule with no
name stays until it is retracted by its entity". Line 859: "What several
definitions under one name mean is R14 and is not changed here." Part 5
makes a rule in force by its index fact, named or not.

**What is the case.** R67 (requirements, lines 1469-1479): "a definition
goes when its last name does. Alternatives are by head"; "names are like
references in gc". R14's source (lines 626-630): "if you have a concept
with same name and canonicalized head it retracts existing one and
asserts new one", and of a rule, "If you define rule with same head but
different body that I don't think should displace existing rule unless
it has same name & it's the only name".
The journal records what led to R67: redefining `item` "left four rules
of one name, old and new both firing". Two rules of one word with
different results are refused today
(`syntax_rules_engine.rs`, `two_rules_with_different_results_are_refused`).

**Why it matters.** An author edits the template of `app/late` and
checks again. The new body is a new entity; the name moves to it. The
old entity keeps its `dialog.rule/takes` fact and stays in force. Both
match `(app/late ?t ?v)` with different results, and every use is
refused until someone retracts the old rule by its hash. With two
replicas it is worse: A and B each edit `app/late` and each move the
name. After sync the old rule has no name and two new rules share the
name, all three in force. This is the state R67 was written to end, and
it is the ordinary edit loop, not a corner. (This is my reading of parts
4 and 5 together; no stored rule exists to run it on.)

**What would resolve it.** Either the design says what makes a rule
about syntax leave force when its last name moves (an unnamed rule is
stored and not in force, or the move retracts the index fact), or part
12 asks him. "Collection is not built" is fine; "in force" cannot wait
for it.

### 5. `:syntax/expansion` is stored with cardinality one; he decided "Starred" — *must change*

**What the design says.** Every measured body:
`{"attribute": {"cardinality": "one", "the": "syntax/expansion"}`. The
design puts "the relations read and written, and their cardinalities"
in the identity (part 2.4, line 319). "Calls taken", item
5 mentions only "`syntax/form` with cardinality one". Part 12, choice 11
asks about the relations' names, not their stars.

**What is the case.** Clauses, line 321: "Decided, Irakli (2026-12-22):
"Starred", asked whether `dialog.syntax/expansion` carries a star so
that every expansion of a form is kept." Specification 001 lists it as
open again; the driver takes one. The design now stores it both ways.
The bodies of rules (a), (b), (c) and of the two keyword-pair templates
write `"cardinality": "one", "the": "syntax/expansion"`. The example
added to part 2.5, the specification's own rule, is written with
`:syntax/expansion*`, and its measured body is
`{"cardinality": "many", "the": "syntax/expansion*"}` (`DESIGN own
body`). Nothing in the text remarks on the difference.

**Why it matters.** The star is in every stored body and so in every
identity. Release 1 stores `app/overdue` with cardinality one. He
confirms "Starred". Release 2 stores the same text as another entity.
A branch written by both holds two rules of one word that conclude under
two relations. With one value, an election between two rules' expansions
of one form can also hide a conflict that the star keeps visible, which
is why he was asked.

**What would resolve it.** Store the star he decided, or add it to
choice 11 with his words, before any release stores a body.

### 6. "Implementation detail like JIT" is quoted for the opposite of what he said — *must change*

**What the design says.** Part 12, reading 1: it "takes the lowered
rules to be what his words of 2026-12-23 call an "implementation detail
like JIT"". Choice 4 (line 1585): "Whether the first step may store a
rule that only a compile evaluates. Chosen: yes". Part 13 (line 1749):
if "step 6 slips, that is what ships". Part 10 now says what such a rule
gives outside a compile (line 1428): a query "that reads a relation such
a rule derives is refused when it is planned".

**What is the case.** Clauses, line 718, in full: "They way I see it
inversion should be implementation detail like JIT to boost evaluation,
but everything should still work without it that is to say we need to
fill engine gaps". He said it of the inversion, the match done before
the engine, and the second half is a requirement: the engine alone gives
the answer. Specification 001 states it as an invariant ("An
implementation must be able to evaluate every rule about syntax with the
engine alone", line 612). Steps 1 to 5 store rules the engine cannot
evaluate at all; only the fast path can. The new sentence in part 10
admits it: the engine refuses.

**Why it matters.** Choice 4 reads as a scheduling question. With the
second half of his sentence beside it, it is a request to ship, for five
steps, the reverse of what he asked: the fast path is the only path. The
refusal at planning keeps the design principle (nothing accepted fails
later). It does not make the choice his words.

**What would resolve it.** Quote the whole sentence in reading 1 and in
choice 4, and say there that the engine refuses such a rule until step
6.

### 7. Part 12 leaves out questions that are his, and the text decides them — *must change*

**What the design says.** Part 12 now lists fourteen choices "in the
order they block". Part 10's last column lets steps 1, 2, part of 3 and
part of 5 be built "before he answers" (lines 1389-1393). Part 5 (line
917): "so every rule about syntax has at least one" index fact, and
(line 935) "A body with no index fact is found on the branch by no
compile on any replica, so all replicas agree."

**What is the case.**

- *A rule that concludes `:syntax/…` with no form pattern.* Handover,
  "For the maintainer", item 5, is open: refused, or an ordinary rule.
  "At least one" does not follow from refusing a variable operator: a
  rule can hold no pattern. Under the design such a rule has no `takes`
  fact, the new reason `unfiled` is only for "a rule with a form pattern
  in a premise and no index fact", and `derives` "finds nothing by word"
  for the relations of syntax. So it is stored, in force for the text
  that defines it, and found by no compile after that on any replica. The design decides his open
  item by its wording and does not list it. (The port's three rules with
  no pattern conclude the author's own relations, and the text added to
  part 5 finds those by `derives`. They are not this case.)
- *Whether "the same state" includes the release.* His correction of
  2026-12-23 (finding 9) turns on it, and the partial-replication
  document lists it as his (line 765). Choice 5 depends on it and does
  not ask it.
- *Build before review.* Clauses, lines 835 and 855, and now line 870
  ("Not his, not decided, and nothing is built from it"), and #1189:
  "Nothing is built from it before he has reviewed it". The "before he
  answers: yes" column contradicts this. R3 is cited for it and is about
  migration.
- Findings 1, 4 and 5 are also his and are not in the list.
- Reading 5 ends "That is larger than this design and is not proposed":
  a concept's name stays in its identity. That is a decision against
  R67's words taken in a list of readings (finding 10).

Resolved since `d58f3b30`: a compile that cannot reach the rules of a
word is now choice 13, with a case in part 6 and a conformance case. The
name a use derives for a template's own variable is now choice 14.

**Why it matters.** He was told he would review before anything is
built, and that part 12 is what he must decide. If he answers the
fourteen and stops, these are settled by default.

**What would resolve it.** Add them as choices. Drop the "before he
answers" column or make it a question to him.

### 8. Part 8 offers as open a way he ruled out the same day — *must change*

**What the design says.** Part 8, the table (line 1227): "Something
rules about syntax do: the rule of the word reads its own pairs, and the
reader changes nothing (put to him 2026-12-24, open)". Line 1265: "If he
takes the second way, this dependency is gone." Choice 10 (line 1623):
"If pairs are something the rule of a word reads, and the reader does
not change, nothing stored depends on it."

**What is the case.** His four sentences quoted in part 8 are verbatim
(clauses, lines 858-862). He then answered the way put to him. Clauses,
"Relations on a form, Irakli (2026-12-24)" (lines 877-886): "I would not
like syntax rule to be aware of all relations user may want to assign to
the expanded form. Name on rules kind of meant to be like that and a
simple way to then find rule / concept etc... with that additional name
relation to retract it or what not." The record draws the consequence:
"What this rules out: pairs left to the rule of the word, which the
session had put to him." That entry was committed at 07:39 UTC, 25
seconds after the design's part 8 (`78006afe`), and eight minutes before
the head I reviewed. He also said, of the spelling, "Adopt what clojure
does with ^{ .... }. I don't like spelling but I'm willing to let that
go", and recalled `(operator operand name: value label: v2)`. The record
says the reader already reads `name:` as a named part beside parts in
order, and that `(app/do #{(assert ?f)} :name :x (p))` stays four parts
in order.

**Why it matters.** The one row of the table under which "nothing stored
depends on pairs at all" and the dependency "is gone" is the row he
declined. The table has no row for what the record now holds: a label
written `name:`, which the reader already makes a named part. Under it
the template `(app/do #{(assert ?x)} name: :x (p))` is stored with
`terms`, and what is attached to a definition is a fact on its entity
outside its identity, carried by the compiler and not by the rule (the
session's proposal, not his). That touches what a stored application
node holds and what a name fact is, which are parts 2.3 and 4. If he
reads choice 10 as written, he is asked to weigh an option he has
already refused.

**What would resolve it.** Bring part 8 and choice 10 up to the record
at `e570fd50`: strike the second row or mark it ruled out with his
words, add the `name:` row and the `^{…}` row, and say for each what the
application node stores.

### 9. Four of his statements are misfiled or cut — *should change*

- **Part 2 (line 140): ""All replicas must converge" (2026-12-23,
  R26)".** R26 is "Layers converge", 2026-12-13. The words of 12-23 are
  "all replicas must converge that's the primary goal of dialog and we
  can't make decisions undermining it" (clauses, line 897). The same
  entry holds his correction, which the design leaves out: "I don't
  expect others evaluating same source l, but if two replicas evaluated
  same forms from same state they should converge and not diverge".
  Choice 5 adds a refusal (`newer`/`older`) on the strength of the first
  half. The second half narrows what must converge, and specification
  001 already accepts that two replicas with different claims in force
  compile one form to different records (lines 537, 951).
- **Part 7 (line 1171) and reading 2: "his plan of 2026-12-06".**
  `design/stored-definitions/plan.md` is a build plan written for him.
  His words that day were agreement to go ahead. Reading 2 uses "his
  plan" to argue that format 6 already is the "good canonical form" he
  asked for on 12-23. That argument rests on a document he did not
  write.
- **Part 2.6 (line 477): "This is where his words of 2026-12-23 land".**
  He described parsing, analysing and compiling shown as a query that
  produces the compiled form, "kind of like eval in lisps". The design
  files this under `dialog.rule/form`, which goes the other way, from a
  stored rule to a form.
- **Part 5 (lines 911-912) and choice 9.** "we should only consider this
  if it would make a real difference" (clauses, line 664) was said of a
  separate index partition. The design applies it to the copy under the
  word. His words on that are the sentence before (line 663): "we do
  want those definitions to fall in the same tree region". The design
  measured 18 requests against 2 and chose 18. Choice 9 shows the
  numbers but not that he already stated a preference.

**What would resolve it.** Quote each in full with its occasion.

### 10. Requirements of his that bear on a stored definition and are not mentioned — *should change*

- **A rename shows in the projected source** (R66; requirements, line
  1450: "if I say renamed concept / claim projected source should be
  reflecting new name"). Part 2.7 and part 3 print "the text as
  written" from the map. Case: A stores a rule that reads
  `:todo/overdue`; the claim is renamed to `:todo/late`; B prints the
  rule and sees the old name. Reading 5 also conflicts: "a concept
  renamed is another rule".
- **A use whose definition is no longer named shows as `<name>#<hash
  segment>` and opens by hash, then history, then the inlined form**
  (R67, line 1469). The design uses `<name>#<hash segment>` only to name
  rules in a conflict. It does not say what a use shows after the name
  moves.
- **"Alternatives are by head"** (R67, line 1472). Not mentioned; it is
  the other half of finding 4.
- **"I imagined :pattern to be quasi quoted form not a string"**
  (clauses, line 584) supports the form pattern and is not quoted.
- **"fixing it in the engine helps us here and everywhere else as
  opposed to having something here and not in the query engine"**
  (clauses, line 368) bears on choice 2 and reading 4. Part 13 now
  states the objection ("It gives the engine two pattern languages", line
  1721) and gives his words as a paraphrase. Choice 2 and reading 4,
  where he decides, still do not carry them.
- **Choice 6** omits why the effect's name was put in the identity: "a
  peer cannot rename a rule … revoking reads the name from the decoded
  body, never the index fact" (requirements, line 1892). Moving the name
  to a fact reopens that, and he should see the reason he is reversing.
  The text added to part 4 says the engine does not use the name beyond
  revoking, and that "What a host does with an effect's name was not
  read".

Resolved since `d58f3b30`: variables an expansion introduces (R76) are
now in part 2.5 and choice 14.

### 11. Whether each question in part 12 can be answered in a line — *should change*

Opinion, from reading part 12 alone:

- Answerable as written: 3, 5, 6, 8, 9, 13, 14.
- Not answerable without other documents: 1 ("the laid-out document's A
  and B … its C"), 2 ("the nine nodes of part 2.3"; its alternative is
  two alternatives joined by "or"), 4 (three issue numbers stand for the
  cost), 7 (finding 2).
- Not questions: 10 has no chosen answer and rests on the way he ruled
  out (finding 8), 11 has no chosen answer, 12 has neither.
- Alternatives that are real: 3, 4, 5, 6, 8, 9, 13, 14. Choice 7's is
  not the one he proposed. Choice 1's "what changes" for the chosen side
  names a cost of the alternative's kind ("identities follow each
  release's lowering") and leaves out its own (findings 1 and 3).

Each choice needs: the question in one sentence with no reference, a
case, the two answers, and what he said before.

## 3. What I checked and found sound

- His words of 2026-12-23 and 12-24 quoted in parts 2.6, 5, 6, 7 and 8
  are verbatim against clauses, apart from the cuts in findings 6 and 9.
- The quotations of R2, R3, R40, R66 and R67 match the requirements
  index.
- The numbers taken from the requirements file (+27.5%, +14.48%, +9.3%,
  about 148K instructions) match its lines 1847-1859.
- I ran `stored_definitions_design` on `4f49400f` (12 passed). Its lines
  give the design's numbers: bodies of 301, 385 and 485 bytes for rules
  (a), (b), (c); 241 bytes in three facts for the scalar claim; 381
  bytes for the rule with variables of its own (`DESIGN own`); 353 and
  343 bytes and four items each for the two keyword-pair templates; and
  "400 rules, each in two spellings …: every pair one body; 370 bodies
  in all; 7 needed a search, the most bodies spelled for one 3; 0
  refused".
- Choice 14 states today's behaviour correctly. Experiment
  `a_templates_own_variable_keeps_its_written_name_in_the_expansion`:
  the same rule with its own variable written `?due` and `?d` expands to
  `?due-e97865f1b80c` and `?d-e97865f1b80c`. The design proposes the
  stored name instead and asks him.
- Code citations: `rule/canonical.rs:121-126` (an effect's label is part
  of what it is); `dialog-corpus/src/tree.rs:1658-1667` and `1704-1710`
  (`RULE_STORAGE` with `dialog.rule/name`, `ATTRIBUTE_STORAGE`);
  `syntax_rules/lower/whole.rs:23-27` (`{:rule "name" :is value}`);
  `source.rs` on `feat/notation-integration` (`dialog.source/names`,
  the "third of its instructions" figure, said of the map's composite).
  The quotation of `body.rs` on formats was wrong at `d58f3b30` and is
  right now: formats 4 and 5 lived side by side, every body today is
  format 6.
- Choice 6 is right that the effect-name call was a coordinator's and
  not his (requirements, line 1892), and moving the name to a fact
  agrees with R67.
- `dialog.rule/takes` under `dialog.` agrees with R39 and with his
  "Classification can be stored as dialog. Prefixed attribute"; an index
  fact checked against the body agrees with specification 001.
- The map on the definition's entity, one fact a spelling, agrees with
  the calls recorded for #1185.
- Choice 13 follows what specification 001 proposes for a compile that
  cannot reach a word's rules, and says so.
- Readings 1, 2, 3, 4, 7 and 8 are honest admissions. My complaint with
  1 and 2 is where they stand and what they cite, not that they hide.
- A printed body with `?~0` variables is read and accepted again
  (`a_rule_printed_from_its_body_alone_is_read_again`: "read and
  accepted, 1 step(s)"), so printing from a body with no map is possible
  for an ordinary rule.

## 4. What I did not check

- `design/specification/000-foundation.md`, `design/composite-value.md`,
  `design/macros/engine-gaps.md`.
- The engine code behind the labelling, references and statements
  (`reference.rs`, `statement.rs`, `deductive.rs`, `pattern.rs`,
  `key.rs`), `session.rs:3179-3201`, and `rules/error.rs:145-160`, which
  the new text cites for today's reasons a rule is set aside.
- The fetch counts of part 5 (18, 2, 15 requests) and every timing of
  part 9. I ran none of the partial-replication tests.
- The text added between `d58f3b30` and `4f49400f` I read as a
  difference, once, and checked against my findings and against the
  record for part 8. I did not read the whole document a second time.
  The spans of part 3 and the `misfiled` and `unfiled` reasons I read
  and did not test against his words beyond what is above.
- What `Transaction::declare` writes for a record, a list of choices or
  a keyed claim. I looked at the descriptor only. It is possible that a
  fact I did not see carries the choices; the descriptor's `rare` was
  `None` for the list of choices, which says not.
- Finding 4's case on stored rules. None exist to run it on.
- Whether the compiled rule differs between the two spellings in the
  own-variable experiment.
- Anything outside the lens. One thing outside it seems grave enough to
  name: steps 1 to 5 sync a rule that only the notation's fast path can
  evaluate. The new text refuses, at planning, a query that would read
  what such a rule derives, so nothing accepted fails later. What
  remains is that for those releases a stored rule about syntax is a
  rule the engine cannot run, which finding 6 puts beside his words.
