# Review of the stored form: replicas, partial replication and hostile data

- Reviewed: `design/macros/stored-definitions-design.md` on
  `design/stored-definitions`, all of it. First at `d58f3b30`. The
  author pushed sixteen commits while this was written, so every finding
  was read again against `9cbea4bb`, and each says below what that text
  changed. **The commit reviewed is `9cbea4bb`.** The quotations are in
  both texts unless marked.
- Date: 2026-12-24.
- Lens: two replicas that hold the same writes, releases of different
  ages, a replica that holds only what it fetched, and a peer that writes
  what an honest writer never would.
- "The design" is the document reviewed. "The spike" is
  `design/macros/partial-replication.md` on
  `spike/syntax-rules-partial-replica`. "The record" is
  `design/macros/design-clauses.md` on `claude/spec-001-inner-forms`.
  Line numbers of code are on this branch.
- Two experiments were written for this review and are on this branch:
  `rust/dialog-repository/src/repository/branch/second_body_tests.rs`.
  Their lines start `REVIEW`.

## 1. Verdict

1. **It does not hold as written.** The bytes converge: the same writes
   give every replica the same facts. What a replica does with them does
   not converge between releases, and the claim that a rule not used is
   not fetched is measured on something other than what the design
   stores.
2. **Most likely to sink it: a rule that one release puts in force and
   another sets aside without a sign.** The design refuses a word for
   two reasons only (`newer`, `older`), found one way only (by the
   word). Every other reason a release has to decline a rule is silent,
   and four of them differ by release (findings 1 and 2).
3. **To be convinced I would need two things.** One rule that says when
   a stored rule is in force, with a fixed set of bodies, entities and
   verdicts that every release must reproduce. And the fetch test run
   through the real install and the real compile, under the real
   `dialog.` names, with hints on, for a word whose rules read other
   relations.

## 2. Findings

### 1. What is "set aside alike on every release" is not alike. *Must change.*

**The design says** (part 6, after the table): "For cases 6, 7, 10 and
11 nothing is refused: every release agrees that the rule is not one, so
setting it aside cannot make two replicas differ." Case 6: "`forged`:
set aside and reported, on every replica of every release alike." Case
7: "Every release that reads that format agrees." Part 2.3: "for every
release: if it reads format N, it evaluates every body in a format up to
N."

**What is the case.** A body is judged by
`rust/dialog-repository/src/rules/error.rs:315-377` (`judge`). Four
things in it, or missing from the design, make the verdict differ by
release.

- *Forged or older depends on the release's latest format.* A body that
  decodes and is not under its identity is `Forged` only when its
  format is the release's latest; in any earlier format it is `Older`
  (`error.rs:358-371`: "Only a body in the current format, whose
  identity is the one this release gives it, is forged"). So a format 7
  body under the wrong entity is `forged` on a release whose latest
  format is 7 and `older` on a release whose latest is 8. The design
  refuses the word for `older` and not for `forged`. Case 6's "alike" is
  false of the code the design builds on, and the design does not say
  `judge` changes.
- *A body that decodes and does not compile is not in the table.*
  `RuleError::IllTyped` (`error.rs:62-66`, raised at `:372-374`): "The
  body decodes and does not compile: the analysis refuses it." So are
  `Needs`, `Cycle`, `Unlike`, `Reserved`, `Placed` and
  `ChannelConclusion`. Each sets a rule aside and none is a row of part
  6. Three of them "depend on the other rules" (`error.rs:196-197`),
  so on a partial replica they also depend on which rules were fetched
  (finding 2). The analysis is code of a release. Number typing
  changed on 2026-12-16 (R41); a later change of that kind makes a
  format 7 rule compile on one release and not on the next.
- *Case 7 holds only if every later release reads an old format
  strictly.* A body labelled format 7 that holds a construct of format
  8 is `undecodable` on a release that reads 7. A release that reads 8
  agrees only if it refuses the construct under the label 7. The engine
  does this for two constructs by hand (`check_pattern`,
  `check_shaped`, `rust/dialog-query/src/rule/body.rs:248-285`) and has
  twice not done it: "format 6 is unreleased, so it holds them in place"
  (`body.rs:14-19`) and, of a type's spelling, "No format number tells
  the two apart" (`body.rs:47-49`). The design states no such rule and
  has no conformance case for it. Case 12 of part 11 is about what is
  written, not what is read.
- *The identity function is not tied to the format.* Part 2.4: "the
  format number" is "not in the identity". Part 2.3 ties the spelling to
  the format ("such a change is a new format") and says nothing of the
  reference. Every format so far moved identities (`body.rs:24-27`:
  "Its identity is that of the set of writes, which is not the entity
  the earlier release stored it under"). The design itself moves one
  (choice 6, an effect's name).

**At `9cbea4bb`.** Two things moved toward this and neither closes it.
Part 5 now lists the reasons a rule is set aside today, `ill-typed`,
`needs`, `cycle` and `unlike` among them, as where a report goes. Part
6's table and its sentence "every release agrees that the rule is not
one" are unchanged, and step 4 still reads "`newer` and `older` refuse
forms of the word; the rest is set aside only". Part 7 now proposes "a
file of stored bodies in the repository, each with forms and what the
form compiles to under it". That pins what a rule matches. It does not
pin the entity a body is under, nor the verdict a release gives it,
which are the two things the cases below turn on. Part 2.4 still has
"the format number" under "not in the identity", with no word on the
reference function.

**Why it matters.** Release A reads up to format 7. Release B reads up
to 8 and references a struct's entries another way. B stores rule R of
the word `app/do`, which uses nothing new, "in the lowest format that
can say it": format 7, under the entity B computes. A reads R: it
decodes, A computes another identity, the format is A's latest, so R is
`forged`. A sets it aside and compiles `(app/do …)` without R. B
compiles it with R. Both commit. Nothing is refused and nothing in
either store says the two differ. The same happens with no change of
identity when B's analysis accepts R and A's refuses it (`IllTyped`),
and when a peer labels a body 7 that holds a construct of 8 and B reads
it leniently.

**What would resolve it.**

- Say that a format number fixes four functions for good: the decode,
  the canonical spelling, the reference, and the check that says whether
  a body compiles. A change to any of them is a new format, and "the
  lowest format that can say it" means the lowest whose four functions
  give this rule this body under this entity.
- Grow the file of stored bodies of part 7 from forms to verdicts: each
  body with its entity and its verdict (`a rule`, `forged`,
  `undecodable`, `ill-typed`), run by every release against every
  format it reads. A body labelled N that holds a construct of N+1 is
  in the file, and so is a body that one analysis would refuse.
- Say what `judge` becomes. Either `forged` and `older` are told apart
  by something that does not move with the release, or both refuse the
  word.
- Add the rows for `IllTyped`, `Needs`, `Cycle` and `unlike` to part 6
  and decide each: refuse the word, or show why no two releases can
  differ.

### 2. The refusal stops at the word. The rules a word's rules read are outside it. *Must change.*

**The design says** (part 6): "forms of that one word are refused at
the check, naming the rule. The index fact is outside the body, so the
replica knows the word without reading the body." Part 5: a rule about
syntax has `derives` and `reads` "so that the engine's analysis of rules
sees it (a premise beside its pattern may read a relation another rule
derives)". Step 1 of part 10: "a compile finds the rules of a form's
word by the index".

**What is the case.** A compile needs more than the rules of the word.
Specification 001, "Rules about syntax are stored": "A replica fetches
the rules of the operators that a source text applies, and the rules of
the relations those rules read." The spike ran it and found the index
by word "is not enough": "a rule of another word that concludes a
relation this word's rules read changes how they lower … a compile must
find rules about syntax by the relation of the author's they conclude
as well as by word, or one form compiles differently by what other
words its text holds" (the record, 2026-12-23, "What it found beyond
the question"). Three of the port's fifteen rules have no pattern and
are found only by relation (`app.do/writes-assert`,
`app.do/writes-retract`, `app.do/derives`; the spike, "The condition").
This is also the maintainer's own direction of 2026-12-23: "we could be
just asserting something like ?f :mymacro/assert ?fact … and have
separate macro that pulls those".

The design gives no fetch count and no refusal for those rules. A rule
with no pattern has no `takes` fact, so nothing ties its format to a
word.

**At `9cbea4bb`.** Part 5 has a new paragraph, "What else a compile
needs", which quotes the specification's sentence and says "Those rules
are found as any rule's are, by `derives` for the relation". So the
finding of them is now named. Their refusal is not: part 6 and step 4
still refuse "forms of that one word" for a rule the word's index names.
The set a compile runs under is still not stated as a closure fetched
whatever else is held. The measured counts are still for the word
alone.

**Why it matters, two cases.**

- *Two releases.* The branch holds P (format 7, word `app/do`, reads
  `app.do/writes`) and Q (format 8, no pattern, derives `app.do/writes`
  with a construct of format 8). Release A reads up to 7. It finds P by
  the word and reads it. It finds Q by the relation, judges it `Newer`
  and sets it aside (`error.rs:320-322`), as the engine does today for
  any rule. Q has no `takes` fact, so no word is refused. A compiles
  `(app/do …)` with no fact from Q. Release B compiles it with them.
  Two records for one form, no refusal.
- *One release, two replicas that fetched different things.* If the
  compile takes the rules of the form's word and no more (step 1 as
  written), a replica that also holds a rule of another word concluding
  `app.do/writes`, because it compiled that word last week, gives the
  driver a different set than a replica that does not. What a form
  compiles to must be a function of the form and the branch, never of
  what the replica happens to hold.

**What would resolve it.** State the set of rules a compile of one form
runs under as a closure: the rules of its words, then the rules that
derive each relation those rules read, to a fixpoint, as specification
001 says. Fetch that set and no other, whatever else is held. Apply the
refusal of part 6 to the whole set: a rule anywhere in the closure that
this release declines for a reason another release could decide
otherwise refuses the form. Count the cold fetch for it (finding 3).

### 3. The cold fetch that was measured is not the design's. Under `dialog.rule/*` the engine as it is fetches every body. *Must change.*

**The design says** (part 1, point 10): "Measured on a replica holding
no block: finding and reading the 16 rules of one word takes 10 requests
among 400 rules and 18 among 4,000". Part 5, of the cost to ordinary
queries: "that read is 4,000 facts longer for every session, though no
body is fetched."

**At `9cbea4bb`.** Unchanged, and the sentence "though no body is
fetched" stands. The text adds a prototype of step 1 (`DESIGN synced`:
a second replica finds three index facts, sets two aside, reads one
body "in 2 requests"). It is again plain selects under `design.` names,
on a branch of four rules, and the text says so: "nothing is installed
through the engine".

**What is the case.** I ran the test at `d58f3b30`. The test file is the
same at `9cbea4bb`. The numbers reproduce exactly:

```
DESIGN fetch 400 rules (187400 bytes of bodies), stored by entity: read by entity: 2 requests for the index, 10 with the 16 bodies; every body cold 14; every body after 5 more
DESIGN fetch 4000 rules (1874000 bytes of bodies), stored by entity: read by entity: 3 requests for the index, 18 with the 16 bodies; every body cold 134; every body after 118 more
```

What they count is plain selects of facts under `design.` names
(`rust/dialog-notation/tests/stored_definitions_fetch.rs`, `select`,
`by_entity`). The design stores the same facts under `dialog.rule/*`,
where the engine does five things the test does not meet:

- *It hints every body.* On any cold rule lookup:
  "the whole `dialog.rule/*` region is committed work … hint both spans
  whole" (`rust/dialog-repository/src/repository/branch/session.rs:2702-2722`),
  for `conclusion`, `derives` and `source`. A peer takes the hint
  (`rust/dialog-peer/src/peer/preload.rs:21-30`). The spike measured
  it: "With hints, every rule's body is fetched, in the attribute
  order" (its test
  `it_fetches_every_rule_body_by_hint_when_one_rule_is_read`). So "no
  body is fetched" is true only with hints off. With the default, the
  first derived read of a session queues the body of every rule about
  syntax on the branch to be fetched ahead, and a walk left unfinished
  is taken up by the next evaluation ("A hint outlives the driver that
  took it", `rust/dialog-repository/src/repository/fetch.rs:25-29`).
  The spike saw every body of 1,024 rules fetched. It was not run here
  at 4,000.
- *It reads the whole `derives` index* (`gather_derivations`,
  `session.rs:3179`). The design names this one.
- *A commit scans all of `dialog.rule/on` and `dialog.rule/reads`* once
  for each head
  (`rust/dialog-repository/src/repository/branch/transaction/induce.rs:1058-1066`).
  Every rule about syntax has a `reads` fact (part 2.2).
- *Any change to a rule fact renames every rule set*: "A line is named
  by its rules root: the root of the newest tree whose commit changed a
  rule fact" (`rust/dialog-repository/src/rules.rs:526-528`). Each rule
  about syntax installed makes every replica assemble its data rules
  again after its next pull.
- *Asking what is set aside reads every rule* (`assemble_quarantined`
  calls `every_rule`, `session.rs:3724-3760`). The design leans on that
  report in every row of part 6. On a partial replica, looking at it
  costs the 134 requests.

The spike said this and drew the conclusion: "Not under `dialog.rule/*`.
Otherwise every macro's entry is in the `derives` range every replica
reads whole, its body in the range hinted whole, and each macro
installed renames every data rule set" (its part 5). Its result that a
compile "does not read the engine's rule index" had a stated condition:
"Rules with no pattern are kept in the same family, as text." The design
moves everything into `dialog.rule/*` and keeps the spike's result
without its condition.

The count also leaves out what finding 2 adds (the rules of the
relations read, and their claims), one read of the index for every
other word in the text, a new round for each word an expansion gives,
and the name and map facts, which lie on the rule's entity beside its
body (finding 7).

**Why it matters.** His words, 2026-12-23: "syntax rules that are not
used should not be replicated", and "we need to ensure that design
works with partial replication because it's fundamental". A replica
that only reads data, opens a session and asks one derived relation,
pays for 4,000 rules about syntax it will never run: their `derives`
facts for certain, and with hints on, as far as the walk gets, their
1.87 MB of bodies.

**What would resolve it.** One of two. Keep rules about syntax under
attributes of their own, as the spike recommended, and say how that
squares with "one shape for every definition". Or keep `dialog.rule/*`
and make the engine's changes a stated part of step 1 (the hint by
closure, `derives` read by key, the commit's scan by key, the rules
root split, a report of what is set aside that does not read every
rule), not a note about #1410. Either way, measure again: real
names, the real install, the real compile, hints on, a word whose rules
read another relation, and a session that reads one derived relation
and compiles nothing.

### 4. Nothing says which body is the rule when an entity holds two. *Must change.*

**The design says** (part 2.4): "The format number is not in the
identity … and the bytes of the body as such." Part 6, case 5: a body
spelled otherwise "is that rule and means the same everywhere". Part 7:
a migration may "retract the old body, assert the new".

**What is the case.** `dialog.rule/source` holds many values. With the
identity free of the bytes and of the format, one entity can hold
several bodies: the canonical one and a peer's respelling; a format 7
body from an old release and its migrated form from a new one, when an
old replica installs the rule again; a real body and one a peer adds.
The repository already pins the first of these
(`rule_field_identity_tests.rs`, `two_bodies_scenario`: "the entity
holds two bodies, with which the rule fires").

The read takes the first value it finds and judges that one alone
(`rust/dialog-repository/src/rules.rs:168-173`, `source_bytes`:
`find_map`). I wrote the case as a peer
(`second_body_tests.rs`, `it_reads_the_first_of_two_bodies_under_one_entity`):
a real rule, and beside its body a second body that is
`{"format": 999}`.

```
REVIEW second body, sorting first: x/v of alice = []; dialog.rule/error = [(rule:7Nqbhjf1…, "newer: the body is in format 999, and this release reads up to 6")]
REVIEW second body, sorting last: x/v of alice = [1]; dialog.rule/error = []
```

Run on the volatile and the filesystem providers, the same on both. The
two second bodies are both format 999. One is `{"format": 999}`, whose
bytes sort before the real body's. The other is
`{"rule": null, "format": 999}`, whose bytes sort after. With the first,
the real rule stops answering and is reported `newer`, though its real
body is still under the entity. With the second, the rule answers and
the unreadable body beside it is reported nowhere.

**At `9cbea4bb`.** Not addressed. The text now says of a `newer` body's
index fact that the replica "takes the fact at its word", which "can
only make it refuse a word a newer release compiles". That is sound for
an entity with one body. It is this case that makes it cost more than
it needs to: the same entity may hold a body the replica reads.

**Why it matters.** Under the design the first reading is "`newer`,
refuse the word" and the second is "a rule, in force". Which one a
replica takes hangs on the order of two byte strings. A release that
reads format 7 and finds a format 9 body first refuses `app/do` while a
body it can read lies on the same entity. A peer who wants to stop a
word need not retract anything: one added fact that sorts low is enough,
and the real body is still there to be seen. His words on hostile
writers end "If you do see some [defense] I'd be curious" (the record,
2026-12-23). This is one.

**What would resolve it.** Say it: the rule of an entity is any body
under it that decodes and whose identity is the entity. If one such
body exists, the rule is in force and the other values are reported and
change nothing. A `newer` body beside a readable one then refuses
nothing, since both are under one identity. That also gives a group on
two releases a way to live together: the newer release keeps the old
body beside the new one. It needs finding 1's rule that an identity
means one thing in every format.

### 5. `older` refuses the word, and the cure rewrites the branch for everyone. *Should change.*

**The design says** (part 6, case 9): "`older`: set aside and reported
until `upgrade_rules` runs", with forms of the word refused. Part 7:
"A release may stop evaluating an old format only by shipping its
migration in `upgrade_rules`". Part 7, last step: "An embedder runs
`Branch::upgrade_rules` once".

**At `9cbea4bb`.** Unchanged.

**What is the case.** A release that ships the migration of a format
can read that format: the migration is that reader. So `older` is the
one class where the replica is able to know what the rule means and
refuses anyway. And the cure is a write: `upgrade_rules` retracts the
old body and asserts a new one, which every replica then pulls.

**Why it matters.** Three replicas, two on the old release and one on
the new. An old one installs a rule of `app/do` in format 7. The new
one refuses `app/do` (case 9). Its user runs `upgrade_rules`. Where the
migration changed the body's format or entity, the two old replicas now
hold a body they call `newer`, and they refuse `app/do` (case 8). Each
side's honest write stops the other, and "once" is not once: the old
replicas go on writing format 7. Part 13 names this for `newer` only.
On a partial replica `upgrade_rules` also has to read every body, which
is the 134 requests of part 5.

**What would resolve it.** A release that ships the migration of
format N reads a format N body through it when it loads the rule, in
memory, and writes nothing. Then `older` never refuses a word. A write
of the migrated form becomes a choice, and with finding 4 it can be
written beside the old body instead of in its place.

### 6. A body that no index leads to is reported only to one who reads every rule, and from step 6 it is found one way and not the other. *Should change.*

**The design says** (part 5): "A body with no index fact is found on
the branch by no compile on any replica, so all replicas agree." Part
6, case 11: "found by no compile on any replica; reported when the rule
is read some other way".

**At `9cbea4bb`.** Part 5 now proposes two reasons, "`misfiled` for an
index fact that its entity's body does not bear out or that has no
body, and `unfiled` for a rule with a form pattern in a premise and no
index fact for its word", reported under `dialog.rule/invalid` and
`dialog.rule/error`, "answered when asked". Case 32 of part 11 asserts
`unfiled`. That is the right name for it. Two things remain. The report
is answered by reading every rule (`every_rule`,
`rust/dialog-repository/src/repository/branch/session.rs:3760`), so on
a partial replica `unfiled` is seen only by one who asks and pays for
every body, and no compile asks. And `unfiled` is for `takes`. A rule
whose `derives` fact is gone, which is what was run below, still has no
name and no report. Until step 6 the text now refuses a query outside a
compile that reads what such a rule derives, so the two paths do not
meet before then; from step 6 they do.

**What is the case.** On a partial replica nothing reads it some other
way. I ran the same case on the index that exists
(`second_body_tests.rs`,
`it_reports_nothing_of_a_body_no_index_leads_to`): a real rule, then a
peer retracts its one `dialog.rule/derives` fact.

```
REVIEW no index fact: x/v of alice = []; dialog.rule/error = []
```

The body is held, no read finds the rule, and no report names it. The
same on both providers.

Two further points. From step 6 the engine evaluates rules about syntax
itself and finds rules by `derives`, while a compile finds them by
`takes`. A rule with a `derives` fact and no `takes` fact is then in
force on one path and not on the other; with `takes` and no `derives`,
the reverse. Part 9 allows a replica either path ("on the engine alone"
or "the path that matches before the engine"). And the design checks
that the body bears out each index fact found, but not that every index
fact the body calls for is there, though they lie on one entity and one
range read gives them all.

**Why it matters.** Any peer can switch a rule off for every replica by
retracting one fact, and R2's second half ("what it cannot use is set
aside and reported where a query can see it") is not met: nothing is
set aside, the rule is simply never found. Two replicas of one release,
one compiling through the engine and one before it, differ on whether
the rule applies.

**What would resolve it.** One definition of "in force", used by every
path: the body is a rule of its entity, and every index fact it calls
for is present. A reader that reaches a rule by any index reads the
entity's `dialog.rule/*` facts as one range and reports a rule with an
index fact missing. Say plainly that a body with no index fact at all
cannot be found on a partial replica without reading every body, so
that it is a known limit and not a row that says "reported".

### 7. A name is text, so it does not lie with the definitions; a map lies in the body's leaf. *Should change.*

**The design says** (part 2.2): "`dialog.rule/name` | the name, as
text". Part 4: the fact is read "'which rules are called this' by
value". Part 3: the map is "On the definition's own entity, one fact a
spelling", and "Only printing depends on it" (part 1).

**At `9cbea4bb`.** The name is still "as text". Part 5 now says a claim
is found by `dialog.attribute/name` "read by its value", which "is one
range, as a rule's word is". It is one range. It is not where a rule's
word is: a word is an entity under one prefix, a name is text among all
text. Case 42 asks that a claim be found "with no other claim fetched
from another block", which says nothing of the other text in the block
that is fetched.

**What is the case.** The three orders are entity, attribute, value;
attribute, entity, value; and value, attribute, entity
(`rust/dialog-corpus/src/key.rs:203-222`). A read by value goes to the
third, which sorts by the value before the attribute. A text value
sorts among every text on the branch. The spike made the word an entity
for this reason: "the text `"app/do"` sorts among every string in the
database. An entity under one prefix puts the whole word index in one
run, as `on:` does" (its part 5). The same holds for
`dialog.attribute/name` once the analyzer's definitions are "rebuilt
from the branch" (step 7): each short name a text uses is one cold path
into the largest region of the tree, and each leaf fetched is full of
application text.

In the order by entity, `dialog.source/map` sorts after `dialog.rule/*`
on the same entity, so a rule's maps lie between its body and the next
rule's. A map is 234 to 498 bytes before `expands`, which "holds a
whole form for each rule applied", and there is one for each spelling.
The fetch test stores five facts a rule and no name or map.

**Why it matters.** His words: "we do want those definitions to fall in
the same tree region so we'll often end up bringing more definitions
once fetching some". Names as text fall in the region of all text. Maps
make every leaf of bodies hold fewer bodies, and are fetched by every
compile though no compile reads them. At 4,000 rules the test already
shows one request for each body (15 for 16).

**What would resolve it.** The name's value as an entity under one
prefix (`name:app/overdue`), as `word:` and `on:` are. Either accept
that maps ride with bodies and measure the fetch with them, or put the
map where a compile does not pull it.

### 8. Two choices the design made for him or did not show him. *Questions for the maintainer.*

Against `d58f3b30` there were four. Two are answered at `9cbea4bb` and
are in part 3 below: a compile that cannot reach the remote is now
choice 13, and the bound on a match is now "part of what a format
means".

- **Is "the same state" the root, or the root and the release?** The
  spike put this to him as one of "the two that are his alone". The
  design answers it in a table cell (part 6, case 4): two releases "can
  compile one form two ways from one stored rule. That is a fault in
  one of them, found by the conformance cases". His words are "if two
  replicas evaluated same forms from same state they should converge and
  not diverge". If state is the root alone, case 4 is not a fault to
  test for. It is a thing the stored form must prevent, and choice 12
  (a compiled record names its rules) stops being optional.
- **A short name on two attributes.** `dialog.attribute/name` is new
  and holds many values. Two attributes over one identifier are an
  ordinary state today (`attributes_tests.rs`, `declare_scenario`:
  "Declaring two attributes over one identifier lists both"), and a
  peer can put one short name on any two. The design says what several
  rules under one name mean is R14's and says nothing for a claim. What
  `:todo/text` resolves to when the branch gives two answers decides
  what a form compiles to on every replica. At `9cbea4bb` the text adds
  "Where this is thin" for a claim, on what a declaration can say. It
  does not take up two attributes under one name.

## 3. What I checked and found sound

- **The fetch numbers.** Run here; every `DESIGN fetch` line matches
  `design-measurements.txt` (2, 10, 14 and 5 at 400; 3, 18, 134 and 118
  at 4,000; 2 under the word at both).
- **The index by word is one range.** A value-pinned select goes to the
  order by value (`rust/dialog-corpus/src/tree.rs:1610-1622`), and
  `word:<w>` is an entity, so the `takes` facts of all words are one
  run and those of one word are next to each other.
- **An index fact is a hint and never what makes a rule a rule.** The
  reserved prefix is enforced at a local commit and not on a pull (the
  spike, from `tree.rs` and its test), so checking each index fact
  against the body is the right stance, and case 10 is sound.
- **A body cannot smuggle a key this release skips.** Formats 4 and up
  are read strictly: a key the release does not know refuses the body
  (`rust/dialog-query/src/rule/body.rs:472-507`, `read_strictly`). So on one
  release a peer cannot hide a later feature in a current body.
- **The format is read before the rule.** `judge` reads the stamp first
  and answers `Newer` without decoding (`error.rs:318-322`), so a body
  of a later format is never read as something it is not.
- **A body spelled otherwise can be retracted.** A retraction of a rule
  "withdraws every body stored for it, and its indexes"
  (`rule_field_identity_tests.rs`, `two_bodies_scenario`). Case 5 does
  not leave a body nobody can remove.
- **A claim as the engine's declaration tolerates a peer.** A
  declaration with an unknown type, no cardinality, two types, a
  missing part, or on an entity it does not hash to is set aside and
  reported, and the rest reads
  (`rust/dialog-repository/src/repository/branch/attributes_tests.rs`,
  `peer_scenario`, on both providers). The design's choice to keep a
  claim as three to five facts inherits that.
- **Order of arrival.** Facts are a set and the tree is a function of
  them (R26, built). Two rules that type one relation differently are
  settled the same way in either order of pulls (`unlike_tests.rs`).
  Nothing in the design adds an order.
- **Which of several maps prints** is settled in #1185: "the smallest
  valid one is shown" (`design/notation-requirements.md:1859`). Two
  replicas print alike.
- **A compile that cannot reach a word's rules** (`9cbea4bb`). Part 5:
  "A range is read whole or the compile fails", with case 13 of part 6,
  case 41 of part 11 and choice 13 of part 12. It rests on what the
  spike found of the store: a block that cannot be had is an error and
  not an empty range. It covers a word with no rule, which still needs
  the read. He is shown the cost: an offline replica cannot compile a
  word whose rules it has only in part.
- **The bound on a match** (`9cbea4bb`). Part 6: "it has to be the same
  number in every release that reads a format: a bound is part of what
  a format means". That is what the spike took, to confirm. Part 8
  still calls #1466 "Independent for what is stored"; the two sentences
  should be made one.
- **A name moved twice** (`9cbea4bb`, case 14). Two replicas each move
  one name to a different rule; both hold the name on both new rules,
  in either order. Right: a name is a fact with many values and nothing
  reads the order.
- **A flood of index facts** (`9cbea4bb`). Each costs a cold compile
  one read that finds nothing and stops no one. Right as far as it
  goes; it is bounded by what the peer wrote.
- **The quotations.** R1, R2, R3, R39, R40, R66 and R67 read as quoted.
  His words of 2026-12-23 on partial replication, on the index, on the
  tree region, on a separate partition, on versions and on untrusted
  peers are in the record as quoted. One citation is off: "All replicas
  must converge" is cited as "(2026-12-23, R26)". R26 in the index is
  "Layers converge", of 2026-12-13. The words of 2026-12-23 are in the
  record ("Decided, Irakli (2026-12-23)") and are not yet in the index.

## 4. What I did not check

- The labelling, the search and the canonical spelling of part 2.5, and
  whether two rules that differ can share a body. Another reviewer's.
- The source map's content, spans and printing back.
- What a form pattern means against specification 001, and #1464 and
  #1408 beyond their effect on convergence.
- Sizes of bodies, load times and the perf and soak gates. None was run.
- `upgrade_rules` itself (`upgrade.rs`) was not read. What finding 5
  says of it is from the design's own account and from `body.rs`.
- The tests added after `d58f3b30` (`synced`, the generated rules, the
  cost of taking a body apart) were read where a finding touches them
  and not run. The fetch test was run at `d58f3b30`; its file did not
  change.
- The spike's tests were not run. Its measurements are quoted from its
  document and from the record.
- The hint was not run on this branch. That a peer takes it is read
  from `preload.rs`, and that it fetches every body is the spike's
  measurement.
- The second finding's two cases are argued from the code and the
  specification. Neither was run: nothing of format 7 is built.
- The browser. The experiments ran natively, on the volatile and the
  filesystem providers.
