# Second read of the stored form: fidelity to what the maintainer decided

Read: `design/macros/stored-definitions-design.md` at `1bbf298f` (parts
1, 3, 4, 8, 12, 13, 14 and the head; the rest by search). The record:
`design/macros/design-clauses.md` at `c6f960a1`, every entry dated
2026-12-24, cited as "record" with its line. This branch holds that text
of the design. Its tests pass on it (`stored_definitions_design`, 17;
my five experiments).

## Verdict

Holds with named changes. The centre now follows his words: R66 in
full, the whole JIT sentence, and what is stored is ordinary rules.
What remains is in part 12: one choice is stale against the record, three lean or fold two
questions into one, and two questions that are his are not there.

## Findings, in order of weight

**1. Choice 5 and part 8 show as open what he has since decided, and a
formula he did not take is in stored bodies.** Choice 5 (line 2037):
"He said: nothing found in the record". Part 8 (line 1499): "Still
open … whether a rule about syntax can read it as a fact about the
form". Part 4 (line 1005): "No rule about syntax takes part". The
record after `bca8e968`:
- line 994, "Take as spelled": a list pattern naming its last items is
  a feature of rules (stored key `after`).
- line 1008, "Without each": a pattern for each item is a feature,
  written with no word; "the engine's side does not" change.
- line 1014, `collection/apart` "not taken", and his question: "Would
  making element order in set deterministic provide a better solution
  here e.g. order could be by the element hash and taking apart would
  be more like taking apart a list".
- line 987: "I would say allow reading them and if they read they
  become almost like decorators in other languages, however if exposing
  that is a lot of work I'm ok with leaving it out or deferring".

Part 8 says "a set of two members compiles to `collection/member` and
`collection/apart`". So the one of the three he did not take is what a
rule with a set pattern is stored as. If his set-order way is taken,
such a rule compiles to other bodies and other entities, and point 2's
"Stored rules stay as they are" leaves both in force. Settles it: write
choice 5 again as the one question still open (do a set pattern's plain
variables take members in the set's own order), refuse storing a body
that holds `collection/apart` until he answers, and say in parts 2.3
and 4 that a rule may read a form's `@key value` as a fact, with his
leave to defer.

**2. Choice 1 leans.** The "Compiled" answer lists "printing the rule
back needs the source map" and leaves out two costs the document names
elsewhere. (a) The rule as written is stored too, as `written` in the
map; part 3 says this "stores more of the source than his words of
2026-12-04 allow" ("we would not store source but rather store source
mapping info"). The map is also no longer only for showing: the faster
match may use `written`, and a change of layout migrates a rule "only
by compiling it again from `written`" (line 914). So the answer on
offer is "compiled, and the authored rule beside it". (b) One authored
rule compiled by two releases is two sets of entities (part 13, item
6), which sits against his words of the same day: "if two rules have
same entity then they are the same". Settles it: both in the Compiled
bullet, with the 2026-12-04 sentence among "He said".

**3. An entity for the form is decided for him inside choice 11.** Part
3 (line 846): "the map is on the definition as written … `form:<…>`",
with `dialog.source/gives` to each record. Record, line 959, on where a
relation on a form lands: "On each definition"; "Not chosen: a stored
entity for the form with each definition pointing at it". The design
says so itself, in the last sentences of choice 11, whose question is
whether the map is synced. A yes to that question takes the `form:`
entity with it. It is not among the thirteen readings. Settles it: a
choice of its own (a `form:` entity, or one map fact on each
definition), with the bytes of each for rule (b). Say also what
`form:<h>` hashes once a form carries `@key value`: with the pair, a
rename is a new entity; without, two forms share one.

**4. The names of the relations of syntax are no longer a choice, and
every stored body holds them.** The first version asked him (its choice
11). This one stores `syntax.rule/expansion`, `syntax.form/operator`
and `syntax.form/value` (part 2.3, line 398 on) and calls them "a
contract between a stored rule and every later release". Line 1714:
they "are not under `dialog.` and so are not reserved". He decided
"Starred" of `dialog.syntax/expansion` (2026-12-22), which the design
quotes while storing another name. R39 reserves `dialog.`; the earlier
topic's direction was that everything stored is under it. Settles it:
the choice restored, before a release stores a body.

**5. Choice 2 holds two questions and its case is not his.** It asks of
"a relation or a word" in one line. His "we inline everything" was of
references to definitions; his "Ideally yes, but I might be able to
compromise" (reading 9) was of a word expanded again. He may answer the
two differently. The case is a claim that changes from one value to
many; his was "someone may delete one of those and rule becomes
broken". The proposed answer is described as "what the specification
states and what runs", the other as "none is built". His words are
quoted in full and fairly. Settles it: 2a for a relation, 2b for a
word; the case of a claim revoked, under each answer.

**6. Choice 4 lacks his words that bear on it, and relies on a reading
that is not listed.** Proposed: rules about syntax under
`dialog.syntax/*`, "Only a compile evaluates them … no query of data
does", with a storage list of their own. The record, 2026-12-23: "I
also think syntax rules should be regular rules not something made to
look like them" (line 325); "those needed storing and syncing also
which we get out of the box if syntax rules are just rules" (line 371).
Neither is in the document. Whether a rule the engine's own readers
never see is "just rules", stored and synced "out of the box", is a
reading. Settles it: both sentences in choice 4, and a fourteenth
reading.

**7. Three things are stated as his decisions that the record marks
otherwise.** (a) The head and point 3: "so a stored rule about syntax
no longer holds its name in what it concludes"; "he decided". The
record, line 982: "What he did not decide: where the entity comes from
when conclusions are compared." Reading 11 admits it. (b) Point 7 puts
`dialog.meta/name` under "(decided by him, 2026-12-24)"; the record has
it as his "I'm thinking perhaps", carried and "to confirm" (reading 13
admits it). (c) Part 8 lists as open "whether `:name` in a core form is
from now on written `@name`"; the record's entry "Outside identity"
(line 970) has "the core form's `:name` field goes". Settles it: page
one says "read from his words" for (a) and (b); (c) follows the record
or asks him.

**8. Choice 10 says "He said: nothing decided" and leaves out his
sentence on claims.** "I don't think we should try and shape claims
into attributes or rules into something else" (2026-12-23, record line
706). It supports the proposal, and it is nowhere in this version;
reading 2 quotes only the second half. Settles it: quote it.

## Part 14 against the document, my findings

| # | done as said | faithful to the record |
|---|---|---|
| 1 | yes: choice 2, part 2.6, page one | yes; see finding 5 |
| 2 | yes: `claim:<hash>`, point 8, choice 10 | yes; see finding 8 |
| 3 | yes: page one and choice 1, verbatim | yes |
| 4 | yes: part 4, choice 8, with the edit and the two-replica case | yes; the proposal is his words of 2026-12-05 |
| 5 | yes: `"cardinality": "many"` (line 398), case 12 | yes; the relation's name is finding 4 |
| 6 | yes: whole sentence in choice 1; reading 4 | yes |
| 7 | yes: choices 3 and 6; the column is gone; the head says nothing is built before he reads | yes; one choice was lost, finding 4 |
| 8 | yes, to `bca8e968` | overtaken again, finding 1 |
| 9 | yes: R26 corrected (line 1262); "his plan" (reading 2); reading 8; choice 12 | yes |
| 10 | yes: readings 6 and 7; part 4 (`<name>#<hash segment>`, line 1134); choice 1 | yes |
| 11 | yes | 1 to 4 and 6 to 12 can be answered alone; 5 is stale |

## The twelve choices

Not decided by him, and rightly put as open: 1, 2, 3, 4, 6, 7, 9, 10,
11, 12. Choice 8 he inclined to on 2026-12-05 with "pushback if it
doesn't makes sense to you"; it says so. Choice 5 is decided in two of
its three parts (finding 1). Lean: 1 and 2 (findings 2 and 5). Order:
sound. Shown as decided and not: finding 7. Missing: findings 3 and 4.

## The thirteen readings

None is stronger than his words bear once it is read as a reading:
each says what he said it of. 10 is a departure and says so; it
belongs in choice 1 as well (finding 2). 12 stretches "On each
definition" from two definitions an author meant to the one to four
rules a compile gives; it is listed and fair. Missing from the list:
the `form:` entity (finding 3) and "regular rules" filed apart
(finding 6).

## What I did not verify

- Parts 2, 5, 6, 7, 9, 10 and 11 were searched and not read through.
- The sizes, times and fetch counts. I ran the two test files and read
  none of their new output.
- That a stored body of (b) or (c) holds `collection/apart`: taken from
  part 8's own sentence. A search of `design-vectors.txt` for the name
  found nothing, and I did not decode a body.
- The other three reviewers' rows of part 14.
- Entries of the record dated before 2026-12-24 beyond those my first
  review cites.
- What a claim's content holds for a record, a list of choices and a
  keyed collection (part 2.7, case 38), beyond that its test passes.
