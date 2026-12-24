# Second read of the stored form: fidelity to what the maintainer decided

Read: `design/macros/stored-definitions-design.md` at `e362962f`. I read
it at `1bbf298f` (parts 1, 3, 4, 8, 12, 13, 14 and the head; the rest by
search), then the one commit after it as a difference. The record:
`design/macros/design-clauses.md` at `c6f960a1`, every entry dated
2026-12-24, cited as "record" with its line. Line numbers of the design
are at `e362962f`, which this branch holds. Its tests passed at
`1bbf298f` (`stored_definitions_design`, 17; my five experiments); the
commit after changes the document only.

## Verdict

Holds with named changes. The centre now follows his words: R66 in
full, the whole JIT sentence, and what is stored is ordinary rules.
What remains is in part 12: two choices lean or hold two questions, and
two questions that are his are not choices.

## Findings, in order of weight

**1. Choice 1 leans** (line 2098). The "Compiled" answer lists
"printing the rule back needs the source map" and leaves out two costs
the document names elsewhere. (a) The rule as written is stored too, as
`written` in the map; part 3 (line 927) says this "stores more of the
source than his words of 2026-12-04 allow" ("we would not store source
but rather store source mapping info"). The map is also no longer only
for showing: the faster match may use `written`, and a change of layout
carries a rule over "only by compiling it again from `written`" (line
956). So the answer on offer is "compiled, and the authored rule beside
it". (b) One authored rule compiled by two releases is two sets of
entities (part 13, item 6, line 2452), which sits against his words of
the same day: "if two rules have same entity then they are the same".
*Settles it:* both in the Compiled bullet, with the 2026-12-04 sentence
among "He said".

**2. An entity for the form is decided for him inside choice 11** (line
2304). Part 3 (line 888): "the map is on the definition as written",
`form:<…>`, with `dialog.source/gives` to each record. Record, line
959, on where a relation on a form lands: "On each definition"; "Not
chosen: a stored entity for the form with each definition pointing at
it". The design says so itself, and now gives the bytes of both ways,
in the last lines of a choice whose question is whether the map is
synced. A yes to that question takes the `form:` entity with it. It is
not among the thirteen readings. *Settles it:* a choice of its own.
Say there what `form:<h>` hashes once a form carries `@key value`: with
the pair, a rename is a new entity; without it, two forms share one.

**3. The names of the relations of syntax are no longer a choice, and
every stored body holds them.** The first version asked him (its choice
11). This one stores `syntax.rule/expansion`, `syntax.form/operator`
and `syntax.form/value` (line 404 on) and calls them "a contract
between a stored rule and every later release" (line 447). Line 1867:
they "are not under `dialog.` and so are not reserved". He decided
"Starred" of `dialog.syntax/expansion` (2026-12-22), which the design
quotes while storing another name. R39 reserves `dialog.`.
*Settles it:* the choice restored, before a release stores a body.

**4. Choice 2 holds two questions, and its case is not his** (line
2125). It asks of "a relation or a word" in one line. His "we inline
everything" was of references to definitions; his "Ideally yes, but I
might be able to compromise" (reading 9) was of a word expanded again.
He may answer the two differently. The case is a claim that changes
from one value to many; his was "someone may delete one of those and
rule becomes broken". The proposed answer is described as "what the
specification states and what runs", the other as "none is built". His
words are quoted in full and fairly. *Settles it:* 2a for a relation,
2b for a word; the case of a claim revoked, under each answer.

**5. Choice 4 lacks his words that bear on it, and relies on a reading
that is not listed** (line 2177). Proposed: rules about syntax under
`dialog.syntax/*`, "Only a compile evaluates them … no query of data
does", with a storage list of their own. The record, 2026-12-23: "I
also think syntax rules should be regular rules not something made to
look like them" (line 325); "those needed storing and syncing also
which we get out of the box if syntax rules are just rules" (line 371).
Neither is in the document. Whether a rule the engine's own readers
never see is "just rules", stored and synced "out of the box", is a
reading. *Settles it:* both sentences in choice 4, and a fourteenth
reading.

**6. Three things are stated as his decisions that the record marks
otherwise.** (a) The head and point 3: "so a stored rule about syntax
no longer holds its name in what it concludes"; "he decided". Record,
line 982: "What he did not decide: where the entity comes from when
conclusions are compared." Reading 11 admits it. (b) Point 7 puts
`dialog.meta/name` under "(decided by him, 2026-12-24)"; the record has
it as his "I'm thinking perhaps", carried and "to confirm" (reading 13
admits it). (c) Part 8 (line 1546) lists as open "whether `:name` in a
core form is from now on written `@name`"; the record's entry "Outside
identity" (line 970) has "the core form's `:name` field goes".
*Settles it:* page one says "read from his words" for (a) and (b); (c)
follows the record or asks him.

**7. Choice 10 says "He said: nothing decided" and leaves out his
sentence on claims** (line 2290). "I don't think we should try and
shape claims into attributes or rules into something else" (record,
line 706). It supports the proposal and is nowhere in this version;
reading 2 quotes only the second half. *Settles it:* quote it.

**8. Part 4 still says "No rule about syntax takes part"** (line 1047),
of the facts a form's `@key value` gives. Since his "allow reading
them" (record, line 987), which part 8 now carries, a rule may read
them and so change what the form compiles to. *Settles it:* one
sentence there: none writes them; one may read them.

Resolved at `e362962f`, found at `1bbf298f`: choice 5 and part 8 showed
as open what he decided after `bca8e968`. They now carry "Take as
spelled", "Without each", `collection/apart` not taken with his
question as choice 5, and "allow reading them". The text also corrects
itself: no stored body holds `collection/apart`.

## Part 14 against the document, my findings

| # | done as said | faithful to the record |
|---|---|---|
| 1 | yes: choice 2, part 2.6, page one | yes; see finding 4 |
| 2 | yes: `claim:<hash>`, point 8, choice 10 | yes; see finding 7 |
| 3 | yes: page one and choice 1, verbatim | yes |
| 4 | yes: part 4, choice 8, the edit and the two-replica case | yes; the proposal is his words of 2026-12-05 |
| 5 | yes: `"cardinality": "many"` (line 404), case 12 | yes; the relation's name is finding 3 |
| 6 | yes: whole sentence in choice 1; reading 4 | yes |
| 7 | yes: choices 3 and 6; the column is gone | yes; one choice was lost, finding 3 |
| 8 | yes | yes, at `e362962f` |
| 9 | yes: R26 (line 1304); "his plan" (reading 2); reading 8; choice 12 | yes |
| 10 | yes: readings 6 and 7; `<name>#<hash segment>` (line 1176); choice 1 | yes |
| 11 | yes | each of the twelve can be answered alone |

## The twelve choices

Not decided by him, and rightly open: 1, 2, 3, 4, 5, 6, 7, 9, 10, 11,
12. Choice 8 he inclined to on 2026-12-05 with "pushback if it doesn't
makes sense to you"; it says so. Lean: 1 and 2 (findings 1 and 4).
Order: sound. Open and shown as decided: finding 6 (a) and (b). Decided
on 2026-12-24 and still shown as open: finding 6 (c) only. Missing:
findings 2 and 3.

## The thirteen readings

None is stronger than his words bear once read as a reading: each says
what he said it of. 10 is a departure and says so; it belongs in choice
1 as well (finding 1). 12 stretches "On each definition" from two
definitions an author meant to the one to four rules a compile gives;
it is listed and fair. Missing from the list: the `form:` entity
(finding 2) and "regular rules" filed apart (finding 5).

## What I did not verify

- Parts 2, 5, 6, 7, 9, 10 and 11 were searched and not read through.
- The sizes, times and fetch counts. I ran the two test files and read
  none of their new output.
- The text added at `e362962f` on the layout, on the stored key `each`
  and on set patterns: read once, not checked against the code it cites.
- The other three reviewers' rows of part 14.
- Entries of the record dated before 2026-12-24 beyond those my first
  review cites.
- What a claim's content holds for a record, a list of choices and a
  keyed collection (part 2.7, case 38), beyond that its test passes.
