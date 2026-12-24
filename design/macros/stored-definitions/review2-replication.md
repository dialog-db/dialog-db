# Second read of the stored form: replicas, partial replication, hostile data

Read: `design/macros/stored-definitions-design.md` at `1bbf298f`, the head of
`design/stored-definitions` when fetched on 2026-12-24. The first review is `review-replication.md`
beside this file.

**Verdict: holds with named changes.** The new centre answers the eight earlier findings in its
text. Nothing of it is built, so "holds" is of the text. Findings 1 to 3 below are new with the
centre and must change before a release stores a rule about syntax.

## 1. The earlier findings against part 14

| # | part 14 says | in the text? | does it hold |
|---|---|---|---|
| 1 | verdicts are a table; a format fixes four functions | yes: parts 2.4, 6, 7 | In the refusing rows, yes: a release that is not sure refuses. In the rows that go on, three gaps: findings 2, 3 and 4 below |
| 2 | fetch and refusal follow relations read, to a fixpoint | yes: part 5 step 3, part 6 | Yes as text. It widens what one fact can stop (finding 6) |
| 3 | filed under `dialog.syntax/*`; measured again for 7 rules | yes: part 5 | Yes. The five places cited are the ones I read. The measurement is still under `design.` names, with plain selects, of the 876-byte body the lowering writes today and not the 827-byte body proposed. The text says so |
| 4 | any body that satisfies point 2 is the rule | yes: part 6, case 23 | Yes as text. The engine still takes the first value (`rules.rs:168-173`); step 0 lists it |
| 5 | `older` is read through its migration in memory | yes: part 6, part 7 rule 3 | Yes as text |
| 6 | one path, the index | yes: parts 5, 6 | Yes for a body with no index fact. Not for a body with some of its index facts (finding 2) |
| 7 | a name is a keyword, not text | in part | Not shown. See finding 7 |
| 8 | choice 3; two claims under one name in choice 10 | yes | Yes. See part 3 below for how choice 3 is put |

## 2. What the new centre breaks

**1. Displacement retracts stored rules, and stored rules are shared.** *Must change.* Part 4
"Displacement", choice 8, part 13 items 2 and 6. The text: a definition evaluated under a name takes
that name from "every other definition of the same head", and one "left with no name is retracted".
A definition is now two to four stored rules, each with its own name fact, and a stored rule is
named by its content alone, so two definitions can hold one stored rule. Checked: in
`design-vectors.txt` the two fold rules of `app.do/induce` (`rule:5FPeeDuX…`, `rule:CYzqDZR7…`) are
one entity under two different pairs of main rules, and the main rules name them in `needs` (read in
the bytes). A rule whose `needs` no rule derives is `Needs` (`rules/error.rs:96-105`), and part 6's
table refuses the word for it.
- *One replica, no peer.* A rule of `app.do/induce` is stored with no name: folds F, main M. It is
  written again, edited, under `@name :n`: F is the same entity and now holds `:n` as its only name.
  A third evaluation under `:n` changes a fold. F loses its only name and is retracted. M still
  needs F. The word is refused, by three ordinary evaluations.
- *Two replicas.* A gives rule R a second name. B, not holding that fact, evaluates an edit under
  R's first name and retracts R. Merged: R is gone and a name fact points at an entity with no body.
  R67 says a definition goes with its last name; it had one. (Assumed: a fact one side retracts and
  the other leaves alone is gone after a merge.)
- *Two replicas edit one definition.* A keeps F and changes M. B changes F. Merged, A's main rules
  need a fold B retracted. The old centre gave two whole rules and a conflict naming both. This
  gives `needs` on one, with nothing that points at the other edit.
- *What would settle it.* Displace the definition, not each stored rule: the commit retracts a
  stored rule only when no definition left in force, named or not, gives or needs it. State what a
  compile does with a group held in part after a merge, for each way a rule is split. Put to him in
  choice 8 as: is the thing displaced the definition or each stored rule?

**2. The index is checked against the body, never the body against the index.** *Must change.* Part
5 "The index is checked against the body", part 6 point 3 and row 4. A body concludes a list of
facts (`"deduce": […]`; `DeductiveRule::deduce(writes: Vec<Write>, …)`, `deductive.rs:164`). Case: a
body concludes `app.do/writes` and also `syntax.rule/expansion` for forms of `app/y`. A peer files
it under `derives on:app.do/writes` only. A compile with a word whose rules read `app.do/writes`
finds it, and the text does not say the engine then takes only the conclusion it was found by. A
compile of `app/y` forms alone never finds it: a core relation is "found by word, never by derives".
So what `(app/y …)` compiles to turns on what else is in the document, at one root, on one release,
and nothing is reported. What would settle it: a body is in force only when an index fact exists for
every word it takes and every relation of a form it concludes; else it is `misfiled` whole. That is
one read on its own entity. And name "bears out" and "the relations a body reads" as functions a
format fixes, with vectors: they decide what is in force and are not among the four of part 2.4.

**3. A relation of the layout can be found through `derives` on one release and written by the
driver on another.** *Must change.* Part 5 step 3 reads `derives` for a relation "not written by the
driver"; part 2.3 says which relations the driver writes is the release's. Case: release N+1 writes
`syntax.form/shape`. A peer stores a rule that concludes it, with a `derives` fact. On N the driver
does not write it, so the rule is found and in force. On N+1 the driver writes it and `derives` is
not read. One root, the same forms, two compiles, and neither refuses. The `layout` row does not
catch it: nothing tells N that the name is a layout's. `is_reserved` covers `dialog.` only
(`tree.rs:1761-1763`). What would settle it: `syntax.form/*` and `syntax.rule/*` are reserved to
releases. A stored body that concludes in them is `reserved` and set aside on every release. A body
that reads a name there the release does not write is `layout`.

**4. Where "not the envelope" ends is not drawn.** *Should change.* Part 6 row 2 goes on; the rows
for a format the release does not keep refuse. Read, not run: `Stamp` (`body.rs:138-182`) reads a
dag-cbor map with no `format` key as format 0, so `{"x": 1}` is `older` today, where row 2 says
`undecodable`. `format` is a `u64`: a larger or negative number fails the stamp and would go on,
where a release that reads wider says `newer` and refuses. What would settle it: the envelope stated
in bytes (the keys, the type of `format`, extra keys, trailing bytes), and those bodies in the
vectors file with their verdicts.

**5. A claim is found by a name its content does not hold.** *Question for the maintainer.* Part 5
step 4, part 2.7, part 6 "A claim is treated as a rule is". The content holds `the: xyz.chat/say`.
The short name `:chat/say` is a `dialog.meta/name` fact only. So row 4, "does not bear the index
fact out", cannot be applied to a claim: any writer's name fact makes any claim a claim of
`:chat/say`, and a retracted name fact leaves a form checked against nothing. His words have a name
"mostly there to find them in order to print or retract or replace". For a claim it decides a
meaning. What would settle it: the short name is in the content, or choice 10 says a claim's meaning
follows name facts.

**6. One fact can stop more than one word.** *Should change (text).* Part 6 says a peer can "stop
one word". The same part says a rule found through `derives` refuses every word whose rules read the
relation. So one `derives` fact and a `{"format": 999}` body stop every such word, and retracting
one fold rule stops its word through `needs`. An honest newer release does the same to every replica
not yet upgraded.

**7. What a keyword is as a stored value is not said.** *Should change.* Part 4 says a name "sorts
among keywords, beside the other names of its namespace". I did not find that in the code. The
reader makes `:name` the entity `name:` (`dialog-notation/src/phase.rs:373-377`), and the claim
content of part 2.7 shows `{"entity:": "text:"}`. If a name is stored so, each name is a scheme of
its own and sorts among every entity value on the branch, with no region shared between names. I
could not tell what `:hello/world` is as a value. What would settle it: its type and bytes as
stored, and a cold find of several names measured.

Not broken: a partial fetch of a group. The `takes` range is read whole and an unreachable body
refuses, so a replica never compiles with the rules it happens to hold. A group held in part comes
from writes and merges (finding 1; part 13 item 2), not from fetching.

## 3. Choices 3, 4, 8 and 12

- **3.** He can answer it. It leans a little. The cost of refusing is put as a hostile peer's. The
  common case is a team in the middle of an upgrade: one newer replica stores a rule and the word
  stops for everyone else. And "nothing is ever compiled two ways" is true only once findings 2 to 4
  are closed. A third answer is not shown: compile without the rule and write into the compiled
  record which rules it was compiled with, which specification 001 lists as open.
- **4.** He can answer it, and it leans. "Their own" is given no cost. It has one: a second verdict
  function beside `judge`, a second report, a second withdrawal and upgrade path, and one entity
  `rule:<h>` that can sit in both families. The five places stay as they are for a branch with 4,000
  ordinary rules, so the engine work is put off, not avoided. The words quoted fit both answers. His
  words "fixing it in the engine helps us here and everywhere else" are quoted in choice 1 and
  belong here too.
- **8.** Not as put. "Yes: one rule is stored afterwards" is false for a definition of several
  rules, and the choice does not ask what finding 1 asks. The cases of two replicas are in part 4
  and not in the choice.
- **12.** He can answer it, and it does not lean: it says his words prefer the other answer. Two
  things are missing. The 18 requests are for one word; the fixpoint adds reads for each relation
  and each word an expansion gives. And a body stored a second time under its word is a second path
  to a body, which is what the earlier finding 6 was about: say which copy is the rule when they
  differ.

## 4. What I ran, and what I did not verify

Ran, at `1bbf298f` in a separate worktree: `cargo test -p dialog-notation --features
integration-tests --test stored_definitions_design -- --nocapture --test-threads=1`: 19 passed.
`DESIGN synced as compiled` reads 1 body of 876 bytes in 2 requests and sets 2 of 3 index facts
aside, as the text says. Read in the bytes of `design-vectors.txt`: which bodies hold `needs`.

Not verified:
- Findings 1 to 3 are cases reasoned from the text and the code. Displacement, the install, the
  fixpoint and the verdict table are not built, so no test can run them.
- Finding 4 is from reading `Stamp`. No body was written to try it.
- How facts merge when one side retracts and the other does not touch.
- What value `:hello/world` is when stored; no find by name was measured.
- `second_body_tests.rs` was not run again; the engine code it tests is the same at `9cbea4bb` and
  `1bbf298f`.
- Parts 3, 8, 9 and 10 were read only where they touch the above. Choices other than 3, 4, 8 and 12
  were not weighed.
- The fetch at size, the perf and replication gates, wasm, and the workspace-wide lint were not run.
