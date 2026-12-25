# Review: a rule told by its entity, and the set pattern

2026-12-25. An independent review of `feat/syntax-rule-told-by-entity` at
`509e9b20` (base `a7bad9f5`, the merge base with
`feat/notation-integration`) and `feat/set-pattern-partition` at
`30bc2079`, twelve commits on it. Checked against the guide for 0.6
(`docs/guide-0.6`), the brief (`001-brief.md`), the record of decisions
(`design-clauses.md`) and specification 003.

Each finding says **ran** (I ran it, the probe is described) or **read**
(from the code only). The probes were scratch tests, not committed; the
inputs are given so that each can be written again in a few lines.

Depth, said plainly: the second branch was read whole on the engine side
(`pattern/set.rs`, `constraint/partition.rs`) and on the notation side
(`pattern/parts.rs`, the matcher's `among`, the lowering's set case). Of
the first branch I read its six own commits' effect on what is listed
below and its write-up; I did not review the 900 changed lines of
`syntax_rules/engine.rs` (`421991b9`) line by line, nor the earlier
commits of the stack under it.

## 1. Findings, most severe first

### F1. Two open map parts written alike are accepted, and the order they are written in decides (ran)

`rust/dialog-query/src/pattern/set.rs:647-650`. Two map patterns that are
`Level` are let through when some part of the pattern is "the map of the
entries of both". The search for that part does not leave out the two
parts themselves. For `{:a ?x ...}` and `{:a ?y ...}` the map of both is
`{:a _ ...}`, which is what each of the two is, so the pair is accepted.
Their keys in `SetPattern::order` are then equal, `min_by` keeps the
first written, and the first written run takes every member.

- Engine, over a pool of 186 patterns: `SetPattern::new([run(P), run(Q)])`
  and `[run(Q), run(P)]` were both accepted with different part order for
  10 pairs, all of this kind (`{k1: ?x, ..._}` / `{k1: ?y, ..._}`, and
  with a second key).
- Notation, an ordinary rule over
  `(order:1 :order/effects #{{:a 1 :b 2} {:a 3}})`:
  `#{... {:a ?a ...} ... {:a ?b ...}}` gives `{:first [3 1] :second []}`;
  with the two runs exchanged, `{:first [] :second [3 1]}`.

This breaks three decisions at once: two parts of equal specificity are
refused; the result does not depend on written order; one pattern is one
entity in every order (the stored order, and so the reference, differs).
A rule about syntax does not reach it, since `parts.rs` wraps each part
and `overlap` then never applies (see F7).

### F2. The two ways of evaluating disagree on the order of what a run took, and the inversion follows the order a set was written in (ran)

`rust/dialog-notation/src/pattern.rs:507` ranks the members only under
`Order::Ranked`; the inversion (`syntax_rules/engine.rs:1071`) and today's
expander (`phase/expand.rs:1084`) match with `Order::Written`. The engine
alone reads the set as its value keeps it.

- Rule ``(?f :syntax/form `(app/part #{... (assert ?a)}))`` concluding
  `` `(app/parted [... ?a]) ``, form `(app/part #{(assert 3) (assert 1)})`:
  inversion `(app/parted [3 1])`, engine alone `(app/parted [1 3])`.
- Two runs, `#{... (assert ?a) ... (retract ?r)}` over
  `#{(retract 9) (assert 3) (assert 1) (retract 2)}`: `[3 1] [9 2]` against
  `[1 3] [2 9]`.
- `#{(first ?m) ... ?rest}` into `[... ?rest]` over `#{3 (first 0) 1}`:
  `[3 1]` against `[1 3]`.

So the inversion is not "exactly what the engine alone gives" (brief,
part 4), and under it one set, written two ways, compiles to two
expansions. `a_set_pattern_takes_a_form_the_same_in_every_order_of_its_parts`
(`tests/syntax_rule_told.rs:413`) does not see it: its form lists the two
`assert`s already in the order the value keeps. The third probe is not
new with this branch (a run of a variable had it on the base); the first
two are, since a run of a pattern into a list is what this branch adds.

### F3. The order a set keeps its members in is part of what a rule means (ran)

Call 4: a run of a pattern binds each variable to a list "in the set's
own order" (`set.rs:811-813`, `Pattern::every` at
`dialog-query/src/pattern.rs:729`). A rule can then read the first:

```clj
(deduce (?o :order/x ?first)
  (?o :order/effects #{... ["assert" ?a]})
  (?a = [?first ... _]))
```

over `#{["assert" 2] ["assert" 1]}` this gives `1`. That is
`#{?first ... ?rest}` by another spelling. He refused that pattern
because "We either make such destructure deterministic across replicas or
we don't allow such pattern", and the record then says "no order of a set
is part of what a set pattern means". The order here is by the bytes of
the members' values: the same on every replica of one release, not pinned
across releases. The changelog entry of this branch says both "No order of
the set … is part of what it means" and "in the set's own order", four
bullets apart. Question C2 below.

### F4. Which entity a rule has depends on the `Debug` text of a value (read)

`set.rs:683-694`: parts that have no order between them are put in order
by `unnamed(pattern).to_string()`. `Display for Pattern` writes a constant
with `{value:?}` (`dialog-query/src/pattern.rs:1027`), and `Value` derives
`Debug` (`dialog-corpus/src/model/value.rs:99`), so the order is by text
such as `String("assert")` and `UnsignedInt(1)`. That order is what
`pattern_reference` hashes (`rule/reference.rs:387-407`), what the body
stores under `set` and `runs`, and what the engine-alone lowering chains
its partitions in. Renaming a variant of `Value`, or changing how a
composite prints for debugging, moves the entity of every rule that holds
a set pattern, and two releases name one rule twice.

What would mend it: the order among parts no member can fit both of has
no meaning, so the reference can be taken over the parts as a set (their
references sorted by their own bytes), and the matching order derived when
the pattern is made.

### F5. A rule that concludes a set drops a row without a word where two members are the same, and cannot conclude `#{?a ?b}` (ran)

Call 23. `dialog-query/src/pattern.rs:535-541`: a built set is taken apart
again by its own pattern, and no value is built where that fails.

- `(deduce (?o :order/x #{"pinned" ?t}) (?o :order/tag ?t))` with
  `order:7` tagged `"pinned"` and `order:8` tagged `"other"`: only
  `(order:8 :order/x #{"other" "pinned"})`. The same rule concluding the
  list `["pinned" ?t]` gives both rows. An author expects `#{"pinned"}`.
- `(deduce (?o :order/x #{?a ?b}) …)` is refused as "two parts alike",
  though nothing is parted by a conclusion. The message writes the names
  as `??a` and `??b`.

Reading a conclusion as a pattern is the cause of both. Question C7.

### F6. A variable written twice inside a run is gathered twice by the notation's matcher (ran)

`rust/dialog-notation/src/pattern.rs:303-307, 361-375`: `names()` is
`Syntax::variables`, which lists a variable once for each place it
stands, and `gather` pushes into its column once for each. Rule
`#{... (?k ?k) ... (?p ?q)}` concluding `(app/parted [... ?k] [... ?p])`
over `#{(a a) (a b) (b b)}`: inversion `(app/parted [a a b b] [a])`,
engine alone `(app/parted [a b] [a])`. The code is from the stack under
these branches; the decision that a variable written twice is the more
specific part makes such a run something an author now writes.

### F7. The way out the refusal recommends is itself refused in a rule about syntax (ran)

The message of `EqualSpecificity` says "of two maps that each take other
entries, write the map of the entries of both as a part of its own".
``#{... {:a ?x ... _} ... {:b ?y ... _} ... {:a ?p :b ?q ... _}}`` in a
rule about syntax is refused with that same message, under both ways.
`parts.rs:169` wraps every part as `["part", …]`, and `overlap`
(`set.rs:913`) only reads two bare maps. In an ordinary rule the way out
works (the member `{:a 1 :b 2}` went to the third part).

### F8. A variable shared by a part written alone and a run is accepted in an ordinary rule and matches nothing (ran)

`#{["assert" ?a] ... ["retract" ?a]}`: the part binds `?a` to a value,
the run to a list, so no set fits. A rule about syntax is refused for it
with a clear message ("a variable is one thing wherever it stands"); an
ordinary rule is accepted and answers nothing. `Pattern::set` accepts it
too (engine probe). Accepted and never runs: refuse it where the pattern
is made. Two runs that share a variable are accepted both ways and fit
only where the two lists are equal, which is the same slip less loudly.

### F9. The two ways accept different rules (ran)

Beside call 21: `(assert {:the ?t})` beside `(assert ?x)` as parts
(inversion expands, engine alone refuses the rule); a run's variable
written where one form stands (inversion fills it, engine alone refuses);
`[?a ... ?r]` inside a run (engine alone expands, inversion refuses the
rule); `{:effect #{... (assert ?a)} ... ?keys}` (inversion expands,
engine alone refuses "not yet supported"). Each is a rule whose meaning
today depends on the switch. The brief allows the inversion only as what
gives exactly what the engine gives.

### F10. Tests that do not assert what they are named for

- `a_set_pattern_takes_a_form_the_same_in_every_order_of_its_parts`: see
  F2. It varies the order of the pattern's parts only; "takes a form the
  same" is not checked for the order of the form's members.
- The differential fixture (call 22) was recorded again from the driver
  under test by a script that is not in the repository. A case in it
  asserts that the two ways agree with what the driver did on the day of
  recording, not that either is right, and nobody can record it again.
- The builder reports two failing tests and leaves them:
  `syntax_identity::it_names_and_encodes_every_fixture_form_as_recorded`
  (fails on the base too) and, with `SYNTAX_EVAL=engine`,
  `what_the_engine_could_not_say_is_said`. I did not rerun them. A branch
  with known red tests cannot be told from one with new ones.
- `it_sets_aside_a_peers_rule_whose_set_pattern_parts_nothing_…` is sound
  (written as a peer's bytes, on both providers, unrelated reads and a
  later commit checked). Its name says "parts nothing"; what it stores is
  two parts alike.

### F11. Three rules, one entity: a constant `deduced` on a pattern read (read, the builder's own finding)

`engine-gaps.md`, "Found, and left", on the first branch: rules alike but
for `deduced` left out, `true` or `false` on a read whose value is a
pattern have one entity and three bodies. It was left as the maintainer's
call. It is a defect of identity that two replicas can disagree by, and
it should not ride along unlisted.

### F12. Cases kept for a spelling nobody has, and old spellings in the tests

- `compile.rs` keeps `EACH` only to refuse `[... (each PATTERN)]` with a
  hint (call 16). No release had it; it also takes `each` away as the
  word of an author's own form after `...`. Remove.
- The tests and fixtures of both branches write rules about syntax as the
  short `(deduce HEAD premise…)` with `:name`. "Remove short deduce" and
  `@name` are decided (12-24). The rules under test are spelled in what
  is going away.
- The changelog's compatibility bullet argues from "the format is not
  raised" (see section 3).

### F13. Smaller things (read)

- `SetPattern::map_terms` (`set.rs:748`) keeps parts "as they stand" when
  they no longer make a pattern. I found no caller that replaces a
  variable by anything but a variable, so it should not happen; a pattern
  that skipped its own check should not be made silently if it does.
- The order of parts is memoised per thread and looked up by hashing
  every member of the pattern at every match (`parts.rs:61-107`). It is
  correct. It is work at every match that a compiled rule would hold once.
- A name as "a fact beside a definition" is not built on either branch:
  the driver keeps names in memory for its messages. Nothing wrong, but
  the first branch's title claims only the half that is built.

## 2. What depends on `:by`, and on "format stays 6"

Listed for the session that removes them; nothing here was changed.

`:by` (decided against, 12-25: a separate relation,
`:syntax/origin*`):

- Engine: `AttributeQuery::with_by`/`by` in `attribute/query/all.rs`
  (340-351, 656, 1023, 1063), `dynamic.rs` (252-267, 500, 1024),
  `only.rs` (739-748), `optional.rs:96`; the wire key `where.by` in
  `proposition/attribute.rs` (15, 174, 189, 479, 490) and
  `proposition/shaped.rs` (147, 162, 231); the slot in
  `proposition/slots.rs` (124, 143); renaming in
  `rule/deductive/rename.rs` (130, 147); identity in
  `rule/reference.rs` (204, 318) and `rule/canonical.rs` (339, 591); the
  rule table of a read in `concept/query.rs`; the tests
  `deduced_by_tests.rs` and, in `dialog-repository`, `read_by_tests.rs`.
- Notation: `:by` in a primitive fact (`primitive.rs:126, 368, 475`,
  `phase/primitive.rs`, `phase/compile.rs`, `phase/engine.rs`,
  `compile.rs:3424-3427`); `tests/engine_rules.rs`, `tests/round_trip.rs`.
- The driver: its one query a relation asks `by` and looks the entity up
  (`syntax_rules/engine.rs:350-380, 1225`). This is the only consumer.
  How a conflict names its two rules rests on it.
- Two changelog sections of the first branch, and `engine-gaps.md`, "The
  engine feature: a read asks `by`".
- Not to be confused with it: `:by` of `collection/partition`, the
  pattern, and `by` of `math/quotient`. They stay.

"The body format stays 6" (call 7, overtaken: the stored body in 0.6 is
the canonical value in the primitive forms):

- The serde spelling of a set pattern, `{"match": {"set": […], "runs":
  […]}}` (`dialog-query/src/pattern.rs`, `SET`, `RUNS`, `Pattern::parted`)
  and of the partition, `{"assert": "collection/partition", "where": …}`
  (`constraint/partition.rs:40-69`), with their tests
  (`it_writes_its_parts_under_set_and_runs`,
  `it_is_written_with_its_pattern_under_by`).
- The reference's own keys, `set:` and `runs` (`rule/reference.rs`).
- The stored key `each` for `... PATTERN`.
- The changelog's migration bullet, and `engine-gaps.md` call 7.
- The peer test, which edits a format 6 body by hand.
- The canonical spelling of a set pattern in the primitive forms is not
  written anywhere: the guide's grammar has `record`, `list` and `tuple`
  with `... term`, and no set of patterns and no `... PATTERN`.

## 3. The builder's 25 calls

(a) follows from a decision; (b) an implementation choice, with my
judgment; (c) the maintainer's to decide, written as questions below.

| # | Call | Sort | Note |
|---|---|---|---|
| 1 | the name `collection/partition` | c | C1 |
| 2 | a constraint with a pattern known at compile | b | Sound. His example gives the pattern as written; a pattern is no value in the engine. |
| 3 | `match` holds every member that fits | a | "you just get multiple sets from the one source set" |
| 4 | a run of a pattern binds lists aligned by member, in the set's order | c | C2, F3 |
| 5 | fit decided by how the parts are written | c | Bound values not read: sound, and needed for one meaning in any order of premises. Types not read: C3 |
| 6 | variables of `by` are its own | b | Sound; it is what makes two spellings one rule. |
| 7 | format stays 6 | a | Decided against, 12-25. Section 2. |
| 8 | refused only where one member can fit both | a | "or we reject spelling where two patterns have equal specificity", and the record's summary "that can fit one member". F1 is a hole in it. |
| 9 | `CannotTell`; a plain variable always least specific | b | Sound: refusing what cannot be shown is the safe side, and a variable fits every member. |
| 10 | a map entry under a variable may be absent | c | C4 |
| 11 | a key whose pattern is one run matches a form without the key | c | C5 |
| 12 | a rule reading a member of such a run concludes nothing | b | Sound given 11: there is no member to read. |
| 13 | "not empty" is `(?run collection/member _)` | c | C6 |
| 14 | `:effect/part` is closed | b | Follows "Stay closed". An unknown effect then gets "nothing says what … is", which names no member; the error is the weak part. |
| 15 | the driver's port keeps three rules | b | Sound as a fixture; it is where the cost of section 4 comes from. |
| 16 | `(each PATTERN)` refused with a message | b | Not sound to keep: F12. |
| 17 | in a tuple `...` before a record is the each-item pattern | c | C8 |
| 18 | `match`/`rest` count as fixed by `of` | b | Sound: both are functions of `of` and a constant pattern. |
| 19 | `Error::SetPattern` | b | Sound; a variant is what a test can match on. |
| 20 | `match_bound.rs` recalibrated | b | Not verified. Constants measured from the code they then bound are brittle; I did not rerun or audit the 31 tests. |
| 21 | a part holding a set or a map refused on the engine alone | b | A gap, not an end state: F9. "Where the engine cannot run a rule, the engine is fixed." |
| 22 | the differential fixture re-recorded | b | Not sound as done: F10. Commit the script, or write the cases by hand. |
| 23 | a rule that concludes a set with a variable builds it | c | C7, F5 |
| 24 | part order memoised per thread | b | Sound and deterministic; F13 on where it belongs. |
| 25 | the inversion's cost reported, not recovered | a | Against "a cost is recovered, not approved". Section 4. |

### The questions for the maintainer

**C1. The word and its keys.** You wrote
``({:source #{…} :by `(assert _)} set/partition {:match ?member :rest ?rest})``.
Built: `({:of ?effects :by ["assert" _]} collection/partition {:match ?kept :rest ?left})`,
over a list as well as a set. Outcomes: keep `collection/partition` with
`:of` (beside `collection/member`, which takes `:of`), or your
`set/partition` with `:source`, sets only. Recommendation: keep the
built name and `:of`; one word for both collections is less to learn.

**C2. What a run of a pattern binds.** `#{... (assert ?a) ... (?op ?x)}`
over `#{(retract 2) (assert 3) (assert 1)}`. Built: `?a` is the list
`[1 3]`, in the order the set keeps its members, so `(?a = [?first ... _])`
reads a first member (F3). Other outcome: `?a` is the set `#{1 3}`, and
variables of one run are no longer aligned (`?op` and `?x` lose which
went with which). A third: lists, but a rule may only read them in ways
that do not see order (`collection/member`, a template's `... ?a` into a
set), refused otherwise where it is defined. Recommendation: the third if
it can be checked simply, else sets; the built behaviour reopens what
"not allowed after all" closed.

**C3. A type written in a part.** `#{... (text ?t) ... (integer ?n)}`.
Built: refused as two parts alike, since a part's type is not read.
Other outcome: a type written in the pattern counts as written, so the
two are apart and each run holds the members of its type. Recommendation:
count it. It is written in the pattern itself, so it brings in nothing
from other premises, and "a type comes from the rule itself".

**C4. A key under a variable.** `#{... {:a ?x} ... {:b ?y}}`. Built:
refused, because `{:a ?x}` also fits a map with no `:a`, so both fit
`{}`. Other outcome: a key written in a map pattern has to be there (a
key that may be absent gets a spelling of its own), and the two are
apart. Recommendation: required. The rule behind the refusal, "a part of
variables matches a key left out", is in no decision I could find and
will surprise an author here.

**C5. A key left out, and a set of runs.** `{:effect #{... (assert ?a)}}`
fits a form with no `:effect`; `{:effect #{... (assert ?a) ... (retract ?r)}}`
does not, though both fit `:effect #{}` (ran). Outcomes: every set of
runs alone fits a key left out; or none does. Recommendation: whichever
C4 gives, applied to both. One run and two runs must not differ.

**C6. Saying a run is not empty.** Built:
`(?assert collection/member _)` among the premises, which binds nothing.
Other outcomes: a word of its own, or a pattern spelling for "at least
one". Recommendation: a pattern spelling if you will have one, since the
premise is what costs the inversion (section 4) and reads as a formula
that gives nothing; otherwise the built premise is acceptable.

**C7. A set in a conclusion.** `(deduce (?o :s/tags #{"pinned" ?t}) …)`.
Built: the conclusion is read as a set pattern, so `#{?a ?b}` is refused
and `?t = "pinned"` concludes nothing, silently (F5). Other outcome: in a
conclusion `#{…}` is the set of what its members are, `#{"pinned"}`
there, and no part is checked against another. Recommendation: the other
outcome; nothing is parted where a set is built.

**C8. `...` before a map in a tuple.** `[... {:sku ?skus}]` is now the
pattern each item matches; `[... {?key ROW}]` and `[... #{ROW}]` stay the
view's spread of rows, so a list of sets has no spelling. Outcomes: keep
the split by what the map looks like, or give the view's spread a mark of
its own. Recommendation: a mark of its own; one spelling meaning two
things by the shape of what follows is the kind of rule nobody remembers.

## 4. The inversion's slowdown

Measured here, one machine, the test profile, `SLICE_COUNTS=1000`,
`it_reports_what_the_port_costs` and `…_slice_costs`, medians of three,
milliseconds a thousand forms. "Skip" is this branch with one scratch
change: a match all of whose ways bound the run `?facts` to no member is
not kept. Base and branch were each built once; the skip runs and the
branch runs alternated twice in one binary.

| | base `509e9b20` | branch | branch, skip |
|---|---|---|---|
| port, driver whole | 192 | 258-263 | 228-230 |
| port, first round, values and entities | 18.1 | 24.0 | 23.1-23.5 |
| port, first round, storing | 8.9 | 13.3-13.6 | 9.0-9.2 |
| port, first round, queries | 37.7 | 52.3-53.4 | 51.2-51.4 |
| slice, driver whole | 161 | 201-209 | 195-199 |
| slice, values and entities | 27.0 | 39.7-41.1 | 38.5-39.5 |
| slice, queries | 76.0 | 101.7-110.0 | 99.5-100.7 |

The slowdown is confirmed: 35% on the port, about 27% on the slice.

The stated cause is confirmed in part and refuted as the whole. A run
that holds no member does make each rule fit every `app/do`, and leaving
those matches out takes back all of the storing stage and about 31 of
the 68 milliseconds on the port. It takes back almost nothing of the
first round's queries (+39%) or of building values (+33%), and almost
nothing on the slice, whose forms hold the members their rules ask for.

The rest is in matches that do hold members. Before, the pattern named
one member and the inversion kept one small fact for each way. Now it
keeps the run as one list value and the lowered rule takes the list
apart again by `collection/member` in the engine, for every form. That is
my reading of the two stages that did not move; I did not isolate it.

What would recover it:

1. Leave out a match where a premise reads a member of a run that took
   none (the builder's proposal). Measured: 12% of the port's whole.
2. Let the inversion answer `(?run collection/member ?x)` itself: it
   holds the members already, so it can keep one fact a member, as it did
   a way, and the engine reads facts in place of taking a list apart.
   This is the larger half and is not measured.
3. Hold the order of a set pattern's parts with the compiled rule, not
   in a table looked up by hashing the pattern at every match (F13).

## 5. What I ran

One cargo command at a time, `CARGO_INCREMENTAL=0`.

- `cargo test -p dialog-query --lib zz_review`: three scratch tests in
  `pattern/`. Over 186 patterns and 181 values: for every pair,
  `specificity` one way is the other way turned (0 failures); no pair
  called `Apart` had a value of the pool that fits both (0 of 21,204);
  the order of two runs given both ways (F1); a variable shared by a part
  and a run; the order of a run's list.
- `cargo test -p dialog-notation --test syntax_rule_told --test set_pattern zz_review`,
  twice: 26 rules about syntax each under both ways, and 10 ordinary
  rules through `check` and `apply` (F1, F2, F3, F5 to F9, C3, C5).
- `cargo test -p dialog-notation --test syntax_rules_engine it_reports_what_the`
  with `SLICE_COUNTS=1000`: five times on the branch (three plain, two
  with the skip), once on `509e9b20`.

Not run: the suites of either branch as a whole (`dialog-query`,
`dialog-notation`, `dialog-repository`); the two tests the builder
reports failing; `SYNTAX_EVAL=engine` over `syntax_rules_engine`;
`match_bound`; `syntax_differential`; clippy; any wasm target; the perf
and replication gates. The numbers of section 4 are from one build each
on a shared machine. F4, F11, F12 and F13 are from reading.

The probes were removed; the working tree of the branches is untouched.
