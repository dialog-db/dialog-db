# What the engine cannot say of a rule about syntax yet

Status: result of the work on `feat/syntax-rules-engine-alone`, second
piece. The port of the core form now runs on the engine alone, in both
orders, and gives what the inversion gives. 37 of 447 compared parts
differ, in 23 listed entries. Keyword pairs are read by an interim that
does not touch the reader or a form's identity; where it differs from the
matcher is measured below, for the maintainer to decide between it and the
reader.

## The decision this serves

A rule about syntax is an ordinary rule: a `deduce` that reads a form by
``(?f :syntax/form `PATTERN)`` and concludes `:syntax/expansion`,
`:syntax/induction*`, `:syntax/deduction*`, `:syntax/claim*`,
`:syntax/error*`, `:syntax/warning*` or a relation of its author's own.
What it means is what the engine gives for it. Matching the form before
the engine is asked (the inversion) is a way to get the same answer
sooner, as a JIT is, and everything has to work without it. Whatever the
engine cannot do is a gap in the engine, to fill as a feature of rules, not
as a special case for syntax.

## The two ways, and the switch

`dialog_notation::syntax_rules::Eval` chooses:

- `Eval::Inverted` (the default): `lower.rs`, the driver as it was.
- `Eval::Engine`: `lower/whole.rs`. A form is kept as facts of its
  entity: the word it applies, the value its tree is, the name of each
  named part, and, read out once where it is kept, the form with its
  keyword pairs as named parts and the parts after the pairs (see
  "Keyword pairs" below). The pattern premise is lowered to the engine's own patterns
  over that value, with `collection/member` and `collection/apart` for the
  members of a set or the entries of a map. The engine builds every template. Nothing is matched and
  no template is filled outside the engine.

`Rules::read_by(text, eval)` and `Rules::of_by(forms, eval)` take the way;
`Rules::read` and `Rules::of` take it from `SYNTAX_EVAL=engine|inverted`.

What is the same in both ways and outside the engine: the loop of rounds
and its bounds, refusing rules that disagree about a form, naming apart a
variable only a template names, and reading the value a rule concluded
back as a tree. Which rule a conclusion came through is said by the engine
(see "A rule is told by its entity").

## The measure

`rust/dialog-notation/tests/syntax_differential.rs` evaluates 193 cases
both ways (447 parts: whether the rules are accepted, and what each form
comes to, with the rules it came through, its warnings or its refusal word
for word). 165 cases are what `tests/syntax_rules_engine.rs` gives the
driver, written down by the driver (`SYNTAX_RECORD`); 28 are written in
the test, the smallest rule and form for each gap below. Forms are compared
by the reference of the value they are kept as.

A difference is listed in the table `GAPS` of that file with its reason.
The test fails where an unlisted part differs and where a listed one no
longer does.

Not in it yet: `tests/fixtures/core-form.clj` and `core-form-keys.clj` as
they are written (they are rules of today's expander, `:syntax/expansion*`
rewrites, which the driver refuses in both ways; their port to rules on
the engine is in, in both orders, with its 14 forms), and the cases of
`inner_forms.rs`, `match_bound.rs` and `rule_relations.rs`, which are
tests of today's expander and are not yet ported.

### The table at the start

121 of 438 parts differ, in 48 entries. Every one but `own/same/sets/0`
is a rule the engine-alone lowering refuses.

| # | reason | entries | cases |
|---|---|---|---|
| 1 | a part written after `... rest` | 17 | the port (both orders: 4 of its 15 rules), `the_keyword_pairs…`, `it_reports_what_the_port_costs`, 4 single rules, `own/rest/part-after`, `own/template/part-after-rest` |
| 2 | several members of one set | 7 | `own/set/two-members-named`, `own/set/all-members-no-rest`, `own/ways/several`, `a_form_matched_in_too_many_ways…`, `a_form_that_costs_too_much…`, 2 single rules |
| 3 | the members a set pattern does not name, read | 3 | `own/set/rest-read`, `own/keys/left-out`, 1 single rule |
| 4 | a pattern each part not named matches | 3 | `own/rest/pattern-each-part`, `own/keys/pairs-after-parts`, 1 single rule |
| 5 | a template written once for each part | 2 | `own/rest/each-part`, `own/template/repeated-part` |
| 6 | a key a form may leave out | 3 | 3 single rules (more than 3 keys; read by a premise; of a form inside) |
| 7 | a gathered set written as parts in order | 1 | `own/set/gathered-as-parts` |
| 8 | one variable taking parts of two kinds | 1 | 1 single rule |
| 9 | a map key that is a variable | 1 | 1 single rule |
| 10 | a quote inside a pattern | 1 | 1 single rule |
| 11 | a repeated variable compares by value | 1 | `own/same/sets/0` |
| 12 | both refuse, in different words | 8 | 7 rules of `what_a_rule_may_not_mean…`, `own/formula/supplied-in-rule` |

The port of the core form is refused whole by the engine alone, because 4
of its 15 rules are (reason 1 is the first each meets; they also need 4 and
5). So none of its 28 form results can be compared yet.


### The table at the end

37 of 447 parts differ, in 23 entries. The test passes with exactly these
listed (`GAPS` in `tests/syntax_differential.rs`). After the first piece
of the work it was 92 of 438, in 37.

| # | reason | entries | state |
|---|---|---|---|
| 1 | a part written after `... rest` | 0 (was 17) | filled |
| 2 | members of one set | 2 (was 7) | filled for up to two named members; more are refused, see below |
| 3 | the members a set pattern does not name, read | 1 (was 3) | filled where they are read as a set, and where every member is taken and written one at a time; left for what named members leave |
| 4 | keyword pairs written after the parts of a call | 1 (was 16) | read by the interim; left: the keys or the values written apart |
| 5 | a pattern, or a template, for each part | 0 (was 5) | filled, a set's members included |
| 6 | a key a form may leave out | 3 | left |
| 7 | a gathered set written as parts in order | 2 | left |
| 8 | one variable taking parts of two kinds | 0 (was 1) | the one case was keyword pairs |
| 9 | a map key that is a variable | 1 | left |
| 10 | a quote inside a pattern | 1 | left |
| 11 | a repeated variable compares by value | 1 | left, for the maintainer |
| 12 | both refuse, in different words | 8 | left |
| 13 | keyword pairs read from where the pattern says | 3 (new cases) | where the interim and the matcher differ, written to show it |

## Gaps filled

Each is a feature of rules in `dialog-query`, with tests there on rules
that have nothing to do with syntax, and no word of syntax, forms or the
notation in the engine.

### A part written after `... rest` (was 1)

- Engine: a list pattern says the last items of a list, with the run
  between: `ListPattern::with_after`, wire key `after`
  (`rust/dialog-query/src/pattern.rs:242`). Commit `8da48f0`.
- Engine tests: `it_takes_the_last_items_of_a_list_and_the_run_between`,
  `it_builds_a_list_that_ends_with_its_last_items`,
  `it_writes_the_last_items_of_a_list_under_after`
  (`dialog-query/src/pattern/tests.rs`), and on a rule
  `a_read_takes_the_last_items_of_a_list`,
  `a_write_builds_a_list_that_ends_with_its_last_items`
  (`dialog-query/src/value_pattern_tests.rs`).
- Notation: `[?first ... ?between ?last]` in any rule, and the engine-alone
  lowering uses it. Commit `629143d`.
- Found on the way, and fixed in `629143d`: a select over several
  relations dropped the items a list pattern wrote after `... ?run`
  (`phase/ask.rs`, `named_pattern` stopped at the run). Before last items
  existed nothing could be written there, so no answer changes.

### A pattern, or a template, for each part (was 4 and 5)

- Engine: the run of a list pattern may be a pattern every item between
  matches, each variable of it bound to the list of what it took, in
  order and with repeats; built the other way, one item for each place of
  the lists its variables hold, which must be the same length:
  `ListPattern::with_each`, wire key `each`
  (`rust/dialog-query/src/pattern.rs:223`, `every` at `:680`, `repeated`
  at `:642`). Commit `1787357`.
- Engine tests: `it_takes_every_item_of_a_run_apart_by_one_pattern`,
  `it_builds_an_item_for_each_place_of_the_lists_a_run_holds`,
  `it_writes_the_pattern_of_a_run_under_each`, and on a rule about order
  lines `a_read_takes_a_part_of_each_item_of_a_list`,
  `a_write_builds_an_item_for_each_place_of_its_lists`.
- Notation: `[... (each PATTERN)]`, tested in `tests/answers.rs`
  (`a_pattern_for_each_item_of_a_list_reads_every_item`). Commit
  `b2b1442`.
- Left inside it: a template for each part that names a variable holding
  one form, or one only the template names, is refused by the
  engine-alone lowering (nothing is repeated beside a list). No case of
  the test needs it.

### Members of one set (was 2 and 3)

- Engine: the formula `collection/apart`, one row for each member of a
  list or set: the member and the collection without it
  (`rust/dialog-query/src/formula/collection.rs:69`). Asked again of what
  is left it gives a second, different member, and what the last one
  leaves is every other member, or is the empty collection where the
  pattern says no `...`. Commit `c1ddec2`.
- Engine tests:
  `it_takes_each_item_out_of_a_list_and_gives_the_others_in_order`,
  `it_takes_each_member_out_of_a_set` (`formula::collection::tests`).
- Notation: a rule may name the formula; the engine-alone lowering takes
  up to two named members of a set by it, and what they leave. Commit
  `faa8815`.
- Left: more than two named members are refused by the lowering
  (`MEMBERS` in `lower/whole.rs`). With the two cases of five named
  members (sets of twelve and of more than thirty) lowered this way, the
  differential test did not finish in ten minutes and was stopped: each member named is
  tried as every member left, and the engine has no limit on what a match
  may cost, where the inversion's matcher has one (`MOST`) and refuses the
  one form. What it takes: a bound on the rows a formula or a rule may
  give for one input, raised as an error naming the rule. An ordinary rule
  meets the same: `collection/apart` five deep over a large list.

### Keyword pairs, as an interim (was 4)

No change to the engine, the reader, the value a form is kept as or its
identity, and none to the inversion.

- What is kept: where the engine-alone way keeps a form, it reads the
  form's keyword pairs out once (`keyed`,
  `rust/dialog-notation/src/syntax_rules/lower/whole.rs`) and keeps two
  more facts of the form's entity:
  - `syntax-form/keyed` (attribute `syntax.form/keyed`): the value of the
    form's word applied to the parts before the pairs, with each pair a
    named part. `(app/do #{…} :name :x (p))` is kept there as
    `(app/do #{…} name: :x)` is. This is the value the form would have if
    the reader kept pairs as named parts, kept beside the form, not in
    place of it.
  - `syntax-form/after-keywords` (attribute `syntax.form/after-keywords`):
    the list of the parts after the pairs.
- The rule for which parts are pairs: from the first part that is a
  keyword, two parts at a time while the first of the two is a keyword
  and a part follows it. A form with no keyword has no pair, all its
  parts before and none after. A form that says a keyword twice, or a
  keyword that names a part it already names, is kept with no pairs read
  out (a record holds a key once).
- An ordinary rule can read them, by key, with nothing of syntax rules in
  it but the relation's name:
  `(?f :syntax-form/keyed {:operand {:terms {:name ?name}}})` finds each
  form that says `:name` and what it says. That is R40's "the effect
  entity will get a `:name` relation" as one record under one relation,
  not one relation for each keyword: see the calls.
- The lowering: `(word B… ... {?key ?value} A…)` in a pattern premise of
  the form a rule reads becomes two rules. One reads the parts before and
  the pairs from `syntax-form/keyed` and `A…` from
  `syntax-form/after-keywords`. The other is for a form with more parts
  before its pairs than the pattern names: the pattern takes no pair,
  and `B… A…` are read from the form's value as before. The two variables
  hold the pairs together, as a record; a template writes them back by
  `... {?key ?value}` in a struct of named parts.
- Tests: the port, both orders, and every case built on it, in the
  differential test; `tests/syntax_keyed.rs` for the measure below.

Where it differs from the matcher, measured (`tests/syntax_keyed.rs`,
which asserts these numbers):

- Over every pattern that says `... {?key ?value}` and every form of its
  word that `tests/syntax_rules_engine.rs` gives the driver, the port
  among them: 13 pairs of a pattern and a form. 9 read the same pairs;
  in 4 the pattern takes no pair and the second rule says so; 0 differ.
- Over the forms of `tests/fixtures/*.clj`: 379 forms, of which 9 have
  keyword pairs under the rule. Counting the calls inside them too: 1,467
  calls, 542 with pairs, and only 9 of the 542 apply a word. The other
  533 are facts, `(?e :name ?n)`: a keyword and its value after a subject.
  No form says a keyword twice.
- The cases where the two read differently, written for it
  (`own/keys/…` in the differential test, reason 13):
  1. A pattern that names a keyword's place in order:
     `(app/named ?x ?y ... {?key ?value})` on `(app/named :a 1 :b 2)`. The
     matcher takes `?x` `:a`, `?y` `1` and the pair `:b 2`. The form's own
     pairs are `:a 1` and `:b 2`, so no rule takes it on the engine alone.
  2. A pattern that names parts after the pairs:
     `(app/later ... {?key ?value} ?x ?y)` on `(app/later :a 1 :b 2)`. The
     matcher leaves the last pair to `?x ?y`. The form has no part after
     its pairs, so no rule takes it.
  3. A keyword twice, `(app/again :a 1 :a 2)`: the inversion refuses the
     form ("says the key a twice"); the engine alone has no rule for it
     and says "nothing says what … is".
  If the reader kept pairs as named parts by the same rule, I would
  expect 1 and 2 to read as the engine alone reads them now and 3 to be
  refused where the form is read; that was not built or run.

What the measure says about the choice: the rule "from the first keyword"
makes a pair of every fact's attribute and value. That is harmless here,
since only the form a rule reads is kept this way and a rule names the
word, but a reader that kept pairs as named parts by this rule would
change every fact, `(?e :name ?n)` to `(?e name: ?n)`. The reader's rule
would have to be narrower (a call that applies a word, or pairs after the
first part), and the matcher's rule is not that either.

### A set's members written one at a time

- `#{... (assert ?fact)}` in a template, where `?fact` took every member
  of a set, `#{... ?fact}`: the pattern reads each member by
  `[... (each [_ ?fact])]` over the set's entries and the template writes
  one for each. The empty set, kept as one blank member, is a rule of its
  own in which `?fact` holds none. No engine change: it is the `each`
  feature above.
- It also takes `(app/list ... ?members)` where `?members` took every
  member of a set (`own/keys/left-out`, which left the table).

## Gaps left

"Ordinary rule" is a rule with nothing of syntax in it that meets the same
gap.

### 4. The keys or the values of keyword pairs, apart (1 entry)

- Smallest: a template that writes `[... ?key]`, the keys alone, in the
  order written (one rule of `what_the_engine_could_not_say_is_said`). The
  interim holds the pairs together as a record, which has no order.
- Also here, with no case in the test: `... {?key ?value}` in a form
  inside the form a rule reads, which is not kept with its pairs read out.
- What it takes: the pairs kept as a list as well, or the reader's
  decision.

### 13. Keyword pairs read from where the pattern says (3 entries)

The three cases under "Keyword pairs, as an interim" above. They are not
to be filled: they are the difference between the form's rule and the
matcher's, for the maintainer.

### 3. What named members of a set leave, written as parts in order (1 entry)

- Smallest: ``(deduce (?f :syntax/expansion `(app/list ... ?others)) (?f :syntax/form `(app/pick #{(first ?m) ... ?others})))``.
  Where every member is taken, `#{... ?others}`, both ways now agree.
- What it takes: reading what `collection/apart` left by
  `[... (each [_ ?member])]`, which is the lowering's work alone; not
  done.

### 7. A gathered set written as parts in order (2 entries)

- Smallest: `(?f :t/member* (distinct ?all))` then `` `(app/list ... ?all) ``.
- What it takes: as 3, the members of a set as a list.
- Ordinary rule: yes.

### 6. A key a form may leave out (3 entries)

- Smallest: ``(?f :syntax/form `(app/opt {:when #{... ?premises} ... ?keys}))`` with `(app/opt {:x 1})`.
  The lowering writes the rule twice for each such key, so it refuses more
  than three, a key of a form inside the form read, and what took the
  members read by another premise.
- Where: a field of a record pattern must be there, `take_apart`
  (`rust/dialog-query/src/pattern.rs:751`); a member may be absent only
  where the variable's type says so (`optional_member`, `pattern.rs:471`).
- What it takes: a field of a record pattern that may be absent, with a
  pattern for it where it is there and what its variables hold where it is
  not.
- Ordinary rule: yes. `(?e :profile/record {:name ?n :nick ?nick})` where
  the nick may be left out is two rules today.

### 9, 10 (1 entry each)

- 9, a map key that is a variable (``{?k ?v}``): `collection/member` over
  the entries binds a key, so this is probably the lowering's refusal
  alone. Not done.
- 10, a quote inside a pattern (`` '?x ``): probably the lowering's refusal
  alone, a quote being an application like another in the value. Not done.

### 11. A repeated variable compares by value (1 entry)

- ``(?f :syntax/form `(app/same ?x ?x))`` with `(app/same #{1 2} #{2 1})`.
  Engine: it fits. Inverted: no rule takes it. Here the inversion differs
  from the meaning; see "for the maintainer".

### 12. Both refuse, in different words (8 entries)

Seven rules that can take no form or fill no template are refused by the
inversion for that reason and by the engine-alone lowering as "not yet
supported"; the eighth quotes the rule each way lowered to. Not done.
Running the inversion's lowering first in engine mode would make the
wording equal, and would also make the engine-alone way refuse whatever
the inversion cannot lower, hiding differences the table is there to
show; I did not try it. What it takes: the checks that a rule can mean nothing, moved out of
`lower.rs` to where both lowerings call them.

## Whether a gap waited on the reader's one node

`feat/syntax-rest-one-node` (`adaee7f`, "`...` and the form after it are
one node wherever they are read") is merged. No gap left waits on it. What
it changes here: `lower/whole.rs`, `compile.rs` and `phase/ask.rs` read
`(... form)` as one part where they read two; the differential test gives
the same 92 parts and 37 entries before and after the merge. `(each
PATTERN)` could now be spelled `... PATTERN` in a value pattern, the node
being one part: not done, see the calls.

## What the engine-alone way costs

`tests/syntax_rules_engine.rs`, `SLICE_COUNTS=1,10,100,1000`, one run of
each way on this machine, medians. Not a gate run; the numbers say the
order of the cost and no more. The inverted way's own numbers moved
between two runs by more than a third at a thousand forms of the port
(206 and 338, least 183), so read nothing finer than a factor from them.

The port of the core form (fifteen rules), microseconds a form:

| forms | today's expander | inversion | engine alone |
|---|---|---|---|
| 1 | 270 to 280 | 854 | 2312 |
| 10 | 167 to 179 | 340 | 1221 |
| 100 | 148 to 181 | 216 | 786 |
| 1000 | 159 to 170 | 206 to 338 | 786 |

Engine alone is 2.3 to 4 times the inversion and about 5 times today's
expander at a thousand forms. Of 786 ms for a thousand forms, the first
round's queries are 229 (inversion 34 to 65) and keeping the forms as
facts 103 (inversion 16 to 29).

The slice (three rules), microseconds a form:

| forms | today's expander | inversion | engine alone |
|---|---|---|---|
| 1 | 180 to 210 | 444 | 1021 |
| 10 | 139 to 143 | 230 | 581 |
| 100 | 131 to 136 | 150 | 547 |
| 1000 | 128 to 141 | 148 | 577 |

Before the keyword pairs were kept the slice was 476 at a thousand forms:
the two more facts of each form cost about 67 ms a thousand forms in
keeping (141 against 74), for every form, with or without pairs.

Reading rules: 3 rules 26.8 ms against 10.1 inverted; 6 rules 55.1 against
19.0; 23 rules 90.5 against 30.6. A later form compiled alone with 23
rules read: 4.3 ms against 1.9.

The inverted way and ordinary reads: this piece changed nothing on the
path of either. The perf gate and the replication gate were not run.

## What moved in the inversion

Nothing. No form the inversion took comes to anything else, and no rule it
took or refused changed. `lower.rs` reads a run with the parts after it
(`Run::after`) and refuses them where it did before.

## Suspected, and what was found

Gap numbers in this table are those of the table at the start.

Each was run both ways (the cases named are in `OWN` of the differential
test).

| suspected | found |
|---|---|
| a part written after a rest | gap 1 |
| a rest in a set | `#{?m ... ?others}` works both ways where `?others` is not read (`own/set/one-member-and-rest`); read, gap 3 |
| keyword pairs after positional parts | `(app/call ?first ... ?rest)` on `(app/call 1 2 :k 3)` gives `(app/list 1 2 :k 3)` both ways (`own/keys/after-positional`). The port's `... {?key ?value} ... ?premise` is gaps 1 and 4 |
| a pattern that fits several ways | where each way concludes an expansion, both ways refuse the form with the same words, "is given 2 expansions by the rule" (`own/ways/expansion-of-each`). Today's expander took the first way. Where each way is a fact, gap 2 hides it for now |
| sets compared by value or structure under a repeated variable | gap 11 |
| a template that builds a value with a repeated part | gap 5 |
| a variable a template introduces | the same both ways, `?mid-9ef0b74c78e2` (`own/template/fresh-variable`): the engine builds a node that says the variable is the expansion's own, and the driver names it apart in both ways. The naming is outside the engine in both |
| `unless` of a form pattern | the same both ways (`own/unless/form-pattern`); sharing a variable with the rule is refused by both lowerings with the same words (`own/unless/form-pattern-shares-variable`). Not a difference, still a limit: see below |
| `unless` of a relation a gathering rule concludes | refused by both lowerings with the same words (`own/unless/gathered-relation`), by the survey of every rule in `lower.rs`. Not a difference, still a limit |
| a fold's result answering in `memory:` | both lowerings write `:in :session` on every read of a rule that gathers, and read what a gathering rule concludes with a layer variable; with that, `own/fold/gathered-read-again` gives `(app/counted 2)` both ways. The workaround is in both lowerings. Not a difference, still a limit |
| a relation holding one value concluded by two rules | both ways give `(app/is "b")` for rules concluding `"a"` and `"b"` (`own/one/two-rules-one-value`): one is elected and nothing is said. See "for the maintainer" |
| the supplied formulas refused inside a rule | refused both ways by `TypeError::SuppliedInRule` (`rust/dialog-query/src/rule/analyzer.rs:631`), reason 12 |
| the driver asking in memory on no branch | both ways: `Rules::stored` holds the forms in an `Ephemeral` and `Rules::asked` lays the lowered rules over the query (`syntax_rules/engine.rs`). No stored rule of a branch is read. Not a difference, still a limit |

## Limits both ways share

These do not show in the table, because both lowerings refuse or work
around them alike. They are engine gaps all the same, and are listed so
that the table reaching zero is not read as "nothing left":

- `unless` of a form pattern that shares a variable with the rule;
- `unless`, a fold, or taking apart, of a relation a gathering rule concludes;
- every read of a gathering rule told `:in :session`;
- a supplied formula in a rule;
- rules and forms in memory on no branch.

## A rule is told by its entity

Third piece, branch `feat/syntax-rule-told-by-entity` (issue #1481, item 1;
the maintainer's decision of 2026-12-24: a name is "outside identity", "we
should have used canonical rule entity to identify them and if two rules
have same entity then they are the same").

### What it means here

A rule about syntax compiles to ordinary rules. What tells it from another
is the entity of those (`DeductiveRule::this`, the reference of the
canonical spelling: variables renamed, premises sorted). Its name is not in
what it concludes, nor is anything else of the rule: on the engine alone a
rule concludes the value, and in the inversion what fills its template and
the template's key. So one rule under two names, under no name, with other
variable names or its premises in another order is one entity, and one
rule; `Rules::told` gives the entity of each rule as written.

Two rules of one entity that both conclude about a form are no conflict:
it is one rule met twice. Rules of different entities that disagree are
refused as before, each named `` `name#segment` ``, the segment the first
six characters of the entity's base58, or `relation#segment` where the
rule has no name. Both ways refuse the same forms in the same words
(`tests/syntax_differential.rs`, seven `told/` cases, and
`tests/syntax_rule_told.rs`, six tests run both ways).

### Where the driver learns the rule: both ways, measured

A conclusion no longer says its rule, so the driver has to learn it from
the evaluation. Two ways were tried on the port of the core form (fifteen
rules) and the slice (three), first as a switch in one binary
(`7671f406`), then each as built:

- (i) the driver asks each rule that concludes a relation by itself: one
  query a rule a round, the other rules of the relation left out of its
  layer. Nothing in the engine changes.
- (ii) the engine says which rule a row came through: one query a
  relation, as before, with the rule bound beside the row.

Instructions, `valgrind --tool=callgrind`, the whole of
`it_reports_what_the_port_costs` or `it_reports_what_the_slice_costs` at
the count given (rule reading and the expander's runs included; the same in
each column). As built: the base is `5ce43ba6` with the trial's switch off,
(i) is `421991b9`, (ii) is `ec41ce41`.

| | base | (i) each rule by itself | (ii) the engine says |
|---|---|---|---|
| port, 10 forms, inversion | 613,265,235 | 644,391,804 (+5.1%) | 600,883,991 (-2.0%) |
| port, 10 forms, engine alone | 2,507,627,408 | 3,424,878,554 (+36.6%) | 2,449,481,152 (-2.3%) |
| port, 100 forms, inversion | 2,534,323,122 | 2,550,975,706 (+0.7%) | 2,510,614,415 (-0.9%) |
| port, 100 forms, engine alone | 8,702,070,672 | 9,583,845,819 (+10.1%) | 8,603,747,136 (-1.1%) |
| slice, 10 forms, inversion | 692,955,550 | 688,623,389 (-0.6%) | 691,238,419 (-0.2%) |
| slice, 10 forms, engine alone | 1,837,545,461 | 1,824,067,156 (-0.7%) | 1,826,622,562 (-0.6%) |

The trial in one binary gave the same picture: inversion 613,148,034,
651,175,100 (+6.2%), 614,516,947 (+0.2%); engine alone 2,507,885,708,
3,471,642,831 (+38.4%), 2,509,090,952 (+0.05%).

Time, as built, the method of "What the engine-alone way costs":
`SLICE_COUNTS=10,100,1000`, three repetitions of each binary interleaved,
medians. Today's expander, which no column changes, moved between 107 and
190 microseconds a form across these runs, so read nothing finer than a
third from a single cell.

The port, the first round's queries, milliseconds:

| forms | way | base | (i) | (ii) |
|---|---|---|---|---|
| 10 | inversion | 0.78 | 1.89 | 0.63 |
| 100 | inversion | 3.87 | 4.21 | 3.31 |
| 1000 | inversion | 37.4 | 34.1 | 31.8 |
| 10 | engine alone | 3.94 | 13.86 | 3.06 |
| 100 | engine alone | 21.5 | 32.9 | 21.5 |
| 1000 | engine alone | 220 | 255 | 215 |

The port, the whole driver, microseconds a form (at a thousand forms,
milliseconds a thousand forms):

| forms | way | base | (i) | (ii) |
|---|---|---|---|---|
| 10 | inversion | 315 | 442 | 243 |
| 100 | inversion | 197 | 163 | 164 |
| 1000 | inversion | 199 | 179 | 171 |
| 10 | engine alone | 1148 | 1953 | 927 |
| 100 | engine alone | 698 | 841 | 730 |
| 1000 | engine alone | 844 | 825 | 702 |

The slice is the same in all three within the noise (its three rules each
conclude another relation, so (i) asks as many queries as the base).

What the numbers say: (i) adds a cost a round for each rule that concludes
a relation another rule concludes, about 0.07 ms a rule with the inversion
and 0.7 ms on the engine alone, whatever the number of forms; it is the
whole of the difference at ten forms and is lost in the noise at a
thousand. (ii) adds nothing the instruction counts show. As built it is 1
to 2% under the base; why was not isolated (the built driver lays the
rules of a round over one layer for every relation's query where the base
laid them once a relation, and reads its rows from a query of one premise
and not a concept's; either may be it).

Built on (ii): it is cheaper wherever the two differ, and it is the
maintainer's stated preference ("fixing it in the engine helps us here and
everywhere else"). (i) is `421991b9`, pushed, and works without the engine
change.

### The engine feature: a read asks `by`

`dialog-query`, for any attribute read, with no case for syntax
(`CHANGELOG.md`, "A read asks which rule a deduced fact came through";
tests `deduced_by_tests.rs`, and `read_by_tests.rs` in
`dialog-repository` over a branch on both providers):

- `AttributeQuery::with_by`, the wire key `where.by`, and in the notation
  `:by` in a fact, `(_ claim/many {:the :rel :of ?e :is ?v :by ?rule})`,
  beside `:deduced`.
- A variable is bound to the entity of the rule that deduced each fact, as
  the rule was installed: a rule of several writes and a rule that folds
  are told by the rule written, not by the head each write is split into,
  and a rule rewritten to read within a layer by the rule it was made
  from. An entity reads that rule's facts.
- A read that asks reads deduced facts alone, a fact once for each rule
  that deduces it, and a relation of one value elects within each rule.
- It is part of a rule's identity. A `by` variable nothing else reads is
  kept in the canonical spelling (unlike one in `deduced`), because asking
  changes what is read.
- A candidate carries its rule as a place in a table of the read, a
  number where it held a flag, and a read that does not ask builds no
  table.

The driver's query of a relation is one attribute premise that names its
layer by a variable and asks `by`; the entity bound is looked up among the
compiled rules.

### Found, and left

- **A relation on a cycle of rules refuses a read that asks `by`, at
  evaluation.** It refuses one asking `deduced`, a layer or a cause the
  same way, and `by` joins the list. A rule holding such a read is
  accepted at the check and fails when it is evaluated (in the notation: an
  `induce` reading `:by ?r` of a relation two `deduce`s derive from each
  other is accepted, and the commit that wakes it fails, "Commit-time
  induction failed … is derived on a cycle of rules"). That is accepted
  and does not run. It is the limit `read_deduced_tests::
  it_refuses_to_ask_whether_a_fact_on_a_cycle_was_deduced` pins "as it
  stands"; a rule about syntax cannot meet it through the driver, whose
  query already named its layer by a variable.
- **A constant `deduced` on a read whose value is a pattern is not in its
  rule's identity** (on the base, not of this piece). Three rules alike but
  for `deduced` left out, `true` and `false` on a read of
  `{"match": {"map": …}}` have one entity,
  `rule:4i6w1qCQ…`, and stored bodies of 264, 287 and 287 bytes: a pattern
  read lists `deduced` among its parameters only when it is a variable
  (`proposition/shaped.rs`, `Read::parameters`), and its reference is taken
  from its parameters (`rule/reference.rs`, `shaped_reference`). So one of
  the three stored under that entity stands for the others. A constant
  layer is told apart. `by` is put into the reference where it is a
  constant; `deduced` was left, since the fix changes the entity of rules a
  replica may hold, which is the maintainer's call.
- **A write that says `:deduced`** in the notation is accepted and what it
  says is dropped. A write that says `:by` is refused
  (`Error::Refused`); `:deduced` was left as it is.

### What was run in this piece, and what was not

On `a11a0769`, each command alone, `CARGO_INCREMENTAL=0` (the one commit
of code after it is the trim described under the table, and what was run
again on it is said there):

| command | result |
|---|---|
| `cargo test -p dialog-query --no-fail-fast` | lib 1491 passed, 3 ignored; the other targets 45, 13, 1, 1, 5, 22, 8 |
| `cargo test -p dialog-repository --no-fail-fast` | lib 1864 passed; 7; doctests 24 |
| `cargo test -p dialog-notation`, lib, doctests and its 128 test targets in batches of 16 (they do not fit on this machine's disk at once) | 1550 passed, 1 failed: `syntax_identity::it_names_and_encodes_every_fixture_form_as_recorded`, the recorded entity of a fixture's form, which fails on the base (see below) |
| `SYNTAX_EVAL=engine`, `--test syntax_rule_told --test syntax_differential --test core_form --test syntax_keyed --test syntax_rules_engine` (on `ec41ce41`) | 6, 1, 5, 2 passed; `syntax_rules_engine` 49 passed, 3 failed, the three of the base (see below) |
| `cargo clippy -p dialog-query -p dialog-notation -p dialog-repository --all-targets --all-features -- -D warnings` | clean |
| `cargo clippy --all --all-targets --all-features -- -D warnings` (on `b2209301`) | clean |
| `cargo fmt --all --check` | clean |

The Perf gate, run here as CI runs it and writing under `target/` only
(`perf sweep --out-dir target/perf-current`, then `perf compare
perf/baseline target/perf-current`): **no regressions**, 44 scenarios,
every counter unchanged. Two allocator counts of `subscribe-levels` read
as improvements past the allowance (`free.calls` 3238 to 3205,
`realloc.calls` 285 to 266); the base reads the same against the
checked-in baseline, so that is the baseline's age and not this change.
No baseline was touched.

Against a sweep of the base (`5ce43ba6`) on the same machine (`perf
compare --base`): 868 rows, none past tolerance. Instructions outside the
allocator moved between -0.30% (`query-join`) and +0.14%
(`concept-optional`). How much two sweeps of one commit differ here was
not measured, so the rises were taken as real, and three places
where a read that does not ask did work for the slot were removed (an
absent binding made for every optional row, a table of rules built for
every relation read, a read's extent rebuilt when told again that it does
not ask). After that, against the base:

| scenario | base | `a11a0769` | trimmed |
|---|--:|--:|--:|
| `concept-optional` | 132,369,435 | +0.141% | +0.048% |
| `query-member` | 86,411,373 | +0.123% | +0.056% |
| `rule-ranked` | 36,603,729 | +0.122% | +0.046% |
| `commit-derived` | 58,654,282 | +0.101% | +0.064% |
| `subscribe-fold` | 2,753,931 | +0.081% | +0.016% |
| `rule-recursive` | 437,415,075 | +0.079% | +0.097% |
| `subscribe-recursive` | 407,374,056 | +0.073% | +0.055% |
| `rule-session` | 36,465,908 | +0.028% | +0.019% |
| `number-point` | 18,588,584 | +0.032% | +0.033% |

What is left, a twentieth of a percent, is a candidate carrying four bytes
where it carried one flag, and the branches that ask whether the read
asks; it was not taken further apart. After the trim the engine's suite,
the tests of the slot in the three crates and the driver's tests were run
again and pass; the whole sweep was not repeated, only these nine
scenarios.

A read that asks under `unless` was tested after that
(`it_excludes_what_a_rule_deduced_under_unless`): naming a rule it
excludes the entities that rule deduced a fact of and nothing a write
stored; a variable no other premise binds is refused as the premises are
planned (`TypeError::RequiredBindings`), as any variable under `unless`
is, so "no fact of any rule" is said with `deduced: true`.

Not verified:

- No test ran on wasm. The three crates' tests compile for it (`cargo
  check --target wasm32-unknown-unknown -p dialog-query -p dialog-notation
  -p dialog-repository --tests`), and the new tests carry the wasm
  configure line, but none ran in a browser; the filesystem scenarios are
  native only, as their models are.
- The cross-target integration job was not run.
- The replication gate was not run. Nothing under `perf/baseline`,
  `soak/baseline`, `rust/dialog-perf`, `rust/dialog-soak` or the workflow
  was touched.
- No older release was run against a rule that asks `by`; that it sets
  such a rule aside follows from its strict reading of a stored body
  (`rule::strict_tests`), not from a run.
- A `by` read of a keyed collection's entries has no test. One by a text
  key is a read of the entry's relation and reads as any other; one by a
  variable key is a read whose relation is a variable, a scan, which
  reads written facts and so answers nothing where it asks. Whether that
  should be refused where the read is made is the maintainer's (a
  `deduced` read there was not looked at either).
- The times above are three repetitions on a machine whose unchanged
  expander moved by half between runs; the instruction counts are what to
  read.

### Calls taken in this piece, to confirm

Each with the alternative in brackets.

1. Built on (ii), the engine says the rule [(i), which needs no engine
   change and costs a query a rule a round].
2. The engine feature is a slot of the attribute read, `by`, beside `in`
   and `deduced` [a term of a concept read; or a second relation the
   engine derives beside each deduced one].
3. A read that asks reads deduced facts alone [answer a written fact with
   the rule absent, which makes `by` optional in every row and every rule
   that reads it say what absent means].
4. A fact two rules deduce is answered once for each, and a relation of one
   value elects within each rule [one row, the rule that wins the
   election, which hides the conflict the driver has to refuse].
5. A rule is told by the rule as installed: a split head and a fold by the
   rule written, a rule rewritten within a layer by its source [by the
   head that produced the row, which is an entity no one installed].
6. A `by` variable nothing else reads is kept in the canonical spelling
   [spelled as a blank, as a variable in `deduced` is, which would make a
   rule that asks one entity with a rule that does not though they read
   different facts].
7. `where.by` and the new public fields are marked breaking
   (`feat(query)!`, `feat(notation)!`): an older release refuses the key
   and sets such a rule aside [not breaking, since nothing stored changes].
8. The notation spells it `:by` in the primitive fact form, as `:deduced`
   is spelled [no spelling in the notation yet, and the driver alone uses
   the engine's API].
9. A write that says `:by` is refused; one that says `:deduced` is left
   accepted and ignored, as it was [refuse both; or ignore both].
10. What tells a rule about syntax: the entities of the ordinary rules the
    engine-alone lowering compiles it to, the helpers the notation makes
    for a fold left out; its own entity where it is one rule, a `rule:` of
    the reference of the sorted list where it is several [one entity for
    each compiled rule, which makes a rule with two variants conflict with
    itself].
11. The inversion's rules are told by the engine-alone identity, compiled
    the first time a rule has to be named (an unnamed rule gone through, or
    a conflict); a rule the engine-alone lowering refuses is told by what
    the inversion compiles it to, which depends on how it is spelled [an
    identity for each way; or compile both eagerly, about three times the
    cost of reading rules].
12. In the inversion a rule still concludes what fills its template with
    the template's key, without the name [the value alone, which the
    inversion cannot give while the driver fills templates].
13. `through`, and the paths of a cycle or an endless expansion, keep the
    bare name of a named rule (the least name where one rule has several)
    and say `relation#segment` for an unnamed one; only a conflict says
    `name#segment` [the segment everywhere].
14. The segment is the first six characters of the entity's base58; an
    unnamed rule is said by the least relation it concludes [eight
    characters; every relation it concludes].
15. A rule refused while it compiles, with no name, is called "the rule
    that concludes :relation" [by its place in the text].
16. A round is settled first by the rules as compiled, and regrouped by
    entity only where that refuses [always by entity, which compiles the
    engine-alone rules on every read of the inversion].
17. No `CHANGELOG.md` entry for the driver's part: `syntax_rules` has none
    on this branch (call 18 below). The engine slot and its spelling have
    one.

## What was run, and what was not

On the head of the second piece, each alone, `CARGO_INCREMENTAL=0`:

| command | result |
|---|---|
| `cargo test -p dialog-notation --lib` | 183 passed |
| `--test syntax_rules_engine` | 52 passed |
| `SYNTAX_EVAL=engine … --test syntax_rules_engine` | 49 passed, 3 failed (was 45 and 7): `a_form_matched_in_too_many_ways_is_refused_alone`, `a_form_that_costs_too_much_to_match_is_refused_alone` (no bound on cost, gap 2) and `what_the_engine_could_not_say_is_said` (the gaps left) |
| `--test core_form` | 5 passed |
| `--test inner_forms` | 18 passed |
| `--test match_bound` | 30 passed |
| `--test rule_relations` | 13 passed |
| `--test phases` | 36 passed |
| `--test notation` | 92 passed, 1 ignored |
| `--test answers` | 4 passed |
| `--test syntax_differential` | 1 passed: 193 cases, 447 parts, 37 differ, 23 listed |
| `--test syntax_keyed` | 2 passed |
| `cargo clippy -p dialog-notation --all-targets --all-features -- -D warnings` | clean |
| `cargo fmt --all --check` | clean |

On the merged tree before the second piece (`c6bc1c4`), which changed
nothing outside `dialog-notation` since: `cargo test -p dialog-query` lib
1484 passed, 3 ignored, the other targets 45, 13, 1, 1, 5, 22, 8;
`cargo test -p dialog-repository --lib` 1862 passed; clippy on the three
crates clean.

Not verified:

- The perf gate and the replication gate were not run, and nothing under
  `rust/dialog-perf`, `rust/dialog-baseline`, `rust/dialog-soak` or the
  baselines was touched.
- `--test syntax_identity` fails, 1 of 2 (the recorded identities of the
  fixture's forms; it failed before this work and the merged reader moves
  more by its own design). Not rerun in the second piece, which does not
  touch a form's value.
- `dialog-query` and `dialog-repository` were not rerun in the second
  piece; no file of theirs changed in it.
- The wasm targets and `dialog-corpus` were not built or run.
- `deduced_writes_tests::it_answers_a_fold_asked_again_as_it_did`
  (`dialog-query`, lib) failed once in one full run and passed in six
  later ones. It is known on the base and is being found elsewhere
  (issue #1421); not chased here.
- The cases of `inner_forms.rs`, `match_bound.rs` and `rule_relations.rs`
  and the fixtures `core-form.clj` and `core-form-keys.clj` as written are
  not in the differential test: they are tests and rules of today's
  expander, not ported. Their forms are counted by `tests/syntax_keyed.rs`.
- The costs are one run each.
- What a reader that kept pairs as named parts would do with the three
  cases of reason 13 was not built or run.

## For the maintainer

1. **Keyword pairs: the interim, or the reader.** The port runs on the
   engine alone with the interim: pairs read out once where a form is
   kept, as two more facts, the form's value and identity untouched. What
   it leaves different from the matcher is three written cases and none
   among the tests' own (see "Keyword pairs, as an interim"). What the
   choice turns on:
   - The interim keeps the meaning of a pair with the form's facts, and
     only for the form a rule reads; a form inside it has none. The
     reader would give every call its pairs, at the price of every such
     call's identity.
   - "From the first keyword" makes a pair of every fact's attribute and
     value (533 of the 542 calls with pairs in the fixtures). A reader's
     rule has to be narrower than the one the interim uses, and it is not
     the matcher's either, which starts where the pattern says.
   - A pattern that names a keyword in order, or parts after the pairs,
     reads differently under any rule that belongs to the form and not to
     the pattern. No rule in the repository is written so; the decision
     is whether such a pattern is meant to work.
   - The interim costs two facts for each form kept, about 67 ms a
     thousand forms here, whether or not the form has pairs.
2. **Nothing limits what a match may cost on the engine.** The inversion
   refuses one form that fits in too many ways; the engine runs. I capped
   the lowering at two named members of a set so that what is accepted
   runs; the general answer is a bound in the engine.
3. **Two rules, one value.** A relation claimed to hold one value,
   concluded `"a"` by one rule and `"b"` by another about the same form,
   answers `"b"` and says nothing, in both ways. An ordinary rule set
   meets it too. Not changed.
4. **A repeated variable over sets.** The engine compares by value, which
   is the meaning by the decision; the matcher compares the trees as
   written. Changing the inversion means changing the notation's matcher,
   which today's expander shares. Not changed; one listed entry.
5. **The empty set is kept as a set of one blank member**, which is what
   stops a pattern for each member from reading a set as a list (3, 7).

## Calls taken, to confirm

1. The engine-alone lowering is the lowering of
   `feat/syntax-rules-on-engine` (`cfb2d99`) brought forward as
   `lower/whole.rs`, beside `lower.rs` [one lowering with a switch inside].
2. The cases of the differential test are written down by the driver under
   `SYNTAX_RECORD`, a hook in `src/syntax_rules/record.rs`, and kept as a
   fixture [each case written out in the test, and no hook in `src`].
3. Forms are compared by the reference of their value [by text].
4. A case whose rules one way refuses is listed once, by the case's name
   [each of its parts].
5. "A run stands after the items and nowhere else"
   (`design/patterns/design-pattern-meaning.md`) is extended: a list
   pattern says its last items, and its run is a variable or a pattern for
   each item [keep the sentence and lower a part after a rest some other
   way; I found none that is not a special case].
6. The spelling `[... (each PATTERN)]` [`[... PATTERN]`, which before the
   merge read as a view's spread of rows where the pattern is a map, and
   after it is one node and may be free to mean this].
7. The wire keys `after` and `each` are marked breaking (`feat(query)!`):
   an older release cannot decode a rule that uses them and sets it aside
   [not breaking, since nothing stored changes].
8. A variable inside `(each …)` is typed as a list and each item is
   matched untyped; an `(each …)` that names no variable makes the pattern
   one no row builds, so it is a test and never a constant [type the
   items].
9. `collection/apart` gives a list of two, the member and the rest, as its
   one value [two outputs, `is` and `without`; a formula has one value
   wherever the notation reads one, so the pair kept the notation's side
   unchanged].
10. More than two named members of a set are refused by the engine-alone
    lowering [accept them and let a large set run long].
11. The refusal wording (12) is left different [run the inversion's
    lowering first in engine mode; see 12 above for what that hides].
12. `feat/syntax-rest-one-node` is merged into this branch at `adaee7f`
    by an ordinary merge commit.
13. The pairs of a form are kept as one record under one relation,
    `syntax-form/keyed`, in the shape of the form with named parts [one
    relation for each keyword, `(?f :name ?value)`, which is R40's wording
    read literally; that needs an attribute named by whatever keyword a
    form says, and a claim for it, which nothing declares].
14. A form that says a keyword twice is kept with no pairs read out
    [keep the last, or the first; or refuse the form where it is kept, as
    the inversion's template does when it writes them].
15. The two more facts are kept for every form the engine-alone way
    keeps [only for forms of a word some pattern reads pairs of, which
    would save the keeping for the others].
16. A set whose every member a variable takes is read as a list of
    members only where a template writes them one at a time; elsewhere it
    is read as the value keeps it, as before [always as a list, which is
    two rules for every such pattern].
17. Reason 13's three cases are listed as differences and left [make the
    engine-alone way read pairs from where each pattern says, by keeping
    a form's pairs once for each place a run of them could start; that
    models the matcher in the facts and is not what a form says of
    itself].
18. No `CHANGELOG.md` entry for this piece: nothing a user of the crates
    can observe outside `SYNTAX_EVAL=engine` changed [an entry].
