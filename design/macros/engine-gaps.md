# What the engine cannot say of a rule about syntax yet

This is the record of the work as it went. Since rules are stored as their
definitions (#1630), a rule's entity is `deduce:1:…` where the text says `rule:…`,
and `collection-partition` is no word an author can write: a pattern over a set
or a map says it.

## Where it stands (2026-12-26)

**The engine evaluates every rule about syntax.** `Eval::Engine` is the
default. The inversion, `Eval::Inverted`, is a way to the same answers sooner
that does not give the same answers yet, so nothing chooses it but a test or
`SYNTAX_EVAL=inverted`. The maintainer, 2026-12-25: "We can do a slow version
then optimize, but two expanders aren't the route", and a faster way "should be
optimization transparent for the users".

`tests/syntax_differential.rs` compares the two on every case and lists each
difference in `GAPS`. This is the whole of that list, by the number each has
below.

What the engine refuses, at the check, with "not yet supported on the engine",
and the inversion takes:

| # | What | Smallest |
|---|---|---|
| 6 | what took the members of a set, read as one value by a premise that is not about its members | ``(?f :syntax-form `(app/s #{... ?all}))`` with `(?other = ?all)` |
| 14 | a part of a set pattern that holds a set, or a map beside other parts of a call | `` `#{... (in #{... ?a}) ... ?rest} `` |

Refused by the engine and in no compared case: an `(option PATTERN)` whose
pattern is neither one variable nor all after `...`, for a key of a map or of a
form inside the form, or more than three of them in one form
(`(option [?a ?b])`); two entries of a map whose keys are both variables;
what is left of a map beside such an entry, read elsewhere; a map with a key
and `...`, inside a pattern written after `...` or in a part of a set
(`... {:a ?a ... _}`, `#{... {:a ?a ... _}}`); what takes the entries of a map two
such patterns deep; and what one `...` of a set inside such a pattern took, read
by another pattern too.

What the engine is right about and the inversion is not:

| # | What |
|---|---|
| 9 | a variable for a map key beside other entries, `{:a ?a ?key ?value}` and `{?key ?value ... _}`: the inversion takes it in a map of that entry alone |
| 13 | keyword pairs are the pairs from the first keyword of a form on, whatever place a pattern names; the inversion counts from where the pattern says |
| 15 | `...` inside a list or a set inside a pattern written after `...`, which the inversion refuses |
| | one map after `...`, `?x ... {:a ?a}`, which the inversion never matches |

`(app/p ... _)` and `(app/p ... ?rest)` fit the same uses, `(app/p {:a 1})` too
(#1876): a struct is one part of a call, both ways.
`own/rest/struct-is-a-part` in `tests/syntax_differential.rs` holds it. The text
below from before 2026-12-27 says "named parts" of the struct a call is applied to
alone.

A pattern each part matches, with a struct in it that says some of its keys,
`` `(app/p ... (app/q {:a ?a ... _})) ``, is refused as not supported yet: the
engine has no pattern for some entries of a map inside such a pattern.

A rule that makes values without end, `(?f :my/n* [?x])` of `(?f :my/n* ?x)`, is
known only once it is evaluated about a form. A stored one then takes no part, with
a warning, and the others answer (`it_sets_aside_a_stored_rule_that_does_not_end`).
One in the text itself is refused where it is written.

Difference of words alone: 12, eight rules both ways refuse.

Filled on 2026-12-26, before the switch, since each was a thing an author
writes and the engine refused it: any number of keys a form may leave out, as
named parts, in a map and in a form inside (6); a gathered set among the parts
of a call, a list or a set (7); the keys or the values of keyword pairs apart
(4); a variable for the key of a map (9); one form beside the parts a template
writes many times, `... (assert (?who ?key ?value))`; and two sets or maps
written in two orders, or `1` and `1.0`, as one value in the inversion too (11).

Also filled, found by running the whole notation suite with the engine as the
default: a quoted form inside a pattern (10); the named parts of a call spread
into a map, `` `(… (put {... ?keys})) ``; and `(unless (?all collection-member
_))` for what a key that may be left out holds.

Found by the second review of #1776 and put right: a set is told from a map, by
the key its members are kept under; what one `...` took under two keys that may
be left out is nothing where either is; and the empty set leaves no member
beside another set that shares what `...` took.

How: an `(option …)` of one variable, or of parts all after `...`, is one rule
whichever way the form is, by a record field that may be absent and `coalesce`,
or by parting the entries of a map. A rule for each choice, two to the number of
keys, stays for the other patterns. Where the engine cannot build a list from
what a template says, it builds a node that says so (`left-out`, `spread`,
`beside` in `lower.rs`, and `terms` in a map), and the driver reads that back. No premise or formula
was added to the engine.

What stays refused is #1809.

What the default costs, `examples/expander_corpus` in the dev profile, at
`9f597056e`. Instructions by `valgrind --tool=callgrind`, each step alone; times
of one run on an unloaded machine.

| Step | Inversion | Engine |
|---|---|---|
| a later form, the first of its word, 400 rules | 5.6 M, 3.2 ms | 21.6 M, 3.8 ms |
| a later form of a word | 1.85 M, 0.59 ms | 6.07 M, 1.0 ms |
| `app/greet`, one step | 0.09 ms | 0.16 ms |
| the first check of a document of 20 stored words, 100 rules | 240 M, 36 ms | 629 M, 96 ms |
| that check again | 66 M, 9 ms | 77 M, 11 ms |
| a document with no stored word | 2.0 to 2.3 ms | 2.3 to 2.4 ms |

The round trips of a page's first load are of the lookup and not of the
evaluation: 6 to 11, against 10 to 11 in 0.5
(`it_loads_a_page_first_in_the_trips_of_0_5`).

Below is the record of the work, piece by piece, as each was written. Where it
says that the inversion is the default, or lists a gap this section does not, it
is of its time.

## The record

Status: result of the work on `feat/syntax-rules-engine-alone`, second
piece. The port of the core form now runs on the engine alone, in both
orders, and gives what the inversion gives. 37 of 447 compared parts
differ, in 23 listed entries. Keyword pairs are read by an interim that
does not touch the reader or a form's identity; where it differs from the
matcher is measured below, for the maintainer to decide between it and the
reader.

The fourth piece (`feat/set-pattern-partition`, "A set pattern parts a
set" below) changed what a set pattern means, in both ways, and what the
engine-alone way says it by. After it 28 of 543 compared parts differ, in
20 listed entries. Where a section above that one speaks of
`collection/apart`, of two named members of a set, of a form matched in
too many ways or of `(each PATTERN)`, which is now written `... PATTERN`,
it describes the second piece as it was, and that section says what
replaced it.

The fifth piece (`feat/syntax-origin-relation`, "The rule that concluded
is a relation of the form" below) took the `by` of a read out of the
engine and the notation again, and recovered what the fourth piece cost
the inversion. Where a section above that one speaks of a read that asks
`by`, it describes the third piece as it was.

## The decision this serves

A rule about syntax is an ordinary rule: a `deduce` that reads a form by
``(?f :syntax-form `PATTERN)`` and concludes `:syntax-expansion`,
`:syntax-induction*`, `:syntax-deduction*`, `:syntax-concept*`,
`:syntax-error*`, `:syntax-warning*` or a relation of its author's own.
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
  over that value, with `collection-member` and `collection-partition` for
  the members of a set or the entries of a map. The engine builds every template. Nothing is matched and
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

After the fourth piece it evaluates 227 cases, 543 parts: 176 recorded
from the driver's tests as they now are, and 51 written in the test, the
sixteen of `parted/` among them.

A difference is listed in the table `GAPS` of that file with its reason.
The test fails where an unlisted part differs and where a listed one no
longer does.

Not in it yet: `tests/fixtures/core-form.clj` and `core-form-keys.clj` as
they are written (they are rules of today's expander, `:syntax-expansion*`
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

37 of 447 parts differ, in 23 entries, at the end of the second piece.
After the first piece of the work it was 92 of 438, in 37. After the
fourth it is 28 of 543, in 20, and the test passes with exactly those
listed (`GAPS` in `tests/syntax_differential.rs`): rows 2 and 3 of this
table are at 0, and the others are as the table says.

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

Replaced in the fourth piece: `collection/apart` and the cap at two named
members are gone, a set pattern parts a set in one pass, and
`collection-partition` is what the lowering says it by. What follows is
the second piece as it was.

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
  `(?f :syntax-form/keyed {:terms {:name ?name}})` finds each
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
- Over the forms of `tests/fixtures/*.clj` (as the fourth piece left the
  fixtures; 379, 1,467, 542 and 533 before it): 377 forms, of which 9
  have keyword pairs under the rule. Counting the calls inside them too:
  1,457 calls, 538 with pairs, and only 9 of the 538 apply a word. The
  other 529 are facts, `(?e :name ?n)`: a keyword and its value after a subject.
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

### 3. What named members of a set leave, written as parts in order (0 entries, was 1)

- Smallest: ``(rule (deduce (?f :syntax-expansion `(app/list ... ?others))) (?f :syntax-form `(app/pick #{(first ?m) ... ?others})))``.
- Filled in the fourth piece: what `collection-partition` leaves is read
  by a list pattern over the set's entries, and both ways agree.

### 7. A gathered set written as parts in order (2 entries)

- Smallest: `(?f :t/member* (distinct ?all))` then `` `(app/list ... ?all) ``.
- What it takes: the members of a gathered set as a list.
- Ordinary rule: yes.

### 6. A key a form may leave out (3 entries)

- Smallest: ``(?f :syntax-form `(app/opt {:when #{... ?premises} ... ?keys}))`` with `(app/opt {:x 1})`.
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

- 9, a map key that is a variable (``{?k ?v}``): `collection-member` over
  the entries binds a key, so this is probably the lowering's refusal
  alone. Not done.
- 10, a quote inside a pattern (`` '?x ``): probably the lowering's refusal
  alone, a quote being an application like another in the value. Not done.

### 11. A repeated variable compares by value (1 entry)

- ``(?f :syntax-form `(app/same ?x ?x))`` with `(app/same #{1 2} #{2 1})`.
  Engine: it fits. Inverted: no rule takes it. Here the inversion differs
  from the meaning; see "for the maintainer".

### 16. Two rules of one value stored together (1 entry)

- Two rules that conclude `:t/kind "a"` and `:t/kind "b"` of the same form,
  written in one document. Engine: of two rules that stand equal and were
  stored in one commit, the one whose entity sorts later gives the value
  (#2149). Inverted: each rule is lowered to another rule, of another
  entity, so the other one may sort later. Two rules stored in different
  commits agree both ways, since the later one wins. What it takes: the
  lowered rule ranked by the entity of the rule it was lowered from.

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

Withdrawn (maintainer, 2026-12-25: a separate relation). Nothing of this
section is in the engine or the notation after the fifth piece; "The rule
that concluded is a relation of the form" below says what the driver does
instead. It is kept as the record of what was built and measured.

`dialog-query`, for any attribute read, with no case for syntax
(`CHANGELOG.md`, "A read asks which rule a deduced fact came through";
tests `deduced_by_tests.rs`, and `read_by_tests.rs` in
`dialog-repository` over a branch on both providers):

- `AttributeQuery::with_by`, the wire key `where.by`, and in the notation
  `:by` in a fact, `(_ claim-many {:the :rel :of ?e :is ?v :by ?rule})`,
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

- **A relation on a cycle of rules refused a read that asked `by`, at
  evaluation.** It refused one asking `deduced` or a cause the same way: a
  rule holding such a read was accepted at the check and failed when it was
  evaluated, and where the read and the cycle came from two replicas every
  commit failed after the pull (#2026). A read from outside the cycle is
  answered since, as one of a relation on no cycle is (`dialog-repository`
  `asked_cycle_tests.rs`). `by` is not in the engine.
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

## A set pattern parts a set

Fourth piece, branch `feat/set-pattern-partition`, cut from
`feat/syntax-rule-told-by-entity` (the maintainer's decision of
2026-12-24). It replaces what the second piece built for the members of a
set: `collection/apart` is gone, and so is the cap at two named members.

### What it means

A set pattern parts the set it is matched against: each member is in one
part, and a part holds the members that fit it.

- A part written alone, `#{(first ?m)}`, holds exactly one member. A run,
  `... PATTERN`, holds every member that fits, none included.
- A member that fits two parts is in the more specific one, decided from
  the left: `(assert ?a)` before `(?op ?x)`, since a word written out says
  more than a variable. Of `#{... (assert ?a) ... (?op ?x)}`, `?op` holds
  every word but `assert`.
- The order the parts are written in says nothing. `SetPattern` keeps its
  parts in one order, the more specific first, and the notation's matcher
  tries them in that order.
- The pattern is closed: a member no part takes means the set does not
  match. `...` alone, or `... ?others`, takes every other member, a plain
  variable being less specific than anything written.
- Two parts that one member can fit, neither the more specific, are
  refused where the rule is defined: `SetPatternError::EqualSpecificity`
  for two parts written alone or two runs (`#{?p ?q}`, two open maps that
  each say a key the other does not), `PartAndRun` for a part beside a run
  (`#{?first ... ?rest}`; a set has no first member, and the message says
  to write the run and a premise over it), `CannotTell` where how they are
  written does not say. Two parts no member fits both of, `(assert ?a)`
  and `(retract ?a)`, are accepted in any order.
- `#{}` is the empty set, and `#{?m}` a set of one.

A peer can store what no author can write. A stored rule whose set
pattern has two parts alike does not decode, so it is set aside like any
rule that does not: it derives nothing and is listed in
`dialog.rule/invalid` with the reason, and the branch opens, derives
through its other rules and takes commits as before
(`dialog-repository`, `pattern_rule_tests`,
`it_sets_aside_a_peers_rule_whose_set_pattern_has_two_parts_alike_…`, on the
volatile and the filesystem providers).

Where: `rust/dialog-query/src/pattern/set.rs` (`SetPattern`, `SetPart`,
`Pattern::specificity`, `SetPattern::order`), with its tests on ordinary
rules; `rust/dialog-notation/src/pattern/parts.rs` for the check of the
notation's own pattern, run where a rule is read by today's expander and
by the driver, `Error::SetPattern` (`set-pattern`).

### The premise under it

`({:of ?set :by PATTERN} collection-partition {:match ?kept :rest ?left})`
holds the members of a list or a set that fit a pattern and the others,
each in the order the collection keeps. `PATTERN` is known where the rule
is compiled and its variables are its own; a member fits by how it is
written and not by what the rule has bound. It is a constraint
(`Constraint::Partition`, `rust/dialog-query/src/constraint/partition.rs`)
and no formula: a formula has values for its inputs, and this has a
pattern.

The engine-alone lowering says a set pattern of more than one part by it:
the blank member the empty set is kept as is parted off first, then each
part in the pattern's order takes what fits it from what the parts before
left, and what the last leaves is nothing where the pattern is closed. A
part that is a call says its named parts are none by an empty record in
the pattern the partition tells by.

### Both ways give it

`tests/syntax_differential.rs`, `parted/`: thirteen cases, each form with
what it comes to written in the test (`PARTED`) and compared between the
two ways. They are `#{}`, `#{?m}`, `#{(item ?a)}`, `#{(item ?a) (other
?b)}` in both orders, `#{... (assert ?a) ... (?op ?x)}` in both orders,
the same with `...` (written last in both orders of the runs, and as
`... _` written first) and with `... ?other` in both orders, and a run
whose members a premise reads. Three more are refused, and
`a_set_pattern_that_cannot_part_a_set_is_refused_both_ways` asserts the
variant each way: `#{?first ... ?rest}`, two parts written alike, and two
open maps.

`...` alone belongs to the pattern written after it, so `#{... ... (?op
?x)}` is no way to write it first; it is written last, or as `... _`.

The empty set, which both ways answered wrongly before, now matches
`#{}` and no part written alone, in both.

### One rule in every order

`tests/syntax_rule_told.rs`,
`a_set_pattern_is_one_entity_in_every_order_of_its_parts`: a rule whose set
pattern has a part written alone, two runs of a pattern and a run of every
other member is one entity in each of its twenty-four orders, and in each
again with other names for its variables, in both ways of evaluating; a
rule one of whose parts names another word is another entity.
`a_set_pattern_takes_a_form_the_same_in_every_order_of_its_parts` expands
one form by each of the twenty-four, both ways.

Nothing stands in the way: the canonical order is the pattern's own, so
the rule the lowering writes does not depend on how the set was written.

### The spelling `... PATTERN`

A pattern each part matches is written `... PATTERN`, in a list and in a
set. `(each PATTERN)`, which no release had, has no case of its own any
more: it is read as any call written there is. The stored key is still
`each`.

In a tuple `...` before a map already meant the view's spread of rows.
`... {?key ROW}` and `... (distinct ROW)` stay the view's; `...` before a record,
a map whose every key is written out, is the pattern each item matches
(`view/shape/spread.rs`, `each`).

### The port

In the rules of today's expander (`tests/fixtures/core-form.clj` and
`core-form-keys.clj`), `:effect/assert`, `:effect/retract` and
`:effect/derive` were three rules, each naming one member of the set and
leaving the others. They are one rule, `:effect/part`, whose pattern parts
the effects by their kind: ``#{... (assert ?assert) ... (retract ?retract)
... (derive ?deduce)}``. The three patterns `#{?first ... ?rest}`, which
only said a set is not empty, are a run and a premise that reads one
member of it, `(?assert collection-member _)`, which today's expander now
takes among a rule's premises. A form of `app/do` comes to its `induce` in
two steps where it took three.

The port of those rules to the driver (`CORE_RULES` in
`tests/syntax_rules_engine.rs`) keeps one rule for each kind of effect,
since each concludes a relation of its own. Each is now a run of its kind
and `...`, with a premise that reads each member of the run, where it
named one member and left the others.

### What the review found, and what was done

Branch `fix/set-pattern-review`, from `30bc2079`, against
`design/macros/reviews/set-pattern-review.md` (branch
`review/set-pattern`). Its findings by number.

- **F1, two open maps written alike.** `SetPattern::order` let two maps
  that are `Level` through where a part was the map of the entries of
  both, and for `{:a ?x ...}` and `{:a ?y ...}` that map is each of the
  two. The part that tells them apart is now another part than the two
  and more specific than each. Refused as `EqualSpecificity` in either
  order, in an ordinary rule and in a rule about syntax both ways.
- **F2, the order of what a run took.** The notation's matcher listed the
  members a run holds in the order the set was written, under
  `Order::Written`, which the inversion and today's expander match by. It
  now lists them by the bytes each member is kept as, whatever `order`
  is, which is the order the engine reads a stored set in. A run still
  binds a list (the review's question C2 is the maintainer's). What a
  template makes of the members no part names, `#{... ?rest}` into a set,
  is now in that order too under today's expander; one unit test of the
  matcher pinned the written order and now pins this one
  (`it_keeps_a_set_as_written_in_written_order`).
- **F4, the order of parts by how a value prints.** Parts that have no
  order between them were ordered by `Display` of the part, which writes a
  constant by `Debug`. They are ordered by `set::key`: bytes this module
  writes, a constant as its reference. The table is in the function's
  documentation and `it_orders_its_parts_by_bytes_that_are_pinned` pins
  the bytes of each kind of part and one order of five parts.
- **F5, a set in a conclusion** (the interim call, the review's C7). What
  a rule concludes or writes is `SetPattern::of`, the set of what its
  parts are: built, never parted, no part checked against another. It is
  stored under `members` in place of `set` and named apart in a rule's
  reference. Matched against a value it is the value it builds and binds
  nothing, so `Equality::estimate` waits for its variables
  (`Pattern::builds_only`). The notation writes it where a head's record,
  a write's value and a select's answer are built (`compile.rs`,
  `concluded`); a set in a premise, an equality among them, is a pattern
  as before.
- **F6, a variable twice in a run.** `gather` took a variable's name once
  for each place it stands. Names are taken once.
- **F7, the way out that was refused.** `overlap` read two bare maps, and
  a rule about syntax writes each part inside two lists. It now reads the
  maps at one place inside lists of exactly their items written alike. In
  a rule about syntax a key whose part is a variable may be left out (the
  review's C4, as built), so `{:a ?x ... _}`, `{:b ?y ... _}` and the map
  of both all fit every map and the way out tells nothing apart there:
  the refusal says to write the map of both only where it is more
  specific than each (`EqualSpecificity { maps }`). With something said
  under the keys, `{:a (x ?x) ... _}`, the way out is accepted by the
  inversion. The engine-alone lowering does not say a part that holds a
  map yet (below), so that case is in the table of differences.
- **F8, a variable shared by a part and a run.** Refused where the
  pattern is made, `SetPatternError::SharedVariable`. Not read as "the
  same value in each": a set pattern parts by how its parts are written
  and joins nothing, and the part's value against the run's list held
  only by accident. The notation's own pattern refuses it the same
  (`pattern/parts.rs`), so a rule about syntax is refused with that
  reason both ways, where each way had words of its own, and a rule of
  today's expander is refused where it matched nothing. Two runs that
  share a variable are left as they were.
  Since the settled meaning (below) a part holds no variable at all, and
  the variant is gone.
- **F9, rules one way accepts and the other refuses.** Not mended. The
  four cases are now cases of `tests/syntax_differential.rs` (`accepted/…`
  and `parted/map-of-both`), listed in its table under reasons 14 and 15,
  so a change to any of them fails the test. Three need the engine-alone
  lowering to say what it does not (a call of named parts beside a run of
  its word lowers to `... {}` where a value stands; a run's variable
  where one form stands; a set of one run under a key a form may leave
  out, which also waits on the review's C5), and one needs the matcher to
  take `...` inside a pattern written after `...`. Refusing in one way
  what only the other cannot say would take the port's own rules away.
- **F10.** `a_set_pattern_takes_a_form_the_same_in_every_order_of_its_parts`
  expands two forms whose members are in neither the set's order nor
  each other's. `what_the_engine_could_not_say_is_said` asks the
  inversion by name, which is what it claims, where it followed
  `SYNTAX_EVAL` and failed under `engine`. The record of
  `syntax_identity` was written again: every form that moved is one of
  thirteen `view/html` forms that hold `...`, whose node changed by
  decision, or a form of the two core-form fixtures the port rewrote. The
  peer test is named for what it stores, two parts alike.
- **F11** is left: the mend is six lines beside the `by` of
  `shaped_reference`, which the work on the origin relation rewrites.
- **F12.** The case for `(each PATTERN)` is removed. The tests still
  write rules about syntax in the short form with `:name`: the forms
  that replace it are not read on this base.
- **F13.** `SetPattern::map_terms` is left: no caller replaces a variable
  by a constant, and where one did the parts would keep their order,
  which is still one order. The other two are not of this piece.
- **The fixture of the differential test** is made by a test that can be
  run again, `the_fixture_is_made_of_what_the_driver_wrote_down`, which
  gives the committed fixture byte for byte.

### What was left out, or found

- A part of a set that holds a set or a map inside it, beside other
  parts, is refused by the engine-alone lowering as not yet supported:
  such a part is told by more than one pattern over a member, and the
  partition tells by one. No case of the tests needs it.
- A list each of whose items is a set cannot be written `[... #{…}]` in a
  tuple, which is the view's set of rows.
- A run of a pattern binds each of the pattern's variables to a list, one
  item for each member, in the set's own order. Two such lists read by
  `collection-member` give every pair, and nothing reads them side by
  side.

### What it costs

`tests/syntax_rules_engine.rs`, `SLICE_COUNTS=1000`, a debug build, the
base (`509e9b20`) and this branch run in turn five times each way on one
machine, microseconds a form, least and median. Not a gate run. The
machine was not quiet: single runs of one binary differed by a third and
one by a factor of two, so read the least first.

The port of the core form:

| | base | this branch |
|---|---|---|
| today's expander | 107, 138 | 100, 128 |
| inversion | 176, 187 | 241, 246 |
| engine alone | 621, 782 | 599, 742 |

The slice:

| | base | this branch |
|---|---|---|
| today's expander | 97, 136 | 85, 105 |
| inversion | 135, 156 | 161, 185 |
| engine alone | 505, 623 | 458, 567 |

The rules measured are not the same text on the two: on the base a rule
named one member of `:effect` and left the others, and matched once for
each member of its kind; here it is a run of its kind and a premise that
reads each member of the run.

- Today's expander and the engine alone are no slower.
- The inversion is slower, by about a third on the port and a fifth on
  the slice. The first round of the port, a thousand forms, in
  milliseconds: values and entities 17.5 to 21.4, storing 8.3 to 12.4,
  queries 37.5 to 49.7, decoding 24.3 to 24.5. More is kept and asked for
  each form: a run holds no member as well as some, so each of the three
  rules of a kind of effect now fits every `app/do`, its parts are kept as
  facts, and the engine is asked a rule whose premise then finds no member
  to read. Before, a rule that named a member the form did not have did
  not fit, and nothing was kept or asked for it. Not recovered. What
  would: the inversion leaving out a match where a premise of the rule
  reads a member of a run that took none, since the rule concludes nothing
  of it.
- Found on the way and recovered: the matcher told each part of a set
  pattern from every other at each match, four fifths of what parting a
  small set cost (3.8 of 4.7 microseconds a set), which made today's
  expander and the inversion slower still. The order is a function of the
  pattern alone and is now kept by the pattern on the thread, up to 4096
  patterns (`pattern/parts.rs`, `ORDERS`).

`tests/match_bound.rs` measures what a match burns of its budget, which is
what its tests are calibrated by (`B30`, `B60`, `HEAVY`, `HEAVIER`,
`HEAVIEST`): 86,105, 357,799, 549,583, 1,432,228 and 3,509,338 for
records of 12, 46, 70, 165 and 375 keys looked for and not found, against
a form's base of 524,288; a use that goes past the limit of a walk,
4,194,304, burns 15,950,144 of a document's 33,554,432 over its four
walks.

### What was run in this piece, and what was not

On `0f554386`, each command alone, `CARGO_INCREMENTAL=0`:

| command | result |
|---|---|
| `cargo test -p dialog-query --no-fail-fast` | lib 1505 passed, 3 ignored; the other targets 45, 13, 1, 1, 5, 22; doctests 8 |
| `cargo test -p dialog-notation --no-fail-fast`, the lib and the 129 test targets, in three runs of 43 targets | 1,558 passed, 1 failed, 7 ignored; lib 189. The failure is `syntax_identity::it_names_and_encodes_every_fixture_form_as_recorded`, which fails on the base |
| of them, `--test syntax_differential` | 3 passed: 227 cases (176 recorded, 51 written), 543 parts, 28 differ, 20 listed |
| `--test syntax_rules_engine` | 52 passed |
| `--test syntax_rule_told` | 8 passed, the two of every order among them |
| `--test set_pattern`, `--test match_bound`, `--test core_form` | 4, 31, 5 passed |
| `cargo clippy -p dialog-query -p dialog-notation --all-targets --all-features --no-deps -- -D warnings -A clippy::try_from_instead_of_from_str` | clean |
| `cargo check -p dialog-query -p dialog-notation --target wasm32-unknown-unknown --tests` | compiles |
| `cargo fmt --all` | applied |

On the commit after it, which adds a test to `dialog-repository` and no
code:

| command | result |
|---|---|
| `cargo test -p dialog-repository --lib` | 1866 passed, the two `it_sets_aside_a_peers_rule_whose_set_pattern_has_two_parts_alike_…` among them |
| `cargo clippy -p dialog-repository --all-targets --all-features --no-deps -- -D warnings -A clippy::try_from_instead_of_from_str` | clean |
| `cargo check -p dialog-repository --target wasm32-unknown-unknown --tests` | compiles |

On `9bb8949a`, before the two commits that keep the order of a pattern's
parts:

| command | result |
|---|---|
| `SYNTAX_EVAL=engine … --test syntax_rules_engine` | 51 passed, 1 failed: `what_the_engine_could_not_say_is_said`, at gap 4. Three failed on the base; the two that asked for a refusal of a form matched in too many ways are replaced |
| `cargo check --workspace --all-targets` | compiles |

Not verified:

- Clippy as the project's rule states it, over every crate and without
  the one lint allowed. The toolchain here (`stable`, clippy 0.1.101 of
  2026-12-22) refuses `impl TryFrom<&str>` by
  `try_from_instead_of_from_str` in `dialog-storage`
  (`storage/provider/fs.rs:167`) and in `dialog-query` (`term.rs:418`),
  neither of which this branch touches. Only `dialog-query`,
  `dialog-notation` and `dialog-repository` were linted.
- No wasm test was run in a browser; the three crates and their tests
  compile for `wasm32-unknown-unknown`.
- The perf gate and the replication gate were not run, and no baseline
  or gate file was touched. `dialog-perf` and `dialog-soak` do not depend
  on `dialog-notation`; they do on `dialog-query`, where this branch adds
  a kind of pattern and a constraint and takes a formula away.
- `syntax_identity` fails on the base. This branch changes forms of the
  fixtures it records (`core-form.clj`, `core-form-keys.clj`), so more of
  its entries differ now; it was not recorded again.
- The other targets of `dialog-repository` and the tests of the other
  crates were not run.
- No older release was run against a rule that says `set`, `runs` or
  `collection-partition`: that it sets such a rule aside is read from its
  decoder, not seen.
- The costs are from debug builds on a machine that was not quiet.

### Calls taken in this piece, to confirm

Each with the alternative in brackets.

1. The premise is named `collection-partition` [`set/partition`]: it
   parts a list as well as a set, and the engine's words over both are
   `collection/…`.
2. It is a constraint that holds a pattern known where the rule is
   compiled [a formula whose `by` is a value: a pattern is no value in
   the engine, and a quoted form would be matched as the notation's, not
   the engine's].
3. `match` holds every member that fits [the first that fits].
4. A run of a variable binds the set of its members; a run of a pattern
   binds each of its variables to a list, one item for each member, in
   the set's own order [a set of each, which loses which went with
   which].
5. Whether a member fits a part is asked of the two as written. A
   variable's type and what a rule has bound are not read; what is bound
   is compared after the set is parted [a bound variable moves a member
   to another part, which makes the parting depend on the order of
   premises].
6. The variables of `by` are its own [shared with the rule].
7. The body format of a stored rule stays 6. An older release sets aside
   a rule that says `set`, `runs` or `collection-partition`, as it does
   any rule it cannot read [raise the format to 7].
8. Two parts are refused only where one member can fit both. Inside a
   map, which has no left, two that each say more than the other
   somewhere are refused [decide by the order the keys are written in].
9. Where how two parts are written does not tell (a set inside a set that
   is no constant; what the notation's pattern says and the engine's
   cannot), the pattern is refused, `CannotTell`. A plain variable is the
   exception: it is less specific than any other part, whatever is inside
   that part [accept, and let some fixed order decide].
10. A key under which a map pattern writes a variable may be left out by
    the map, so `{:a ?x}` and `{:b ?y}` both hold `{}` and are refused as
    equal [read the key as required where the map is a part of a set].
11. A key whose pattern is a set of one run alone matches a form that
    leaves the key out. A set of several parts does not [any set of runs
    only].
12. A rule that reads a member of what such a key's run took concludes
    nothing of a form that leaves the key out, so the engine-alone
    lowering writes no rule for that case [refuse the rule, as it did].
13. That a run is not empty is said by `(?run collection-member _)`, a
    premise today's expander now reads among a rule's own and that binds
    nothing [`unless` of the empty set; a new word].
14. `:effect/part` is closed: a member of `:effect` that is no `assert`,
    `retract` or `derive` means the rule does not take the form
    [`... ?others` and a rule that reports them].
15. The driver's port (`CORE_RULES` in `tests/syntax_rules_engine.rs`)
    keeps one rule for each kind of effect, each a run of its kind and
    `...`, since each concludes a relation of its own [one rule that
    concludes a record of the three lists].
16. `(each PATTERN)` is refused with a message that says to write
    `... PATTERN` [read both].
17. In a tuple, `...` before a record is the pattern each item matches;
    `... {?key ROW}` and `... (distinct ROW)` stay the view's spread of rows, so a
    list of sets has no spelling there [another spelling for the view's].
18. What a partition gives under `match` and `rest` counts as fixed by
    what it is given under `of`, where the notation asks whether a
    variable can take several values for one subject [not fixed, which
    refuses a rule that concludes either under a relation of one value].
19. A refused set pattern is a variant of the notation's own error,
    `Error::SetPattern`, holding the engine's `SetPatternError`
    [`Error::Refused` with the text].
20. The tests of the bound on a match (`tests/match_bound.rs`) took their
    cost from set patterns tried every way. Those patterns are refused
    where they are defined now, or cost one pass, so the tests take it
    from keys a map pattern looks for and a map lacks, measured again
    [delete the tests that need a costly match].
21. A part of a set that is told by more than one pattern on the engine,
    a set or a map inside it beside other parts, is refused by the
    engine-alone lowering as not yet supported [a partition for each].
22. The fixture of the differential test was recorded again from the
    driver's tests as they now are, by the rule the test's own
    documentation states. 176 cases came of it where 165 were kept; the
    script that turns the record into the fixture is not in the
    repository, and was not before.
23. Where a rule concludes a set with a variable among its members, it
    concludes the set of what they are: the engine builds a set from a set
    pattern as it builds a list or a map from theirs, and the notation
    refused it before [refuse a set that is no constant wherever it is
    written, as before]. The check of its parts runs there too, so a
    conclusion `#{?a ?b}` is refused as two parts alike though nothing is
    parted by it.
24. The order of a set pattern's parts is kept by the pattern on the
    thread, at most 4096 patterns, all dropped when one more comes [kept
    with the rule, which needs the matcher to be told a pattern is already
    in order; the matcher is public and takes any pattern].
25. The inversion's cost on the port is reported and not recovered [leave
    out a match where a premise reads a member of a run that took none].

## The rule that concluded is a relation of the form

Fifth piece, `feat/syntax-origin-relation`, on `30bc2079`.

### What it means

Beside each conclusion of a rule about syntax the driver gives a row of
one relation of the form compiled:

    (?form :syntax-origin* {:concluded ?what :kind ?kind :rule ?rule})

- `:concluded` is what the rule concluded of the form: the expansion, the
  claim, deduction or induction it stands for, the text of an error or a
  warning.
- `:kind` says which relation it was concluded by, a keyword:
  `:expansion`, `:claim`, `:induction`, `:deduction`, `:error`,
  `:warning`. One relation holds every
  kind, and a claim and a deduction can be the same form, so the record
  says.
- `:rule` is the entity that tells the rule from another
  ([`Rules::told`], "A rule is told by its entity" above).

It is under `dialog.syntax/origin` (`ORIGIN_ATTRIBUTE`), reserved as the
other `dialog.` relations are: an assertion, a retraction, a deduction or
an induction into it is refused with `Error::DialogOwned`, and a read is
accepted. No rule concludes it. A row is given for each rule that
concluded, so one expansion two rules give has two rows, and a rule
written twice, in any spelling, has one.

A fact has no `:by` any more, in the notation or the engine: `:the`,
`:of`, `:is` and `:deduced` are what a fact says, and `where.by`,
`AttributeQuery::with_by` and a rule's `source` are gone with their
tests. The rest of the third piece stands: rules told apart by canonical
entity, and a name as a fact beside a definition.

### How the driver supplies it

Both of the two ways the brief offered, each for the half it is cheaper
at:

- A decorated copy of each rule (`lower::origin`). The copy has the
  premises of the rule and concludes `syntax.rule/origin`, a relation of
  the driver's own, with what the rule concludes, its kind and a name of
  the rule made of the rule as it is lowered, whatever its variables are
  called. One query a round reads every kind of
  conclusion with its rule, where there was one query a relation before
  the third piece and one a relation asking `by` after it.
- A record as it evaluates. The driver turns each row the query answers
  into an `Origin { form, kind, concluded, rule }`, the name of the rule
  replaced by its entity, and `Origin::held` holds the rows as facts
  under `dialog.syntax/origin` of the form's content entity, which a
  query reads during the compile
  (`tests/syntax_origin.rs`, `a_query_reads_the_origin_of_a_compile`).

The copy stands in the place of the rule, whichever way the rules are
evaluated: nothing asks the undecorated rule (a premise that reads what
the rules conclude is refused), so it is not checked or compiled. What
tells a rule from another is still the undecorated rule it is on the
engine alone, so `Rules::told` compiles those the first time it is
asked, on either way: when an origin is given, a rule with no name is
named, or a conflict is said. The copy of a rule the inversion lowers
writes `kind` and `rule` into the record the rule already concludes, so
one record is built a row.

`Rules::origin` and `Rules::expand_with_origin` give the rows.
The ambiguity error is decided from the same rows and nothing else:
`outcome` reads, for a form, the rows whose kind is `expansion`, and
where two rules gave different expansions refuses with both rules named
by entity.

Both ways of evaluating give the same rows
(`tests/syntax_differential.rs`,
`the_origin_of_every_conclusion_is_the_same_both_ways`, over every case
not listed as a gap, with five cases added for the origin).

### What the fourth piece cost, recovered

The fourth piece left the inversion a third slower on the port and a
fifth on the slice. Two causes, measured apart:

- A match whose run took no member was kept and asked. Leaving those
  out (a way whose member premise reads an empty run keeps nothing)
  recovered storing and about half of the port, and nothing of the slice
  or of the first round's queries.
- A run that did take members was kept as one list, which the engine
  then took apart again by `collection-member`, a form at a time. A run
  that a pattern names once and the rule reads only through
  `collection-member` is now kept as one fact a member
  (`Pattern::members`), the list is not kept, and the member premise is
  lowered to a read of that fact. A set has no order and a fact a member
  keeps none, so what the rule concludes does not depend on the order the
  set was written in.

No rule means anything else: the differential test and the port give
what they gave.

`tests/syntax_rules_engine.rs`, `it_reports_what_the_port_costs` and
`it_reports_what_the_slice_costs`, `SLICE_COUNTS=1000`, the test profile,
the three binaries run in turn five times, microseconds a form, least and
median. The machine was not quiet, so the instruction counts below are
the firmer figure.

With the copy still beside the rule (two commits' worth of work before
the head), a quiet run:

| inversion | `509e9b20` | `30bc2079` | this branch |
|---|---|---|---|
| port | 188.2, 189.6 | 252.1, 254.3 | 194.7, 196.2 |
| slice | 159.4, 164.0 | 191.6, 193.3 | 160.0, 162.1 |

With the copy in the place of the rule in the inversion, a noisy run:

| inversion | `509e9b20` | `30bc2079` | this branch |
|---|---|---|---|
| port | 209.0, 217.1 | 285.2, 290.0 | 225.2, 229.1 |
| slice | 173.5, 176.2 | 207.8, 215.1 | 173.2, 222.2 |

The head was not timed by the clock; the instruction counts are of the
head.

Instructions, `valgrind --tool=callgrind`, the whole of each test at
`SLICE_COUNTS=200`, millions:

| inversion | `509e9b20` | `30bc2079` | this branch |
|---|---|---|---|
| port, whole | 4,598 | 5,445 | 4,581 |
| slice, whole | 4,578 | 5,177 | 4,484 |
| port, reading the rules | 171.8 | 180.8 | 170.3 |
| slice, reading the rules (six times) | 305.9 | 323.2 | 319.3 |

The same with `SYNTAX_EVAL=engine`, at `SLICE_COUNTS=100`:

| engine alone | `509e9b20` | `30bc2079` | this branch |
|---|---|---|---|
| port, whole | 8,587 | 8,643 | 8,585 |
| slice, whole | 7,413 | 7,306 | 7,386 |
| port, reading the rules | 823.2 | 893.2 | 912.8 |
| slice, reading the rules | 927.3 | 1,042.9 | 1,070.9 |

- The whole of each test in the inversion is below what it was before
  the fourth piece, by 0.4% on the port and 2.0% on the slice.
- Reading the rules of the slice in the inversion is 4% above
  `509e9b20` and below `30bc2079`: what is left is what lowering a set
  pattern costs, which the fourth piece added and this one did not take
  back.
- On the engine alone the whole is where it was before the fourth piece
  on the port and below it on the slice, and 1.1% above `30bc2079` on
  the slice. Reading the rules is dearer than on `30bc2079`, by 2.2% on the port and 2.7% on the slice:
  the copy concludes a record of three members where the rule concluded
  a form. Not recovered.
- The noisy wall figures put the port 8% above `509e9b20` at the least
  where the instruction count puts it below; the quiet run, of a tree
  that did more work, was within 3.5%. Not resolved by a quiet run of
  the head.

### Found, and left

- No rule can read `:syntax-origin*` within the round that concludes it:
  the driver holds the rows after it has asked. A rule that reads the
  origin of a form reads it in a later query. Nothing in the brief needs
  the other, and it would need the copy to conclude the public relation,
  whose `:rule` the engine cannot know before the rules are compiled.
- Two rules that are one rule in two spellings that differ by more than
  the names of their variables (the order of their premises) are each
  compiled and asked, since their copies say two names. Their rows are
  one row all the same, since a row names the rule by its entity. The
  driver's own table of which rules are one (`Rules::same`), which a
  trace of the rules a form went through takes the least name from,
  tells them to be one only where their lowered text is the same up to
  variable names. On `30bc2079` the engine-alone way told them by the
  canonical entity there; the inversion already did not, wherever the
  names of a pattern's variables differed.
- `Rules::compiled` gives the copy of a rule that concludes something
  about a form and not the rule. The test that held it to the entity a
  rule is told by (`the_smallest_rule_is_one_entity_however_it_is_written`)
  now compiles the lowered rule itself and compares that.
- `Rules::told` is worked out when first asked on the engine-alone way
  too, where it was at hand before: a compile that gives origins pays for
  compiling the undecorated rules once.
- The origin of a conclusion the driver could not read back (a template
  it cannot fill) is not given: the form is refused.
- The expansion relation is still written `:syntax-expansion`, with no
  star, as the third piece left it.
- The review of the fourth piece (`design/macros/reviews/` on
  `review/set-pattern`) finds that the inversion gave a run's members in
  the order written and the engine alone in the set's own. A run kept a
  fact a member carries no written order. Its other findings are not
  addressed here.

### What was run in this piece, and what was not

On the head of this piece, each command alone, `CARGO_INCREMENTAL=0`.
The whole-crate runs were built with `CARGO_PROFILE_DEV_DEBUG=0
CARGO_PROFILE_TEST_DEBUG=0`: with debug info the 131 test targets of
`dialog-notation` do not fit on this machine's disk at once.

| | |
|---|---|
| `cargo test -p dialog-notation --no-fail-fast`, lib, doctests and every test target | 1,573 passed, 1 failed, 7 ignored. The failure is `syntax_identity::it_names_and_encodes_every_fixture_form_as_recorded`, which fails on the base |
| `cargo test -p dialog-query --no-fail-fast` | 1,591 passed, 1 failed, 3 ignored. The failure is `deduced_writes_tests::it_answers_a_fold_asked_again_as_it_did`, which fails some of the time: 2 of 30 runs of the test alone here, 7 of 60 on `30bc2079` |
| `cargo test -p dialog-repository --lib` | 1,864 passed |
| `--test syntax_origin` | 8 passed |
| `--test syntax_differential` | 4 passed |
| `--test syntax_rule_told`, `--test set_pattern`, `--test syntax_rules_engine` | 8, 4 and 52 passed |
| `SYNTAX_EVAL=engine … --test syntax_rules_engine --test syntax_origin --test syntax_rule_told` | 67 passed, 1 failed: `what_the_engine_could_not_say_is_said`, as on the base |
| `cargo clippy -p dialog-query -p dialog-notation -p dialog-repository --all-targets --all-features --no-deps -- -D warnings -A clippy::try_from_instead_of_from_str` | clean |
| `cargo fmt --all -- --check` | clean |

Not run: the wasm targets, the workspace beyond these three crates, the
perf and replication gates, and the benchmark by the clock on the head.

### Calls taken in this piece, to confirm

1. A copy of each rule to learn the rule, and a record by the driver to
   say it [the engine's `by`, withdrawn; asking each rule alone, measured
   slower in the third piece; a copy that concludes the public relation
   itself, which needs the rule's entity before the rule is compiled].
2. `:kind` is a member of the record [a relation a kind, six relations
   where the brief names one].
3. `:rule` is the entity of `Rules::told` [the name, which is not the
   rule; the place among the rules read, which another text does not
   share].
4. The rows are held of the form's content entity, the entity the
   driver's other facts of the form are of [a new entity a form].
5. A claim that names `dialog.syntax/origin` is accepted and a write is
   refused, as for every `dialog.` relation [refuse the claim too].
6. A fact that says `:by` is refused as a fact with a key it does not
   have, and a read that says it as an unknown form: the words of each
   are what they were before the third piece [a refusal that names the
   withdrawn key].
7. The copy stands in the place of the rule [beside it, which made
   reading the rules a third dearer in the inversion and four fifths on
   the engine alone].
8. A run read only by `collection-member` is kept a fact a member [only
   leaving out the empty matches, which recovered half].

## The origin after its review, and every expansion kept

Sixth piece, on `49581136` (`feat/set-pattern-joined`). It fixes what
`design/macros/reviews/origin-relation-review.md` found (on
`review/origin-relation`; F1, F3, F4, F5) and builds #1692. Where the
section above says otherwise, this one stands.

### The review's findings

- **F1, forgery.** No rule and no claim of an author's names a relation
  under `syntax-rule/`, `syntax-match/` or `syntax-form/`, in either
  spelling and wherever in the form it stands (`lower::OWNED`, `owned`):
  `Error::Reserved`, where the rules are read, whichever way they are
  evaluated. That is a scan of names, so a second check does not depend on
  it: after the rules are compiled, any rule but a copy the driver made that
  concludes one of those attributes refuses the text (`Rules::of_by`).
- **F3, reading it.** A rule about syntax reads `:syntax-origin*` with no
  `:in`. A rule that does, and one that reads a relation such a rule
  concludes, is asked in a second query of the round, over what the others
  concluded. Relations are compared by the attribute their claims store
  under, not by the text of their names, so another name for a claim makes no
  difference. `syntax_rules::check` hands the rows on (`Checked::origin`),
  made only when they are asked for.
  Left: a `select` in a document cannot name the relation, and `check` and a
  session do not evaluate rules through this driver yet.
- **F4, one rule one name.** A rule the engine alone cannot say is told by
  the reference of the rule as its author wrote it, in one spelling for
  every naming of its variables and order of its premises
  (`Read::canonical`, `syntax_rules/spelling.rs`). The spelling is the
  labelling dialog-query gives a rule's variables
  (`dialog_query::rule::canonical`), with the members of a set in one order
  too. That labelling has a bound of 1,024 orders tried; a rule past it is
  refused where it is read, so no rule has two names.
- **F5.** `Rules::compiled` is gone. A lowered rule that concludes something
  of a form and has no copy is an error where it is submitted. A unit test
  holds each copy to the premises of its rule.
- **Question 4.** `:concluded` is the value as it was concluded: the text of
  an error is a text.

F2, the sort in `pattern.rs`, is not touched here, and the cause of F9 was
not found.

### The record has no `:kind`

`(?form :syntax-origin* {:concluded ?what :rule ?rule})` (the maintainer,
2026-12-25: "I'm not sure I like :kind necessarily nor it seems necessary if
we make ruleset consensual"). By which relation `?what` was concluded is read
from that relation, so the driver gives those beside the rows, under
`dialog.syntax/expansion` and the like (`Conclusion::attribute`):

    (?form :syntax-origin* {:concluded ?made :rule ?rule})
    (?form :syntax-expansion* ?made)

A premise that reads a conclusion was refused before. It is read as the
origin is, in the second query, so `(unless (?form :syntax-expansion* _))`
gives a form a default, as in the notation's own rewrites. A rule that reads
any of these sees what the rules that read none of them concluded, and
nothing another such rule concludes.

### Every expansion is kept

The relation is written `:syntax-expansion*`. With no star it is refused
where the rule is read. `Rules::outcome` keeps every form some rule
concluded, by any of the four relations that compile, each once, in the order
of their text. A written form then goes on along one chain an expansion
(`Chain`). What the chains come to is ordered by which expansion was taken at
each step, not by the round a chain ended in.

- **Bounds.** Each chain has the step limit one had. The forms a written form
  has at once are counted together against the size it may grow to, at every
  step after the first split, so a rule that gives two expansions at each
  step is refused after a few rounds. A form that two chains reach is gone on
  from once.
- **A form inside another** that stands as a premise means either of its
  expansions, below. Anywhere else it takes one, and several are refused.

### A premise with several expansions means either

Decided by the maintainer, 2026-12-25 (`design-clauses.md`). The premise holds
where one of its expansions holds, as a concept defined twice does, and
`(unless …)` of it holds where none does. `tests/syntax_either.rs` asks it of
facts on a branch.

- A rule with such a premise becomes one rule an expansion, and one rule a
  choice where it has several such premises. What an expansion goes on to is
  followed in its own rule. Under `unless` it stays one rule,
  `(unless A) (unless B)`, which denies each.
- Whether a form stands as a premise is asked of the notation's own rules
  (`premise` in `engine.rs`): the form is marked, the rule around it is taken to
  its primitive form, and the mark has to be among the premises there. So a
  `concept`, an `effect` and a rule written in the primitive form are read alike.
- One rule that gives a premise two expansions means either too. There is no
  pair, so no warning.
- **Bound.** One written form comes to 64 rules at the most, and the syntax
  nodes of all of them together count against the size it may grow to. Past
  either it is refused at the form, `Error::Several`, before the rules are made.
- **Refused**, `Error::Several`, with the reason: a value, a head, an effect,
  since one form stands there; and a held premise of a rule that gathers in its
  head, `(count ?x)`, since each rule would count its own rows.
- **Not refused**: a gathering written in a premise, `(?t :todo/tag* (count
  ?n))`, which a rule of its own counts over the relation, whichever expansion
  stands beside it; and a denied premise in a rule that gathers, which stays one
  rule.

- **A view** with a held premise of several expansions is refused with the way
  round it, a concept that holds the premise. A view is kept by one rule.
- **One value.** A rule that gives a relation of one value two, one from each
  expansion, is refused. The check is the notation's own: the rule is read once
  more with each such premise a read of a relation of many values (`Either::read`),
  and what that check says of it is said at the form. It is read only where a
  rule has such a premise. Where the read itself is refused for another reason,
  nothing is said of the values.

### A form in a select

A select's pattern and its premises are expanded where they are written.

- With several expansions of a premise the select is one query. Each expansion
  is compiled as a select of its own, and a select already derives its rows into
  a relation of its own by a rule, laid for that query. `Query::either` makes the
  rules of all derive one relation, which the query reads. So a row is given
  once, each expansion reads through its own types, and a select kept current
  works as before. The query engine is not changed.
- The relation is named by all the expansions, so a select of one of them, kept
  beside this one on the same branch, does not share its rows.
- Refused: several expansions of the pattern, by which the rows are told
  [answer rows of two patterns, which no one relation holds]; of a premise whose
  rows the pattern gathers; and beside a formula of the notation's own,
  `syntax/read`, which no rule may hold.
- The old expander still leaves a select's premises alone
  (`tests/inner_forms.rs`).

### The warning

It is five rules of Dialog's own over the origin (`syntax_rules/apart.rs`),
run by the engine over a store of the forms concerned. The last one says:
`?one` concluded a form that `?other`, which concluded something of the same
form, did not. They are the same under either evaluator, since neither
lowers them.

A compile pays for them only where two rules concluded forms of one form
that are not all one, which the driver sees in rows it already holds. They
are compiled once a process, the first time that happens. The driver words
the warning, since a rule's name and the first characters of its entity are
its own to say. The warning has no row of origin.

### Two rules approved together (#1691)

    (assert (rule:A :syntax-approved-with* rule:B))

silences the warning for the two rules, at every form and whichever of them
it names first (the maintainer, 2026-12-25: "Approve by pair"; "declaring two
rules compatible seems enough for now"). It changes nothing a form comes to.

- It is a fact of the space, under `dialog.syntax/approved-with`. Every
  document knows the relation without a claim, and the warning says the form
  to write, with both entities. That attribute is one more under `dialog.`
  that an application may write (`dialog_corpus::tree::APPROVED_WITH`).
- It is read as it is stored in the branch (`Approvals`), by the rules that
  disagree, all at once, and only when two do. So a compile with no such form
  reads nothing. An approval kept in a session layer is no member's word to
  the others, and does not count.
- It is one more premise of the last of the five rules, `(unless (?one
  :syntax-approved-with* ?other))`. The driver gives it each approval both
  ways round.
- No rule says it. A deduction or an effect that would is refused where it is
  written (`Error::Approves`), at the commit, and set aside where a peer's
  arrives (`is_withheld_from_rules`). A rule about syntax may not name it, and
  one whose expansion makes it under another name is refused at the form,
  unless the author asserts the same two rules there: a read of approvals, one
  taken back or another pair is not that.
- An edited rule is another entity and its pairs warn again. A renamed rule
  is the same rule and they do not.
- A text that defines and uses the rules may approve them too, since it is
  applied whole. What it says counts as applying it would store it: not one
  into a session layer, and the last of an approval and its retraction.

An approval names the rules as the space stores them. A host that expands by
stored rules has to tell the driver those entities, and give it the branch
(`Rules::expand_approved`, `Approvals::of`).

### Rules that cannot be evaluated together

Two rules can each be fine and leave the engine unable to answer both: rules
that read what they conclude in a circle, one of them under `unless` or by
gathering it, and two that give one relation values of different types, 1 and
"one", even where its claim says `any`. The engine sets one of them aside
(`QuarantineReason`), and every round that laid them then failed. They are
refused where they are read, `Error::Together`, with the places of no more
rules than it takes. The question is put to the engine's own analysis, and
only where a circle or two types make it possible, since asking costs about
5% of a slice.

On the newer 0.6 base the engine no longer sets aside two rules for their
types alone, only on a cycle. The check asks the engine, so it follows, and
the test that pins the refusal of two types has to turn round at that merge.

This is a refusal of what an author writes. A replica that loads rules a peer
wrote sets one aside instead, which is the business of the store of rules.

### What makes a rule one about syntax

- A rule written as `concept` whose premises read a relation about syntax, or
  whose conclusion is one, is taken as the rule it is. With a `:name` it is
  refused, since nothing would answer to the name.
- A relation counts where it is named as one. The same characters in a text
  or a value a rule says do not make it a rule about syntax.
- A backtick alone does not either: a rule over data may hold a form it was
  written with, and went missing from `check` when it did.

### Calls taken in this piece, to confirm

1. `:syntax-expansion` with no star is refused [accept it as the only
   expansion, which is the author's choice the maintainer did not take;
   accept it as the same relation, which gives a name with no star several
   values].
2. Several expansions of a premise: a rule that gathers in its head stays
   refused [count over both, which wants one rule over a relation of its own
   that either expansion concludes]; the bound is 64 rules [no bound but the
   size, by which a short text makes thousands of small rules].
3. An expansion and a result of one form are both compiled [keep refusing
   them, which #1692 rules out by counting two relations among the cases of
   the warning].
4. Two rules that give the same forms raise nothing, and one that gives a
   part of what another gives does [compare only single forms, by which two
   rules that both give two forms would be warned of].
5. `Origin::relation` stays in the Rust type, for a host [leave it out as
   `:kind` is, and have a host join].
6. A second author's rule can warn and still not stop a text, except where
   its form is inside another and is no premise it can mean either in, where it
   leads to an operator nothing knows, or where it goes round: those are errors of the whole text [drop the chain
   that fails and warn, which hides a broken rule behind one that works].

### What is open

- `(unless (?t :todo/done true :todo/urgent true))`, one fact of several
  relations, denies each relation apart: a task that is done and not urgent does
  not pass. It is so with no rule about syntax, and an expansion of that shape
  under `unless` does the same. Whether that is what an author means was not
  asked.
- A rule that takes apart, denies or gathers a relation which a gathering
  rule concludes is refused with its whole set, by the lowering.
- On this base, a relation a fold concludes, joined with a pattern of the
  form, gives nothing. The rule that folds is not at fault: the engine joins
  such a conclusion with no fact of a session layer, on plain data too. On
  the newer 0.6 base (`407c6929`) the same join answers where the premise
  names its layer, as the lowered one does. It is recorded on #1261.
- The forms are kept in the session's layer. A premise that names no layer is
  to read `:memory` inside a definition too (#1261, decided 2026-12-25;
  #1591), so every read of what the driver gives of a form names the layer:
  the facts of a pattern, a test of a part, what was concluded and by which
  rule, in both ways of evaluating and in `apart.rs`. Two tests in
  `engine.rs` hold it, and both fail without it. What a rule concludes is in
  no layer (#1261, taken there and to confirm), so a read of that names none.
  The exception is a rule that gathers, which reads it `:in _`, every layer:
  with none named the engine still gathers nothing, at `8e5d525e` too.
  Neither was run on #1591, whose rework is not pushed. There, check also the
  two queries that ask `:in ?layer` of a relation rules conclude (`asking` in
  `engine.rs`, the last line of `RULES` in `apart.rs`), and `:in ?layer` on
  what a rule that gathers concludes.
- The layer is part of what tells a rule, so the entity of every rule about
  syntax moved with it. No release holds one.
- By callgrind, `8e5d525e` and then with the layers named: port 5,039M and
  5,160M (+2.4%), slice 4,785M and 4,790M; under the engine port 11,216M and
  11,233M, slice 7,868M and 7,860M.
  Of the port's 120M, 111M is the `:in _` of the rules that gather: with those
  reads at `:in :session` and nothing else changed it is 5,048M. A read of
  every layer answers once for each layer a value lies in, so the engine
  hashes the whole value of every candidate (`each_placed` in
  `dialog-query`), and here a value is a form. Naming `:session` is cheaper
  and right on this engine, but would read nothing once #1591 puts what a
  rule concludes in no layer. Once a fold gathers from a read that names no
  layer, `Survey::placed` needs no `:in _` and the cost goes with it.
- Why a fold gathers nothing there, on ordinary rules. With `(assert (b:1
  :app/s* 7 :in :session))` and

  ```clj
  (rule (deduce (?f :app/k* ?t)) (?f :app/s* ?t :in :session))
  (rule (deduce (?f :app/w* ?n)) (?f :app/k* _) (?f :app/k* (count ?n)))
  ```

  a read of `:app/w*` naming no layer, or `:in _`, gives 1; `:in :session` and
  `:in ?layer` give 0, and `distinct` in place of `count` gives `#{}`. With
  `(count ?n) :in _` every read gives 1. It is a fault of `dialog-query`, the
  one #1261 is about. A read in a layer rewrites the rule so that each member
  naming none reads that layer; a rule that folds is left out of the rewriting
  (`DeductiveRule::within_layer`, `if !self.reduce().is_empty()`), so what it
  folds is counted over every layer and lies in `:memory`, while the rule that
  reads the count looks in the session, finds none, and takes the fold over
  nothing. By the decision of 2026-12-25 nothing is rewritten to the layer
  read: `:app/k*` is in no layer, so all four reads are to give 1. The same
  body over `:app/s*` itself, naming no layer, is to give no row, where today
  `:in :session` gives 0.
- A compile tells rules apart only where an answer needs it. Rules with no
  `:name` always need it, since what a form came through is said by entity: 60
  such rules take about 580 ms to compile in the test build, against 135 ms
  with names.

### What it costs

By callgrind, instructions in all, tests `it_reports_what_the_port_costs` and
`it_reports_what_the_slice_costs` with `SLICE_COUNTS=200` (100 under the
engine):

| | port | slice | slice, `SYNTAX_EVAL=engine` |
|---|---|---|---|
| `f0957ec5`, the baseline | 4,580M | 4,476M | 7,385M |
| `fc67bbc6`, before this piece | 6,241M | 5,727M | 7,827M |
| this piece | 6,255M | 5,745M | 7,837M |

So this piece is level with what it stands on, and what it stands on is well
over the baseline. That excess is the sort of set members in `pattern.rs`
(F2), which belongs to the piece on set patterns.

### What was run in this piece, and what was not

- `cargo test -p dialog-query`: 1,597 passed, 3 ignored. Nothing in that crate
  changes here.
- `cargo test -p dialog-notation`, whole, at `9c6e35e4`: 1,608 passed, 8
  ignored. The commits after it were tested by the library's 197 tests and
  the five files about syntax rules, both ways of evaluating them (102 passed,
  1 ignored, each way), not by the whole suite.
- Clippy with warnings as errors over all targets and features of
  `dialog-notation`, and `cargo fmt`.

- For the approval of two rules, added last: `tests/syntax_approval.rs`, 12
  tests, both ways of evaluating; the library tests of `dialog-corpus` (364,
  1 ignored) and `dialog-repository` (1,864); and of `dialog-notation`, its
  library, `notation`, `reserved_names` and the files about syntax rules.
- The library without its `repository` feature, warnings as errors, as
  `notationMarkup` in `nix/rust.nix` builds it. It failed at `fc67bbc6` on
  unused functions; `syntax_rules` is now left out with the repository, since
  nothing runs a rule about syntax without one.

Not run: anything on wasm, the perf and replication gates, the counts again
after the approval, and a comparison by the clock.


## What a pattern with dots means, as settled

Issues #1659 and #1685, built on `49581136` as branch
`feat/set-pattern-meaning`, then `claude/project-thread-fkceaa`. The maintainer's answers are in
`design/macros/design-clauses.md` on `claude/spec-001-inner-forms`; this
section says what was built, the calls taken while building, and what was
measured. It replaces what "A set pattern parts a set" above says of a
part written alone and of what may read a run's variables.

### What it means

- A set pattern gives one row. A part without `...` is a member written
  out, a constant. One that holds a variable or a blank is refused where
  the rule is defined (`SetPatternError::VariablePart`, raised by
  `SetPattern::new` and by the notation's `pattern::parts`), and the
  message says to write `... PATTERN`, or `... ?rest` and a premise
  `(?rest collection-member ?member)`.
- `... PATTERN` takes every member that fits. Its variables are collected:
  written back under `...` in what the rule concludes, and read nowhere
  else. `... ?rest` alone is one ordinary value, the set of the members no
  other part took (a list in a list).
- The variables of one part stay side by side under one `...`. What a
  set's part collected is not written into a list or a tuple; what a
  list's or a tuple's part collected is written anywhere, in its order.
- A row for each member is asked for by a formula over the set:
  `#{... ?effects}`, `(?effects collection-member ?effect)`, and
  ``(?effect = `(assert ?fact))``.
- A key written in a map pattern, and a named part of a call, has to be
  there. `(option PATTERN)` under it marks one that may be left out.

### Where each is refused

`rust/dialog-notation/src/pattern/collected.rs` checks the premises and the
conclusions of a rule as written, for a rule over data
(`phase/expand.rs`, every core form after its parts are placed) and for a
rule about syntax under both evaluators (`syntax_rules::lower::read`), and
for today's rules about syntax. Its variants are `Premise`, `Bare`,
`Ordered`, `Whole`, `TwoParts`, `Unaligned`, `MayBeNothing`,
`NothingLeftOut`, `NothingAsserted` and `Required` of `CollectedError`,
reported as `Error::Collected`. `Required` asks what the claims say, so it
is raised where a document is checked (`syntax_rules/checked.rs`).

`rust/dialog-query/src/rule/collected.rs` checks the same of every rule as
it is compiled from its author's spelling: through the Rust API, from the
notation, and from a stored body (`TypeError::Collected`). So a rule a peer
stored that reads what a set's part took in some order is set aside on
every replica that receives it, and does not answer by an order on one and
not on another.

The rules the driver generates for a rule about syntax are compiled with
the second check only (`Analyzer::for_lowered`): the engine-alone lowering
holds the members of a set as a list, and reads variables it collected of
that list in other premises. The author's rule was checked before it was
lowered.

### Calls taken, with what was not taken

1. A collected variable is still bound to an aligned list underneath, in
   the engine (`Pattern::every`) and in the notation's matcher; what
   changed is that no rule can read it but under `...`. Not taken: a new
   kind of binding. It would have changed what a stored rule's pattern
   binds, and the static check gives the same observable meaning.
2. The engine's own check is of what a *set's* part collected. What a
   list's or a tuple's part collected it lets be, and the notation alone
   refuses that use to an author. Not taken: the same rule in both. A
   list's order is the same on every replica, so nothing answers apart, and
   the rules the engine-alone lowering generates read such variables.
3. `... ?rest` taken of a set is a set, in the matcher too
   (`Binding::Set`), and is put in the set's canonical order at the one
   place an order is asked for: `[... ?rest]`, or the parts of a call, in
   what a rule about syntax concludes. The order is of what the members
   are, so a form written in either order gives one expansion. The engine
   builds no list of a set, so a rule over data that writes it is refused
   (`Ordered`), where it would conclude nothing. Not taken: refusing it in
   both; today's fixtures write `(all ... ?effects)`.
4. Two parts' variables under one `...` are refused (`TwoParts`), where
   the fill refused them only when they took different numbers of members.
5. Where a key under `(option PATTERN)` is left out, what `PATTERN`
   collects under `...` is nothing (and `... ?rest` alone is the empty
   collection), and every other variable of it is bound to nothing
   (`Binding::Nothing`). Nothing is no form, so `{:a (option ?x) :b ?x}`
   does not fit `{:b 1}`, and a premise that reads `?x` does not hold, so the
   `unless` of one does, as in a rule over data. A
   conclusion says that what it writes may be missing, by the same mark:
   "A key a macro may leave out" below.
   A run, `(option #{... ?w})`, still spreads to nothing.
6. In a rule over data `(option ?x)` under a key is the engine's optional
   member, of any type. `(option PATTERN)` for a larger pattern is refused
   as unsupported there: a stored rule has no encoding for "this member
   may be missing, and is this pattern where it is not", and this work was
   not to add one. The engine now also lets an optional member that names
   nothing (a variable the rule reads nowhere else) be left out.
7. In a rule over data a record that is read takes the entries it does not
   name, so in `#{... {:email ?e} ... {:phone ?n}}` one member can fit both
   parts. It is in both ("A member in two parts" below). In a rule about
   syntax a record is closed and the two are apart, as #1685 asks.
8. Under a key the list `(option x)` is always the mark. A form that
   holds that list under a key is matched by writing it quoted,
   `{:a '(option x)}` (`phase::under_key`). So a form that holds the quoted
   list itself, `'(option x)`, is not matched by writing it.
   Since 2026-12-31 the same holds of the last part of a call and of a list
   (`pattern::optional_last`), and a quoted `'(option x)` is that form wherever
   it stands in a pattern. The mark on another part is refused (`NotLast`).
9. Gone with the sized float types (#1731). Was: `(float32 0.1)` as a part
   without `...` is refused as `VariablePart`.
10. F11 of the review: a rule's reference now includes `deduced` of a
    pattern read when it is a constant, so the rule that asks for deduced
    facts and the one that does not are two entities.
11. A set in a template of the engine-alone way is written with what is
    spread last, since its members have no order, and a rest may be written
    where one form stands, `(app/out ?rest)`: both were refused there and
    are not now. A named part beside a run, `(assert {:the ?t})` in a part,
    lowers to a rule that compiles.

12. A variable under `(option …)` inside `... PATTERN` is refused
    (`Unaligned`), in a set and in a list. A member without the key would
    leave its column short, and the match used to fail for every member.
    Not taken: skipping the member's value, which pairs the wrong ones. The
    engine refuses it for a set only, as in call 2.
13. A set a rule builds keeps its parts by how each is written, names
    among it. The labelling that names a rule's variables read the place
    of each in that order, so `#{?a ?b}` was labelled by its names: two
    entities for one rule, and a stored body that did not hash to its own.
    `Pattern::places` now gives parts that differ only in their variables
    one place. A pattern that holds no such set has the places it had, so
    no other rule's entity moves.

### The inversion and the rule with a member formula

The inversion kept a run as one fact for each member and read it back by
`collection-member`, which is why `#{... (assert ?facts) ...}` with
`(?facts collection-member ?fact)` cost what it did. That spelling is now
refused, and its replacement is three premises. `lower::matched_members`
rewrites the replacement, for the inversion only, into the run it was:
where a rule reads `#{… ... ?set}`, `(?set collection-member ?m)` and
``(?m = `T)``, with `?set` and `?m` read nowhere else, `T` naming one
variable once and holding no `...` or `(option …)` of its own, and the
set's other members constants, the form premise is
matched as `#{… ... T ... _}` and the member premise reads what `T` took.
Any other equality with a backtick pattern is taken apart by the engine's
own pattern (`whole::Apart`), under both evaluators.

### Gaps left

`GAPS` of `tests/syntax_differential.rs` lists each case. Those of this
piece:

- **`(option PATTERN)` in a rule over data**, for a pattern that is more
  than a variable: refused as unsupported. A stored rule has no encoding
  for a member that may be missing and is that pattern where it is not, so
  it needs an addition to the stored form.
- **`(option PATTERN)` under a key of a form inside the form read**, and
  more than three such keys in one rule: the inversion takes both, the
  engine alone refuses both (reason 6).
- **The rest of a set read as one value by a premise**, `(?rest = ?other)`:
  the inversion gives a set, the engine alone refuses it, since it holds
  the list of the members. `(?rest collection-member ?m)` is read by both.
- **A part of a set that holds an open map or a set**, beside others: the
  engine alone tells a part by one pattern over a member (reason 14).
- **`(option _)` under a key of a part of a set**: the inversion takes it,
  the engine alone refuses it, and so does a rule over data, for which
  `...` at the end of the map lets other keys be.
- **A set's part spread into the entries of a map**, `#{... (kv ?k ?v)}`
  to `{... {?k ?v}}`: the inversion writes it, the engine alone and a rule
  over data refuse it as not supported yet.
- **A set of many alike variables linked in a chain or a ring**,
  `#{[?1 ?2] [?2 ?3] …}` with every one read by one relation, was refused past
  eight or nine links as too symmetric to name. It is taken since #2249, which
  numbers alike variables part by part; `one_identity.rs` has rings and a chain
  of twelve.
- **One variable for a set's rest and for another thing**, `?r #{... ?r}`:
  refused under both, though a form could fit it.
- **`...` inside a pattern written after `...`**, `#{... [?a ... ?r]}`: the
  engine alone takes it and the matcher does not (reason 15).

One thing reads oddly and is not changed. A rest is a value whose members
are forms, not the form `[…]`, so a premise takes the rest of a list apart
by `(?rest = [?first ... _])`, and the same pattern after a backtick fits
nothing. A member is a form, and is taken apart after a backtick.

### A key a macro may leave out

```clj
(concept :app/name :the demo.app/name :as text)
(concept :app/nick :the demo.app/nick :as (option text))
(rule (deduce (?f :syntax-expansion* `(assert (?p :app/name ?name
                                                  :app/nick (option ?nick)))))
  (?f :syntax-form `(app/person ?p {:name ?name :nick (option ?nick)})))
```

`(app/person person:ada {:name "Ada"})` asserts a name and no nick. The
maintainer, 2026-12-25, of the same macro with a plain `?nick` in what it
asserts: "I think it's confusing because declarations says ?nick is
optional, yet assertion makes use of ?nick". Of three readings (a compile
error, no expansion, an expansion without the nick) he took the first,
"It's a compile error saying that you have to do `:app/nick (option
?nick)`", and with the mark written "it all aligns, unless `:app/nick`
claim isn't optional in which case that would also produce an error you
can't pass optional into non-optional".

- A key is left out by `(option ?v)` where nothing but a key under
  `(option …)` binds `?v`. Every other `(option ?x)` in a template is a form
  as it is written: one of a variable the pattern always binds, or of the
  expansion's own. It says all the same that the key may be missing, so it is
  held to the claim too.
- A plain `?v` as the value of a key is refused (`MayBeNothing`), naming
  the key and the mark to write.
- The mark stands as the value of a key in what is asserted: a relation of
  a fact, a member of a record, inside `(assert …)` or a rule's `:assert`.
  It stands too in the named parts of a form whose word is an author's,
  `(app/log ?p {:nick (option ?nick)})`, which hands on what may be missing
  (#1876): a rule of that word that needs the key does not fit a use without
  it, and the use is refused there. Anywhere else it is refused
  (`NothingLeftOut`): a part of a form with no key,
  `(app/greet ?p (option ?nick))`, a member of a list, a premise, a
  `retract`.
- A claim types a whole value `(option text)` as well as a member of a
  record. Where the claims known say that the key is always there, the rule
  is refused (`Required`). A relation of many values, `:app/tag*`, may have
  none, so its claim says no such thing.
- Of several assertions, `#{(assert …) (assert …)}`, one with nothing left to
  assert is left out.

`pattern::optional::settled` reads the marks, for both evaluators: over the
template before the notation fills it, and over each variant of a rule the
engine alone is given.

Calls taken, to confirm:

1. Overturned by the maintainer, 2026-12-26: that a read of a relation
   claimed `(option text)` is the same as of one claimed `text`. See
   "Reading what may be missing" below.
2. A stored rule whose claim now says the key is always there takes part,
   and each form of its word is warned of it. It still means what it says,
   and a peer may have retyped the claim after its author wrote it. A rule
   of the document itself is refused.
3. A rule that may leave out all it asserts is refused
   (`NothingAsserted`). `(assert #{})` is no form today, so a use would
   fail at the form, where the rule's author does not see it.
4. A relation no claim is known of is not judged: it is refused where a
   form writes it, as before.

Not done: a fallback, "none" for a missing nick. `coalesce` takes a value,
and a variable of a pattern holds a form as it is written, so
`({:source ?nick :fallback "none"} coalesce ?n)` is refused in a rule about
syntax. Two rules say it: one whose pattern has `:nick ?nick`, and one
whose pattern leaves it out and that writes "none". The inversion refuses a
mark whose variable is a part of another form than the one the conclusion
is about.

### Reading what may be missing

The maintainer, 2026-12-26, of the call above: "optional claims MUST be used
in conjunction with non-optional because otherwise everything is a match. Also
when premise is an optional claim it always produces a row either with some
value or none", and "reading optional needs (option ?n) it was designed so you
could always see what's optional" (#1800). `phase::optional` holds the checks,
asked of what an author writes, before it is resolved.

- A premise or a part of a select that reads a plain variable, typed or not,
  from a relation claimed `(option …)` is refused (`ReadUnmarked`).
- An `(option …)` premise whose subject no other premise names, and no key of
  the rule, is refused (`OnlyOptional`). `unless` names nobody. A subject that
  is the value of another optional premise, `(?p :app/pal (option ?q))
  (?q :app/nick (option ?n))`, is named by it, and the second premise asks for
  it: a row with no `?q` is left out, as before.
- `(option ?n)` written by an effect, an `induce` or an `assert` where the
  claim is not optional is refused (`WritesOptional`): the maintainer's "you
  can't pass optional into non-optional", said of a macro and taken to hold
  of a rule written by hand. Where all that is written may be missing, the
  rule is refused with the premise to add; the engine refused it before.
- `OnlyOptional`, and a select that would report what may be missing, are
  asked last, so what was refused for another reason is refused as it was.

Calls taken, to confirm:

1. Only who has a nick is `(option ?n)` with `(text ?n)` beside it. The type
   premise does not hold of nothing, and it lets a head conclude `?n`. No new
   form.
2. A constant and `_` stand unmarked. They bind no variable that may be
   empty, and ask for a value that is there. So does a premise under `unless`,
   where the engine takes no `(option …)`.
3. A stored rule holds the attribute and not the claim, so one that reads
   plainly runs on once the claim is optional, a peer's too, and is refused
   only when written again. No warning is given of it: nothing the branch
   stores says that its author's claim was another.
4. A fold, `(count ?t)`, reads what is there and is written as before.
5. A record or a collection is not `(option …)` whole.

A member of a record typed `(option text)` needs the mark too,
`(?p :app/card {:nick (option ?n)})` (#1878). The maintainer, 2026-12-26: "Yes,
the same rule everywhere". It was accepted before there were optional claims,
so documents that read one plainly are refused when they are checked again.
What is stored runs on. The messages that say how to write a record by its
members, or how to give a claim a member it requires, name the type premise.

6. To confirm: a concept that no claim is written for is read as before. What
   it may leave out is found from its definitions, and a definition that
   arrives later may leave out more, so refusing a plain read of it would
   refuse a document by the order its definitions arrive in, for something
   nobody wrote. Under "you always have a claim" (#1848) this has to be asked
   again.

### A member in two parts

The maintainer, 2026-12-25, asked where a member with both keys goes in
`(?p :person/contacts #{... {:email ?e} ... {:phone ?n}})`: "I'd say in
both groups". Until then the pattern was refused as `EqualSpecificity`.

- Which of two map patterns is more specific is told of the whole map, since
  its keys have no order. A variable under two keys ties their values, and
  that says more unless the other pattern ties them too, by a variable or by
  two equal constants. So `{:a ?x :c ?x ...}` and `{:a ?y :b 1 :c 1 ...}` are
  crossed, and `{:a 1 :b 1 :c 1}` is in both.
- A member is in every part it fits, except where another part it fits is
  more specific. So the two rules stand together: `{:email ?e :phone ?n}`
  beside `{:email ?e}` takes a member with both keys, as before; beside
  both `{:email ?e}` and `{:phone ?n}` it takes that member from both; and
  of `:a`, `:b`, `:c` and the record of `:a` and `:b`, a member with the
  three keys is in the record of two and in `:c`.
- Only a map has places with no left to decide by, so only two parts that
  each say more than the other under some key share a member. The engine
  calls the two `Specificity::Crossed`, which `Level` said before of these
  and of parts written alike. It covers records with an entry in common
  (`{:kind "x" :email ?e}` beside `{:kind "x" :phone ?n}`) and records
  inside a list or a record.
- Two parts written alike are still refused as `EqualSpecificity`: `... ?a
  ... ?b`, `{:a ?x}` beside `{:a ?y}`, and `{:a ?x}` beside `{:a ?x :b
  (option ?y)}`, which hold the same members.
- A rule about syntax still puts a form in one part. Two open records there
  (`{:a 1 ... _}` beside `{:b 2 ... _}`) are refused by both evaluators, in
  the form's pattern and in a premise: `SetPattern::order`, which the
  notation asks, stays strict where `SetPattern::new` is not.
- No stored encoding changed. A replica of an older release reads such a
  rule as one it cannot use, and sets it aside.

### What it costs

Millions of instructions, by callgrind, on the test binary of
`syntax_rules_engine`: `it_reports_what_the_port_costs` and
`it_reports_what_the_slice_costs`, 200 forms in the inversion and 100 on
the engine alone.

| | `f0957ec5` | `49581136` | this branch |
| --- | --- | --- | --- |
| inversion, port | 4,582 | 6,244 | 4,484 |
| inversion, slice | 4,476 | 5,734 | 4,359 |
| engine alone, port | 8,585 | not measured | 8,405 |
| engine alone, slice | 7,386 | not measured | 7,000 |

The rules measured are not written alike in the three columns: where the
earlier ones named a member in the pattern, `#{(assert ?fact) ... ?rest}`,
these take the set and read its members by a premise. The figures compare
what the same documents cost to expand, not one rule text. The first two
columns were measured by the earlier sessions and not repeated here.

### What was run

At `f8b9c894`: all of `dialog-notation`, 1,598 pass, none fail, 8 are ignored;
all of `dialog-query`, 1,608 pass, none fail, 3 are ignored; and on the engine
alone, over the five syntax files, 84 pass and 1 is ignored. The 16 tests of a
stored pattern rule in `dialog-repository` ran one code commit earlier, at
`a5370523`'s code, and pass in memory and on the filesystem.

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
     value (529 of the 538 calls with pairs in the fixtures). A reader's
     rule has to be narrower than the one the interim uses, and it is not
     the matcher's either, which starts where the pattern says.
   - A pattern that names a keyword in order, or parts after the pairs,
     reads differently under any rule that belongs to the form and not to
     the pattern. No rule in the repository is written so; the decision
     is whether such a pattern is meant to work.
   - The interim costs two facts for each form kept, about 67 ms a
     thousand forms here, whether or not the form has pairs.
2. **Nothing limits what a match may cost on the engine.** As the second
   piece left it, the inversion refused one form that fits in too many
   ways and the engine ran, so the lowering was capped at two named
   members of a set. The fourth piece removed the cause for set patterns:
   a set is parted in one pass, there are no ways to count, and the cap is
   gone. A rule that costs too much for another reason still has no bound
   on the engine.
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
6. Changed in the fourth piece by the maintainer's decision, the spelling
   is now `[... PATTERN]`: the spelling `[... (each PATTERN)]` [`[... PATTERN]`, which before the
   merge read as a view's spread of rows where the pattern is a map, and
   after it is one node and may be free to mean this].
7. The wire keys `after` and `each` are marked breaking (`feat(query)!`):
   an older release cannot decode a rule that uses them and sets it aside
   [not breaking, since nothing stored changes].
8. A variable inside `(each …)` is typed as a list and each item is
   matched untyped; an `(each …)` that names no variable makes the pattern
   one no row builds, so it is a test and never a constant [type the
   items].
9. Withdrawn by the fourth piece, which removed the formula:
   `collection/apart` gives a list of two, the member and the rest, as its
   one value [two outputs, `is` and `without`; a formula has one value
   wherever the notation reads one, so the pair kept the notation's side
   unchanged].
10. Withdrawn by the fourth piece, which removed the cap: more than two
    named members of a set are refused by the engine-alone lowering
    [accept them and let a large set run long].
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

## Tests of parts, and the rest of a call, after the second review

- A type test beside a pattern is of a part the rule takes from its form: by
  the pattern, as a member of a run, by a premise that takes a part apart, or
  under another name, `(?z = ?x)`. A test of any other variable is refused
  where the rule is read. It was accepted and never held, and under `unless`
  always held.
- A key of a map is the keyword it is written as wherever a pattern takes it by a
  variable: to a test, compared, and written out. It was taken as its bare name.
- A part compared with what the rule writes out, `(?x = 1)`, `(?x = [1])`,
  ``(?x = `(foo 1))``, `(?x > 1)`, `(?xs collection-member 1)`, is compared by
  what it writes: numbers by value, forms node by node. It is one more test the
  driver answers, so both evaluators and `unless` read it alike. It was accepted
  and never held, and under `unless` always held.
- What cannot be asked of a part is refused where the rule is read: a formula over
  it, one part ordered against another, a pattern of it without a backtick, a
  member of what is no run, and any comparison of a part another rule passed on.
- Not refused, since each works by the value: `(?xs = [])` of a run, and a part that
  another rule passed on compared after a backtick or a quote, ``(?p = `(foo 1))``.
- Left: `(unless (?xs collection-member 1))` is refused as not supported. A rule of
  its own says it by a relation of the form, and `unless` denies that one.
- Left: a part inside a record or a list a rule concludes, `{:kind 1 :part ?x}`, is
  not followed into the rule that reads it, so a constant compared with it there
  never holds.
- `(?xs collection-member ?x)` over the rest of a call, `(app/a ... ?xs)`,
  gives its parts in order, and none of its named parts, by both evaluators.
- Left: a call's `... ?xs` also takes the named parts of the form by the
  default evaluator, and by the engine alone the pattern does not fit a form
  that has any. The two differ on such a form with nothing said.
- A form too deep to be kept as a value (128 composites, about 40 to 60 nested
  forms) is refused at its form, and the others of the text stand.
- `{:at ?part :reason "..."}` of an error or a warning is told as the part and
  the reason, at the form. Left: pointing at the part's own place in the text.
