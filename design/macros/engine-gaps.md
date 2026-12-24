# What the engine cannot say of a rule about syntax yet

Status: result of the work on `feat/syntax-rules-engine-alone`. Three gaps
are filled in the engine, one of them in part; 92 of 438 compared parts
still differ, in 37 listed entries. The engine-alone way does not yet take
the port of the core form: see "keyword pairs" below, which is the one gap
that decides that, and is a question for the maintainer before it is work.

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
- `Eval::Engine`: `lower/whole.rs`. A form is kept as three facts of its
  entity (the word it applies, the value its tree is, the name of each
  named part). The pattern premise is lowered to the engine's own patterns
  over that value, with `collection/member` and `collection/apart` for the
  members of a set or the entries of a map. The engine builds every template. Nothing is matched and
  no template is filled outside the engine.

`Rules::read_by(text, eval)` and `Rules::of_by(forms, eval)` take the way;
`Rules::read` and `Rules::of` take it from `SYNTAX_EVAL=engine|inverted`.

What is the same in both ways and outside the engine: the loop of rounds
and its bounds, telling which rule a conclusion came through
(`{:rule "name" :is …}`), refusing rules that disagree about a form,
naming apart a variable only a template names, and reading the value a
rule concluded back as a tree.

## The measure

`rust/dialog-notation/tests/syntax_differential.rs` evaluates 190 cases
both ways (438 parts: whether the rules are accepted, and what each form
comes to, with the rules it came through, its warnings or its refusal word
for word). 165 cases are what `tests/syntax_rules_engine.rs` gives the
driver, written down by the driver (`SYNTAX_RECORD`); 25 are written in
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

92 of 438 parts differ, in 37 entries. The test passes with exactly these
listed (`GAPS` in `tests/syntax_differential.rs`).

| # | reason | entries | state |
|---|---|---|---|
| 1 | a part written after `... rest` | 0 (was 17) | filled |
| 2 | members of one set | 2 (was 7) | filled for up to two named members; more are refused, see below |
| 3 | the members a set pattern does not name, read | 2 (was 3) | filled where they are read as a set; left where they are written as parts in order |
| 4 | keyword pairs written after the parts of a call | 16 | left. Not one of the twelve at the start: these 16 were under 1 and 4, and showed once those were filled |
| 5 | a pattern, or a template, for each part | 0 (was 5) | filled |
| 6 | a key a form may leave out | 3 | left |
| 7 | a gathered set written as parts in order | 2 (was 1) | left; `own/ways/several` moved here from 2 |
| 8 | one variable taking parts of two kinds | 1 | left |
| 9 | a map key that is a variable | 1 | left |
| 10 | a quote inside a pattern | 1 | left |
| 11 | a repeated variable compares by value | 1 | left, for the maintainer |
| 12 | both refuse, in different words | 8 | left |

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

## Gaps left

"Ordinary rule" is a rule with nothing of syntax in it that meets the same
gap.

### 4. Keyword pairs written after the parts of a call (16 entries, the port)

- Smallest: ``(?f :syntax/form `(app/call ?first ... {?key ?value}))`` with
  `(app/call 1 :k 3)`. Inverted: `?key` is `:k`, `?value` is `3`. Engine:
  the rule is refused. Four of the port's fifteen rules are written this
  way, so the port, in both orders, and every case built on it are here.
- What happens: the reader keeps `(app/call 1 :k 3)` as three parts in
  order, `1`, `:k`, `3`. That `:k 3` is a pair is not in the tree; the
  notation's matcher works it out each time it matches
  (`rust/dialog-notation/src/pattern.rs:230`, `entries`), by reading the
  parts two at a time from the first keyword.
- What it would take in the engine: a run read two items at a time while
  the first of the two is a keyword, with the pairs bound as a map, and a
  map pattern whose key is a variable (gap 9). The first has no use I can
  name outside this case.
- Recommendation: do not build that. Have the reader keep keyword pairs as
  the call's named parts, which it already has (`operand.terms`); then the
  pattern is a record pattern, which the engine has. See "for the
  maintainer".
- Ordinary rule: no, which is the point: this one is the shape of the
  stored form, not a missing feature of rules.

### 3. The members of a set written as parts in order (2 entries)

- Smallest: ``(deduce (?f :syntax/expansion `(app/list ... ?others)) (?f :syntax/form `(app/pick #{(first ?m) ... ?others})))``.
  Where the template writes them as a set, `#{... ?others}`, both ways now
  agree.
- Where: a set is kept as a list of `[key, member]` pairs and the empty
  set as one pair of a blank; the run of a list pattern is built from a
  list.
- What it takes: the members of a set as a list, in the set's order; it
  is one feature with 7. `[... (each [_ ?member])]` over the pairs nearly
  says it and fails on the empty set's blank pair.
- Ordinary rule: yes, any rule that concludes a list from a set.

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

### 8, 9, 10 (1 entry each)

- 8, one variable taking parts of two kinds (`?r` after `...` among a
  call's parts and among its named parts): not looked into.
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
each way on this machine before the merge, medians. Not a gate run; the
numbers say the order of the cost and no more.

The slice (three rules), microseconds a form:

| forms | today's expander | inversion | engine alone |
|---|---|---|---|
| 1 | 179 to 248 | 450 | 1070 |
| 10 | 160 to 190 | 197 | 574 |
| 100 | 136 to 153 | 145 | 459 |
| 1000 | 145 to 155 | 162 | 476 |

Engine alone is about 3 times the inversion and today's expander at a
thousand forms. The time is in the queries: 335 ms of 476 for a thousand
forms, against 71 ms of 162 inverted. Keeping the forms as facts costs
about twice what keeping the matches does (74 ms against 32, storing 22
against 13).

Reading rules: 3 rules 26.6 ms against 8.9 inverted (1.3 for today's
expander); 6 rules 54.6 against 30.5; 23 rules 108.4 against 34.7. A later
form compiled alone with 23 rules read: 5.1 ms against 2.4.

The port of the core form (fifteen rules): inverted 206 microseconds a
form at a thousand forms against today's 170. Engine alone: not measured,
the rules are refused (keyword pairs).

The inverted way and ordinary reads: no code on the path of either was
changed but the list pattern itself, which gained two fields it checks
once where a run is read. The perf gate and the replication gate were not
run.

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

## What was run, and what was not

On the merged tree (`c6bc1c4`), each alone, `CARGO_INCREMENTAL=0`:

| command | result |
|---|---|
| `cargo test -p dialog-notation --lib` | 183 passed |
| `--test syntax_rules_engine` | 52 passed |
| `--test core_form` | 5 passed |
| `--test inner_forms` | 18 passed |
| `--test match_bound` | 30 passed |
| `--test rule_relations` | 13 passed |
| `--test phases` | 36 passed |
| `--test notation` | 92 passed, 1 ignored |
| `--test answers` | 4 passed |
| `--test syntax_differential` | 1 passed: 190 cases, 438 parts, 92 differ, 37 listed |
| `--test syntax_identity` | fails, 1 of 2: the recorded identities of the fixture's forms. It failed before this work; the merged reader moves more identities by its own design. Not looked into |
| `cargo test -p dialog-query` | lib 1484 passed, 3 ignored; the other targets 45, 13, 1, 1, 5, 22, 8 passed |
| `cargo test -p dialog-repository --lib` | 1862 passed |
| `cargo clippy -p dialog-query -p dialog-notation -p dialog-repository --all-targets --all-features -- -D warnings` | clean |
| `cargo fmt --all --check` | clean |

Not verified:

- The perf gate and the replication gate were not run, and nothing under
  `rust/dialog-perf`, `rust/dialog-baseline`, `rust/dialog-soak` or the
  baselines was touched.
- `SYNTAX_EVAL=engine` over `--test syntax_rules_engine` was last run in
  the first hour (45 passed, 7 failed, the gaps); not rerun. The cost run
  shows the port still refused that way.
- The wasm targets and `dialog-corpus` were not built or run.
- `deduced_writes_tests::it_answers_a_fold_asked_again_as_it_did`
  (`dialog-query`, lib) failed once in one full run and passed alone and
  in every later full run, six of them. I did not find out why, nor
  whether it does so on the base commit.
- The cases of `inner_forms.rs`, `match_bound.rs` and `rule_relations.rs`
  and the fixtures `core-form.clj` and `core-form-keys.clj` as written are
  not in the differential test: they are tests and rules of today's
  expander, not ported.
- The costs are one run each, before the merge.

## For the maintainer

1. **Keyword pairs are parsed out of a form's parts each time a pattern is
   matched.** A call `(app/call 1 :k 3)` is kept as the parts `1`, `:k`,
   `3`, and `... {?key ?value}` means "the parts from the first keyword
   on, two at a time". The inversion does that in the matcher. The engine
   could be taught to, with a feature only this needs. Recommendation: the
   reader keeps them as named parts, as it does for `(f {:k 3})`, and the
   pattern becomes a record pattern. That changes the value, and so the
   identity, of every call written with keyword pairs, which is the kind
   of change `feat/syntax-rest-one-node` just made for `...`. Until this
   is decided the port does not run on the engine alone.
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
