# What the engine cannot say of a rule about syntax yet

Status: first inventory, before any gap is filled. The table at the end of
the work, the gaps filled and the costs are added below as they land.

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
  over that value, with `collection/member` for a member of a set or an
  entry of a map. The engine builds every template. Nothing is matched and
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

## Each gap

"Where" is the place in the engine, or in the notation's compiler of
ordinary rules, that would have to change. "Ordinary rule" is a rule with
nothing of syntax in it that meets the same gap.

### 1. A part written after `... rest`

- Smallest: ``(deduce (?f :syntax/expansion `(app/list ?last ... ?rest)) (?f :syntax/form `(app/last ... ?rest ?last)))`` with `(app/last 1 2 3)`. Inverted: `(app/list 3 1 2)`. Engine: the rule is refused.
- Where: a list pattern is its first items and a run that takes every item after them, `ListPattern { items, run }` (`rust/dialog-query/src/pattern.rs:85`); taking apart is `take_apart` (`pattern.rs:541`), building `draft` (`pattern.rs:451`).
- What it takes: items after the run in `ListPattern`, in taking apart (the run is what is left between) and in building (the run's items, then the items after), in its wire form and in what the notation compiles a value pattern to.
- Ordinary rule: yes. `(deduce (?p :path/leaf ?leaf) (?p :path/segments [... _ ?leaf]))`, the last item of a list, cannot be written.

### 2. Several members of one set

- Smallest: ``(?f :syntax/form `(app/both #{(left ?a) (right ?b) ... ?others}))`` with `(app/both #{(left 1) (right 2) 3})`. Inverted: `?a` 1, `?b` 2. Engine: refused. Without `...`, `#{(left ?a) (right ?b)}`, the same.
- Where: a member is a premise of `collection/member` (`rust/dialog-query/src/formula/collection.rs:20`) over the entries the set is kept as. Two of them over one set say nothing of being different members, and nothing says that no member is left.
- What it takes: for two members, that they differ (members of a set are different values, so an inequality of the two says it); for "no other member", the size of a collection.
- Ordinary rule: yes. "A post tagged with two different tags", `(?p :post/tags ?tags) (?tags collection/member ?a) (?tags collection/member ?b)`, gives `?a = ?b` too unless the rule says they differ, and "a set of exactly these two" has no formula for the size.

### 3. The members a set pattern does not name, read

- Smallest: ``(deduce (?f :syntax/expansion `(app/pair ?m #{... ?others})) (?f :syntax/form `(app/pick #{(first ?m) ... ?others})))`` with `(app/pick #{(first 1) 2 3})`. Inverted: `(app/pair 1 #{2 3})`. Engine: refused.
- Where: `collection/member` gives a member and nothing gives the collection without it.
- What it takes: a formula that gives a collection without one member (or without the members of another).
- Ordinary rule: yes. "The other participants of a chat": `(?c :chat/members ?all)` and the members but `?me`.

### 4. A pattern each part not named matches

- Smallest: ``(?f :syntax/form `(app/unwrap ... (seen ?x)))`` with `(app/unwrap (seen 1) (seen 2))`. Inverted: `?x` is `1 2`. Engine: refused.
- Where: `ListPattern` (`pattern.rs:85`): the run is one variable that takes the list.
- What it takes: a run that is a pattern, matched by each item left, each variable of it bound to the list of what it took; a list an item of which does not match is not matched.
- Ordinary rule: yes. "The SKUs of an order's lines": `(?o :order/lines [... {:sku ?skus}])`. Today a rule gets one row a line by `collection/member` and gathers them again with `distinct`, which loses the order and the repeats.

### 5. A template written once for each part

- Smallest: ``(deduce (?f :syntax/expansion `(app/list ... (seen ?x))) (?f :syntax/form `(app/each ... ?x)))`` with `(app/each 1 2 3)`. Inverted: `(app/list (seen 1) (seen 2) (seen 3))`. Engine: refused.
- Where: building a value from a pattern, `Pattern::build` and `draft` (`pattern.rs:388`, `pattern.rs:451`): a run is spliced as the list it is.
- What it takes: the other half of 4: a run that is a pattern builds one item for each item of the lists its variables hold.
- Ordinary rule: yes. A rule that concludes a list of records from a list of values, `(deduce (?o :order/lines [... {:sku ?skus :count 1}]) …)`.

### 6. A key a form may leave out

- Smallest: ``(?f :syntax/form `(app/opt {:when #{... ?premises} ... ?keys}))`` with `(app/opt {:x 1})`. Inverted: `?premises` is nothing. Engine: the lowering writes the rule twice for each such key, once with the key and once with `(unless (?f :syntax-form/key* "when"))`, so it refuses more than three such keys, a key of a form inside the form read, and what took the members read by another premise.
- Where: a field of a record pattern must be there, `take_apart` (`pattern.rs:541`); a member may be absent only where the variable's type says so (`optional_member`, `pattern.rs:360`).
- What it takes: a field of a record pattern that may be absent, with what its pattern binds where it is. Not looked into further yet.
- Ordinary rule: yes. `(?e :profile/record {:name ?n :nick ?nick})` where the nick may be left out is two rules today.

### 7. A gathered set written as parts in order

- Smallest: `(?f :t/member* (distinct ?all))` then `` `(app/list ... ?all) ``. Inverted: `(app/list 1 2 3)`. Engine: refused; `` `(app/members #{... ?all}) `` works in both.
- Where: the run of a list pattern is built from a list (`draft`, `pattern.rs:451`).
- What it takes: the members of a set as a list, in the set's order.
- Ordinary rule: yes. Any rule that concludes a list from what it gathered.

### 8. One variable taking parts of two kinds

- Smallest: the rule `what_the_engine_could_not_say_is_said` holds with `?r` after `...` among a call's parts and among its named parts. Not looked into yet.

### 9. A map key that is a variable

- Smallest: ``(?f :syntax/form `(app/m {?k ?v}))``. Engine: refused. Not looked into yet; `collection/member` over the entries binds a key, so this may be the lowering's refusal alone.

### 10. A quote inside a pattern

- Smallest: ``(?f :syntax/form `(app/q '?x))``. The matcher reads the quote as the form it quotes. Not looked into yet: it is probably the lowering's refusal alone, a quote being an application like another in the value.

### 11. A repeated variable compares by value

- Smallest: ``(?f :syntax/form `(app/same ?x ?x))`` with `(app/same #{1 2} #{2 1})`. Engine: it fits, `(app/twice #{1 2})`. Inverted: no rule takes it.
- Here it is the inversion that differs from the meaning: the two sets are one value, and the matcher compares the trees as written (the earlier driver said so: "Matching is structural as the matcher is"). To change in the inversion; see "for the maintainer" for what that touches.

### 12. Both refuse, in different words

Seven rules that can take no form or fill no template (a `...` inside a
pattern after `...`, a repeat of a variable that holds one form, a backtick
inside a pattern, …) are refused by the inversion for that reason and by
the engine-alone lowering as "not yet supported". They should be refused in
one place with one wording. The eighth, a supplied formula in a rule, is
refused the same by the compiler of rules, each way quoting the rule it
lowered to.

## Suspected, and what was found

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

## For the maintainer

1. **Two rules, one value.** A relation claimed to hold one value, concluded
   `"a"` by one rule and `"b"` by another about the same form, answers
   `"b"` and says nothing, in both ways. The driver refuses two rules that
   conclude different expansions of a form, naming both; for a relation of
   the author's own nothing does. Recommendation: not to change silently;
   an ordinary rule set meets it too, so it is a question about the engine
   (refuse, or report an election), not about syntax.
2. **A repeated variable over sets.** The engine's answer, by value, is the
   meaning by the decision. Changing the inversion means changing the
   notation's matcher (`pattern::matches_in`), which today's expander
   shares, or comparing by value in the driver alone.

## Calls taken, to confirm

1. The engine-alone lowering is the lowering of `feat/syntax-rules-on-engine`
   (`cfb2d99`) brought forward as `lower/whole.rs`, beside `lower.rs`
   [one lowering with a switch inside it].
2. The cases of the differential test are written down by the driver under
   `SYNTAX_RECORD` and kept as a fixture [each case written out in the test].
3. Forms are compared by the reference of their value, so the order a
   struct's fields or a set's members print in is no difference
   [by text].
4. A case whose rules one way refuses is listed once, by the case's name
   [each of its parts].
