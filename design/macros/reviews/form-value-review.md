# Review of `form-value-design.md` and `claim-stored-form.md`

**Verdict: holds with named changes.** The value of part 4 can be kept, with
three rules it lacks (findings 5, 6, 8). The leaning of choice 3, the core
form's hash as the entity in 0.6, does not hold as argued (finding 1). Part 1
is still wrong in one row and short of two (2, 3, 4). Reviewed at `b86868e7`;
the last section, "Second pass", is of `1c17e0aa` and stands where they differ.

- **Verified**: a test in `rust/dialog-notation/tests/form_value_review.rs`
  asserts it (31 tests, all pass). Run
  `CARGO_INCREMENTAL=0 cargo test -p dialog-notation --test form_value_review`.
  A test that documents a fault asserts the faulty behaviour.
- **Read**: the code at the file and line given. **Reasoned**: argued here.

Findings are in order of what it costs to be wrong: first what cannot be
changed after 0.6, then what makes the value unsound, then what is put badly.
The claim's document is the last section.

## 1. Choice 3: the argument for the core form's hash as the entity in 0.6

The leaning rests on two sentences. Neither holds.

*"A second change of what an entity is costs a replica nothing more."* True of
the migration. The cost is elsewhere: the function that names a rule has to be
complete and final in 0.6. Counted in the engine: 7 kinds of premise
(`Proposition`), 8 constraints, 37 formulas, 3 kinds of pattern, `unless`,
`reduce`, `induce`, a write's trigger and needs, layers, picks, optional
reads; `rule/reference.rs` is 2,725 lines, `canonical.rs` 3,758, `body.rs`
635, tests included. The prototype writes attribute premises, writes and the
three patterns: one kind of premise of seven, no constraint but the equality it
lifts, no formula. Rules built through the Rust API and never written as a
form need a value too.

*"Then two things have to agree for good… one stored value has two entities or
two values one."* The first cannot happen and the second is today's design.
An entity is computed from the decoded rule, not from what is stored (read,
`dialog-repository/src/rules/error.rs:315-324`; verified,
`one_rule_read_from_five_bodies_is_one_entity`). A core form stored later is
one more body: it decodes to one rule, so one entity, and two values of one
rule are two bodies under one entity, which #1525 already has to settle. The
set pattern is not "such a place today": it is a construct not built, and gets
its reference when it is.

What the value cannot hold and the engine's structure does, verified,
`the_four_rules_on_the_form_give_two_values_where_the_engine_names_one_rule`:

- two pairs in one premise, `(?x :a ?n :b :small)`, a premise each, and the
  pairs exchanged: one rule, three values;
- the premises under one `unless`, exchanged: one rule, two values;
- a struct pattern in an ordinary premise with and without `... _`: one rule,
  two values (and the same struct behind a backtick is closed).

Each needs one more rule on the form, and each such rule is a reading of what
the form means, which is the lowering part 7 says is gone. Read,
`reference.rs:405-446`: a concept premise is named by its concept's reference
and its fields by their descriptors, a sameness a form has only after names
are resolved.

What the value holds and the engine does not (the core form's shape, a number,
finding 7) are faults of the notation's pass over equalities, not of the naming
function. They are fixed the same under either answer.

What the smaller answer loses for good, reasoned: that anyone who holds the
value names the rule by hashing it, and freedom from format 6's serializer as
the naming function (`reference.rs:248-266`, `613-634`: a premise and a typed
variable are named by their serde form; `body.rs:42-54`: a type's spelling
moved identity once). The second is had by a middle answer the document does
not offer: keep the merkle reference and clean the structure it is taken over
in 0.6. Storing the core form, the engine reading it, a rule taking a rule
apart: all can come after 0.6, given finding 4.

The document should say: the second answer, with findings 3 and 4 in 0.6; or
the first with its cost counted as above and the three pairs decided.

## 2. The value a form is, is stored by ordinary rules and facts today

Part 1, row 4, still says the value moves no ordinary rule's bytes or entity.
A quote where a value stands is today's `Syntax::value`
(`dialog-notation/src/compile.rs:2309`). Verified:

- `(deduce (?x :thing/code '(f ?y)) (?x :thing/size ?n))` holds those bytes in
  its body, and `'(f ?y)` against `'(f ?z)` are two entities
  (`a_quoted_form_in_an_ordinary_rule_is_todays_value_in_its_body_and_its_entity`).
  Run on `feat/notation-integration` at `890e3395` too: two entities there.
- `(assert (thing:1 :thing/code '(f ?y)))` stores it as a fact, which no
  upgrade rewrites (`a_quoted_form_asserted_is_todays_value_in_a_stored_fact`).
- An ordinary rule takes it apart by the keys `type` and `operator`
  (`an_ordinary_rule_reads_todays_value_of_a_form_by_its_keys`).

The row should read "any rule or fact that holds a quoted form | those rules |
0.6, or 0.6 refuses a quote where a value stands". It is a choice for part 8.

## 3. A type a claim gives is in the entity, and part 1 does not list it

Verified, `the_type_a_claim_gives_is_in_the_entity_and_the_engine_does_not_derive_it`:
the ordinary rule under `:thing/size` claimed `integer` and claimed `any` is two
entities; a body with the `int` taken out decodes to the `any` entity, so the
engine derives nothing; `entity` on a premise's `of` is derived. One rule text
under two replicas' claims is two rules, a failure of part 6's requirement that
part 6 does not list. #1484 decides it for every typed rule: 0.6 or a break.
Under choice 3's first answer the pass "that writes full names and types" is
this same decision, not built. Also open, his words (2026-12-24): "perhaps
entity URI schemes between inductive rule and deductive rule should be
different also".

## 4. "The core form can be stored in any later release" needs #1525 in 0.6

Read, `dialog-repository/src/rules.rs:168`: `source_bytes` takes the first body
stored under an entity. A later format beside format 6, or the attribute
"beside the one that holds a body" part 7 now proposes, is a second body there
for a 0.6 replica; one that reads it first and cannot decode it loses the rule.
Part 1 cites #1525 as asking for this. It is a condition of the second answer
and has to be in 0.6.

## 5. A value cannot tell a form from data, so stored data is read as code

Verified: `[/?t /_]` is data the notation accepts and is the proposed value of
the form `[?t _]`
(`data_an_author_can_write_is_the_proposed_value_of_a_variable_and_a_blank`).
A rule about syntax that binds a template's variable from a stored fact is
accepted today; under the proposal the datum `[/?t]` built into the expansion
reads back as a variable, and a map under `()`, which a peer can write though
no text gives it, as the call `(retract ?everything)`
(`a_stored_value_built_into_an_expansion_reads_back_as_a_variable_and_as_a_call`).
Today's value does not have this: a variable is a map tagged `type`.

Part 7 now says a pattern that means a symbol as data writes `'?x`. That covers
what a pattern takes, not what a template builds from a bound value. By the
second design principle the document needs the rule for the build: a variable
bound by an ordinary premise is built into a template as a quoted constant.
Under choice 1's other answer every list a fact holds is a call (verified,
`under_the_call_as_the_plain_list_a_list_of_data_is_a_call`).

## 6. A struct pattern with a rest takes every call

Part 4 argues for a map as the mark that "a pattern for a call and one for a
tuple never take each other's forms". Verified,
`a_struct_pattern_with_a_rest_takes_every_call`: `{... ?rest}` takes the value
of `(f 1)` whole and builds it again. A struct pattern in an ordinary premise
is open with nothing written (finding 1), so there it needs no `...`. The
document should say a map pattern never takes a map that holds the key `()`.

## 7. "Made from the form alone": what its test asserts, and what is left

Read, `form_value.rs:2578-2595`: `the_canonical_core_form_by_content_alone`
asserts the "one value" column. The engine's column is printed, and the row of
the set pattern is "not asked" where the table says "no (#1480)". "In every
case run, the value is one where the engine's rule is one" is asserted by
nothing, and finding 1 has four cases where it is false.

The defect it reports is real. Verified here,
`a_constant_by_an_equality_is_lifted_for_a_text_and_not_for_a_number_or_in_the_core_form`:
a text tied by an equality is lifted; a number is not, and is three entities
with the equality's sides exchanged; in the core form's shape a keyword is not
lifted and two variables tied are not made one. Run on the integration branch
at `890e3395`: the same, except that an equality's two sides are one rule
there, so two entities where this branch has three. A number is not lifted
there.

Not in either table, verified two entities
(`spellings_of_one_rule_that_are_two_entities_today_and_the_document_does_not_list`):
`(?n > 3)` and `(3 < ?n)`; a sum's inputs exchanged; a constant inside a
pattern, `{:a 1}`, against `{:a ?a} (?a = 1)`. The first and the third were run
on the integration branch too, and are two there. The one-entity rows of part 6
are asserted in `spellings_of_one_rule_that_are_one_entity_today`, and his
requirement is run on two branches that pull each other
(`one_rule_written_two_ways_on_two_replicas_is_one_stored_rule_after_a_sync`).

The caveats, weighed. The bound: ten alike parts of three premises are named
by the engine and from the form (verified,
`ten_alike_parts_are_labelled_by_the_engine_and_from_the_form_alone`); no legal
rule it refuses was found, and that is not a proof. The larger one is "no full
names and no types": until that pass exists the value of a rule is the same
under two replicas' different claims, so it names nothing, and the figures
167, 228 and 333 bytes are of a value that cannot be the entity.

## 8. `:a` and `"a"` differ in meaning today, and one struct can hold both

Verified: `(deduce {"when" … "assert" …})` is refused today, "a key is a
keyword", and its proposed value is the rule's
(`a_core_form_with_text_keys_is_refused_today_and_is_the_value_of_the_rule`);
`{:a 1 "a" 2}` has a value today and becomes a map with one key twice, which
the bytes round trip and `MapPattern` refuses, as does `{... ?a ... ?b}`
(`a_struct_of_a_label_and_the_same_text_is_a_map_with_one_key_twice`). The
reader changes of part 4 should add: both are refused at the read. "A form
that is data is its own value" fails for a word of no domain: the form `/todo`
is the symbol `//todo`
(`a_symbol_of_no_domain_as_a_form_is_not_the_value_it_is_as_data`).

## 9. Choice 2 as now put

The three are put fairly, and the third's costs are its real ones. Two cases
are missing. Verified,
`a_tagged_form_and_its_bare_twin_in_a_set_are_one_member_told_apart_by_the_order_written`:
in `#{(note "x" @doc/tag :draft) (note "x")}` the set's value holds one
member, so the bare twin is gone, and the prototype places the tag by where
the member was written, so two orders of one set are two forms. By part 5's own
path through a set, "the member's value", the twin is tagged: inside a set the
third way is the first. And a quote gives the value alone, so
`'(note "x" @doc/tag :draft)` drops the tag without a word. Not run by anyone:
whether a tag travels when `Pattern::build` builds the form into an expansion.

## 10. Smaller

- **`?0` and the tilde.** Sound. Read, `canonical.rs:81`, `394-399`, `636-641`:
  with `PREFIX` empty and a head name of digits the loop does not end; "has
  nothing to lengthen" understates it. Two constants, not an edit of one.
  Verified: `?1 ?0` and `?~1 ?~0` are names like any other.
- **No pattern takes only a blank** (verified,
  `no_pattern_takes_only_a_blank_or_only_one_variable`): `'_` in a pattern is
  the call of `quote`, and today's lowering refuses a quote in a pattern
  (`syntax_rules/lower/whole.rs:1315`). Part 7 now names the spelling; it is
  not built.
- **What "reads back" covers.** Read, `form_value.rs:611-634`: it compares the
  prototype's `Node` after ordering and asserts `read > 100`, not 351. Verified,
  `what_the_proposed_value_drops_or_refuses_that_todays_does_not`: `#{?a ?a}`
  becomes a set of one, a variable's name is capped at 62 bytes, `1.0` reads
  back `1`.
- **Choice 1** is now "the first to answer", which is right. Its own "wrong if"
  is answered against the proposal by its own count, 1,373 calls to 85 tuples,
  and it does not say so; finding 5's last sentence is the cost of the other.
- **Choice 4** proposes the answer whose cost it says is not measured, and
  `(?op ?x)` has no word to stand for the premise.
- **"To confirm with less at stake"** holds "a field's name is text" and "the
  variables of a form behind a plain quote are data": findings 8 and 5.

## `claim-stored-form.md`

**Holds with named changes.** The canonical form is sound. Two of its
arguments are not, and one thing it says 0.6 fixes need not be fixed.

**Is the layout fixed for good by a claim's entity?** Only because the form
was chosen to be a call. Reasoned: a claim has no variables and no order, so
it can be stored as plain data, a map such as
`{"the" :xyz.chat/say "many" false "type" {"at" natural "text" text}}`. A map
of data is one value under both answers of choice 1 and its text keys are
data's own, so the entity depends on neither open choice. It costs a converter
and the sentence "it is the claim form's own value"; a merkle reference, as a
rule has, costs a naming function and a check on every read. Offer the map, or
say why a claim has to be a form.

**"A stored rule holds the claim it was checked against."** The test asserts
that one text read twice is equal (`form_value.rs:2278-2286`) and looks at no
rule. Verified,
`what_a_stored_rule_does_not_hold_of_the_claim_it_was_checked_against`:

- a scalar's type is held at a variable or a blank, not at a constant:
  `entity` and `any` are one rule;
- of a record a rule writes, nothing: `{:size integer}` and `{:size any}` are
  one rule, the head being `{"attribute": {"the": …}}`;
- of a record a premise reads, the type of each member read, nothing of the
  others: one member and two are one rule;
- of an enum, nothing: `[:todo :done]`, other cases and `entity` are one rule.

The conclusion stands, a name fact changes nothing a stored rule means; the
premise does not. R54's "the type is part of the attribute" and "the compiled
form inlines the choice" are true in a stored rule of a scalar at a variable
only; two record claims are, to a rule that writes one, the same attribute.

**R54's cases**, verified as the check answers today,
`r54s_cases_as_the_check_answers_them_today`: two types under one relation and
two short names are taken; under one short name the read is refused until its
value is typed; one short name over two relations is refused at the second
claim; one claim under two short names is one rule by either. **Many against
one is the case the document gets wrong**: `:xyz.badge/tag*` and
`:xyz.badge/tag` are "two claims", each good alone, and today the pair is
refused, "one attribute is one value a subject or many". R54 makes two types
two attributes, not two cardinalities. Two replicas can each store one; step 3
has to say which is set aside, by a rule every replica computes alike.

**Does every type have a value?** Verified,
`the_types_a_claim_can_write_as_proposed_values`. An enum's cases in two orders
are two claims where a stored rule is one: say whether the order means
anything, and sort if not. A keyed collection `{text entity}` and a record of a
member named `text` are one value inside a claim's head, today's reader folding
a call's one struct into labels: the value needs the reader change of part 4
that is not built. A claim of one part is refused today ("is no claim").

**A peer with name facts alone**, reasoned. I agree a name outside the content
gives a writer no power a second claim would not. The exposure is step 2: one
name fact tying a short name to a second claim stops every document that uses
the name without its own claim from compiling, on every replica it reaches.
The remedy, the document's own claim first, is written into each document; say
so. If a peer's retraction of a name fact is honoured, new text compiles
against the peer's claim unrefused. Step 3 should also set aside a claim whose
entity is not the hash of its value.

## What was not got to

- Two source maps of one rule: this branch stores none. The sync is two
  branches of one repository on volatile storage, not two peers.
- The core form's round trip for formulas, concept premises, `reduce`,
  `induce` and layers; `unless` and several pairs were run for sameness only.
- A rule evaluated in a session; the working spelling with a head field `0`.
- Whether a relation written on a form survives `Pattern::build`.
- Anything of a claim stored, synced or resolved: there is nothing to run.
- `statement.rs` and `upgrade_rules` were read at their heads only.
- #1480 and #1460 were not read in full. R54 was read at its source; R66 only
  as the claim's document quotes it.

## Second pass, of the document at `1c17e0aa` (its tests at `2e85c1b6`)

**Verdict unchanged: holds with named changes.** The author's 17 tests pass
(run), and the engine's column of part 6 is now asserted. The finding numbers
in this section are the first review's, at `d0d7ae71`, as the author uses them.

### Where the author disagrees

- **Finding 6, third item: the author is right and I was wrong.** Verified,
  `a_keyword_tied_inside_a_pattern_is_lifted_and_a_number_is_not`: `{:a :open}`
  against `{:a ?a} (?a = :open)`, the same with a text, and `[:open ?b]`
  against `[?a ?b] (?a = :open)` are one entity each; with `1` they are two.
  Read, `phase/closure.rs`, `closed_deduce`: the number is kept on purpose
  (#1145). Part 6's row for a number is right as put.
- **Finding 4: right that the value is no fault in itself; rule 1 as worded
  does not close it.** Rule 2 passes its own test and was not attacked. It
  costs part 4's "a form that is data is its own value": by that test the form
  `[/?t /_]`, which is data, is not the value it is as data. Verified:
  - It holds for a datum inside a datum, for a datum that is itself a quote
    (`rule_one_holds_for_a_datum_inside_a_datum_and_a_datum_that_is_a_quote`),
    and at a run, each member under a quote of its own.
  - **An expansion expanded again breaks it**,
    `a_rule_that_takes_any_call_takes_a_quote_and_builds_what_it_holds_bare`.
    A quote is a call. A rule with the pattern `(assert (?s ?r (?op ?x)))` and
    the template `(assert (?s ?r ?x))` takes the first expansion, `(assert
    (thing:1 :app/default '[?t]))`; `?x` is bound by a pattern over the form,
    so rule 1 adds nothing; it builds `[?t]` bare, and `?t` is the second
    expansion's variable. Its author wrote no `quote`, and `(?op ... ?rest)` is
    the pattern part 4 gives for "a rule that takes any call". The document
    should add a third rule, of the kind it already gives the mark: **a pattern
    that does not write `quote` does not take a quote.** That makes `quote` a
    construct the engine knows, in 0.6 if the value is.
  - **It has no spelling at a key**,
    `rule_one_holds_at_a_run_and_has_no_spelling_at_a_key`: for `{?k 1}` with
    `?k` bound to data, the quote is a map and no map is a key. Say: such a
    template is refused where it is defined.
  - A variable bound by a pattern over the form and by a fact both is no
    breach (reasoned): what is built is what the document held. But "a pattern
    over the form" has to be told from any other premise, and part 7 proposes
    that a rule about syntax is an ordinary rule over claimed relations. A
    fact a peer stores under `syntax.form/value` is then "the form". Not run:
    this branch stores no such rule. Say that the relation is read from the
    temporary layer only.
- **Finding 2: right about the case, and part 1's row is wrong because of
  it.** Two claims, two rules, is R54. By the same sentence the fault is where
  today gives **one** rule under two claims, verified in the first review,
  `what_a_stored_rule_does_not_hold_of_the_claim_it_was_checked_against`: a
  constant where the typed part stands, a record the rule writes, the members
  a premise does not read, the cases of an enum. Part 1 says the type staying
  moves "nothing". To stay by R54 it has to be written in those places, which
  moves the entity of every such rule: 0.6, or R54 holds for a variable only.

### Part 1 and choices 1 to 3

- **Choice 1 is not the whole choice.** Read on the integration branch at
  `890e3395`: only a quote stores a form's value (`compile.rs:2258`); no rule
  about syntax exists there, and a rule holding `syntax/read` is refused when
  compiled (`supplied_tests.rs`, head). Three public surfaces hand today's
  value to an embedder, who can store it: the `tree` cell of `syntax/read` in
  a select (`supplied.rs:152`), `Syntax::entity`, `form:` and the value's
  reference (`syntax.rs:1125`), and `Syntax::encode` (`syntax.rs:1135`). The
  refusal leaves all three. Say what 0.6 promises of them.
- **Choice 3's leaning decides choice 1, and the document does not say so.**
  Verified, `the_canonical_core_form_under_the_two_layouts_of_a_call_is_two_values`:
  the ordinary rule's core form under choice 2's two layouts is two entities.
  With the leaning, the mark, the text keys and every spelling of part 4 are in
  every rule's entity, quote or none, so "refuses the quote, and the value
  stays free to change" is not on offer. Choices 1 to 3 are one choice of two
  answers: (A) part 4's value, its three rules and the writer, all in 0.6; (B)
  the refusal, and a name that does not pass through a form's value. Put them
  so: A's cost is the sum, and choice 1 says of it "none of it is started".
- **The leaning is coherent, and narrower than "only the writer".** Reasoned.
  A writer with no reader can exist: `reference.rs` is one today, and `judge`
  needs only rule to name. Three things the document should then say:
  - The writer prints the engine's canonical rule. Choice 3 says "with the
    four rules of part 7"; `judge` holds a body, not text, and the four rules
    give two values where the engine names one rule (section 7 above).
  - What pins it: bytes for each construct, as #1526 asks; and, over every
    rule of the fixtures and tests, that rules equal by the new entity are the
    rules equal by today's reference, but for part 6's listed rows. That can be
    asserted now. That two rules never print one value only a reader proves.
  - So shipping the reader is not 0.6's, but every spelling it needs is,
    being in the hashed bytes. One is already owed by part 7's own words: a
    constant symbol `_` or `?x` inside a pattern has none
    (`no_pattern_takes_only_a_blank_or_only_one_variable`). The writer prints
    it as the blank, two rules under one entity, or refuses a rule the engine
    holds. Unwritten too: formulas, `reduce`, `induce`, layers, a variable
    whose type no relation gives.
- **My middle answer is put fairly but for one clause.** "A second canonical
  form, one that only names" is as true of the leaning in 0.6: both are hashed
  and never read there. What differs is that the leaning's structure can be
  stored later, and the middle's does not depend on part 4. That is the trade.

### Not got to in this pass

Nothing ran on the integration branch this time: it was read. The assertion
over all fixtures that would pin the writer is described, not written. The
review's helpers are the prototype's at `b86868e7`, so its `form` does not
apply rule 2. The claim document's changed paragraph was read; it adds nothing
to test.
