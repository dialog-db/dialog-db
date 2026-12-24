# The canonical core form names a rule: what A costs, and the order to build it. A spike

**Verdict: A fits 0.6, with named risks.** Every construct the engine stores is written as the value and read back to the rule the engine names today: 24,896 of 24,926 gathered rules, under the decided layout (a list and a tuple, two kinds) and under the design's mark; the 30 left are rules the engine builds for itself and never names. The value parts the corpus as today's reference does but for one entity, where today's reference is at fault.
**The risks are not in the mapping.** (1) Hashing the value is not all: naming needs the engine's canonical form (the numbering of variables, lifting, inferred types). The numbering is stated over the value alone in part 12, simpler than the engine's search and equal to it on every rule of the corpus; it renumbers 39% of rules, so it is of the first version or never cheap. (2) 13 spellings are invented here and would be of the first version. (3) Eleven changes of what is one rule are open, or decided and not built; each made after 0.6 raises the version (part 7).
**The plan** (part 9), in order: the fourth kind of value; the changes of sameness that must precede the first version; the writer in the engine and `this()` from it, with the version; the labelling over the value; a peer's value; the migration; the gates. Final at the release: all the reference covers. Free after it: how a definition is stored, the reader, the notation reading the core form. Reasoned, not measured: seven to ten weeks of one person's work after the decisions. The spike has the mapping, a reader, the labelling from outside and the proof, and none of the engine's side.

Branch `spike/core-form-names-a-rule`, from `design/form-value`. Nothing stored, encoded or gated is changed. Run: `cargo test -p dialog-notation --features dialog-query/spike-corpus --test core_form_spike -- --nocapture --test-threads=1` (25 tests, all passing in the test profile and in a release build). Tests named below are in `rust/dialog-notation/tests/core_form_spike.rs` or in `pairs.rs`, `version.rs` or `number.rs` under `core_form_spike/`. "Counted" is a script's count, not asserted; "reasoned" and "read" are neither.

## 1. What was built

- **A writer** (`write.rs`, 694 lines): the engine's canonical body, as `encode` gives it after `canonical.rs`, to the value. It refuses by name any key it has no spelling for.
- **A reader** (`read.rs`, 612 lines): the value back to a body `DeductiveRule::decode` or `InductiveRule::decode` takes. It goes through no part of the notation: of 15 spellings checked (`which_of_the_spellings_the_notation_reads_today`) the notation reads the value's own for a variable, `unless` and a struct pattern, and not the text-keyed struct, a full relation name without a claim, a type at a relation or a variable, the options struct, the one applied form or `match`.
- **Two layouts behind one switch** (`value.rs`, `Layout`): the decided one and the design's part 4. Every corpus test runs under both.
- **The version** (`version.rs`): in the form and in the identifier, with the lowest version found from the form alone.
- **The numbering of variables** (`number.rs`): part 12's page as code, written from the statement and not from the engine's search.
- **The corpus**: every rule the library tests of `dialog-query` (1,484 tests) and `dialog-repository` (1,862) and the notation's library tests with 56 of its 131 other test files built, named or encoded (a hook behind the feature `spike-corpus`, `rule/harvest.rs`): 24,880 rules. With them the 92 rules the notation's fixtures compile to and one built rule for each formula, resolver and constraint. The hook asks a rule for an entity where it is built, also the rules the engine writes for itself and never names (part 4), so each rule is taken as the engine reads its body back, the way a stored body is named: 24,926 rules.

## 2. The layout: a list and a tuple are two kinds (#1573)

Decided on 2026-12-24: `(?t :todo/overdue true)` is the list of those three items, `[1 2]` is a tuple, neither holds a mark. `dialog-corpus` has one kind of sequence, so the spike **models** it: a list is today's `List` and a tuple is a stand-in, `{[] [a b]}`. What is one value and what is two is as a fourth kind would have it (the stand-in is no other value); the references are not those a fourth kind would give; bytes count a tuple as the sequence it would be (`weight`).

The real kind was not added: it is not cheap. Read, not built, it touches `composite.rs` (the kind's tag, `kind()`, the reference, which needs a type of its own so that a list and a tuple of the same items are two references, `Debug`, the JSON form `{"list": …}`), `value.rs` (`ValueDataType`, so where a list sorts among values), `key.rs`, `tree.rs`, `inspect.rs`; in the engine `pattern.rs` (a `(…)` pattern takes lists only, `[…]` tuples only), `formula/collection.rs`, `reduce.rs`, `supplied.rs`, the wire form; `rules/layer_names.rs`; the notation's `data.rs` and `Syntax::value`. 31 uses of `CompositeKind` in 5 files and 160 of a list's constructors and tests in 28 (counted). A line of its own in the plan: one to two weeks.

- **Ends**, of the design's part 4 and the review: the map of one entry under `()` as the mark of a call and the engine's rule that a map pattern does not take it (the writer needs neither); a struct pattern with a rest taking every call (a call is no map); a list of data being the value of a call (data in brackets is a tuple, and the writer quotes none).
- **Does not end**: a symbol such as `?t` or `_` as data, which the writer still writes under `quote`; a quote taken by a pattern that takes any list, since `(quote x)` is a list; text keys in the definition's struct, where the notation reads keywords.
- Measured: the values are 73% of the stored bodies' bytes, against 84% under the mark (part 8). Nothing else here tells the two apart.

## 3. The constructs

Values are shown in the notation's marks; a key shown `:when` is the text `"when"`. "Reads" is whether the notation reads that spelling today (asserted where it says so).

| construct | in the value | notation reads it | spelling |
|---|---|---|---|
| deductive rule | `(deduce {:version 1 :assert #{W} :when #{P}})` | keyword keys yes, text keys no (asserted); `:version` no | design's; version **proposed** |
| inductive rule | `(induce {:assert #{W} :retract #{W} :when #{P}})` | with keyword keys (not checked) | design's |
| `unless` | `(unless P)`, a member of `:when` | yes (asserted) | notation's |
| name, trigger | `:name "x"`, `:trigger "a/b"` | `:name` yes; trigger not checked | mirrors today; the name is to go |
| `needs` | `:needs #{"…"}` | no | **invented** |
| variable, `this`, blank | `?0`, `?this`, `_` | yes (asserted for `?0`) | design's |
| a type on a variable or blank | `(?0 T)`, `(_ T)`; at a read's value it moves to the relation, `(:rel T)` | no (asserted, both) | design's at the relation; **invented** at the variable |
| a type | its member's word, `int`; else `{:type #{int float} :> 3 …}` | the word in a claim; the struct no | **invented** struct |
| constant | itself; `'v` for a marked symbol or a list | yes | design's |
| a number's kind | not held; `(float 3)` in the bounds of a narrowed type (part 7) | no | **invented** |
| list pattern, rest, each, after | `` `[a ... ?r b]``, `(... pattern)` | after a backtick | design's |
| struct pattern, rest | `` `{"k" ?v ... ?r}`` | yes (asserted, unquoted) | design's |
| typed variable or marked constant in a pattern | `(unquote (?0 T))`, `(unquote 'v)` | no: the reader has no unquote | **invented** (the design says it is owed) |
| attribute read | `(?0 :xyz.thing/kind :small)`, `:rel*` for many | by a claimed short name yes; by its full name no (asserted) | design's |
| a read's options: `pick`, `optional`, `cause`, `in`, `deduced`, `key` | a struct as fourth part, `{:in :session}` | no (asserted); `:in :session` in a row is read | **invented** |
| `by` (`feat/syntax-rule-told-by-entity`, not on this base) | among the options, `{:by ?1}` | `:by` in a fact, there | **invented**, as `deduced` |
| keyed collection, variable relation | the relation as data or a term, `:cardinality "many"` among the options | not checked | **invented** |
| concept premise | `(match {:with {:#0 {:as "text:" :the "org/name"}}} {:#0 ?0 :this ?this})` | no (asserted); it reads a concept by name | **invented**: the wire descriptor as data |
| constraint, 8 | `(> {:of ?0 :with 3})` | no; `(?0 > 3)` is read (asserted) | **chosen over the notation's** |
| formula, 37 | `(math/sum {:of ?0 :with 1 :is ?1})` | no; `({:of ?0 :with 1} math/sum ?1)` is read (asserted) | the same one |
| resolver, 5 | `(tree/node {:of ?0 :kind ?1})` | not checked | the same one |
| write | `(?0 (:xyz.thing/big boolean) true)` | without the type | design's |
| a write's options: `in`, `key`, `optional`, `fold` | a struct as fourth part | no | **invented** |
| a write of an enum | the type as the tuple of its cases | no | **invented**: wire as data |
| a rule that folds (a concept as head, `reduce`) | `:fold <concept>`, `:reduce {?1 {:apply "last" :of ?2}}` | no | **invented**; not a stored construct |

- **26 constructs on this base, 26 written and read. 25 are ones the engine stores, and all 25 are checked against the engine** (`every_rule_round_trips`: the value is read to a body, the engine decodes it to the entity it had, and where that body is another body of the entity it is written as the same value, so the check is not blind where today's entity is).
- The 26th is a head the engine splits a folding rule into. `DeductiveRule::decode` refuses it on purpose ("a deductive rule an author writes admits no `reduce`", `rule.rs`), no traced one was ever named, and it is checked against its body (`a_folding_rule_round_trips_to_its_body`, 29).
- `by` is a 27th, written and read with no engine under it (`an_added_construct_moves_no_value`). Its record keeps a `by` variable used once in the canonical spelling, so a rule that asks and one that does not are two rules, and here two values.
- **50 of 50 named constructs**: the 37 formulas of `FormulaQuery::registered()`, 8 constraints, 5 resolvers, each in a rule that round trips (`every_named_construct_is_in_a_rule_that_round_trips`). `syntax/read`, `syntax/expand`, `syntax/analyze` are left out: "no rule may hold it".
- **13 spellings invented** (bold; the three applied forms count once), the version's two not counted.

## 4. The proof: one new entity exactly where one reference today

`one_value_exactly_where_one_rule`, both layouts: 24,896 bodies, 24,888 entities today, 24,892 by the value. **No value is two of today's entities. One of today's entities is five values.** That no two rules share a value also follows from the round trip (the reader is a function of the value; reasoned).

- **The one that parts** (`a_conformed_concepts_layer_is_in_the_value_and_not_in_todays_entity`, no harvest). Five inductive rules of `dialog-repository`'s `layer_names_tests.rs`, committed there and named by the engine (traced). Each takes a target whose field `conforms` to a concept read in one of five layers. A conformed concept enters today's reference by its own reference (`field_reference`, `reference.rs`), which holds no layer, so the five are one entity, `rule:92dBM3bw…`, and five bodies. The value holds the layer. To confirm: they are five rules, and today five stored under one entity are one.
- **The same fault, a variable in that place** (`a_value_named_otherwise_reads_back_as_the_canonical_value`). Where the conformed concept's layer is a variable, the engine's labelling does not reach it: the author's name stays in the body, and so in the value. One rule of the corpus; two authors who name that variable differently would get two values for one rule. The labelling has to reach there before the first version.
- **A second place of the same kind** (`a_constant_deduced_on_a_pattern_read_is_in_the_value_and_not_in_todays_entity`): three rules alike but for `deduced` left out, `true` and `false` on a read whose value is a pattern are one entity today and three values. The value already says it; the cure is today's reference, which A replaces.
- The review's and the design's part 6 rows: 7 groups of spellings that are one rule today are one value (`spellings_that_are_one_rule_today_are_one_value`, 26 spellings); 4 that are two or three today are as many values (`spellings_that_are_two_rules_today_are_two_values`); the 4 rows over rules about syntax part as their lowered rules do (`rules_about_syntax_part_by_the_value_as_they_part_today`). The value follows the engine's sameness; it makes no two spellings one.
- Outside identity on purpose, in both: a number's kind (136 rules read back as another body of their entity and the same value). A name is one entry of the value and nothing else (`a_name_is_one_entry_of_the_value_and_all_that_parts_the_two_rules`, 53 rules), so taking it out, as decided, is the whole change.
- **Types** (`one_text_under_two_claims_is_two_values_exactly_where_it_is_two_rules`): the value holds a claim's type where the body does, at the relation of a read whose value is a variable or a blank, at a write, at each member of a record read. Under two claims that differ at a constant's place it is one rule and one value today; "Through the type" makes those two rules (part 7).

**Two findings withdrawn; nothing here is for an issue as "the engine cannot read what it encodes".** The first pass reported bodies the engine reads back as another rule (1,412 of 24,880) or not at all (30). Both were the hook asking rules the engine never asks. A harvest that records where each rule was recorded (`core-form-traced.txt`, 19,126 rules) shows it (`rules_only_the_harvest_named_read_back_as_another_rule`):

- Of the 1,412, 1,268 are traced, every one recorded only where it was built. 1,267 are rules the engine wrote for itself (rewritten to read within a layer, and the like), which hold no canonical spelling and are planned by their source's entity. The other is the one compiled rule of 8,966 traced that reads back as another: a spelling held in passing, which an author's spelling of the same rule does not give (`a_write_about_a_variable_compiles_to_the_entity_it_reads_back_as`). 144 are not traced.
- Of the 30, 13 are traced, none ever named. 29 of the 30 fold (26 heads, and 3 that use the aggregator `top`); one is a rewritten rule whose two writes are of one cell. The exact cases are the bodies the test lists as not read (`SPIKE_FULL=1`).

What is left is small: `this()` and `encode()`, asked of a rule the engine wrote for itself, give an entity and a body that do not read back to it. Nothing shown stores one.

## 5. The version

Decided: inside what is hashed; readable in the identifier in a lexical encoding; a definition's version is the lowest that can say it. Proposed here, to confirm:

- **In the form**: the entry `"version"` of the definition's struct, a natural. The case: it sits where every other part of a definition sits, the notation would read it as `:version 1`, and a claim, which is a plain map, has no other place. The other place, a part of the call, `(deduce 1 {…})`, is read first with no struct to open, and has no counterpart in a claim. One place for all kinds: the entry.
- **In the identifier**: three decimal digits and a point between scheme and reference, `rule:001.12413LRJ…`. Fixed width with the most significant digit first is what `ordkey.rs` does for a number in a key, in text; the point is no base58 digit. It parses as an entity. The other encoding, a count of digits before the digits, has no ceiling and reads worse; 999 changes of meaning is a ceiling not worth a worse name.
- **One version, one range**: an entity sits in the entity index as its bytes, escaped and compared as bytes (`key/part.rs`, `ordkey.rs`; read), so the identifiers of one version are one prefix. Asserted on the text: every identifier of version 1 sorts below every one of version 2, and 9 below 10.

`the_version_is_in_the_value_and_readable_in_the_identifier`, over the 24,896 rules: each is of the first version; its identifier says so, is an entity, and is its form's own; the same rule under two versions is two identifiers that differ in the digits and in the reference; stamping parts no two values and joins none (24,892 identifiers).

- **A replica that does not know a version** (`a_replica_keeps_a_definition_of_a_version_it_does_not_know_and_does_not_read_it`): it reads the version off the identifier with no body; with the body it finds the identifier is the form's own, so what it keeps is whole, and refuses it as `Unknown { version }`, so it does not run. An identifier whose version is not its form's is `Forged`; one that is not the form's reference is `Misnamed`.
- **An added construct raises nothing** (`an_added_construct_moves_no_value`): the digest of the corpus's values was pinned, then `by` was spelled in the writer and the reader; the digest is the same.
- **A hole in the decision as recorded, and a cure.** If an addition raises nothing, a rule that asks `by` is of version 1, and an older replica cannot tell from the identifier that it cannot read it: the first reason for putting the version there fails for every addition. Under "the lowest version that can say it" the cure costs nothing: the version of a definition is the highest of the versions its constructs came in, as `body.rs` writes format 5 only for a rule that holds a pattern. No existing definition moves (none holds the new construct), and the identifier of one that does says so. Asserted: the rule that asks `by` is `rule:002.…`, the same rule without is `rule:001.…`, and the lowest version is a function of the form alone (`lowest`).
- **What a bump does.** Under "lowest", only the definitions that use what changed move; the rest keep their identifiers, so two replicas of two releases still name them alike. For a definition that moves, the two replicas hold two identifiers for one rule until both have migrated; each runs the one it can read, and the fact that one takes the place of the other is what lets a replica that reads both run one (reasoned; not built).
- **A concept**: in the value a concept enters a rule as its descriptor, as data, not by a reference (part 3), so the rule's version covers it and a concept needs none to be in a rule. If `match` comes to name a concept by an identifier, that identifier needs the version, since the concept's meaning is then outside the rule's hash (reasoned).

## 6. What a second implementation needs besides the hash

**To check a name**: the value's encoding, its merkle reference, and the version's place. The reference leaves free how a definition is stored: the bytes on disk and on the wire may be format 6 today and the value later, with no identifier moved. It does not leave free the value itself: its kinds, keys and spellings, and that a number is one number.

**To give a name, so that two replicas agree**: the canonical form, which is the engine's and is not in the value.

1. **The numbering of variables** (part 12, a page to build from). Today it is the engine's search, whose colours are hashes of each premise's wire encoding and whose smallest spelling is the smallest wire bytes; past 1,024 spellings a rule is refused where it is defined (`TypeError::Unlabellable`) and has no name. Decided on 2026-12-24: over the rule's structure, the same on every replica, not biased by the order written, simple.
2. **What is made one before it**: a keyword or entity tied by an equality put in its place (a number is to follow); a variable used once made a blank (not one for `by`); a premise held once; layer slots; a concept premise's fields re-keyed; the written entity named `this`.
3. **The types the engine infers.** The value holds a type at a read's relation and on a variable as analysis found it, from claims and from what the other premises say. A second implementation needs the same inference to write the same value (read from the bodies; not tested).
4. **The lowest version**, from the form alone.

**A value written directly in the core form is not always its own canonical form** (`a_value_named_otherwise_reads_back_as_the_canonical_value`): each value of the corpus with its variables renamed is read, decoded by the engine and written again; 24,895 of 24,896 come back as the value before the renaming (the one is part 4's). So the writer's values are fixed points, another naming is a spelling and not a fixed point, and a replica finds whether a value is canonical only by naming it again. A peer can store a rule under the reference of a value numbered another way: a second name for one rule, to be judged as a body under a wrong entity is today.

**The engine's search, unchanged, already numbers the value alone** (`named_from_the_value_alone_the_corpus_parts_as_it_does_today`, `label.rs`): given atoms made of the value, all 24,896 rules, both layouts, come out the one value under three other namings each; nothing is refused; the corpus parts as in part 4, and the variable inside a conformed concept is numbered too. 9,693 rules (39%) are numbered otherwise than today.

## 7. What to cure before the first version

Each row changes what an existing spelling means or what is one rule, so made after 0.6 it raises the version of the rules it touches. Counts are of the corpus.

| fault | today | the canonical form as it should be | moves |
|---|---|---|---|
| a number tied by an equality, `(?p :a/int ?x) (?x = 4)` (decided "Through the type") | two rules beside `(?p :a/int 4)`; kept, not lifted | one: the read with the number in its place | 180 of 24,896 hold one (`the_rules_a_lifted_number_would_move`) |
| what a written number matches | #1120 as drafted: exactly, whatever the type | through the claim's type, so the type is in the form at a constant's place too, `(?p (:a/int int) 4)` | 6 rules read a number constant, 2,683 any constant (counted) |
| a number its type cannot hold exactly (`4.3` under `integer`) | not decided | if it answers nothing, or is refused where the claim is known: the number as written, and the form needs nothing. If it is rounded as a stored one is: the form must hold the rounded number, so the writer needs the claim | none in the corpus |
| a bound of a narrowed type keeps the kind of the literal it came from | `{">": 5.0}` and `{">": 5}` are read differently; a float and an integer bound in one interval are refused | bounds by value, or their kind from the type's member; then `(float n)` goes | without the mark 548 rules do not read back (run once, not kept as a test) |
| `(?n > 3)` and `(3 < ?n)` | two | one direction | 417 hold a comparison (counted) |
| a sum's or product's inputs exchanged | two | inputs as a set, or ordered | 254 (counted) |
| a conformed concept's layer: constant, and variable | outside the entity; the variable not labelled | in the value; labelled | 1 entity of 5 rules; 1 rule |
| a constant `deduced` on a pattern read | outside the entity | in the value already | 3 built rules; none in the corpus |
| a name | in the entity | no entry | 53 |
| a set pattern's members in two orders (#1480); a rule with no name beside others (#1481) | two | one | not counted |
| the numbering over the wire form | wire | over the value (part 12) | 9,693; 9,672 hashing by reference alone |

The `(float n)` mark is not of sized floats and does not go with them (#1211): it is the engine's interval holding each bound as "the literal it came from" (`type_system/wire.rs`). It is part of a type's spelling, not of a number; a number in the value has no kind.

## 8. Measurements

A release build and the test profile (`opt-level=1`, debug information), one thread, 4 cores.

| | |
|---|---|
| bytes, 24,896 rules (`bytes_and_times`, asserted) | stored bodies 9,056,111; values, a list and a tuple as two kinds, 6,638,223 (73%); under the design's mark 7,622,961 (84%) |
| the ordinary rule of the design's part 7 (asserted in the types test) | 333 stored; 183 two kinds; 219 under the mark |
| a rule, microseconds, best of 5 over 23,895 deductive rules | release: engine `decode` 132, `encode` 10, today's `this()` 14; body to value 54, value to body 32, value to rule 185 (the reader, then the engine's decode), hashing the value 5. An earlier run gave up to 40% more of each. Test profile: 188, 12, 18; 77, 51, 235, 6 |
| numbering a rule from the value (`what_a_numbering_costs`, printed) | release, the 24,885 rules refinement tells apart: 92 by part 12 as written (shapes and places 47, colours 2, the value rebuilt under its numbers 41); 101 through the engine's search (`label.rs`), the search alone 4. The 11 with variables alike: part 12 |
| lines | writer 694, reader 612, value and layout 241, version 260 without its tests, the engine's search over the value 168, the plain numbering 580 with both ways of hashing. Today's `reference.rs` is 1,003 lines and 37 tests |

The writer here goes by way of the wire form's tree, and its value is then hashed: `encode`, the writer and the hash are 69 microseconds against 14 for today's `this()`. The figure of 381 microseconds a naming in this document's first version was wrong: that loop also wrote and read each rule. A writer in the engine need not build the value to name a rule (part 9).

## 9. The plan for 0.6

1. **Decisions**: the spellings not to freeze (part 10); which hash the numbering uses (part 12); the version's spelling and the cure of part 5; the rows of part 7 that are not decided.
2. **The fourth kind** in `dialog-corpus` (part 2). First, since every reference of a form depends on it.
3. **The changes of part 7** in `canonical.rs`, `reference.rs` and the type system, each with the pair it makes one or two as a test. They move entities once, with everything else.
4. **The writer in the engine**, from the canonical rule (`canonical::Identity`), and `this()` as the identifier of part 5. `reference.rs` is reused as a method and not as bytes. It already walks every construct of the canonical spelling and builds a merkle reference with no tree between (`writes_rule`, `write_reference`, `head_reference`, `proposition_reference`, `shaped_reference`, `pattern_reference`, `concept_premise`, `field_reference`, `term_reference`, `constant`). Each becomes the reference of that construct's core-form spelling; no construct keeps its bytes, since today's structure is the wire form in places and its own in others. `constant` (a number by value) and the helpers stay. The spike's writer is the specification, and a corpus test holds the two equal: the reference of the writer's value is the engine's new `this()`.
5. **The numbering over the value** (part 12), in place of the search over the wire form; the perf gate decides how it is built, as it is on the path of every compile.
6. **A peer's value**: of a version not known (kept, not run), forged, misnamed, not canonical, deeper or larger than the engine carries; refused at the check for a local author, set aside and reported for a peer, tested as a peer (`design-principles.md`).
7. **The migration**: every rule's entity moves, with what is keyed by it (`dialog.rule/*`, names, quarantine facts), in one step with the name leaving identity. `Branch::upgrade_rules` gains the step from 0.5's entities; the changelog's compatibility note.
8. **The gates**: perf and soak with the new `this()`; the browser.

- **Final at the release**: the value's kinds and what its reference is taken over; the keys and words of part 10; every spelling of part 3; the canonical form of part 6; the version's place and encoding.
- **What the version lets be fixed later**, at the cost of moving the entities that use it: a spelling, a meaning, what is one rule.
- **What it does not**: the layout and the reference itself (every definition holds a call, so all move), the numbering (39%), the version's own spelling.
- **Not needed to name a rule, so free to follow**: the value as the stored body, the reader in the engine, the notation reading the core form.

**What pins a rule's entity today, all of which moves** (counted): 266 lines hold a literal `rule:` entity, in 24 files, about 185 distinct entities. Tests: `rule_identities.rs` 63, `prelude_identities.rs` 24, `reference.rs` 23, `rule_writes_migration_tests.rs` 17, `storable_rule_tests.rs` 13, and 23 in nine more test files. The upgrade of earlier releases' rules: six fixture files of stored branches (`v0.4.0.json`, `v0.5.0-optional.json` and four more), 86, and `migration.rs` 6. `canonical.rs` 6; `CHANGELOG.md` and a design note, 5. Three record files under `design/macros/stored-definitions/` hold 212 more and pin nothing. No perf or soak baseline holds one.

## 10. Fixed for good in the first version, and what not to freeze yet

Fixed by the reference: that a call is a list and data in brackets a tuple; the text keys of the struct (`version`, `assert`, `retract`, `when`, `needs`, `trigger`) and of options and cells; the words `deduce`, `induce`, `unless`, `quote`, `quasiquote`, `unquote`, `...`, `_`, `?this`; a variable as `?` and a number; a relation as a keyword with a star for many; the name of every formula, constraint and resolver and of its cells; how variables are numbered (part 12).

Not yet, with the case for each:

- **`match` and its descriptor**: the wire form carried in as data, with the wire's own type names, and where a conformed concept's layer sits. Freezing it freezes the old encoding inside the new name. More than a fifth of harvested rules hold one (5,519 of 24,880, counted).
- **Two vocabularies of types**: a write says `integer`, `natural`, and with a width the wire's text, `"natural:8"`; a read says `int`, `uint`. One should go.
- **The options struct** on a read and a write, against `:in :session` in a row and the `@key value` decided for relations on a form. `in`, `optional`, `pick`, `deduced`, `cause`, `by` change what a premise takes, so they need a place; which is his.
- **One applied form** for constraints, formulas and resolvers against the notation's two. Chosen here because it reads back with no table of which cell is the output.
- **`(float 3)`** (part 7), and **`?#2`**, a concept premise's layer slot, which looks like a variable and is a place.
- **The folding head**: not stored, so it needs no spelling unless a fold is to be stored.

## 11. Not verified

- Rules from 75 of the notation's 131 other test files (each is half a gigabyte built; the disk would not hold them), and from tests that are neither a library's nor the notation's.
- The 144 rules that read back as another entity and the 17 not read that are in no traced test; which spelling the one compiled rule was held in.
- A real fourth kind: its references, its order among values, its cost. `by` against an engine. A fold against the engine.
- The engine's type inference as a part of the canonical form: stated from the bodies, not tested.
- That a number's kind, a conformed layer and a constant `deduced` are the only places the engine gives one entity several bodies: the corpus and one other branch show no other.
- A pattern whose key is a list or a map (the writer refuses it; the corpus has none); NaN, negative zero, a very large natural; any value not written by the writer, hostile or of another release.
- The numbering past its bound, and its cost when it walks the rule once; a writer that names without building the value. Part 12's rule of mirrors beyond the corpus and the built rules.
- The browser. Bytes and references do not differ there; no test here runs there.

## 12. The numbering of variables, to build from

Decided on 2026-12-24: the same on every replica, not biased by the order premises are written in, simple and fast; the relation and a variable's position in it, the keys of the record it is under and the number of its uses may all weigh. This page is `number.rs` under `Hash::Reference`, in words. It uses the value and its reference and nothing of the wire encoding. `R(v)` is the reference of a value. `h(p…)` is the reference of the bytes value made of the parts one after another; every part is a reference or a colour, 32 bytes.

1. **Variables.** Every symbol that begins with `?`, but `?this` and a concept premise's slots (`?#2`), and nothing under `quote`. The names they come with do not matter.
2. **Premises.** Each member of each set in the definition's struct is a premise under the key of its set (`assert`, `retract`, `when`); an entry that is not a set is one premise under its key. Its shape is `S = R((key blanked))`, the premise with every variable replaced by the symbol `?`.
3. **Places.** A variable stands in a premise at a path: the list of steps to it, an item's index in a list or a tuple, an entry's key in a struct. Its place is `P = h(S, R(path))`.
4. **First colour.** `c(x) = h(P…)` over the places of `x`, sorted as bytes. The relation, the position, the keys above and the number of uses are all in it.
5. **Refinement.** A round: for each place of `x`, `o = h(P, c(y)…)` over the variables `y` of that premise in the order of `R(path)`; then `c′(x) = h(c(x), o…)`, the `o` sorted. Rounds repeat while one leaves more colours than there were; the last round's colours stand.
6. **Numbers.** When every variable has a colour to itself the variables are `?0`, `?1`, … in the order of their colours as bytes, and the value is made again with them, its sets sorted anew: a whole.
7. **Variables still alike.** Take the first colour, as bytes, that several hold. Set each of them apart in turn, `c(x) = h(R("!"), c(x))`, refine as in 5 and go on from 6. Of the wholes reached, the one whose reference is smallest as bytes is the canonical form.
8. **Mirrors**, so that alike parts are tried once. Take two variables of that group and the colours each leaves after 7's refinement. Send every variable that has a colour to itself after the one to the variable that has that colour to itself after the other; send a variable so reached, and not itself sent, back to the one sent to it; leave every other. If that exchanges the variables one for one, gives each a variable that holds after the other the colour it held after the one, and leaves the form the same once renamed, the two are mirrors. Variables joined by mirrors, directly or through others, are one kind, and one of a kind is tried.
9. **Bound.** A definition that would have more than 1,024 wholes tried is refused where it is defined: it has no identifier. (The engine bounds the spellings its search finds, a count that a search which misses a symmetry may never reach.)

What the corpus says of it (`the_plain_numbering_is_the_searchs_for_every_rule`; 24,896 rules, 14,594 of more than one variable):

- **Steps 1 to 4 number all but 49 rules.** Step 5 has work in 38 (one more round; never a third) and leaves 11 with variables alike. In all 11 every choice gives the same whole, and with step 8 one whole is tried in each. **No rule of the corpus needs step 7's comparison.** Eight of the 11 are the engine's own tests of alike branches and rings (`reference.rs`: 7, 10 and 16 branches of two or three variables, four rings of three), two its test of key operands, one a rule of two friends of a friend.
- **Step 7 cannot go**, though the corpus never uses it. Two built rules, a ring of two beside a ring of three and a ring of three beside a ring of four, over one relation, hold variables that refinement cannot tell apart and that are no mirrors. Their wholes differ, and the smallest is kept under every naming (`where_the_choice_changes_the_whole_the_smallest_is_kept`); without the comparison the names an author chose would decide.
- **It is the engine's search's numbering for every rule** when the colours are hashed from what the search is given (`Hash::Engine`): with step 8, and without it for the 24,888 rules the search then finishes. So the engine's keeping of symmetries (about 450 lines of `canonical.rs`: orbits, alike branches, leaves compared) can give way to step 8 (about 70) with no rule of the corpus changing. As written above, by reference alone, the same variables are alike at every step, and 9,617 rules get other numbers than the search gives, the order of colours being the order of other hashes. Against today's numbering 9,672 change by reference and 9,693 by the search over the value: one or the other is the first version's.
- **Nothing else can go** without a rule changing. Without step 5 the 49 go to step 7 and the eight pass the bound. Without step 8 the eight pass it; the engine was given its symmetries for them ("the release before refused it at 1024 leaves").
- **Cost** (release, printed): a rule refinement tells apart, 92 microseconds, of which the colours are 2; the rest is this code making a value for every shape and for the whole, which a writer that walks the rule once does not pay. The three small rules with variables alike: 0.2 to 0.4 milliseconds, against 0.3 to 0.6 through the engine's search. The engine's eight tests: 9 to 163 milliseconds against 3 to 28, each test of mirrors here renaming the whole value.
- **Step 8 is new here**, not the engine's and not proven by use. Sound, reasoned: the exchange is checked to leave the form the same and to carry the one colouring to the other, so every whole under the one is a whole under the other. The count in 9 is the same under every naming, reasoned: whether two are mirrors is a matter of colours and the form, not of names, and kinds are what mirrors join; asserted over the corpus and the built rules under other names. It may see less than the engine's search: a rule it tries more than 1,024 wholes for is refused though the engine names it today. None is known.
- **No place**: a variable that is a struct's key, or inside a set within a premise, is refused here. A fold's `reduce` holds the first; to decide with the folding head (part 10).
