# The canonical core form names a rule: what A costs, and the order to build it. A spike

**Verdict: A fits 0.6, with named risks.** Every construct the engine stores is written as the value and read back to the rule the engine names today: 24,896 of 24,926 gathered rules, under the decided layout (a list and a tuple, two kinds) and under the design's mark; the 30 left are rules the engine builds for itself and never names. The value parts the corpus as today's reference does but for one entity, where today's reference is at fault.
**The risks are not in the mapping.** (1) Hashing the value is not all: naming needs the engine's canonical form (the numbering of variables, lifting, inferred types). The numbering is stated over the value alone in part 12, simpler than the engine's search and equal to it on every rule of the corpus; it renumbers 39% of rules, so it is of the first version or never cheap. (2) 12 spellings are invented here and would be of the first version. (3) Thirteen changes of what is one rule are open, or decided and not built, among them that a concept premise is written as the reads it bundles, which one case under `unless` cannot yet say (part 13); each made after 0.6 raises the version (part 7).
**The plan** (part 9), in order: the fourth kind of value; the changes of sameness that must precede the first version; the writer in the engine and `this()` from it, with the version; the labelling over the value; a peer's value; the migration; the gates. Final at the release: all the reference covers. Free after it: how a definition is stored, the reader, the notation reading the core form. Reasoned, not measured: seven to ten weeks of one person's work after the decisions, and one to two more for part 13 (a denial of several premises in the engine; a concept premise written as reads). The spike has the mapping, a reader, the labelling from outside and the proof, and none of the engine's side.

Branch `spike/core-form-names-a-rule`, from `design/form-value`. Nothing stored, encoded or gated is changed. Run: `cargo test -p dialog-notation --features dialog-query/spike-corpus --test core_form_spike -- --nocapture --test-threads=1` (30 tests, all passing in the test profile and in a release build). Tests named below are in `rust/dialog-notation/tests/core_form_spike.rs` or in `pairs.rs`, `version.rs`, `scan.rs`, `number.rs` or `bundle.rs` under `core_form_spike/`. "Counted" is a script's count, not asserted; "reasoned" and "read" are neither.

## 1. What was built

- **A writer** (`write.rs`, 679 lines): the engine's canonical body, as `encode` gives it after `canonical.rs`, to the value. It refuses by name any key it has no spelling for.
- **A reader** (`read.rs`, 617 lines): the value back to a body `DeductiveRule::decode` or `InductiveRule::decode` takes. It goes through no part of the notation: of 15 spellings checked (`which_of_the_spellings_the_notation_reads_today`) the notation reads the value's own for a variable, `unless` and a struct pattern, and not the text-keyed struct, a full relation name without a claim, a type with its value, the options struct, the one applied form or `match`.
- **Two layouts behind one switch** (`value.rs`, `Layout`): the decided one and the design's part 4. Every corpus test runs under both.
- **The version and the identifier** (`version.rs`), with the lowest version found from the form alone, and the identifier's ranges walked in a real store (`scan.rs`).
- **A concept premise against its reads, and `this` under another name** (`bundle.rs`, part 13).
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
| deductive rule | `(deduce {:version "1" :assert #{W} :when #{P}})` | keyword keys yes, text keys no (asserted); `:version` no | design's; version confirmed (part 5) |
| inductive rule | `(induce {:assert #{W} :retract #{W} :when #{P}})` | with keyword keys (not checked) | design's |
| `unless` | `(unless P)`, a member of `:when` | yes (asserted) | notation's |
| name, trigger | `:name "x"`, `:trigger "a/b"` | `:name` yes; trigger not checked | mirrors today; the name is to go |
| `needs` | `:needs #{"…"}` | no | **invented** |
| variable, `this`, blank | `?0`, `?this`, `_` | yes (asserted for `?0`) | design's; `?this` is to be numbered (part 13) |
| a type, with the value it types | the type first: `(text ?0)`, `(text _)`, `(natural 4)`; a read is `(?0 :org/name (text ?1))` | no (asserted) | decided 2026-12-24 (part 13); was `(?0 T)` and `(:rel T)` |
| a type | its member's word, `int`; else `{:type #{int float} :> 3 …}` | the word in a claim; the struct no | **invented** struct |
| constant | itself; `'v` for a marked symbol or a list | yes | design's |
| a number's kind | not held; `(float 3)` in the bounds of a narrowed type (part 7) | no | **invented** |
| list pattern, rest, each, after | `` `[a ... ?r b]``, `(... pattern)` | after a backtick | design's |
| struct pattern, rest | `` `{"k" ?v ... ?r}`` | yes (asserted, unquoted) | design's |
| typed variable or marked constant in a pattern | `(unquote (T ?0))`, `(unquote 'v)` | no: the reader has no unquote | **invented** (the design says it is owed) |
| attribute read | `(?0 :xyz.thing/kind :small)`, `:rel*` for many | by a claimed short name yes; by its full name no (asserted) | design's |
| a read's options: `pick`, `optional`, `cause`, `in`, `deduced`, `key` | a struct as fourth part, `{:in :session}` | no (asserted); `:in :session` in a row is read | **invented** |
| `by` (`feat/syntax-rule-told-by-entity`, not on this base) | among the options, `{:by ?1}` | `:by` in a fact, there | **invented**, as `deduced` |
| keyed collection, variable relation | the relation as data or a term, `:cardinality "many"` among the options | not checked | **invented** |
| concept premise | `(match {:with {:#0 {:as "text:" :the "org/name"}}} {:#0 ?0 :this ?this})` | no (asserted); it reads a concept by name | **to go** (part 13): the reads it bundles |
| constraint, 8 | `(> {:of ?0 :with 3})` | no; `(?0 > 3)` is read (asserted) | **chosen over the notation's** |
| formula, 37 | `(math/sum {:of ?0 :with 1 :is ?1})` | no; `({:of ?0 :with 1} math/sum ?1)` is read (asserted) | the same one |
| resolver, 5 | `(tree/node {:of ?0 :kind ?1})` | not checked | the same one |
| write | `(?0 :xyz.thing/big (boolean true))` | without the type | design's; the type is the written attribute's |
| a write's options: `in`, `key`, `optional`, `fold` | a struct as fourth part | no | **invented** |
| a write of an enum | the type as the tuple of its cases | no | **invented**: wire as data |
| a rule that folds (a concept as head, `reduce`) | `:fold <concept>`, `:reduce {?1 {:apply "last" :of ?2}}` | no | **invented**; not a stored construct |

- **26 constructs on this base, 26 written and read. 25 are ones the engine stores, and all 25 are checked against the engine** (`every_rule_round_trips`: the value is read to a body, the engine decodes it to the entity it had, and where that body is another body of the entity it is written as the same value, so the check is not blind where today's entity is).
- The 26th is a head the engine splits a folding rule into. `DeductiveRule::decode` refuses it on purpose ("a deductive rule an author writes admits no `reduce`", `rule.rs`), no traced one was ever named, and it is checked against its body (`a_folding_rule_round_trips_to_its_body`, 29).
- `by` is a 27th, written and read with no engine under it (`an_added_construct_moves_no_value`). Its record keeps a `by` variable used once in the canonical spelling, so a rule that asks and one that does not are two rules, and here two values.
- **50 of 50 named constructs**: the 37 formulas of `FormulaQuery::registered()`, 8 constraints, 5 resolvers, each in a rule that round trips (`every_named_construct_is_in_a_rule_that_round_trips`). `syntax/read`, `syntax/expand`, `syntax/analyze` are left out: "no rule may hold it".
- **12 spellings invented** (bold; the three applied forms count once). The type's and the version's are since decided, and `match` is to go.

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

## 5. The version and the identifier

Confirmed with the maintainer on 2026-12-24: **`deduce:1:<reference>`**, `induce:1:…`, `claim:1:…`. The scheme is the word the form opens with. The version is written in `0` to `9` and `a` to `y`, in the order of their bytes, and `z` says one more character follows (`y`, then `z0`; `zy`, then `zz0`), so it sorts as bytes and has no highest; the first is `1`. The form holds the same text, the entry `"version"` of the definition's struct. A definition's version is the highest of the versions its constructs came in, found from the form alone (`lowest`).

- **In the value and in the identifier** (`the_version_is_in_the_value_and_readable_in_the_identifier`, 24,896 rules): each is of the first version; its identifier opens with its form's word, says the version, parses as an entity and is its form's own; the same rule under two versions differs in the version and in the reference; the identifiers of one kind and version sort below every one of the next; stamping parts no two values and joins none.
- **The spelling** (`a_version_sorts_as_bytes_and_has_no_highest`, versions 0 to 1,500): spellings and whole identifiers sort as bytes across `y`/`z0` and `zy`/`zz0`; no spelling begins another, so the delimiter never decides the order of two versions; `10`, `A`, `zz`, `1z` are not read.
- **A replica that does not know a version** (`a_replica_keeps_a_definition_of_a_version_it_does_not_know_and_does_not_read_it`): it reads the version off the identifier with no body; with the body it finds the identifier is the form's own, so what it keeps is whole, and refuses it as `Unknown { version }`, also one below the first. An identifier whose version is not its form's is `Forged`; one that is not the form's reference, or says another kind, is `Misnamed`.
- **An added construct moves no value** (`an_added_construct_moves_no_value`): the digest of the corpus's values is pinned; with `by` spelled by the writer and the reader it is the same. The rule that asks `by` is `deduce:2:…`, the same rule without is `deduce:1:…`, so an older replica reads off the identifier that it cannot read the definition, and no existing definition moves.
- **In a real store** (`the_versions_of_a_kind_are_ranges_of_the_entity_index`, `scan.rs`): facts on 54 identifiers (three kinds, versions `1`, `2`, `y`, `z0`, `zy`, `zz0`, three full-length references each) and 7 neighbours (`dedu:`, `deduced:`, `deduce-old:`, `deduce:A:…`, today's `rule:`) are committed to a branch, and the tree at its head is walked. Each question is one range, and the backward walk is the forward one reversed: **one version**, from `K:v:` to `K:v:` followed by 256 bytes `FE`; **v and above**, from `K:v:` to `K:` and 256 bytes `FE`; **below v**, from `K:` up to but not `K:v:`. An entity is its whole text in the key, closed by a zero byte, and only a zero byte is escaped (`ordkey.rs`), so nothing gets in the way and 53-byte identifiers come back in the order of their text. `:` is fine, and so would any delimiter be.
- **Who offers the range**: two bounds on the entity, only the tree (`stream_range`, `stream_range_reverse`). The repository's select and the corpus's scan take one entity prefix, so one version is selected there today (asserted through `branch.claims().select`), and the other two are not. Backwards: the tree; the corpus's `scan_reverse` by prefix; the repository's is private to its crate; the engine has none, and its `<` on an entity filters rows without bounding the scan (the last two read, not run).
- **Today's engine** (read): nothing outside tests reads the scheme `rule:`. It is written at `rule/deductive.rs` 782 and `rule/inductive.rs` 230; a stored rule is told by the relation its body is under and by `stored_as`. The repository gives a meaning to `memory:`, `session:` and `channel:` only.
- **Cases against.** (1) With the kind first, "every definition above v" is one range a kind, and a kind added later is a scheme an older replica does not know to scan; if that scan is the point, the version stands before the kind under one scheme. The engine needs neither: it finds rules by relation. (2) A range of several versions holds whatever else was written under the scheme (`deduce:A:x` sorts between `9` and `a`), so what it returns is still read as an identifier. (3) One `z` for every 35 versions, where a number led by its length grows by the logarithm: no case at the rate versions move. (4) `claim` is also the engine's word for a fact.
- **What a bump does** (reasoned; not built): only the definitions that use what changed move. For one that moves, two replicas of two releases hold two identifiers for one rule until both have migrated; each runs the one it reads.

## 6. What a second implementation needs besides the hash

**To check a name**: the value's encoding, its merkle reference, and the version's place. The reference leaves free how a definition is stored: the bytes on disk and on the wire may be format 6 today and the value later, with no identifier moved. It does not leave free the value itself: its kinds, keys and spellings, and that a number is one number.

**To give a name, so that two replicas agree**: the canonical form, which is the engine's and is not in the value.

1. **The numbering of variables** (part 12, a page to build from). Today it is the engine's search, whose colours are hashes of each premise's wire encoding and whose smallest spelling is the smallest wire bytes; past 1,024 spellings a rule is refused where it is defined (`TypeError::Unlabellable`) and has no name. Decided on 2026-12-24: over the rule's structure, the same on every replica, not biased by the order written, simple.
2. **What is made one before it**: a keyword or entity tied by an equality put in its place (a number is to follow); a variable used once made a blank (not one for `by`); a premise held once; layer slots; a concept premise's fields re-keyed and the written entity named `this` (both to go, part 13).
3. **The types the engine infers.** The value holds a type with a read's value as analysis found it, from claims and from what the other premises say. A second implementation needs the same inference to write the same value (read from the bodies; not tested).
4. **The lowest version**, from the form alone.

**A value written directly in the core form is not always its own canonical form** (`a_value_named_otherwise_reads_back_as_the_canonical_value`): each value of the corpus with its variables renamed is read, decoded by the engine and written again; 24,895 of 24,896 come back as the value before the renaming (the one is part 4's). So the writer's values are fixed points, another naming is a spelling and not a fixed point, and a replica finds whether a value is canonical only by naming it again. A peer can store a rule under the reference of a value numbered another way: a second name for one rule, to be judged as a body under a wrong entity is today.

**The engine's search, unchanged, already numbers the value alone** (`named_from_the_value_alone_the_corpus_parts_as_it_does_today`, `label.rs`): given atoms made of the value, all 24,896 rules, both layouts, come out the one value under three other namings each; nothing is refused; the corpus parts as in part 4, and the variable inside a conformed concept is numbered too. 9,673 rules (39%) are numbered otherwise than today.

## 7. What to cure before the first version

Each row changes what an existing spelling means or what is one rule, so made after 0.6 it raises the version of the rules it touches. Counts are of the corpus.

| fault | today | the canonical form as it should be | moves |
|---|---|---|---|
| a number tied by an equality, `(?p :a/int ?x) (?x = 4)` (decided "Through the type") | two rules beside `(?p :a/int 4)`; kept, not lifted | one: the read with the number in its place | 180 of 24,896 hold one (`the_rules_a_lifted_number_would_move`) |
| what a written number matches | #1120 as drafted: exactly, whatever the type | through the claim's type, so the type is in the form at a constant's place too, `(?p :a/int (int 4))` | 6 rules read a number constant, 2,683 any constant (counted) |
| a number its type cannot hold exactly (`4.3` under `integer`) | not decided | if it answers nothing, or is refused where the claim is known: the number as written, and the form needs nothing. If it is rounded as a stored one is: the form must hold the rounded number, so the writer needs the claim | none in the corpus |
| a bound of a narrowed type keeps the kind of the literal it came from | `{">": 5.0}` and `{">": 5}` are read differently; a float and an integer bound in one interval are refused | bounds by value, or their kind from the type's member; then `(float n)` goes | without the mark 548 rules do not read back (run once, not kept as a test) |
| `(?n > 3)` and `(3 < ?n)` | two | one direction | 417 hold a comparison (counted) |
| a sum's or product's inputs exchanged | two | inputs as a set, or ordered | 254 (counted) |
| a conformed concept's layer: constant, and variable | outside the entity; the variable not labelled | in the value; labelled | 1 entity of 5 rules; 1 rule |
| a constant `deduced` on a pattern read | outside the entity | in the value already | 3 built rules; none in the corpus |
| a name | in the entity | no entry | 53 |
| a set pattern's members in two orders (#1480); a rule with no name beside others (#1481) | two | one | not counted |
| the numbering over the wire form | wire | over the value (part 12) | 9,673; 9,693 hashing by reference alone |
| a concept premise beside the reads it bundles (part 13) | two rules | one: the reads | 5,519 hold one; 61 deny several facts together, which reads cannot say yet |
| the written entity | named `this` | numbered like any other (part 13) | 22,638 hold it |

The `(float n)` mark is not of sized floats and does not go with them (#1211): it is the engine's interval holding each bound as "the literal it came from" (`type_system/wire.rs`). It is part of a type's spelling, not of a number; a number in the value has no kind.

## 8. Measurements

A release build and the test profile (`opt-level=1`, debug information), one thread, 4 cores.

| | |
|---|---|
| bytes, 24,896 rules (`bytes_and_times`, asserted) | stored bodies 9,056,111; values, a list and a tuple as two kinds, 6,638,223 (73%); under the design's mark 7,622,961 (84%) |
| the ordinary rule of the design's part 7 (asserted in the types test) | 333 stored; 183 two kinds; 219 under the mark |
| a rule, microseconds, best of 5 over 23,895 deductive rules | release: engine `decode` 132, `encode` 10, today's `this()` 14; body to value 54, value to body 32, value to rule 185 (the reader, then the engine's decode), hashing the value 5. Other runs, the machine busier, gave up to 75% more of each. Test profile: 188, 12, 18; 77, 51, 235, 6 |
| numbering a rule from the value (`what_a_numbering_costs`, printed) | release, the 24,885 rules refinement tells apart: 92 by part 12 as written (shapes and places 47, colours 2, the value rebuilt under its numbers 41); 101 through the engine's search (`label.rs`), the search alone 4; another run gave 102 and 87. The 11 with variables alike: part 12 |
| lines | writer 679, reader 617, value and layout 241, version 289 without its tests, the engine's search over the value 168, the plain numbering 580 with both ways of hashing. Today's `reference.rs` is 1,003 lines and 37 tests |

The writer here goes by way of the wire form's tree, and its value is then hashed: `encode`, the writer and the hash are 69 microseconds against 14 for today's `this()`. The figure of 381 microseconds a naming in this document's first version was wrong: that loop also wrote and read each rule. A writer in the engine need not build the value to name a rule (part 9).

## 9. The plan for 0.6

1. **Decisions**: the spellings not to freeze (part 10); which hash the numbering uses (part 12); what stands for a concept premise under `unless`, and whether the version stands before the kind (parts 13 and 5); the rows of part 7 that are not decided.
2. **The fourth kind** in `dialog-corpus` (part 2). First, since every reference of a form depends on it.
3. **The changes of part 7** in `canonical.rs`, `reference.rs` and the type system, with a denial of several premises where a concept premise stood under `unless` (part 13), each with the pair it makes one or two as a test. They move entities once, with everything else.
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

Fixed by the reference: that a call is a list and data in brackets a tuple; the text keys of the struct (`version`, `assert`, `retract`, `when`, `needs`, `trigger`) and of options and cells; the words `deduce`, `induce`, `unless`, `quote`, `quasiquote`, `unquote`, `...`, `_`; a type before the value it types; a variable as `?` and a number; a relation as a keyword with a star for many; the name of every formula, constraint and resolver and of its cells; how variables are numbered (part 12).

Not yet, with the case for each:

- **`match` and its descriptor** are not to be in the form at all (part 13). More than a fifth of the rules hold one (5,519 of 24,926, `what_a_document_compiles_to_and_what_only_the_rest_holds`), none of them a document's.
- **Two vocabularies of types**: a write says `integer`, `natural`, and with a width the wire's text, `"natural:8"`; a read says `int`, `uint`. One should go.
- **The options struct** on a read and a write, against `:in :session` in a row and the `@key value` decided for relations on a form. `in`, `optional`, `pick`, `deduced`, `cause`, `by` change what a premise takes, so they need a place; which is his.
- **One applied form** for constraints, formulas and resolvers against the notation's two. Chosen here because it reads back with no table of which cell is the output.
- **`(float 3)`** (part 7), which only what follows it tells from a typed variable, `(float ?0)`.
- **The folding head**: not stored, so it needs no spelling unless a fold is to be stored.

## 11. Not verified

- Rules from 75 of the notation's 131 other test files (each is half a gigabyte built; the disk would not hold them), and from tests that are neither a library's nor the notation's.
- The 144 rules that read back as another entity and the 17 not read that are in no traced test; which spelling the one compiled rule was held in.
- A real fourth kind: its references, its order among values, its cost. `by` against an engine. A fold against the engine.
- The engine's type inference as a part of the canonical form: stated from the bodies, not tested.
- That a number's kind, a conformed layer and a constant `deduced` are the only places the engine gives one entity several bodies: the corpus and one other branch show no other.
- A pattern whose key is a list or a map (the writer refuses it; the corpus has none); NaN, negative zero, a very large natural; any value not written by the writer, hostile or of another release.
- The numbering past its bound, and its cost when it walks the rule once; a writer that names without building the value. Part 12's rule of mirrors beyond the corpus and the built rules.
- A concept premise that reads in a layer (1,272 rules) or a keyed field (928) against its reads; the writer and the reader still spell `match`, so no rule of the corpus was named from its reads.
- A range of entities through anything above the tree; the engine's and the repository's reverse walks (read).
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
- **It is the engine's search's numbering for every rule** when the colours are hashed from what the search is given (`Hash::Engine`): with step 8, and without it for the 24,888 rules the search then finishes. So the engine's keeping of symmetries (about 450 lines of `canonical.rs`: orbits, alike branches, leaves compared) can give way to step 8 (about 70) with no rule of the corpus changing. As written above, by reference alone, the same variables are alike at every step, and 9,591 rules get other numbers than the search gives, the order of colours being the order of other hashes. Against today's numbering 9,693 change by reference and 9,673 by the search over the value: one or the other is the first version's.
- **Nothing else can go** without a rule changing. Without step 5 the 49 go to step 7 and the eight pass the bound. Without step 8 the eight pass it; the engine was given its symmetries for them ("the release before refused it at 1024 leaves").
- **Cost** (release, printed): a rule refinement tells apart, 92 microseconds, of which the colours are 2; the rest is this code making a value for every shape and for the whole, which a writer that walks the rule once does not pay. The three small rules with variables alike: 0.2 to 0.4 milliseconds, against 0.3 to 0.6 through the engine's search. The engine's eight tests: 9 to 163 milliseconds against 3 to 28 (another run: up to 216 against 30), each test of mirrors here renaming the whole value.
- **Step 8 is new here**, not the engine's and not proven by use. Sound, reasoned: the exchange is checked to leave the form the same and to carry the one colouring to the other, so every whole under the one is a whole under the other. The count in 9 is the same under every naming, reasoned: whether two are mirrors is a matter of colours and the form, not of names, and kinds are what mirrors join; asserted over the corpus and the built rules under other names. It may see less than the engine's search: a rule it tries more than 1,024 wholes for is refused though the engine names it today. None is known.
- **No place**: a variable that is a struct's key, or inside a set within a premise, is refused here. A fold's `reduce` holds the first; to decide with the folding head (part 10).

## 13. Concepts, types and `this` (corrections of 2026-12-24)

The maintainer, shown part 3's `(match {:with {:#0 …}} {:#0 ?0 :this ?this})`: the form is to hold no `match`, no `#0`, no `this` as a word of its own, and a type stands with the value it types. Part 3 shows what the spike wrote; this part says what the form is to hold, and what was tested of it.

**What a document compiles to** (`what_a_document_compiles_to_and_what_only_the_rest_holds`: the 92 rules the notation's fixtures compile to, against all 24,926; the compiler read at the lines named).

| | a document's rule holds | only the rest holds (rules in the corpus) | what stands in its place |
|---|---|---|---|
| premises | attribute reads with `in`, `key`, `pick`; patterns (83 of 92); `unless`; constraints but `starts-with`; 23 of the 37 formulas | a concept premise (5,519; 585 of several fields); `cause` (42); a relation a variable names (1,001); a resolver (11); `optional` and `deduced` on a read (909 and 6,514, which the compiler can write and the fixtures do not) | a concept is a rule that derives one relation whose value is a record, read by one read with a struct pattern; `by` for `cause`; nothing for a resolver or a relation a variable names, both refused in a rule (`phase/compile.rs` 966, 706). Yet 776 of the 1,001 were named while the notation's tests ran, a variable within one domain, as a keyed collection is read by a variable key: where they are built was not traced |
| head | writes (41) or `induce` (51), with `name` and `trigger` (9) | a concept as head (29); the writes spelled as fields of `this` (20,180); `reduce` (29); `needs` (55, which the compiler writes for a fold and the fixtures do not) | writes; `reduce` is the engine's own |

- The notation's compiler does build concept premises, for the rule it derives for a query and lays over the read (`Scope::read`, `compile.rs` 3251 to 3300, wherever `facts` is false); a document's rule goes by `rule_of`, where each fact is one attribute premise. 1,723 of the 19,058 rules named while the notation's tests ran hold one (counted). That such a rule is never stored is read, not tested.
- `#0` is not the notation's: it is the name the engine's canonical form gives a field of a premise's concept, and a layer's slot beside it (`canonical.rs` 2575 to 2611).

**A concept premise as its reads.** `{with {f {the R, cardinality, as T, pick, optional, in L}}}` with the cells `this E` and `f V` is, for each field, the read `(E :R (T V) {:pick … :optional … :in L})`, `:R*` for many:

- a field no cell reads is still asked: `(T _)`; with no `this` cell the reads share one variable, numbered like any other;
- **an optional field** is the read with `:optional true`; **a layer** is `:in`, a constant, or the term the layer's slot held; a keyed field is the keyed read with `:key`;
- **a field that conforms** to a concept is its read with an entity variable as value, and that concept's reads on that variable, values blank, each with its own `:in`: the layer part 4's five rules differ in then sits in a read, where the numbering reaches it.

`a_concept_premise_answers_as_the_reads_it_bundles` builds both rules through the engine's descriptors (two entities today, asserted), lays each over one branch of facts and compares what they derive. **Alike in nine cases**: two fields on one entity; a field no cell reads; a typed field over a value of another type; an optional field; a field of many; `pick`; a conforming field; a constant entity; and two fields of many that another rule concludes together, where both answer every pairing, so a concept premise keeps no rows of a conclusion together that reads would lose.

**Not alike under `unless`** (asserted): a concept premise of two fields there denies an entity that holds both, and each premise under `unless` is denied by itself (`Negation` holds one proposition), so the reads deny an entity that holds either. 61 rules of the corpus deny several facts together this way, none a document's. The form needs an `unless` over several premises, and the engine a negation of several, before those rules can be said without `match`: to decide. Not run: a layer, a keyed field, and how the two are planned and what they cost.

**A type with its value** is built: the writer and the reader spell `(T value)`, and every test of parts 3 and 4 passes unchanged (24,896 rules round trip; the bytes are the same to the byte; the corpus's digest and three figures of the numbering moved and are pinned again). What it cannot say that `(:rel T)` could: nothing the corpus holds. In a read the wire never had a type at the relation, only on the variable. In a write the type is the written attribute's, and `(T value)` there is read as that; no write of the corpus types its variable apart: the writer refuses one, since the two would be one spelling, and every rule is still written (`every_rule_round_trips`). A type before a pattern, `(T `{…})`, is written the same way; none is in the corpus. Inside a pattern a typed member is still under `unquote`.

**`this`**: 22,638 of 24,896 rules hold it (25 of a document's 92). `the_name_this_is_the_engines_to_give`: each of them, with `?this` under another name, is read to a body, and the engine names that body with today's entity and encodes it as the body it was, `this` again where it stood. So the name is a function of the rule's shape (the one entity every write is of, `Writes::subject`), no two rules are told apart by it, and the form can number it. What moves: the value of each of those rules, and the numbers of the variables beside it, since it joins the colours of part 12 (not measured apart). What the engine still needs it for, and gives itself: the head spelled as fields, grouping a fold, single values, incremental maintenance (read).
