# The canonical core form names a rule: what A costs, and the order to build it. A spike

**Verdict: the value can name a rule, and the form it is the value of is the notation's primitive form; the notation's show-back writes it and is not yet a writer of names.** Over the notation's own rules (7,072 forms its tests compile, 6,675 rules, none built through the Rust interface; part 14) every rule is shown as a primitive form and numbered with no search, no rule has two values, and 6 values name 37 rules, five of them because the show-back drops a sized number type.
**What stands in the way is the show-back and what "compiling" is said to be, not the value.** (1) 464 forms shown do not compile to the rule they show, for four causes (part 14). (2) 497 forms written are another value than the form their rule is shown as, so the name is of the compiled rule's form. (3) The show-back is in the notation, above the engine that must name a peer's rule. (4) The earlier proof (24,896 of 24,926 rules, part 4) is of the Rust interface's rules, 0.5's constructs among them, in spellings now withdrawn: it stands as the record of what the migration meets (part 13).
**The plan** (part 9), the smallest first version, in order: the decisions; the fourth kind of value; the show-back made a writer of names, below the notation; the numbering over the value; `this()` as `deduce:1:<reference>`; the migration; the gates. It drops the reader and a peer's value; it does not drop anything the reference covers, and it makes the writer what replicas agree on. Reasoned, not measured: five to eight weeks of one person's work after the decisions.

Branch `spike/core-form-names-a-rule`, from `design/form-value`. Nothing stored, encoded or gated is changed. Run: `cargo test -p dialog-notation --features dialog-query/spike-corpus --test core_form_spike -- --nocapture --test-threads=1` (35 tests). Tests named below are in `rust/dialog-notation/tests/core_form_spike.rs` or in `pairs.rs`, `version.rs`, `scan.rs`, `number.rs`, `bundle.rs` or `primitive.rs` under `core_form_spike/`. "Counted" is a script's count, not asserted; "reasoned" and "read" are neither.

## 1. What was built

- **A writer of the spike's own spellings, withdrawn as a proposal** (`write.rs`, 679 lines; part 3): the engine's canonical body, as `encode` gives it after `canonical.rs`, to the value. It refuses by name any key it has no spelling for.
- **A reader** (`read.rs`, 617 lines): the value back to a body `DeductiveRule::decode` or `InductiveRule::decode` takes. It goes through no part of the notation: of 15 spellings checked (`which_of_the_spellings_the_notation_reads_today`) the notation reads the value's own for a variable, `unless` and a struct pattern, and not the text-keyed struct, a full relation name without a claim, a type with its value, the options struct, the one applied form or `match`.
- **Two layouts behind one switch** (`value.rs`, `Layout`): the decided one and the design's part 4. Every corpus test runs under both.
- **The version and the identifier** (`version.rs`), with the lowest version found from the form alone, and the identifier's ranges walked in a real store (`scan.rs`).
- **A concept premise against its reads, and `this` under another name** (`bundle.rs`, part 13).
- **The notation's own corpus and the primitive forms over it** (`primitive.rs`, part 14): a hook where the notation's compile hands over its rules (`phase/harvest.rs`, feature `spike-corpus` of `dialog-notation`), run over all its tests; the notation's own reader, compile and show-back; the spike's value and numbering.
- **The numbering of variables** (`number.rs`): part 12's page as code, written from the statement and not from the engine's search.
- **The first corpus, of the Rust interface and so of 0.5's constructs**: every rule the library tests of `dialog-query` (1,484 tests) and `dialog-repository` (1,862) and the notation's library tests with 56 of its 131 other test files built, named or encoded (a hook behind the feature `spike-corpus`, `rule/harvest.rs`): 24,880 rules. With them the 92 rules the notation's fixtures compile to and one built rule for each formula, resolver and constraint. The hook asks a rule for an entity where it is built, also the rules the engine writes for itself and never names (part 4), so each rule is taken as the engine reads its body back, the way a stored body is named: 24,926 rules.

## 2. The layout: a list and a tuple are two kinds (#1573)

Decided on 2026-12-24: `(?t :todo/overdue true)` is the list of those three items, `[1 2]` is a tuple, neither holds a mark. `dialog-corpus` has one kind of sequence, so the spike **models** it: a list is today's `List` and a tuple is a stand-in, `{[] [a b]}`. What is one value and what is two is as a fourth kind would have it (the stand-in is no other value); the references are not those a fourth kind would give; bytes count a tuple as the sequence it would be (`weight`).

The real kind was not added: it is not cheap. Read, not built, it touches `composite.rs` (the kind's tag, `kind()`, the reference, which needs a type of its own so that a list and a tuple of the same items are two references, `Debug`, the JSON form `{"list": …}`), `value.rs` (`ValueDataType`, so where a list sorts among values), `key.rs`, `tree.rs`, `inspect.rs`; in the engine `pattern.rs` (a `(…)` pattern takes lists only, `[…]` tuples only), `formula/collection.rs`, `reduce.rs`, `supplied.rs`, the wire form; `rules/layer_names.rs`; the notation's `data.rs` and `Syntax::value`. 31 uses of `CompositeKind` in 5 files and 160 of a list's constructors and tests in 28 (counted). A line of its own in the plan: one to two weeks.

- **Ends**, of the design's part 4 and the review: the map of one entry under `()` as the mark of a call and the engine's rule that a map pattern does not take it (the writer needs neither); a struct pattern with a rest taking every call (a call is no map); a list of data being the value of a call (data in brackets is a tuple, and the writer quotes none).
- **Does not end**: a symbol such as `?t` or `_` as data, which the writer still writes under `quote`; a quote taken by a pattern that takes any list, since `(quote x)` is a list; text keys in the definition's struct, where the notation reads keywords.
- Measured: the values are 73% of the stored bodies' bytes, against 84% under the mark (part 8). Nothing else here tells the two apart.

## 3. The primitive forms, and whether a rule comes back as each

*The spike's own spellings are withdrawn: the 12 invented, `match`, `?this`, the options struct, `:rel*`. The form is the notation's primitive form (`guide/src/definitions.md`, "The primitive forms"; `phase/primitive.rs`). `write.rs` and `read.rs` still spell the old ones, for part 4 alone. No writer of the spike's gives a primitive form and none is needed: the notation's own show-back does, `phase::engine::shown`, and it is what is tested here.*

`each_primitive_form_the_notation_compiles_comes_back` (pinned): for each production, the forms of the notation's corpus (part 14, 7,072) that hold it; of those, the forms whose rule, encoded, read back and shown, is a form whose text compiles to that rule (**back**); and those whose value as written is the value of the form shown (**same**). A form that fails does not always fail for the production it is counted under.

| production | forms that hold it | back | same |
|---|---|---|---|
| `(deduce {…})`; `(induce {…})` | 6,686; 386 | 6,283; 325 | 6,255; 320 |
| `:when`; `:unless`; `:assert`; `:retract` | 7,072; 388; 7,016; 66 | 6,608; 341; 6,562; 56 | 6,575; 339; 6,530; 55 |
| keys `:name`; `:description`; `:on` | 2,812; 115; 73 | 2,732; 110; 73 | 2,730; 109; 72 |
| a read's layer: an entity; `_`; `?name` | 473; 6,654; 37 | 391; 6,264; 1 | 374; 6,248; 1 |
| a write's layer: an entity; `_`; `?name` | 377; 6,686; 9 | 325; 6,283; 0 | 320; 6,255; 0 |
| a read's selector: `claim/one`; `/many`; `/max`; `/min` | 4,196; 2,982; 25; 11 | 3,741; 2,950; 24; 11 | 3,729; 2,929; 24; 11 |
| a write's selector: `claim/one`; `/many` | 1,612; 5,473 | 1,351; 5,268 | 1,319; 5,266 |
| relation: an attribute; `{:domain :name key}`; `{:domain :name ?k}`; `?name` | 6,748; 286; 282; 0 | 6,284; 279; 282; 0 | 6,251; 277; 282; 0 |
| `:of`: `?name`; `_`; a constant | 7,040; 188; 99 | 6,577; 178; 84 | 6,544; 177; 83 |
| `:deduced` | 3 | 2 | 2 |
| value: a term; `(option term)`; a record; a record with `... term`; a list | 4,936; 280; 4,171; 2,598; 6 | 4,475; 255; 3,905; 2,576; 4 | 4,442; 255; 3,904; 2,575; 3 |
| value of a write: an aggregate, `(count ?x)` | 33 | 33 | 13 |
| term: `?name`; `_`; a constant | 7,066; 2,932; 3,053 | 6,602; 2,856; 2,827 | 6,569; 2,853; 2,821 |
| term: `(type ?name)`; `(type _)`; `(type constant)` | 4,576; 883; 23 | 4,303; 879; 0 | 4,285; 878; 0 |
| formula: its input bare; a record | 52; 337 | 19; 213 | 19; 203 |
| constraint: `=`; `<`; `<=`; `>`; `>=` | 339; 34; 17; 11; 9 | 152; 30; 11; 10; 4 | 150; 30; 11; 10; 4 |
| constraint: `starts-with`; `coalesce`; a type alone, `(text ?x)` | 0; 55; 1 | 0; 34; 0 | 0; 34; 0 |
| resolver | 0 | 0 | 0 |

- **Yes for every production the corpus holds, but five**, where no form comes back: a write in a layer a variable names (0 of 9; a read, 1 of 37); `(type constant)` (0 of 23); a type standing alone (0 of 1); and two of the 13 formulas held, `math/quotient` (0 of 42) and `collection/apart` (0 of 31, each beside a quoted word). The causes are the show-back's (part 14).
- **Not in the corpus**: a relation a variable names, `starts-with`, a resolver; `(assert fact)` and `(retract fact)` compile to no rule. The corpus holds 13 formulas; a rule can hold 37 (`every_named_construct_is_in_a_rule_that_round_trips`).
- **What stood where, of the spike's spellings**: the options struct is the layer in first place, the selector, `(option …)` and `:deduced`; `:rel*` is `claim/many`; `needs`, `fold` and `reduce` are an aggregate on a write's `:is`; one applied form is `(input name output)` and `(term name term)`. None: `cause` and `by`, a type's bounds, a number's kind.

## 4. The proof: one new entity exactly where one reference today

*Of the first corpus and the spike's own spellings: 0.5's constructs are among what it proves. Part 14 asks the same of the notation's forms.*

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

*Counts are of the first corpus; a concept and a conforming field are 0.5's.*

**To check a name**: the value's encoding, its merkle reference, and the version's place. The reference leaves free how a definition is stored: the bytes on disk and on the wire may be format 6 today and the value later, with no identifier moved. It does not leave free the value itself: its kinds, keys and spellings, and that a number is one number.

**To give a name, so that two replicas agree**: the canonical form, which is the engine's and is not in the value.

1. **The numbering of variables** (part 12, a page to build from). Today it is the engine's search, whose colours are hashes of each premise's wire encoding and whose smallest spelling is the smallest wire bytes; past 1,024 spellings a rule is refused where it is defined (`TypeError::Unlabellable`) and has no name. Decided on 2026-12-24: over the rule's structure, the same on every replica, not biased by the order written, simple.
2. **What is made one before it**: a keyword or entity tied by an equality put in its place (a number is to follow); a variable used once made a blank (not one for `by`); a premise held once; layer slots; a concept premise's fields re-keyed and the written entity named `this` (both to go, part 13).
3. **The types the engine infers.** The value holds a type with a read's value as analysis found it, from claims and from what the other premises say. A second implementation needs the same inference to write the same value (read from the bodies; not tested).
4. **The lowest version**, from the form alone.

**A value written directly in the core form is not always its own canonical form** (`a_value_named_otherwise_reads_back_as_the_canonical_value`): each value of the corpus with its variables renamed is read, decoded by the engine and written again; 24,895 of 24,896 come back as the value before the renaming (the one is part 4's). So the writer's values are fixed points, another naming is a spelling and not a fixed point, and a replica finds whether a value is canonical only by naming it again. A peer can store a rule under the reference of a value numbered another way: a second name for one rule, to be judged as a body under a wrong entity is today.

**The engine's search, unchanged, already numbers the value alone** (`named_from_the_value_alone_the_corpus_parts_as_it_does_today`, `label.rs`): given atoms made of the value, all 24,896 rules, both layouts, come out the one value under three other namings each; nothing is refused; the corpus parts as in part 4, and the variable inside a conformed concept is numbered too. 9,673 rules (39%) are numbered otherwise than today.

## 7. What to cure before the first version

Each row changes what an existing spelling means or what is one rule, so made after 0.6 it raises the version of the rules it touches. *Counts are of the first corpus; the rows of a conformed concept, a concept premise and the written entity are 0.5's, and belong to the migration (part 13).*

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

*Of the first corpus and the spike's own writer and reader; part 14 has the notation's.* A release build and the test profile (`opt-level=1`, debug information), one thread, 4 cores.

| | |
|---|---|
| bytes, 24,896 rules (`bytes_and_times`, asserted) | stored bodies 9,056,111; values, a list and a tuple as two kinds, 6,638,223 (73%); under the design's mark 7,622,961 (84%) |
| the ordinary rule of the design's part 7 (asserted in the types test) | 333 stored; 183 two kinds; 219 under the mark |
| a rule, microseconds, best of 5 over 23,895 deductive rules | release: engine `decode` 132, `encode` 10, today's `this()` 14; body to value 54, value to body 32, value to rule 185 (the reader, then the engine's decode), hashing the value 5. Other runs, the machine busier, gave up to 75% more of each. Test profile: 188, 12, 18; 77, 51, 235, 6 |
| numbering a rule from the value (`what_a_numbering_costs`, printed) | release, the 24,885 rules refinement tells apart: 92 by part 12 as written (shapes and places 47, colours 2, the value rebuilt under its numbers 41); 101 through the engine's search (`label.rs`), the search alone 4; another run gave 102 and 87. The 11 with variables alike: part 12 |
| lines | writer 679, reader 617, value and layout 241, version 289 without its tests, the engine's search over the value 168, the plain numbering 580 with both ways of hashing. Today's `reference.rs` is 1,003 lines and 37 tests |

The writer here goes by way of the wire form's tree, and its value is then hashed: `encode`, the writer and the hash are 69 microseconds against 14 for today's `this()`. The figure of 381 microseconds a naming in this document's first version was wrong: that loop also wrote and read each rule. A writer in the engine need not build the value to name a rule (part 9).

## 9. The plan for 0.6: the smallest first version

The 0.6 side's proposal: the value names the rule, the body stays format 6, there is no reader, nothing stores the value. In order:

1. **Decisions**: what the canonical form of a compiled rule is where the compile rewrites the form it is handed (part 14); the rows of part 7 not decided; the order of a set's members for the source map (part 15); which hash the numbering uses (part 12).
2. **The fourth kind** in `dialog-corpus` (part 2). First, since every reference of a form depends on it.
3. **The show-back made a writer of names** (`phase/engine.rs`): the gaps of part 14 closed, held by the test that a form shown compiles to the rule it shows, over the corpus. It gives a value and not a syntax tree, and it moves below the notation: the engine names a peer's rule from its body (`stored_as`), and cannot call a crate above it.
4. **The numbering over the value** (part 12) and a variable named once as `_`, in the engine; the perf gate decides how it is built, as it is on the path of every compile.
5. **`this()` as the identifier of part 5**, and `stored_as` by it.
6. **The migration** (part 13): every rule's entity moves, with what is keyed by it (`dialog.rule/*`, names, quarantine facts). `Branch::upgrade_rules` gains the step from 0.5's entities; the changelog's compatibility note. 266 lines in 24 files hold a literal `rule:` entity today, six fixture files of stored branches among them (counted).
7. **The gates**: perf and soak with the new `this()`; the browser.

- **What it removes from the plan as first written**: the reader in the engine; a peer's value (forged, misnamed, not canonical, too deep), since nothing arrives as a value; the spike's writer and its spellings; the notation reading the core form.
- **What it does not, and cannot wait**: all the reference covers is final with the first name: the kinds of value, every primitive spelling, the numbering, the version's place. And with the body in format 6 the name is computed from the body, so **the writer is what replicas must agree on**. It is frozen as a reader would have been, over every body format 6 can hold, 0.5's included (part 13): a body it cannot spell has no name, and is set aside and reported.
- **A reason to store the value sooner, not a reason it cannot wait**: a name is then checked by hashing alone, and the writer leaves what replicas agree on. The reader exists: it is the notation's compile (cost in part 14).
- **Estimate**, reasoned and not measured: five to eight weeks of one person's work after the decisions. Steps 3 and 6 carry most of it and most of the doubt.

## 10. Fixed for good in the first version, and what not to freeze yet

*The spike's own spellings are withdrawn (part 3); this is said over the primitive forms.* Fixed by the reference: that a call is a list and data in brackets a tuple; the keys of a form (`:when`, `:unless`, `:assert`, `:retract`, the version's) and of a fact (`:the`, `:of`, `:is`, `:deduced`); the words `deduce`, `induce`, the four selectors, `option`, `...`, `_` and the type words; a type before the value it types; a variable as `?` and a number; the name of every formula and constraint and of its parts; how variables are numbered (part 12); that a variable named once is `_` (part 14).

Not yet: an entry of a keyed collection, `{:domain :d :name ?k}`, which the chapter proposes beside `:d/[symbol]`; `(type constant)` for a number (part 15); an aggregate on a write's `:is`; where the version's entry stands; whether a name is an entry (`:on` and `:name` of an effect are, part 14).

## 11. Not verified

- Of the notation's corpus: bytes; a release build's times; a view's shape; any rule with variables alike; which cause each of the 32 unnamed differences has. The causes of part 14 are a script's reading of printed forms, not asserted one by one.
- Of the first corpus: rules from 75 of the notation's 131 test files; the 144 rules that read back as another entity and the 17 not read that are in no traced test.
- A real fourth kind: its references, its order among values, its cost. `by` against an engine. A fold against the engine.
- The engine's type inference as a part of the canonical form: stated from the bodies, not tested.
- That a number's kind, a conformed layer and a constant `deduced` are the only places the engine gives one entity several bodies.
- NaN, negative zero, a very large natural; any value hostile or of another release.
- The numbering past its bound, and its cost when it walks the rule once. Part 12's rule of mirrors beyond the first corpus and the built rules.
- A range of entities through anything above the tree; the engine's and the repository's reverse walks (read).
- The browser. Bytes and references do not differ there; no test here runs there.

## 12. The numbering of variables, to build from

*The rule is over the value and stands. Its figures are of the first corpus; the notation's own rules never reach step 5 (part 14).*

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

## 13. For the migration: what a 0.5 rule holds that the form does not say

*Of 0.5: for whoever owns `Branch::upgrade_rules`. The form says only what the notation compiles to (part 3); these are inputs of the migration, counted over the 24,926 rules of part 4.*

- **A concept premise** (5,519 rules; of several fields 585, a field `in` a layer 1,272, keyed 928, `optional` 65, `pick` 77, `conforms` 14) is, as `phase/engine.rs` already shows one, a fact for each field read: `(L selector {:the R :of E :is (T V)})`, `(option …)` for an optional field, a field no cell reads still asked as `(T _)`. `a_concept_premise_answers_as_the_reads_it_bundles` builds both in the engine over one branch of facts: **alike in nine cases** (two fields; a field no cell reads; a typed field over a value of another type; optional; many; `pick`; conforming; a constant entity; two fields of many concluded together). **Not alike under `unless`** (asserted): the premise denies an entity holding both fields, the facts deny one holding either, since `Negation` holds one proposition. 61 rules are so; `engine::premises` splits them all the same, wherever the premise stands (read, not run), so each needs a negation of several premises, or is set aside and reported. It also refuses a premise with a field no cell reads. Not run: a layer, a keyed field, plans and cost.
- **A conforming field** has no primitive form, and `engine::premises` passes over `conforms` without a word (read): as reads it is the inner concept's facts on the field's value, each with its own layer, which is where part 4's five rules differ.
- **`this`** (22,638 rules) is a function of the rule's shape: under another name the engine finds it again in every one (`the_name_this_is_the_engines_to_give`), so the migration numbers it like any other variable.
- **`cause`** (42), **a relation a variable names** (1,001, of which 776 were named while the notation's tests ran: not traced), **a resolver** (11), **a concept as head** (29): no primitive form on this base, or refused in a rule (`phase/compile.rs` 706, 966). The wire's type names against the notation's are `kind_json` in `phase/engine.rs`.

## 14. The notation's own corpus

**The corpus.** `phase/harvest.rs` records each primitive form where the notation's compile hands over its rules, with the entity of each rule. Run over all the notation's tests (its library's and its 131 test files, 1,583 passing; one fails on this base without the hook too, `syntax_identity`'s `it_names_and_encodes_every_fixture_form_as_recorded`): 44,420 forms, of which **7,072 compile to a rule, one each, of 6,675 entities**. No rule is built through the Rust interface. A variable the compile made, `?n[fold]`, is given a name a text can say; every form is then read by `Definition::read` and compiles again to the entity recorded (`the_notations_forms_compile_again_to_the_rules_recorded`). A view's shape (`Step::Shaped`) is not recorded.

**The value** is the spike's only part: the form as a plain value (a call a list, `[…]` a tuple, `#{…}` a set that holds a member once), a variable named once as `_`, a record a fact reads open, the keys `:on` and `:name` of an effect kept and no other, the variables numbered by part 12.

| | the first corpus (24,926, the Rust interface) | the notation's (7,072) |
|---|---|---|
| a rule is written as the form | 24,896, by the spike's writer | 7,072 of 7,072, by `engine::shown` |
| and read back to the rule | 24,896, by the spike's reader | 6,608: the form shown, from its text, compiles to its rule |
| one value exactly where one rule | but for one entity of five values | no entity of two values, 397 forms beside another of their entity; **6 values name 37 entities** |
| the numbering: variables alike after refinement | 49 rules need step 5, 11 step 7 | none in 15,509 variables: steps 5 to 8 are not run once |
| the value written against the value shown | not asked | the same for 6,575 |
| cost a rule, microseconds | part 8, release | test profile, printed: read 104, compile 455, encode and show 456, value 370 (the numbering 240 of it) |
| bytes | part 8 | not measured |

- **The 6 values** (`one_value_exactly_where_one_rule_of_the_notations`): five are rules that differ in a sized number type alone (`natural8` beside `integer16`), which the entity holds and `engine::shown` does not show; asserted by writing the typed term as the term alone, after which each group's forms are one value. The sixth is `(?s = ?r)` written beside the rule without it: two entities, shown alike.
- **The 464 that do not come back**, by cause (counted by a script over what `a_stored_rule_is_shown_as_a_form_that_compiles_to_it_and_has_its_value` prints, a form under each cause it shows): a sized number type not shown, a typed constant `(float32 0.1)` shown as `_` among them, 221; a quoted word, blank or constant shown as the record its node is (`'assert` as `{:name /assert :type :reference}`), 169; the premise the compile adds beside a quotient, shown, 42; a variable in the layer's place shown typed, `((entity ?l) claim/one …)`, which the compile refuses, 38; ten more, single or not named.
- **The 497 written forms of another value than the form shown**: the same four causes, and a fold's write, written `claim/one` and shown `claim/many`, 19; a premise written twice, 1; 22 not named. **So the canonical form is not the form handed to the compile with its variables renamed and its premises sorted**, as the chapter's "Compiling" has it. Each cause is a decision: the form says it as written and the show-back is mended, or as shown and the compile's output is the definition. Until then the name is of the form shown, which is a function of the rule.
- **Is the corpus fair?** For breadth, mostly: it holds every production but three (part 3). Not for weight: it is tests, so edges are heavy (221 forms sweep sized numbers) and no rule has two variables alike, which leaves the search of part 12 untested here. A fair one adds the documents of an application (tonk's are not in this repository) and the views.

## 15. The chapter: the edits today's decisions make

Lines are of `guide/src/definitions.md` on `docs/guide-definitions-v4` (`f3312254`) and `-v2` (`c155b5b9`). A list of edits and no more.

1. **`?0` for `?$0`**: v4 "Compiling" and "Showing it back" (14 lines), v2 listings C1 and S1 and the figure (16 lines).
2. **`induce:1:‹reference›` for `rule:‹toggle›`**, the kind the word the form opens with: v4 256, 292 and the source map's `:of`; v2 496 ("`rule:` and the base58 of the merkle reference"), C1, S1, the three reads of "Storing". The form holds its version, so `rule` gains an entry, `:version "1"` as part 5 has it. `claim:‹…›` (v4 12 lines, v2 9) follows by the same decision; `concept:‹…›` and `source:‹…›` (v2) are not decided.
3. **A list and a tuple are two kinds** (#1573): a premise `(layer selector {…})` is a list and `[v …]` a tuple, so the production `list`, the type word `list` and the rows `Pattern::List` and `Value::Composite` say which they mean; and the identity is the reference of a value, not the hash of a spelling (v4 227, 256; v2 496).
4. **A number through the type**: v2 449 and 644 ("a constant carries its own", "all numbers are one band"), 742, 944, 948; v4's `term`. A written number matches through the claim's type, so `term` gains `(type constant)` for a number. As built, only a sized float is written so (`typed_number`, `phase.rs` 307).
5. **The numbering over the value** (part 12): v4 227 ("by where it stands in the rule's structure, sorts the premises"), v2 496, 1171, 1196. `:when` is a set, which has no order to sort; so the source map's positions (`[:when 1]`, `P0`) need their order said: the members by the bytes of their encoding, or a member named by its reference. Decided in neither draft (read).
6. **The engine's `by` slot** for `cause`: v2 716 (`:cause term?`), 883, 1206; v4's `fact` holds neither. `phase/primitive.rs` on this base holds neither: none.
