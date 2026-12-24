# Can the canonical core form, as a plain value, name a rule? A spike

**Verdict: yes, with named risks.** Every construct the engine has is written as the value and read back to the rule the engine names today: 24,896 of 24,926 gathered rules, both layouts (the 30 left are bodies the engine itself does not read). The value parts the corpus as today's reference does but for one entity, where the reference is the one at fault: five rules that read in five layers are one entity today and five values.
The risks are not in the mapping: (1) naming still needs the engine's canonical labelling, which is defined over the wire body, so hashing the value does not free a second implementation from the wire form (part 5); (2) 12 spellings had to be invented and would be frozen; (3) what is decided but not built (a name outside identity) and what the design wants one rule that the engine names two.
**Remaining to production quality**, in order: his decisions on what to freeze (part 6); the engine's faults found here (a conformed layer outside the entity, bodies `decode` refuses); the writer inside the engine and `this()` from it; the labelling restated over the value; refusal and quarantine of a value a peer wrote; the migration of every rule entity; the gates. The spike has the mapping for every construct, a reader, the labelling over the value from outside, and the proof over the corpus; it has none of the rest. Reasoned, not measured: four to six weeks of one person's work once the decisions are made, most of it migration and peer data, not the writer.

Branch `spike/core-form-names-a-rule`, from `design/form-value`. Nothing stored, encoded or gated is changed. Run:
`cargo test -p dialog-notation --features dialog-query/spike-corpus --test core_form_spike -- --nocapture --test-threads=1`
(the feature only keeps one build of the dependencies; without `DIALOG_CORE_FORM_CORPUS` set it does nothing). Every test named below is in `rust/dialog-notation/tests/core_form_spike.rs` or `core_form_spike/pairs.rs`; 15 tests, all passing.

## 1. What was built

- **A writer** (`core_form_spike/write.rs`, 692 lines): the engine's canonical body, as `encode` gives it after `canonical.rs`, to the value of part 4 of `form-value-design.md`. It refuses by name any key it has no spelling for, so nothing is dropped unseen.
- **A reader** (`read.rs`, 612 lines): the value back to a body `DeductiveRule::decode` or `InductiveRule::decode` takes. It goes through no part of the notation. Of 15 spellings checked (`which_of_the_spellings_the_notation_reads_today`), the notation reads the value's own for a variable, `unless` and a struct pattern, and does not read the text-keyed struct, a full relation name without a claim, a type at a relation or a variable, the options struct, the one applied form or `match`; reading a rule through it would test the notation, not the value.
- **The layout is one switch** (`value.rs`, `Layout`): a call as `{() [f a]}` (proposed) or as the plain list with a tuple as `{[] [a b]}`. Every test runs under both.
- **The corpus**: every rule that `dialog-query`'s library tests (1,484 tests), `dialog-repository`'s library tests (1,862) and the notation's library tests with 56 of its 131 other test files built, named or encoded while they ran (a hook behind the feature `spike-corpus`, `rule/harvest.rs`): 24,880 rules. With them, the 92 rules the notation's fixtures compile to and one built rule for each formula, resolver and constraint. The hook asks every rule for an entity where it is built, also rules the engine writes for itself and never names (part 3, last row), so each rule is taken as the engine reads its body back, the way a stored body is named: 24,926 rules.
- **The entity by the value** is `rule:` and the base58 of `Value::reference()` of the value.

## 2. The constructs

"Reads" is whether the notation reads that spelling as a rule today (`which_of_the_spellings_the_notation_reads_today` where it says asserted; otherwise read in the code or not checked). Values are shown in the notation's marks; a key shown `:when` is the text `"when"`.

| construct | in the value | notation reads it | spelling |
|---|---|---|---|
| deductive rule | `(deduce {:assert #{W} :when #{P}})` | with keyword keys yes; with text keys, as the value has them, no (asserted) | design's |
| inductive rule | `(induce {:assert #{W} :retract #{W} :when #{P}})` | with keyword keys (not checked here) | design's |
| `unless` | `(unless P)`, a member of `:when` | yes (asserted) | notation's |
| name, trigger | `:name "x"`, `:trigger "a/b"` in the struct | `:name` yes; trigger not checked | mirrors today; see part 3 |
| `needs` | `:needs #{"…"}` | no | **invented** |
| folding rule (concept head, `reduce`) | `:fold <concept>`, `:reduce {?1 {:apply "last" :of ?2}}` | no | **invented** |
| variable, `this`, blank | `?0`, `?this`, `_` | yes (asserted for `?0`) | design's |
| a type on a variable or blank | `(?0 T)`, `(_ T)`; at a read's value it moves to the relation, `(:rel T)` | no (asserted, both) | design's at the relation; **invented** at the variable |
| a type | its member's word, `int`; else `{:type #{int float} :> 3 …}` | the word in a claim; the struct no | **invented** struct |
| constant | itself; `'v` for a marked symbol or a composite | yes | design's |
| a number's kind | not held; `(float 3)` where the engine must be told (a type's bounds) | no | **invented** |
| list pattern, rest, each, after | `` `[a ... ?r b]``, `(... pattern)` | after a backtick | design's |
| struct pattern, rest | `` `{"k" ?v ... ?r}`` | yes (asserted, unquoted) | design's |
| typed variable or marked constant in a pattern | `(unquote (?0 T))`, `(unquote 'v)` | no: the reader has no unquote | **invented** (the design says it is owed) |
| attribute read | `(?0 :xyz.thing/kind :small)`, `:rel*` for many | by a claimed short name yes; by its full name no (asserted) | design's |
| a read's options: `pick`, `optional`, `cause`, `in`, `deduced`, `key` | a struct as fourth part, `{:in :session}` | no (asserted); `:in :session` in a row is read | **invented** |
| keyed collection, variable relation | the relation as data or a term, `:cardinality "many"` among the options | not checked | **invented** |
| concept premise | `(match {:with {:#0 {:as "text:" :the "org/name"}}} {:#0 ?0 :this ?this})` | no (asserted); it reads a concept by name, which a body does not hold | **invented**: the wire descriptor as data |
| constraint, 8 | `(> {:of ?0 :with 3})` | no; `(?0 > 3)` is read (asserted) | **chosen over the notation's** |
| formula, 37 | `(math/sum {:of ?0 :with 1 :is ?1})` | no; `({:of ?0 :with 1} math/sum ?1)` is read (asserted) | the same one |
| resolver, 5 | `(tree/node {:of ?0 :kind ?1})` | not checked | the same one |
| write | `(?0 (:xyz.thing/big boolean) true)` | without the type | design's |
| a write's options: `in`, `key`, `optional`, `fold` | a struct as fourth part | no | **invented** |
| a write of an enum | the type as the list of its cases | no | **invented**: wire as data |

- **26 constructs, 26 written and read.** 25 are checked against the engine (`every_rule_round_trips`, both layouts: the value is read back to a body, the engine decodes it to the entity it had, and where that body is another body of the entity it is written as the same value, so the check is not blind where today's entity is; only rules the engine itself does not read back are left). The folding rule is checked against its body only, since `DeductiveRule::decode` refuses the body `encode` gave (`a_folding_rule_round_trips_to_its_body`, 29 rules).
- **50 of 50 named constructs**: the 37 formulas of `FormulaQuery::registered()`, 8 constraints, 5 resolvers, each in a rule that round trips (`every_named_construct_is_in_a_rule_that_round_trips`). `syntax/read`, `syntax/expand` and `syntax/analyze` are left out: "no rule may hold it".
- **12 spellings invented** (bold; the three applied forms count once). One uniform call for constraints, formulas and resolvers was chosen over the notation's two because it reads back without a table of which cell is the output; that is a reason for the spike, not for the freeze.

## 3. The pairs that part

Between today's reference and the hash of the value: **one entity of 24,888**, and no value that is two entities.

- `one_value_exactly_where_one_rule`, both layouts: 24,896 bodies, 24,888 entities today, 24,892 by the value. No value is several of today's entities. Four of today's entities have several bodies; three of them are one value each (a number's kind, below) and one is five values.
- **The one that parts** (`a_conformed_concepts_layer_is_in_the_value_and_not_in_todays_entity`, built in the test, no harvest). `rule:92dBM3bw…` is five inductive rules from `dialog-repository`'s `layer_names_tests.rs`, committed there through a transaction. Each takes a target whose field `conforms` to a concept `{title: doc/title}`, read in `memory:`, `control:`, `mail:box`, `session:tab` or `channel:mail`. A conformed concept enters today's reference by its own reference (`field_reference` in `reference.rs`), which holds no layer, so the five are one entity; their bodies differ, and `decode` of each gives that one entity. The value holds the layer and parts them (asserted: the five bodies differ in nothing else). Reasoned, to confirm: that test's own comment counts the layer as named by the rule, so these are different rules, today's entity is the fault, and the five stored under it would be one.
- That no two rules share a value follows from the round trip and needs no corpus: the reader is a function of the value, so two rules of one value would read back as one (reasoned). The direction a corpus has to show is one rule of several values, and it can only happen where the engine gives one entity several bodies; those four entities are all the corpus has.
- The review's and part 6's rows, compiled from the notation: 7 groups of spellings that are one rule today are one value (`spellings_that_are_one_rule_today_are_one_value`, 26 spellings), 4 that are two or three today are as many values (`spellings_that_are_two_rules_today_are_two_values`), and the 4 rows over rules about syntax part as their lowered rules do today (`rules_about_syntax_part_by_the_value_as_they_part_today`).

What else differs, which is the engine's sameness and not the value's:

| pair | today | by the value | why |
|---|---|---|---|
| a number constant as natural, integer or float (`5`, `5.0`) | one entity, two or three bodies | one value | on purpose in both: `it_identifies_a_rules_constants_by_value` in `reference.rs`; a plain value holds a number by value. 136 rules read back as another body of their entity and the same value (`every_rule_round_trips`). |
| a constant by an equality, in the core form's shape | three | three | part 6 has "one" for the canonical core form: that takes the engine's lifting, not the value |
| rule (a) with no name, other names (#1481); a set pattern's members in two orders (#1480) | two | two | the same: the value follows the engine |
| `(?n > 3)` and `(3 < ?n)`; a sum's inputs exchanged; a number in a pattern against `(?a = 1)` | two | two | as part 6 has them |
| one rule with a name and with none | two | two; one if `:name` leaves the value | decided 2026-12-24, "Outside identity". The name is one entry of the value and nothing else differs (`a_name_is_one_entry_of_the_value_and_all_that_parts_the_two_rules`, 53 rules) |
| a rule the engine wrote for itself, asked for its entity, and its own body read back | two entities, for 1,412 of 24,880 harvested | one, for 1,323 of them, if named from the value (part 5) | **the hook's asking, not a stored rule's** (`rules_only_the_harvest_named_read_back_as_another_rule`): see below |

So making two spellings one rule is work on `canonical.rs`, before the value is written, whatever names the rule.

**A finding withdrawn.** An earlier pass of this spike reported that the engine reads 1,227 of its own bodies back as another rule. That was the hook. It asks a rule for its entity where the rule is built, and the engine builds many it never names: rules rewritten to be read within a layer and the like, which hold no canonical spelling and are planned by their source's entity. A second harvest of nine test files that records where each rule was recorded (`core-form-traced.txt`, 13,338 rules) holds 1,267 of the 1,412: every one was built by the engine for itself and never asked for an entity or a body. The 4,580 traced rules that hold their spelling from compiling all read back as themselves, as do the 92 compiled in the test (`a_rule_compiled_here_reads_back_as_itself`). 145 are not traced. What is left is small: `this()` on a rule the engine wrote for itself gives an entity its own body does not read back to (the same rule, its variables numbered otherwise). Nothing shown here stores one.

**Types** (`one_text_under_two_claims_is_two_values_exactly_where_it_is_two_rules`). The value holds the type a claim gives where the body does: at the relation of a read whose value is a variable or a blank, `(?0 (:xyz.thing/size int) _)`, at a write, and at each member of a record a premise reads. It holds the relation's full name and nothing of the short name or of the claim. One text under a claim of `integer` and of `any` is two rules and two values. Under two claims that differ at a constant's place, in a record written, in a member not read or in an enum's cases it is one rule and one value. In all six cases the value says what the engine says today; reading (i) or (ii) of part 6 is not decided by it.

## 4. Measurements

A release build (`cargo test --release`) and the test profile (`opt-level=1` with debug information), one thread, 4 cores. All 15 tests pass in both.

| | |
|---|---|
| bytes, 24,896 rules | stored bodies 9,056,111; the value 7,622,961 (84%); a call as the plain list 6,682,112 (73%) |
| the ordinary rule of part 7 | 333 stored; 219 the value; 183 with a call as the plain list: the design's figures (asserted in `one_text_under_two_claims_is_two_values_exactly_where_it_is_two_rules`) |
| a rule, microseconds, best of 5 passes over 23,895 deductive rules | release: engine `decode` 144, `encode` 10; body to value 95; value to body 34; value to rule (through the body) 204; hash of the value 6. Test profile: 226, 15, 133, 59, 361, 8 |
| naming from the value alone (part 5) | release: 420 microseconds a rule (340 with a call as the plain list), unoptimised: it rebuilds the value for each spelling it compares. Three times an engine `decode`, which includes the engine's own labelling |
| lines | writer 692, reader 612, value and layout 196, labelling over the value 168 (1,668); the tests and their corpus code are another 1,628. Today's `reference.rs` is 2,725 with its tests |

(`bytes_and_times`, and the labelling test's own clock; the times vary by a third between runs on this machine.) The value is smaller than the body mostly because a term is a symbol and not a map. The writer and reader here go by way of the wire form's tree; a writer from the engine's own rule would not parse first.

## 5. What a second implementation would have to know

**To check a name: the value's encoding and nothing else.** The entity is the reference of the value. Today it is the reference of a structure `reference.rs` builds by hand from the rule, part wire form and part not, which a second implementation would have to rebuild exactly.

**To give a name to a rule it wrote, so that two replicas agree: the engine's canonical form, which hashing does not give.** Two parts:

1. What is done before any name, by the notation and by `canonical.rs`: a constant tied by an equality put in its place, a variable used once made a blank, a premise held once, layer slots read one each, the fields of a concept premise re-keyed. The value takes order and repetition off the list (`:when` is a set); the rest is rules about what a rule means, and stays.
2. The labelling that numbers the variables: colour refinement, then a search that tries tied variables in turn and keeps the smallest spelling, refused past 1,024 spellings. Today its colours are blake3 hashes of each premise's *wire encoding* with holes for variables, and "smallest" compares wire bytes. So if only the hash moves to the value, the wire form stays frozen inside the labelling, where nobody looks for it.

**The labelling can be stated over the value alone.** `named_from_the_value_alone_the_corpus_parts_as_it_does_today` (`core_form_spike/label.rs`): the engine's search (`rule::canonical::labelling`, unchanged) is given atoms made of the value (each member of each set of the rule's struct, its variables replaced by `?`, keyed by where they stand) and compares spellings by the value's bytes. For all 24,896 rules, under both layouts: three other namings of the variables each come out the one value; nothing is refused for the bound; the corpus parts as in part 3. 9,751 rules (39%) are numbered otherwise than the engine numbers them, so this is a second move of entities and belongs in the same release or never. It also gives one value to 1,323 of the 1,412 pairs of part 3's last row, which the engine's two paths number two ways.

Is that acceptable? Reasoned: yes, if it is written down as part of the format (the atoms, blake3, the order of colours, the bound), since then one page and the value's encoding are all there is. No, if the labelling is left as code over the old body: the claim "the value names the rule" would be true and useless to anyone but this engine.

Not shown: that a replica can tell a canonical value from one that is not, other than by naming it again. A peer can store a rule under the hash of a value with its variables numbered another way; it is then a second name for one rule. Today's read side has the same question and answers it by recomputing.

## 6. What is fixed for good, and what not to freeze yet

The hash covers every byte, so all of this is fixed the day a rule is named by it:

- the layout: the mark `()` of a call, or `[]` of a tuple. 84% against 73% of the body's bytes; nothing else measured here tells them apart, every test passes under both;
- the text keys of the rule's struct (`assert`, `retract`, `when`, `needs`, `trigger`) and of options and cells; the words `deduce`, `induce`, `unless`, `quote`, `quasiquote`, `unquote`, `...`, `_`, `?this`; that a variable is `?` and a number; a relation as a keyword with a star for many; the name of every formula, constraint and resolver and of each of its cells (those are in today's reference already);
- how the variables are numbered (part 5).

Not yet, with the case for each:

- **`match` and its descriptor.** It is the wire form carried in as data, `{:as "text:" :the "org/name"}`, with the wire's own type names. Freezing it freezes the old encoding inside the new name, and it is where a conformed concept's layer sits, which today's entity leaves out (part 3). It wants a spelling of its own, likely each field as the typed relation a read has. More than a fifth of the harvested rules hold one (5,519 of 24,880; counted by a script, not asserted).
- **Two vocabularies of types.** A write says `integer`, `natural`, and with a width or places the wire's own text, `"natural:8"`, `"decimal:2"` (from `as`); a read says `int`, `uint` (the type's members). The spike mirrors both. One should go.
- **`:name` in the struct.** Decided out of identity on 2026-12-24; the value should not hold it. The trigger stays, by the same entry.
- **The options struct** on a read and a write, against `:in :session` in a row and the `@key value` decided the same day for relations on a form. `in`, `optional`, `pick`, `deduced`, `cause` change what a premise takes and are not relations on a form, so they need a place; which is his.
- **One applied form** for constraints, formulas and resolvers against the notation's two; and the direction of a comparison, which part 6 proposes to make canonical.
- **`(float 3)`.** A mark for a kind of number in a value that has no kinds. It is needed only in a type's bounds; a type could say its bounds' kind by its member instead.
- **The folding rule.** It cannot be checked against the engine until `decode` reads it.
- **`?#2`**, a concept premise's layer slot, which looks like a variable and is a place.

## 7. Remaining work, in order

1. **His decisions**: the layout; the eight items of part 6; whether the labelling moves to the value. Nothing below can start on a spelling that may change.
2. **The engine's faults found here**, apart from this work and before it: five rules of one entity for a conformed concept's layer (a stored rule today, and a decision: the layer is part of the rule or it is not); a folding rule `decode` refuses (26 bodies) and the aggregator `top` its own decoder does not know (3); one body refused for its writes. A migration checks itself by reading back; today that check fails on these.
3. **The writer in the engine**, from the canonical rule and not from the wire tree, and `this()` as the reference of its value; `reference.rs`'s structure goes. The spike gives the mapping construct by construct and the corpus to hold it to. A reader in the engine is not needed to name a rule, only to store the value as the body, which the design puts after 0.6.
4. **The labelling over the value**, if decided: the atoms and the comparison of `canonical.rs` from the value. `label.rs` shows it from outside in 168 lines; inside it is on the path of every compile, so the perf gate decides how.
5. **A value a peer wrote**: one that is not a rule, not canonical, deeper or larger than the engine carries. Refused at the check for a local author, set aside and reported for a peer, with tests written as a peer (`design-principles.md`). The spike's reader refuses by name but was given nothing hostile.
6. **The migration**: every rule's entity moves, and with it what is keyed by it (`dialog.rule/*`, names, quarantine facts, source maps when they exist), in one step with the name leaving identity and the stored form's own move. `Branch::upgrade_rules`, the changelog's compatibility note, what an older replica does with the result.
7. **The gates**: perf and soak with the new `this()`; the browser.

## 8. Not verified

- Rules from 75 of the notation's 131 other test files (each is half a gigabyte built with debug information, and the disk would not hold them all), and from any test that is not a library or notation test.
- The 145 rules that read back as another entity and are in none of the nine traced test files; why the engine's two spellings of its own rules number differently; the 89 pairs the labelling over the value does not make one.
- Whether anything stores a rule the engine wrote for itself under the entity `this()` gives it.
- The cost of today's `this()` beside the writer and the hash, which is the comparison the perf gate will make.
- A folding rule against the engine. A pattern whose key is a list or a map: a plain map takes no such key, and the writer refuses it; the corpus has none.
- That a number's kind and a conformed layer are the only places the engine gives one entity several bodies: the corpus shows no other.
- A float that is not a whole number in a constant's place beside its integer neighbours, NaN, negative zero; a very large natural.
- Any value not written by the writer: hostile, malformed or of another release.
- The labelling over the value against rules past the bound, and its cost when optimised.
- Whether the notation reads `(induce {…})` with `:trigger`, a resolver, a keyed read or a variable relation in the spellings above.
- The browser. Bytes and references do not differ there; no test here runs there.
