# Review of `form-value-design.md`

**Verdict: holds with named changes.** The value of part 4 can be kept. Part 1
does not hold as written: one row of its table is wrong and two are missing, and
each is something only 0.6 can carry. Part 4 needs three rules it does not have
(findings 4, 5, 7). Reviewed at `d0d7ae71`, 2026-12-24.

- **Verified**: a test in `rust/dialog-notation/tests/form_value_review.rs`
  asserts it (19 tests, all pass). Run
  `CARGO_INCREMENTAL=0 cargo test -p dialog-notation --test form_value_review`.
  A test that documents a fault asserts the faulty behaviour.
- **Read**: the code at the file and line given, nothing run.
- **Reasoned**: argued here only.

Findings are in order of what it costs to be wrong: first what cannot be changed
after 0.6, then what makes the value unsound, then what is only put badly.

## 1. The value a form is, is stored by ordinary rules and facts today

Part 1, row 4, says the value moves no ordinary rule's bytes and no entity, and
is "fixed by the first release that stores a rule about syntax". It is fixed by
the first release that lets a quote stand where a value stands, and that code
exists: `dialog-notation/src/compile.rs:2309`, `form.value()?`, and the same at
`compile.rs:2258` on `origin/feat/notation-integration` (read).

Verified:

- `(deduce (?x :thing/code '(f ?y)) (?x :thing/size ?n))` is an ordinary rule.
  Its body holds the bytes of today's `Syntax::value` of `(f ?y)`, and
  `'(f ?y)` against `'(f ?z)` are two entities
  (`a_quoted_form_in_an_ordinary_rule_is_todays_value_in_its_body_and_its_entity`).
- `(assert (thing:1 :thing/code '(f ?y)))` stores today's value as a fact
  (`a_quoted_form_asserted_is_todays_value_in_a_stored_fact`). No
  `upgrade_rules` rewrites a fact.
- An ordinary rule takes such a value apart by today's keys, `type`,
  `operator` (`an_ordinary_rule_reads_todays_value_of_a_form_by_its_keys`), so
  rules can depend on the layout part 4 replaces.

The document should say: the row reads "any rule or fact that holds a quoted
form | those rules | 0.6, or 0.6 refuses a quote where a value stands". Those
are the two answers; the row as written is a third that the code does not
give. It is a choice for part 8, with more at stake than choice 4.

## 2. A type a claim gives is in the entity, and the table does not list it

Part 7 says in passing that types "are in a rule's identity today (#1484)".
Part 1 then says nothing else moves an ordinary rule's entity. Verified,
`the_type_a_claim_gives_is_in_the_entity_and_the_engine_does_not_derive_it`:

- the ordinary rule with `:thing/size` claimed `integer` and claimed `any` is
  two entities;
- a body with the `int` taken out decodes, is the `any` entity, and encodes
  unchanged, so the engine does not derive the type from anything it holds;
- the `entity` on a premise's `of` is derived (a body without it is the same
  entity), and a write's `"as"` is not.

So where a claim's type lives (#1484 is open) decides every typed rule's
entity: one rule text under two replicas' claims is two rules, which is the
requirement of part 6 failing for a reason part 6 does not list. The table
needs the row "a type from a claim stays in or leaves identity (#1484) | every
typed rule | every typed rule | 0.6 or a break".

Also missing, reasoned from his words (`design-clauses.md`, 2026-12-24, not
decided): "perhaps entity URI schemes between inductive rule and deductive rule
should be different also". If taken it moves every inductive rule's entity.
It belongs in the table as open.

## 3. "The stored bytes alone can come later" needs #1525's reader in 0.6

Verified, `one_rule_read_from_five_bodies_is_one_entity`: five respelled bodies
of one rule decode to one entity and one encoding. Read: `judge` accepts a body
when `rule.stored_as(entity)` (`dialog-repository/src/rules/error.rs:315-324`).
So "the entity is not the hash of the stored bytes" holds, and the document's
own evidence for it is sound.

What does not follow (read, `dialog-repository/src/rules.rs:168`): `source_bytes`
takes the first body stored under an entity. A later format written beside
format 6 under the same entity is a second body there; a 0.6 replica that picks
it by byte order and cannot decode it loses the rule. Part 1 cites #1525 as
something that "already asks" for this. The document should say #1525's reader
is a condition of rows 5 and 6, and has to be in 0.6, or "later" is a break
for every replica still on 0.6.

Reasoned, from `rule/reference.rs:248-266` and `613-634` (a premise that is not
a concept's, and a typed variable, are named by `wire_reference`, the serde
form) and `rule/body.rs:42-54` (a type's spelling moved identity once): under
choice 3's "as today", the format-6 serializer is the naming function for good.
Part 7 lists "one spelling of a type" (`int`, `integer`) as a cost of the core
form; applied to that serializer it moves every typed rule's entity. Choice 3
should state this cost of "as today" beside the cost of the other answer.

## 4. A value cannot tell a form from data, so stored data is read as code

Part 4: "no text of the notation gives that map as data". The claim is about
text; a peer writes values, and one part of it is false of text too. Verified:

- `[/?t /_]` is data the notation accepts today, and it is the proposed value
  of the form `[?t _]`
  (`data_an_author_can_write_is_the_proposed_value_of_a_variable_and_a_blank`).
- A rule about syntax with an ordinary premise that binds a template's variable
  from a stored fact is accepted today. Under the proposed value the datum
  `[/?t]` built into the expansion reads back as a variable, and a map under
  the symbol `()`, which a peer can write though no text gives it, reads back
  as the call `(retract ?everything)`
  (`a_stored_value_built_into_an_expansion_reads_back_as_a_variable_and_as_a_call`).

Today's value does not have this: a variable is a map tagged `type`, which data
bound from a fact is not unless written so on purpose. The proposal removes the
tag and puts nothing in its place. By the second design principle no data a
peer can write may change what unrelated things answer. The document should
say which holds: a variable bound by an ordinary premise is built into a
template as a quoted constant (covers peers), or the symbols `?…`, `_`, `...`
and `()` are refused as data (does not cover peers). "It reads back" should
then say what reads back as data.

## 5. A struct pattern with a rest takes every call

Part 4 gives as the reason for a map as the mark: "a pattern for a call and
one for a tuple never take each other's forms". True of a tuple. Verified,
`a_struct_pattern_with_a_rest_takes_every_call`: the engine's pattern for
`{... ?rest}` takes the value of `(f 1)`, binds the rest to the whole call and
builds it again; under choice 1's other answer `{... _}` takes every tuple.
A struct pattern in an ordinary premise is open with no rest written
(verified, the one-entity test of finding 6: `{:a _ :b 1}` and
`{:a ?a :b 1 ... _}` are one rule), so there the case needs no `...`.

The document should say: a map pattern does not take a map that holds the key
`()` (an engine rule, to be in the first release with the value), or give
another reason for the map. The argument as written proves less than it says.

## 6. Spellings of one rule that are two entities, and the table that lists them

The part 6 table is "measured, `one_rule_two_spellings_is_one_stored_rule`".
That test asserts nothing (read, `form_value.rs:2025-2121`: it prints), and
neither does `the_engine_alone_given_a_constant_in_a_body` (`:1528`). Both
tables' rows are now asserted:
`spellings_of_one_rule_that_are_one_entity_today` (names, order, the core
form, a blank for a once-used variable, a repeated premise, `unless` exchanged,
an alias by equality, `?this`, `1` and `1.0`, a pattern's field order) and
`the_engine_alone_given_a_constant_by_an_equality_names_three_rules_today`.

Not in the table, verified two entities today
(`spellings_of_one_rule_that_are_two_entities_today_and_the_document_does_not_list`):

- `(?n > 3)` and `(3 < ?n)`;
- a sum with its inputs exchanged, `{:of ?n :with 1}` and `{:of 1 :with ?n}`;
- a constant inside a pattern, `{:a 1}`, against the variable tied by an
  equality, `{:a ?a} (?a = 1)`. The lifting of 2026-12-02 does not reach a
  variable inside a pattern, which is where a rule about syntax has most of
  its variables.

The requirement as he put it, which part 9 says was not run, holds for the
table's first row; verified,
`one_rule_written_two_ways_on_two_replicas_is_one_stored_rule_after_a_sync`:
two branches each write the ordinary rule its own way and pull the other, and
each then stores one body under one entity, the same on both.

Each pair above either becomes one entity, which moves entities and so is 0.6,
or is said to be two rules. The document should list them and say which; "the engine lifts
too" is not the whole of what is left.

## 7. `:a` and `"a"` differ in meaning today, and one struct can hold both

"`{:a 1}` and `{"a" 1}` are one value; which was written is in the source map."
That is enough only if the two never mean different things. Verified:

- `(deduce {"when" … "assert" …})` is refused today, "a key is a keyword", and
  its proposed value is the value of the rule
  (`a_core_form_with_text_keys_is_refused_today_and_is_the_value_of_the_rule`).
  A stored core form (part 7) read back cannot be refused for its keys, so the
  reader has to accept both, which the list of reader changes omits.
- `{:a 1 "a" 2}` has a value today. Its proposed value is a map with the key
  `"a"` twice: `Composite::map` keeps both, the bytes round trip them, and the
  engine's `MapPattern` refuses it. `{... ?a ... ?b}` is the same
  (`a_struct_of_a_label_and_the_same_text_is_a_map_with_one_key_twice`).

The document should add to "what the reader changes": a struct that names one
key twice under two spellings, or holds two `...`, is refused at the read.

"A form that is data is its own value" is false for one kind of data.
Verified, `a_symbol_of_no_domain_as_a_form_is_not_the_value_it_is_as_data`:
the form `/todo` is the symbol `//todo` (the prototype doubles the slash
without saying so), the data `/todo` is the symbol `/todo`, and the form
`[todo]` has the value the data `[/todo]` has while being refused as data.
The sentence should except symbols, or the word of no domain needs one spelling.

## 8. No pattern takes only a blank, or only one variable

Part 7 gives as a benefit that "a rule can take a rule apart with an ordinary
pattern". Verified, `no_pattern_takes_only_a_blank_or_only_one_variable`: in a
pattern `_` takes anything and `?x` binds anything; `'_` in a pattern is the
call of `quote`; today's lowering refuses a quote inside a pattern
(`syntax_rules/lower/whole.rs:1315`). The engine can hold the symbol as a
constant, and no spelling reaches it. A rule over stored rules cannot ask for
"a premise whose value is a blank". The document should give the spelling, or
drop the benefit until there is one. Part 9 notes unquote was not run; this is
the same gap from the pattern's side.

## 9. `?0` and the working spelling's tilde

Sound, with one correction. Read, `rule/canonical.rs:81` and the two loops at
`394-399` and `636-641`: the prefix is lengthened by appending `PREFIX` while a
head name is the prefix and digits. With `PREFIX` empty and a head name of
digits the loop does not end; the document's "has nothing to lengthen"
understates it. The change is two constants, an empty one for the stored
spelling and the tilde for the working one, not an edit of `PREFIX`. Verified:
an author's `?1 ?0` and `?~1 ?~0` are names like any other (same test as the
one-entity rows). A concept premise's fields are `#0`, `#1` (read,
`reference.rs`), so digits do not meet them. Not run: a rule evaluated in a
session under the working spelling with a head field named `0`; nothing in
this branch changes `PREFIX`, so there was nothing to run it against.

## 10. What "measured" covers in part 4

Read, `form_value.rs:611-634`: `a_value_reads_back_as_its_form` compares the
prototype's own `Node` after `ordered()`, and asserts only `read > 100`, not
351. `fixture_forms` (`:488`) skips a form it cannot read without counting it.
So "reads back" is outside: which of `:a` and `"a"` was written, `@` relations,
a number's kind, `#{}` against `#{_}`. Verified,
`what_the_proposed_value_drops_or_refuses_that_todays_does_not`: `#{?a ?a}` is
refused by today's value and is a set of one under the proposal; a variable's
name is capped at 62 bytes where today it is not; `1.0` reads back `1`. The
document should say "reads back equal" means equal as the value orders and
spells it, and list these three.

## 11. Part 5: what breaks under each of three ways

Verified, `a_form_at_two_places_with_a_relation_on_one_is_one_entity_by_content`:
the tagged and the bare `(note "x")` are one `form:` entity. The rest is
reasoned.

- **By content** (proposed). Agrees with "rest should be shared" and "On each
  definition", and a relation survives a form being carried through a template.
  It breaks locality: a tag written in one file changes how an untagged equal
  form elsewhere expands, and how far "elsewhere" reaches (a document, a
  compile, a branch) is not stated. Two places giving two values to a relation
  that holds one are a conflict though each line is legal alone; the document
  does not say what the author is told. Small forms are the likeliest to be
  equal by accident, and `(note "x")` is one.
- **By place.** Decorators act where written. It breaks sharing: one form at
  two places expands twice, and a relation is lost when a template moves the
  form, since the built form has no place.
- **A third way, not in the document.** What a rule reads is told by the value
  together with what is written on it with `@`, at any depth, and a
  definition's identity leaves `@` out. `(note "x" @doc/tag :draft)` and
  `(note "x")` are then two forms to a rule and still share nothing wrongly,
  and "Outside identity" holds because identity is taken after stripping. It
  costs: `@` has to be carried in or beside the value through `Pattern::build`
  (a second key in the mark's map breaks "a map of one entry"), and a pattern
  has to pass over it. It is the only one of the three where his "almost like
  decorators" needs no rule about scope.

Choice 2 should offer the three, with the conflict case and the scope.

## 12. Where part 8 leans

- **Choice 1.** The cost of the call as the plain list is stated as "a quoted
  `[1 2]` is not the list". The larger cost is unstated; verified,
  `under_the_call_as_the_plain_list_a_list_of_data_is_a_call`: every list of
  data is then the value of a call, `[1 2]` of `(1 2)`, which is finding 4
  for every list a fact holds. Against the proposal: its own "wrong if" test
  is answered by its own count, 1,373 calls to 85 tuples, and it does not say
  so. The read back was run for the proposed layout only. Put both.
- **Choice 2.** Only the answer not proposed has costs listed. See finding 11.
- **Choice 3.** "As today" is put as carrying nothing. See finding 3. A middle
  answer is absent: keep the merkle reference, and clean the structure it is
  taken over in 0.6 (one spelling of a type, no wire tags), so that the naming
  function is not whatever format 6's serializer happens to give.
- **Choice 4.** The proposed answer is the one whose cost the document says is
  not measured. A pattern such as `(?op ?x)` has no first word to stand for the
  premise. Reasoned: dropping the premise also changes the entity of every
  rule about syntax, so it is settled by the first release that stores one.
  Put it as open, with the measure owed.
- **"To confirm with less at stake"** holds "a field's name is text" and "the
  variables of a form behind a plain quote are data". Findings 7 and 4 are
  about those two. They are not small.

## What was not got to

- The second half of the requirement as he put it, two source maps of one
  rule: this branch stores no source map of a rule, so there is nothing to
  run. The first half is run (finding 6) on two branches of one repository
  over volatile storage, not two peers over a network or the filesystem.
- The round trip of the core form for formulas, `unless`, concept premises,
  optional fields, `reduce`, `induce` and layers. The document says so too.
- Whether the type the core form prints on a relation is the type each
  occurrence carries when two premises of one variable have claims that differ.
- A rule evaluated in a session; the working spelling with a head field `0`.
- `statement.rs` and `upgrade_rules` were read at their heads only: that a
  0.5 rule is installed again under a `?0` entity is the module's own
  description (`branch/upgrade.rs:281-286`), not run.
- The prototype's canonical form of a form alone, with data symbols in it.
- #1480 and #1460 were not read in full; #1525, #1526, #1484, #1481 were.
