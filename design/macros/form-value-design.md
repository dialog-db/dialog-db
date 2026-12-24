# The value a form is, and what identifies it

2026-12-24. A design and a measuring prototype; nothing is built into a crate.
It follows from the open first choice of `stored-definitions-design.md`, part 12.

- **Measured**: a test asserts it, and prints the figures. A name in backticks
  such as `bytes_of_the_forms` is a test in
  `rust/dialog-notation/tests/form_value.rs`. Run
  `cargo test -p dialog-notation --test form_value -- --nocapture --test-threads=1`.
- **Verified by the review**: a test of `form_value_review.rs` on
  `review/form-value` asserts it; all 19 pass on this branch. The review is
  `design/macros/reviews/form-value-review.md` there, of this document at
  `d0d7ae71`. Where this version disagrees with it, part 6 says so with a case.
- **Reasoned**: argued here, run by nothing. **Proposal**, **to confirm**: this
  document's, not his.
- **His words**: the maintainer's, quoted from `design/macros/design-clauses.md`
  on `claude/spec-001-inner-forms` (entries of 2026-12-24 unless dated) and
  `design/notation-requirements.md` on `docs/notation-requirements`.

The prototype converts the tree today's reader gives; part 9 says what that
loses. This branch is cut from `design/stored-definitions` and does not have
what merged into `feat/notation-integration` today (#1460 among it).

## 1. What 0.6 has to carry

0.6 is the one break. Three facts decide what belongs in it.

- **A rule's entity is the merkle reference of its canonical spelling as a
  structure, not the hash of its stored bytes** (`rule/reference.rs`, read).
  Verified by the review: five respelled bodies of one rule are one entity and
  one encoding. So what moves an entity is 0.6's, or a break.
- **Stored bytes alone can change later only if 0.6 reads past a body it does
  not know.** Read by the review, `dialog-repository/src/rules.rs:168`:
  `source_bytes` takes the first body stored under an entity, so a later format
  written beside format 6 is a second body there, and a 0.6 replica that picks
  it loses the rule. #1525's reader is the condition of every "later" below,
  and it has to be in 0.6.
- **`?0`, decided, moves every rule's entity in 0.6.** A second change of what
  an entity is costs a replica nothing more there, and a break after.

| change | what it moves | in 0.6? |
|---|---|---|
| a canonical variable is `?0` ("Plain number", decided) | every rule's bytes and entity | yes, with #1526 |
| the value a form is (part 4) | every rule and every fact that holds a quoted form (below) | 0.6 carries the new value, or 0.6 refuses a quote where a value stands (choice 1) |
| a tied constant is lifted by the engine too, and in the core form's shape (parts 2, 7) | the entity of rules written so | yes; #1526 lists the engine's |
| a name leaves identity (#1481) | an effect's bytes and entity | yes; #1526 lists it |
| what names a rule (choice 3) | every rule's entity, in the one move | 0.6 or a break |
| a type a claim gives stays in identity (part 6) | nothing if it stays; every typed rule if it leaves | it stays, by R54; to confirm |
| `(?n > 3)` and `(3 < ?n)` are one rule (part 6) | rules that compare | 0.6, or they stay two |
| an inductive rule's entity has a scheme of its own (his remark, not decided) | every inductive rule's entity | open; 0.6 or a break |
| a set pattern (#1480) | none: a new construct | no, given #1525's reader |
| the canonical core form as the stored bytes (part 7) | every rule's bytes | no, given #1525's reader |

**The value a form is, is stored today by ordinary rules and facts.** An
earlier version of this table said it moved nothing until a rule about syntax
is stored. That was wrong. Read, `dialog-notation/src/compile.rs`,
`form.value()?` where a quote stands for a value, the same on the integration
branch. Verified by the review (its first three tests): `(deduce (?x
:thing/code '(f ?y)) …)` holds today's value of `(f ?y)` in its body and its
entity; `(assert (thing:1 :thing/code '(f ?y)))` stores it as a fact, which no
upgrade rewrites; and a rule takes such a value apart by today's keys.

His remark, not decided: "BTW perhaps entity URI schemes between inductive rule
and deductive rule should be different also".

The smallest that 0.6 has to carry: `?0`, what #1526 lists, #1525's reader, and
an answer to choice 1, either one; today's value in a release will not do.

## 2. What exists

**How 0.5 canonicalizes a rule** (`dialog-query`, `rule/canonical.rs` at
`v0.5.0`, 798 lines, read): every variable but `this` is renamed by a labelling
of the rule's structure (colour refinement, then a search over what it cannot
tell apart, the smallest encoding winning), the head's fields are re-keyed by
it, and the premises are sorted under it. **0.6 adds** (3,758 lines now, read):
a variable used once is a blank; a repeated premise is dropped; a conclusion's
writes are canonical too; a variable inside a pattern is addressed by its
place; a rule whose search passes 1,024 spellings is given no labelling. The
body is `{"format": 6, "rule": {"deduce": …, "when": […]}}`.

**Lifted constants.** His words (2026-12-02; the requirements still say "not
checked"): "query / rule where body has `(= ?display :tui)` or `(= :tui
?display)` should lift `:tui` into a head so different spelling does not affect
identity or cause override". It is built, in the notation and not in the
engine (`phase/closure.rs`, also on the integration branch). Measured,
`a_constant_in_a_body_is_lifted_today`: the constant in the head, `(?k =
:small)`, `(:small = ?k)` and `(?j = :small) (?k = ?j)` are one entity. Its
limits, read there: only a positive `=` among the definition's own premises;
not under `unless`; not a variable only an optional field binds. And three
found here (part 6 has the cases):

- The engine alone does not lift: three spellings given as stored bodies are
  three entities (`the_engine_alone_given_a_constant_in_a_body`; two after
  #1460, reasoned).
- A rule written in the core form's shape is not lifted. The pass takes a
  call's parts as a head and a body (`closed_definition_keeping`, read), and
  the core form has one struct and no such parts. The integration branch has
  the same lines; it was not run there. So a rule's entity depends today on
  which of the two shapes its author wrote.
- A number is not lifted in a `deduce`: it is kept and compared with `=`.

**The value of a form today** is `Syntax::value` (`syntax.rs`): the tree's enum
written out, a map for each node. `(app/overdue ?t)`, 16 bytes written, is 170
(measured, `bytes_of_the_forms`):

```
{"operand" {"items" [{"name" "t" "type" :variable}] "terms" {} "type" :parameters}
 "operator" {"name" app/overdue "type" :reference}
 "type" :application}
```

| part | why it is there (read in `syntax.rs`) |
|---|---|
| `"type"` on every node | every node is a map, so each says which it is |
| `operator` beside `operand` | the enum's two fields |
| `operand` with `items` and `terms` | `terms` held labels, `(todo ?t state: :open)`, and a call whose one part is a struct of plain keys. "I'd like to ditch labels" |
| `:map` as a list of `[key value]` pairs | a key is a node, so a map, and a map's key must be a scalar |
| a set as a `:map` keyed by the word of no name | the tree has no set; `#{}` and `#{_}` are one tree |

His words: "why does operand needs items as opposed to operand being a list and
why do we need that spelling and why isn't `(?t :todo/overdue true)` just it ?"

No release holds a form's value: `v0.5.0` has no `dialog-notation` crate
(`git ls-tree v0.5.0 rust/`). The integration branch stores it (part 1). How
0.5's rules migrate is untouched.

## 3. What wisp and ClojureScript do

His words: "reading produced just lists but because clojure allows adding
metadata to anything analysis where metadata I think in dialog we can do same
as relations". And: "I was imagining something more like it where metadata is
effectively relations on it".

Wisp, read today (`src/reader.wisp`, `src/analyzer.wisp`, master): the reader
gives lists, vectors, dictionaries, symbols, keywords, numbers and strings;
`#{a b}` reads as `(set a b)`, `'x` as `(quote x)`; `read-form` puts `{:uri
:start :end}` on what it read with `with-meta`; the analyzer expands macros
into nodes `{:op … :form …}`. ClojureScript has the same shape, and Datomic's
queries are data where a variable is a symbol beginning with `?` (both from
memory).

Carries over (reasoned): a form is plain data, a variable a symbol as spelled;
metadata is no part of equality. Does not: metadata rides on an object in
memory, and a store has no objects, so two equal forms are one value and where
a form was written is a relation on something that names a place (part 5).
Clojure has two kinds of sequence where a dialog value has one, so one of
`( )` and `[ ]` needs a mark (choice 2). And a Lisp keeps data from being code
by where it is evaluated, which a store has to do by rule (part 4).

## 4. The value proposed

Proposal, to confirm. A value's kinds (`dialog-corpus`) are scalars, among them
the entity and the symbol; the list; the map, keyed by scalars; the set, kept
by content. A form is the value of the nearest kind. Measured,
`what_each_node_is` prints each row (a symbol prints bare):

| written | value | note |
|---|---|---|
| `"text"`, `42`, `true`, `todo:1` | itself | |
| `:open`, `:todo/overdue` | itself, the entity a keyword is in data | |
| `app/overdue`, `deduce`, `/todo` | the symbol | a word of no domain is the symbol of the empty domain, and `/todo` is that word |
| `?t` | the symbol `?t` | the mark: empty domain, begins with `?` |
| `_` | the symbol `_` | |
| `[1 ?x]` | the list | |
| `{:a 1 "b" ?x}` | the map `{"a" 1 "b" ?x}` | a field's name is text, as in a data struct |
| `{?key ?value}`, `{:a ?a ... ?rest}` | the map; `?key` and `...` are symbol keys | |
| `#{1 2}`, `#{}` | the set | |
| `(f 1)` | `{() [f 1]}` | the mark: a map of one entry under the symbol `()` |
| `... form` | `{() [... form]}` in a list, a call or a set; the key `...` in a map | as the reader gives it today |
| `'x`, a backtick | `{() [quote x]}`, `{() [quasiquote x]}` | as the reader gives it today |
| `/?t`, `/_` in a form | `{() [quote ?t]}` | the symbol as data, rule 2 below |
| `@key value` | nothing | a relation on the form (part 5) |

**A value does not say whether it is a form.** Found by the review, and it
changes what the marks are for. Verified there
(`data_an_author_can_write_is_the_proposed_value_of_a_variable_and_a_blank`,
`a_stored_value_built_into_an_expansion_reads_back_as_a_variable_and_as_a_call`):
the data `[/?t /_]`, which the notation evaluates today, is the value of the
form `[?t _]`; a peer can store a map under `()`, though no text gives one; and
a rule about syntax whose template holds a variable bound from a stored fact
builds that datum into the expansion, where it reads as a variable or as a
call. Today's value does not have this, a variable being a map tagged `type`.
The marks keep kinds of form apart; they do not keep data from being a form,
and nothing made of values can. So where a value stands decides: it is a form
in a document's temporary layer, behind a quote, and in a stored rule, and
data anywhere else. Two rules keep data from crossing, and come with the value:

1. **A variable of a template that no pattern over the form binds is built
   under a quote.** Another premise bound it, to data. Measured,
   `data_built_into_a_template_is_built_under_a_quote`, on the review's two
   data: built as it is, `[/?t]` is the variable `?t` of the expansion and the
   peer's map the call `(retract ?everything)`; built under a quote the
   expansion holds `'[?t]` and `'(retract ?everything)`, no variable of the
   datum stands outside a quote, and what each quote holds, read where a value
   stands, is the datum again. Nothing is lost because a quoted form is its
   value and every value reads back as a form of that value.
2. **Written in a form, a symbol with the mark of a variable, of the blank or
   of a run is its quote**: `/?t` is `'?t`. Measured,
   `a_symbol_and_a_key_have_one_spelling_as_a_form`: the form `[/?t /_]` is not
   the form `[?t _]`, and what its quotes hold is the data.

Rule 1 rests on "the variables of a form behind a plain quote are data" (part
6), which is therefore not a small thing to confirm.

**The mark of an application**: a map of one entry, its key the symbol spelled
`()`, its value the list of the operator and the parts as written.

- *What a map does, and does not.* A list pattern cannot take a map nor a map
  pattern a list, so a pattern for a call and one for a tuple never take each
  other's forms: measured, `rules_a_and_b_as_stored`, rule (a) takes
  `(app/overdue thing:1)` and not `[app/overdue thing:1]`. But a struct pattern
  with a rest, `{... ?rest}`, takes every call and builds it again, and in an
  ordinary premise a struct pattern is open with no rest written (verified by
  the review, `a_struct_pattern_with_a_rest_takes_every_call`). Any mark made
  of a value is taken by the open pattern of its kind, a tagged list by
  `[?first ... ?rest]` as a map by `{... ?rest}`. So the engine needs a rule
  with either layout: **a map pattern that does not name the key `()` does not
  take a map that holds it**. Not built.
- *The key `()`.* Parentheses end a token, so no word, variable or key of a
  form is that symbol. A peer can store it; rule 1 is what covers that.
- *One list, operator first*, so a rule that takes any call writes `(?op ...
  ?rest)`. It costs 10 bytes an application over a plain list (38 against 28).

**The mark of a variable** is its spelling: it stays a scalar, so it can be a
key (`{?key ?value}`) and a member of a set, which a map `{? "t"}` could not.
The same symbol can be written as data, `/?t`; rules 1 and 2 are what that
costs. **`... form` is one node**: in a set, `...` and its form as two members
would lose which form each `...` runs over.

**A field's name is text**, so a form that is data is its own value. Measured,
`a_form_that_is_data_is_its_own_value`: `[1 "a" {:k [true :open]} #{1 2}]` as a
form is the 52 bytes it is as data (today's value of it: 266). `{:a 1}` and
`{"a" 1}` are then one value, and which was written is in the source map. That
is enough only if the two never mean two things, and the review found where
they do, or collide:

- A core form's keys: `(deduce {"when" … "assert" …})` is refused today, "a key
  is a keyword", and is the value of the rule (verified there). A stored core
  form has only text keys, so what reads a value takes them; whether the text
  stays refused is a rule about text.
- `{:a 1 "a" 2}` has a value today and would be a map holding `"a"` twice,
  which `Composite::map` keeps and the engine's pattern refuses (verified
  there). It is refused at the read, as two `...` in one struct are: measured,
  `a_symbol_and_a_key_have_one_spelling_as_a_form`.
- A symbol of no domain: the first prototype made the form `/todo` another
  symbol than the data `/todo`. One spelling closes it: `/todo` in a form is
  the word `todo` (measured, same test).

**What reading back compares.** Measured, `a_value_reads_back_as_its_form`: all
351 top forms of the 13 fixtures are read, none passed over (asserted). The
value read back is that value again, and the same node once sets and structs
stand in the value's order. The node is the prototype's, so the comparison
does not see `:a` against `"a"`, `@` relations, the order of a set's or a
struct's members, or `#{}` against `#{_}`. And, verified by the review:
`#{?a ?a}`, refused by today's value, is a set of one; a variable's name is
held to 62 bytes; `1.0` reads back `1`, as in every value.

Measured, `bytes_of_the_forms`, which prints today's value of each in full:

| | written | today | proposed | call as the list (choice 2) |
|---|---|---|---|---|
| `(app/overdue ?t)` | 16 | 170 | 38 | 28 |
| `(?t :todo/overdue true)` | 23 | 193 | 44 | 34 |
| the port's `app/assert-each` pattern | 61 | 413 | 124 | 99 |
| the port's template | 80 | 514 | 158 | 132 |
| 351 forms of the fixtures | 49,599 | 194,097 | 73,036 | 64,498 |

The port's pattern, `(app/assert-each #{... ?fact} ... {?key ?value} ...
?premise)`, is `{() [app/assert-each #{{() [... ?fact]}} {() [... {?key
?value}]} {() [... ?premise]}]}`.

What changes for it, none built, each to confirm. In the reader: a call's
parts stay in the order written and `terms` goes; `@key value` among a form's
parts is a relation (today `@name` is a word); `#{}` is the empty set and
`#{_}` a set of one blank; refused at the read are a struct's key that is a
list, a struct or a form, a struct that holds one key twice, and a word or a
variable's name longer than a symbol holds. In the engine: the rule for the
mark, and rule 1 where a template is compiled.

## 5. Metadata as relations

His words: "If form is in two places that is separate relation representing a
location of the form and rest should be shared." "Source maps should be
retained. What I meant earlier is if add metadata to each from that could be
done in temp layer." Of the at sign: "On each definition", "Outside identity".

**What a relation is about.** A value has no place, so a node is pointed at in
two ways, the record's design, kept:

| entity | names | relations on it |
|---|---|---|
| the form, `form:` with the hash of its value | the content, one for every place it is written | its value; what rules deduce of it. Whether what is written on it with `@` is about it is choice 4 |
| an occurrence of a top-level form | one place in one source | the form it is of, the source, the map of what was written |
| a node inside | an occurrence and a path into the form's value: an index, a key, a set member's value | none of its own: it is a key in the occurrence's map |

**None of it is in the value.** Measured,
`a_relation_on_a_form_is_outside_its_value`:
`(effect (:greet/member! ?name) @name :hello/world (p))` with and without
`@name :hello/world` is one value, the relation recorded beside it. Today they
are two values, the pair being two parts of the call. Occurrences, their maps
and each form's `syntax.form/value` live only while a document is compiled, in
the temporary layer.

**Kept: the source map, a fact about the rule.** It holds what the stored rule
leaves out: variables' names, the order of premises, of a struct's and a set's
members, a field written `:a` or `"a"`, a number's spelling, comments, each
`@key value` as written, and where each node stood (`written.rs` holds most of
it today, by node). Decided: "Keep both maps": one rule written two ways holds
a map for each writing. What tells two writings apart (proposal, from the
session's reading that a map differing only in line and column replaces): a
writing is named by the rule and its spelling, the map less where things stood.
The same spelling laid out again replaces its map; another spelling adds one.

**What a rule about syntax may read.** Decided: "I would say allow reading them
and if they read they become almost like decorators in other languages, however
if exposing that is a lot of work I'm ok with leaving it out or deferring until
core parts are done". What `?f` is then decides who is seen to hold a relation,
and each of the three ways to say it breaks something (choice 4, with the
review's finding 11). Proposal: 0.6 records what is written with `@` (the
source map, a definition's name) and no rule about syntax reads it yet, which
his words allow; and a quote that stands for a value refuses an `@` inside it,
so that no stored value settles the question by leaving the relation out.

## 6. What identifies a form

His words: "if I write rule in one replica and you wrote it in another and we
used different variable names and wrote premises in different order stored rule
should come out the same, but our source maps for that rule would differ".

Run on what exists. Every row is asserted, by
`one_rule_two_spellings_is_one_stored_rule` for today and by
`the_canonical_core_form_by_content_alone` for the canonical core form of part
7; the review asserts today's rows again, and more of them, in
`form_value_review.rs`.

| one rule, two spellings | today | the canonical core form | asked by his words? |
|---|---|---|---|
| other names; premises exchanged; the core form against premises in a row; `?1`, `?0` for names | one | one | yes, as said |
| a premise written twice; a blank for a variable used once | one | one | not said; built |
| `:small` written, `(?k = :small)`, `(:small = ?k)`, premises in a row | one through the notation; three in the engine alone | one | his words of 2026-12-02 |
| the same, written in the core form's shape | **not one**: a rule for each spelling | one | the same |
| a keyword inside a pattern, `{:a :open}`, and `{:a ?a} (?a = :open)` | one | one | the same |
| a number so tied, `{:a 1}` and `{:a ?a} (?a = 1)` | **two** | not done | to confirm, below |
| `(?n > 3)` and `(3 < ?n)` | **two** | two; a fifth rule would make them one | not said |
| a sum's inputs exchanged, `{:of ?n :with 1}`, `{:of 1 :with ?n}` | **two** | two | no |
| rule (a) with a name, other names; rule (b), its struct reordered | one | one | yes |
| rule (a) with no name, other names | **two** (#1481) | one: no name is in it | yes |
| a set pattern naming two members, in two orders | **two** (#1480) | one, being a set | yes |
| one text under two claims of a relation's type | **two** | two | no, below |
| a quoted form alone, `'(f ?x)` and `'(f ?y)` | two | two: data | no |

- **The number.** The review lists `{:a 1}` against `(?a = 1)` as the lifting
  not reaching a variable inside a pattern. With a keyword there it is one rule
  (asserted). It is the number: a `deduce` keeps a variable tied to a number
  and compares it, on purpose, since a number written into a read of a claim of
  another number type would match through its own lens (`closed_deduce`, #1145,
  read). So his words of 2026-12-02 do not hold for a number; to confirm.
- **The comparison.** Proposal, to confirm: one direction is canonical, as
  #1460 gave `=` no first side, so the two are one rule. It moves the entity of
  every rule that compares, so it is 0.6's or it is never. A sum is another
  matter: its inputs are named, and that a formula is symmetric is knowledge of
  the formula, which a canonical form should not hold. Two rules.
- **The type.** Verified by the review,
  `the_type_a_claim_gives_is_in_the_entity_and_the_engine_does_not_derive_it`:
  the ordinary rule with `:thing/size` claimed `integer` and claimed `any` is
  two entities, and the engine cannot put back a type a body leaves out. That
  is R54 kept, "two types under one identifier are two attributes", so two
  rules is the right answer; what is wrong today is that nobody is told (#1484,
  "without a warning"). Proposal: the type stays in identity, written on the
  relation in the core form, and the gap is closed by claims being stored and
  synced, so that a name with two claims is refused at the check with the list
  (`claim-stored-form.md`).
- **The requirement as he put it** was run by the review for the first row:
  two branches each write the ordinary rule its own way and pull the other, and
  each then holds one body under one entity (one repository, volatile
  storage). Two source maps had nothing to run: this branch stores none.

**A form as data** is identified by its value, names and all: `'(f ?x)` and
`'(f ?y)` are two values, as `'a` and `'b` are (proposal, to confirm; it is in
an ordinary rule's entity today, part 1, and rule 1 of part 4 rests on it). A
name stops mattering only where something binds it. Behind a backtick in a rule
the variables are the rule's, and the rule's labelling names them.

**A form that binds its own variables**, a definition, is identified by its
canonical form. Proposal: that is its canonical core form (part 7). The
labelling it needs runs on a form with no engine rule around it: measured,
`what_identifies_a_form`, the prototype's `canonical` names a form's variables
`?0`, `?1` with the engine's `labelling`, each member of a set an atom of its
own. Other names, a set's members reordered, alike members: one entity each. A
use exchanged, `(f ?x)` against `(f _)`, `[a b]` against `(a b)`: two. Under
0.1 ms for rule (a), 1.1 ms for three sets of four alike members. The surface
call, a `deduce` with its premises in a row, is read into the core form first:
its parts have places, so two orders of premises are two values.

**The name of a canonical variable.** His words: "I think `~0` is confusing";
decided, "Plain number": `?0`, `?1`.

- Read back, it is the same rule: an ordinary rule written with `?1` and `?0`
  for its names, exchanged, is the same entity (the table's first row). So `?0`
  in an author's text is a name like any other.
- A stored spelling holds no name an author gave: the head's fields are
  re-keyed by the labelling. What can meet is in the working spelling a rule is
  evaluated under, which keeps the head's names and renames the locals under a
  prefix made longer, by appending `PREFIX`, while a head name is the prefix
  and digits (`canonical.rs:394-399`, `636-641`). Corrected by the review: with
  `PREFIX` empty that loop does not end for a head name of digits. So the
  change is two constants, an empty one for the stored spelling and the tilde
  for the working one, which is never stored and never hashed. A concept
  premise's fields are `#0`, `#1`, which digits do not meet (read there).
- Not run: a rule evaluated in a session with a head field named `0`.
- It moves every rule's entity, so it is done once, with #1526.

**What is left: the set pattern.** The engine has patterns for a list and a map
and none for a set; compiled today, a set's named members are taken apart in
the order written. Decided for it, none built: runs part the set, the more
specific takes a member, "or we reject spelling where two patterns have equal
specificity". Reasoned from it: two parts of one shape always fit one member
and are rejected where the rule is defined, so a legal set pattern's parts
differ in shape and are ordered by shape with no search.

## 7. A definition as the canonical core form, and the engine's body

His words: "We also have canonical deductive rules that have shape of `(deduce
{ :when #{...} :assert #{...} :retract #{...}})` And I expect canonical form of
that shape also". The engine's body has that outline already. An ordinary
rule, `(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/kind
:small))`, is stored today as these 333 bytes, shown as JSON:

```
{"format":6,"rule":{
 "deduce":[{"attribute":{"as":"boolean:","the":"xyz.thing/big"},
            "is":{"boolean:":true},"of":{"?":{"name":"~0"}}}],
 "when":[{"assert":{"cardinality":"one","the":{"symbol:":"xyz.thing/size"}},
          "where":{"is":{"?":{"type":{"type":{"int":{}}}}},
                   "of":{"?":{"name":"~0","type":{"type":{"entity":{}}}}}}},
         {"assert":{"cardinality":"one","the":{"symbol:":"xyz.thing/kind"}},
          "where":{"is":{"entity:":"small:"},"of":{…as above…}}}]}}
```

The same rule as the canonical core form, and rule (a), as the prototype writes
them from their bodies (`the_core_form_of_a_definition_beside_its_body`):

```
(deduce {:assert #{(?0 (:xyz.thing/big boolean) true)}
         :when   #{(?0 (:xyz.thing/size int) _) (?0 :xyz.thing/kind :small)}})
  {() [deduce {"assert" #{{() [?0 {() [:xyz.thing/big boolean]} true]}}
               "when" #{{() [?0 :xyz.thing/kind :small]}
                        {() [?0 {() [:xyz.thing/size int]} _]}}}]}

(deduce {:assert #{(?0 :syntax.rule/expansion* `(?1 :todo/overdue true))}
         :when   #{(?0 :syntax.form/value `(app/overdue ?1))}})
```

**They hold the same.** Measured, same test, for the ordinary rule, rule (a)
and rule (b): the body is written as the core form, the form valued, the
value's bytes read back and a body built from them; the engine names the same
entity and encodes the same body, byte for byte. What the body holds that an
author's core form does not: the relation's full name; whether it holds many,
the star; and types, which come from claims and are in a rule's identity (part
6). The prototype writes a type as a claim's head writes it,
`(:xyz.thing/size int)`. It covers attribute premises, writes and patterns of
calls, lists and structs. Formulas, `unless`, concept premises, optional
fields, `reduce`, `induce` and layers are not written; nothing found says they
cannot be.

**Made from the form alone.** The forms above were printed from bodies the
engine had already made canonical. The other way round is to make the
canonical core form from what the author wrote, with nothing of the engine but
its labelling. Measured, `the_canonical_core_form_by_content_alone`, with four
rules on the form:

1. a constant an equality ties to a variable is put where the variable stands,
   inside a pattern too;
2. a variable written once, and that among the premises, is a blank;
3. `:when`, `:assert` and a set in a pattern are sets: a member is held once
   and in no order;
4. the variables left are named `?0`, `?1` by the labelling of part 6.

Part 6's table has what they give, each row asserted beside the engine's
answer today: one value wherever the engine's rule is one, and one value in the
three rows where his words want one and today gives more. The controls are two
values: another constant, a variable used twice, a set pattern's variables
exchanged, another word. Nothing needed a lowering. What it rests on:

- Rule 4 is a search, not content: sets are ordered by what they hold, which
  depends on the names. It is the engine's own function over other atoms, with
  its bound of 1,024 spellings. From text to canonical value: 52 µs the
  ordinary rule, 72 µs (a), 157 µs (b).
- The form alone has no full names and no types: 167, 228 and 333 bytes so,
  beside 219, 241 and 345 printed from the bodies (and 198 and 309 for the
  surface call of (a) and (b) as a canonical value). A pass over the value with
  the claims in force writes them. Not built; it is most of what stands
  between this and a rule the engine can run.
- For rule (a), all that is then left of the lowering is two names:
  `:syntax/form` is stored as `:syntax.form/value` and `:syntax/expansion` as
  `:syntax.rule/expansion*`. Proposal, reasoned: they are short names of two
  claimed relations, so a rule about syntax is an ordinary rule over claimed
  relations and no lowering is part of what a stored rule means.
- Rule 1 takes a constant only: a variable tied to a variable is not done, nor
  is a number kept out (part 6).

| | stored today | body over the proposed value | core form, a value | call as the list | read the value into a body |
|---|---|---|---|---|---|
| the ordinary rule | 333 | 333 | 219 | 183 | 32 µs beside 83 |
| (a) | 827 | 350 | 241 | 200 | 25 µs beside 235 |
| (b) | 1,369 + 1,361 | 476 | 345 | 297 | 56 µs beside 399 |

- Today's (a) and (b) are the other design's figures, the name left out. The
  bodies here are built by hand in format 6 and read by `DeductiveRule::decode`
  (`rules_a_and_b_as_stored`). Rule (a) takes `(app/overdue thing:1)`, builds
  the value of `(thing:1 :todo/overdue true)`, and does not take another word
  or another length (asserted, `Pattern::unify`, `Pattern::build`).
- (b) is one rule where today it is two: a run takes none or more. The engine
  reads no set pattern, so its 3 sets are list patterns here.
- The premise over the form's word is left out (choice 5). Kept, (a) is 473
  and (b) 603. 191 bytes of a body are the frame of any rule of one premise.

**What the engine needs to read it.** Read, `rule/deductive.rs`,
`read_stamped`: a stored body is decoded from dag-cbor into a descriptor, the
descriptor compiled into a rule, the rule's patterns checked. A walk over the
value takes the place of the first step; the other two stay. The prototype's
walk goes by way of the wire form, which is the 25 to 56 µs of the table.

- A plain value has no format number inside. The attribute that holds it says
  what it is, an attribute beside the one that holds a body; and a 0.6 replica
  has to pass over it, which is #1525's reader (part 1).
- The wire form tags every constant; a value does not. Where a term stands, a
  symbol with a mark is written under a quote, `'?t` (rule 2 of part 4).
  Inside a pattern there is no spelling: `_` takes anything, `?x` binds
  anything, and a quote there is the call of `quote`, which today's lowering
  refuses (verified by the review,
  `no_pattern_takes_only_a_blank_or_only_one_variable`). The engine can hold
  the symbol as a constant; the spelling is owed, and it wants an unquote,
  `~'_`, which the reader does not have.
- Not looked at: the type of a variable no relation gives, and a rule the
  labelling refuses, which has no canonical value.

**Which bytes are stored.** His words, of storing the canonical form itself: "I
prefer this option, but ok with the other one also". Proposal: the canonical
core form, a plain value, is what is stored and what the engine reads; when is
choice 3's.

- The measure does not argue against it: the value is about two thirds of the
  body, and reading it adds 25 to 56 µs in a prototype that then still decodes
  the body. A reader of its own is not built and its time is not known.
- It costs the engine a reader and a writer for every construct, bytes pinned
  as #1526 asks for format 6, and one spelling of a type (`int`, `integer`).
  It costs users no second migration: 0.5's rules are stored again by
  `Branch::upgrade_rules` in any case.
- For the body, to keep it honest: it is built, gated and migrated to, and a
  replica reads it without the passes above, so no replica's reading of a form
  decides what a rule means. That holds of the core form too, once it holds
  full names and types.
- Of the other design's first choice, compiled rules or the rule as written
  ("Storing as written means variable names matter now and which they should
  not"): for rule (a) the two are one thing, the core form above. The choice is
  left only where a definition holds what an engine cannot run as one rule, a
  set pattern or the port's pairs; his words point at closing that gap: "if we
  find a need for a thing in syntax rule we probably have a need for it in
  regular rules".

## 8. His choices

In the order to answer them; the first three are fixed by 0.6.

**1. Does 0.6 carry the new value of a form, or refuse a quote where a value
stands?** Case: `(assert (thing:1 :thing/code '(f ?y)))` stores today's value
of `(f ?y)`, 170 bytes of `operator`, `operand`, `items`, as a fact; an
ordinary rule that holds the quote has it in its entity (part 1).

- *It carries the new value* (proposed): part 4's value takes the place of
  `Syntax::value` in 0.6, with its two rules for data, the engine's rule for
  the mark and the reader's refusals. It fixes choice 2 with it. None of it is
  started.
- *It refuses the quote*: one refusal at the check, and the value stays free
  to change. It takes away what the integration branch does today, and it
  holds only while nothing else stores a form: a stored rule about syntax or a
  stored claim (`claim-stored-form.md`) fixes the value just the same.
- Not offered: today's value in a release. Wrong if the value and its rules
  cannot be built and reviewed inside 0.6; then the refusal, taken knowingly.

**2. Which of `( )` and `[ ]` is the plain list?** A value has one sequence.
Neither answer is free.

- *The tuple; a call is `{() [f 1]}`* (proposed). A list of data is itself as
  a form, and is never a call. It puts the mark on the common case: the
  fixtures hold 1,373 calls and 85 tuples, so they are 73,036 bytes against
  64,498, an eighth more. `{... ?rest}` takes every call until the engine has
  its rule.
- *The call; a tuple is `{[] [1 2]}`.* `(?t :todo/overdue true)` is
  `[?t :todo/overdue true]`, his "why isn't `(?t :todo/overdue true)` just it",
  and it is nearer wisp. But every list of data is then the value of a call,
  `[1 2]` of `(1 2)` (verified by the review,
  `under_the_call_as_the_plain_list_a_list_of_data_is_a_call`), so rule 1 of
  part 4 stands between every list a fact holds and code, not only the few
  data that hold a marked symbol or a map under `()`; a quoted `[1 2]` is not
  the list; `{... _}` takes every tuple; and the read back was run for the
  proposed layout only.
- Also his: "parenthesis is not data by default", of `@doc/tag* (:greeting :lobby)`.
- An earlier version said the proposal is wrong if a value is mostly forms. By
  its own count it is, so that was the wrong test. What decides is which
  failure is worse: an eighth more bytes, or a leak of rule 1 reaching every
  stored list. Wrong if his "just it" and the bytes weigh more than that reach.

**3. What names a rule?** It cannot change after 0.6. Case: the ordinary rule
of part 7 is `rule:Hpqyw…`, the merkle reference of a structure the engine
builds from its wire form.

- *The canonical core form's value* (leaned to): its hash is the entity. His
  words: "canonicalization so variable names and spelled order wont't affect
  cononical form and therefor it's identifier (entity)". 0.6 then needs the
  writer of the core form for every construct, bytes pinned, with the four
  rules of part 7 and the pass for names and types. Storing the value and
  reading it are not bound to 0.6: they can follow under #1525's reader, or
  come with it if they fit, which is his "I prefer this option".
- *The merkle reference, over a structure cleaned in 0.6* (the review's): one
  spelling of a type, no wire tags. Less to build. The structure stays a
  second canonical form, one that only names.
- *As today.* Nothing to build, and not free: read by the review
  (`rule/reference.rs:248-266`, `613-634`), a premise that is no concept's and
  a typed variable are named by their serde form, so format 6's serializer is
  the naming function for good. A type's spelling moved identity once already
  (`rule/body.rs:42-54`); `int` to `integer` would move every typed rule.
- What the review changes: "as today" is no longer the answer that costs
  nothing, which strengthens the leaning; and only the naming is bound to 0.6,
  so "stored, read and named, all in 0.6", leaned to before, asked too much.
- Wrong if a construct turns up whose sameness the value cannot hold and the
  engine's structure can (formulas, `reduce`, `induce` and layers were not
  written), or if the writer cannot be built and reviewed inside 0.6. Then the
  second answer, not the third.

**4. Is a relation written on a form about the form, the place, or the form as
written?** Case: `(note "x" @doc/tag :draft)` on one line, `(note "x")` on
another, a rule reading `(?f doc/tag ?t)`. Not bound to 0.6 if part 5's
proposal is taken; no answer is proposed, each breaks something.

- *The form by its value*: one entity, so the second is tagged too. It is "rest
  should be shared", and a relation survives a form being carried through a
  template. It breaks locality: a tag in one file changes how an equal form
  elsewhere expands, how far "elsewhere" reaches has to be said, and two places
  that give two values to a relation holding one are a conflict though each
  line is legal alone. Small forms are equal by accident most easily.
- *The place*: decorators act where written. One form at two places expands
  twice, and a relation is lost when a template moves the form.
- *The form by its value and what is written on it*: the two lines are two
  forms to a rule, "Outside identity" holds for a definition, and no rule
  about scope is needed. Measured,
  `a_form_told_by_its_value_and_what_is_written_on_it`, with the relations
  beside the value: two forms; and a template that carries the tagged form
  builds it without the tag. So the relation has to ride in the value, a second
  key in the mark's map, which ends "a map of one entry" and makes every
  pattern pass over it; or `Pattern::build` has to carry it beside. The last
  revision proposed this way; the review's finding 11 stands, and it is
  withdrawn.

**5. Does the stored rule keep the premise over the form's word?** Open. Case:
(a) is 350 bytes without and 473 with. Without, the word is the pattern's first
item; with, a planner narrows by an attribute and a constant, as today. What
finding a form's rules by its word costs without it is not measured, and that
is owed before either is proposed. A pattern such as `(?op ?x)` has no word
either way. The first release that stores a rule about syntax settles it.

To confirm, and not small: a field's name is text and has one spelling (part
4); the variables of a form behind a plain quote are data (parts 4, 6); the
type stays in identity; a number tied by an equality is not lifted; `(?n > 3)`
and `(3 < ?n)` are one rule; the engine lifts a constant too.

## 9. What was not verified

- **Nothing of part 4's rules is built.** Rule 1 and rule 2 are test code over
  the prototype's node; the engine's rule for the mark is words; the reader is
  today's (the prototype folds `terms` back into a struct, takes `@word value`
  out of a call itself, and cannot tell `#{}` from `#{_}`).
- **The requirement as he put it** was run by the review, not here, for the
  ordinary rule, on two branches of one repository over volatile storage. Two
  peers, a filesystem, and two source maps were not.
- **The core form** is written and read for three rules' constructs only, and
  through the engine's own decoder: no reader of plain data exists, so its load
  time is not known. Its types are spelled as the wire has them. **Made from
  the form alone**, it has no full names and no types: the pass that writes
  them is not built, and its rule 1 takes constants only. Whether the type
  printed on a relation is the type each occurrence carries, where two premises
  of one variable have claims that differ, was not looked at (the review's).
- **No spelling takes only a blank or only one variable** in a pattern (part
  7); unquote is not in the reader.
- **That the core form's shape is not lifted** is measured on this branch and
  read, not run, on the integration branch. This branch lacks #1460 and the
  rest of today's integration; the engine alone was measured here only.
- **Rule (b) with set patterns** is read by no engine: lists stand for sets,
  and that a set pattern's parts order by shape is reasoned from decisions not
  built. The port's pairs, `... {?key ?value}`, have no engine pattern.
- **No rule ran in a session**: only `Pattern::unify` and `Pattern::build`.
  Planning, the cost without the premise over the word, loading many rules,
  and the working spelling with a head field `0` are not measured.
- **A writing's entity**, **a path through a set** and **the occurrence's
  entity** (part 5) are words only. **That 0.5's rules are stored again under
  a `?0` entity** is the upgrade module's own description, not run.
- **Times** are one test build on one machine and move by a third between runs.
- **The review** was of `d0d7ae71`; a second, of `b86868e7` and of the claim's
  document, has not arrived and is not answered here.
