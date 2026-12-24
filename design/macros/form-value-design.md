# The value a form is, and what identifies it

2026-12-24. A design and a measuring prototype; nothing is built into a crate.
It follows from the open first choice of `stored-definitions-design.md`, part 12.

- **Measured**: a test asserts it, and prints the figures. A name in backticks
  such as `bytes_of_the_forms` is a test in
  `rust/dialog-notation/tests/form_value.rs`. Run
  `cargo test -p dialog-notation --test form_value -- --nocapture --test-threads=1`.
- **Verified by the review**: a test of `form_value_review.rs` on
  `review/form-value` asserts it; all 26 pass on this branch. The review is
  `design/macros/reviews/form-value-review.md` there, read at `d0d7ae71` and
  `b86868e7` and `1c17e0aa`. Where this disagrees, parts 6 and 8 say so.
- **Reasoned**: argued here, run by nothing. **Proposal**, **to confirm**: this
  document's, not his.
- **His words**: the maintainer's, quoted from `design/macros/design-clauses.md`
  on `claude/spec-001-inner-forms` (entries of 2026-12-24 unless dated) and
  `design/notation-requirements.md` on `docs/notation-requirements`.

The prototype converts the tree today's reader gives (part 9). This branch is
cut from `design/stored-definitions` and lacks today's integration (#1460).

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
  an entity is adds no migration there. It is a break after.

| change | what it moves | in 0.6? |
|---|---|---|
| a canonical variable is `?0` ("Plain number", decided) | every rule's bytes and entity | yes, with #1526 |
| the value a form is (part 4) | every rule and every fact that holds a quoted form (below) | 0.6 carries the new value (A), or refuses a quote where a value stands (B) |
| a tied constant is lifted by the engine too, and in the core form's shape (parts 2, 7) | the entity of rules written so | yes; #1526 lists the engine's |
| a name leaves identity (#1481) | an effect's bytes and entity | yes; #1526 lists it |
| what names a rule (choice 1) | nothing more under B; every rule's entity under A | 0.6 or a break |
| a claim's type written where a rule holds none today (part 6) | nothing, if identity is what a rule does; every rule with a typed constant, a written record or an enum, if R54 holds there | his reading; 0.6 or a break |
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

The smallest that 0.6 has to carry is answer B of choice 1: `?0`, what #1526
lists, #1525's reader, the vectors and the refusal.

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
  three entities (`the_engine_alone_given_a_constant_in_a_body`).
- A rule written in the core form's shape is not lifted: the pass takes a
  call's parts as a head and a body (`closed_definition_keeping`, read), and
  the core form has one struct. Run by the review on the integration branch
  too. So a rule's entity depends on which of the two shapes its author wrote.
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

No release holds a form's value: `v0.5.0` has no `dialog-notation` crate. The
integration branch stores it (part 1). How 0.5's rules migrate is untouched.

## 3. What wisp and ClojureScript do

His words: "reading produced just lists but because clojure allows adding
metadata to anything analysis where metadata I think in dialog we can do same
as relations". And: "I was imagining something more like it where metadata is
effectively relations on it".

Wisp, read today (`src/reader.wisp`, `src/analyzer.wisp`): the reader gives
lists, vectors, dictionaries, symbols, keywords, numbers and strings; `#{a b}`
reads as `(set a b)`, `'x` as `(quote x)`; `read-form` puts `{:uri :start
:end}` on what it read with `with-meta`; the analyzer expands macros into
nodes `{:op … :form …}`. ClojureScript has the same shape, and Datomic's
queries are data where a variable is a symbol beginning with `?` (from memory).

Carries over (reasoned): a form is plain data, a variable a symbol as spelled;
metadata is no part of equality. Does not: metadata rides on an object in
memory, and a store has none, so where a form was written is a relation on
something that names a place (part 5). Clojure has two kinds of sequence where
a dialog value has one, so one of `( )` and `[ ]` needs a mark (choice 2). And
a Lisp keeps data from being code by where it is evaluated; a store, by rule.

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
changes what the marks are for. Verified there: the data `[/?t /_]`, which the
notation evaluates today, is the value of the form `[?t _]`; a peer can store
a map under `()`, though no text gives one; and a rule about syntax whose
template holds a variable bound from a stored fact builds that datum into the
expansion, where it reads as a variable or as a call. Today's value does not
have this, a variable being a map tagged `type`. The marks keep kinds of form
apart; they do not keep data from being a form, and nothing made of values
can. So where a value stands decides: it is a form in a document's temporary
layer, behind a quote, and in a stored rule, and data anywhere else. Three
rules keep data from crossing, and come with the value. The review found the
fault, then broke the first rule written to close it; that weighs in choice 1:

1. **A variable of a template is built under a quote unless a pattern over
   the form binds it, outside a quote.** Another premise bound it, to data.
   "Over the form" is `syntax.form/value` read from the temporary layer only: a
   fact a peer stores under that relation is data (the review's; not run).
   Measured, `data_built_into_a_template_is_built_under_a_quote`, on the
   review's two data: the expansion holds `'[?t]` and `'(retract
   ?everything)`, no variable of the datum stands outside a quote, and what
   each quote holds, read where a value stands, is the datum again. At a
   struct's key a quote has no spelling, being a map: such a template is
   refused where it is defined (asserted).
2. **Written in a form, a symbol with the mark of a variable, of the blank or
   of a run is its quote**: `/?t` is `'?t`. Measured,
   `a_symbol_and_a_key_have_one_spelling_as_a_form`. It costs "a form that is
   data is its own value" for such a symbol (the review's).
3. **A pattern that does not write `quote` does not take a quote.** The
   review's, verified there
   (`a_rule_that_takes_any_call_takes_a_quote_and_builds_what_it_holds_bare`):
   a quote is a call, so `(?op ?x)` took a first expansion's `'[?t]` apart and
   a template built `[?t]` bare. Measured,
   `a_pattern_that_writes_no_quote_does_not_take_one`: with the rule that
   match is refused; a variable takes the quote whole and builds it whole; a
   pattern that writes `'?x` binds data, which rule 1 builds under a quote
   again. So nothing unquotes, and `quote` is a construct the engine knows.

The rules rest on "the variables of a form behind a plain quote are data" (part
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
- *One list, operator first*: a rule that takes any call writes `(?op ...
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
  form has only text keys; whether the text stays refused is a rule about text.
- `{:a 1 "a" 2}` has a value today and would be a map holding `"a"` twice,
  which the engine's pattern refuses (verified there). It is refused at the
  read, as two `...` in one struct are, and `/todo` in a form is the word
  `todo`, one spelling: measured,
  `a_symbol_and_a_key_have_one_spelling_as_a_form`.

**What reading back compares.** Measured, `a_value_reads_back_as_its_form`: all
351 top forms of the 13 fixtures are read, none passed over (asserted). The
value read back is that value again, and the same node once sets and structs
stand in the value's order. The node is the prototype's, so the comparison
does not see `:a` against `"a"`, `@` relations, the order of a set's or a
struct's members, or `#{}` against `#{_}`. Verified by the review: `#{?a ?a}`
is a set of one; a variable's name is held to 62 bytes; `1.0` reads back `1`.

Measured, `bytes_of_the_forms`, which prints today's value of each in full:

| | written | today | proposed | call as the list (choice 2) |
|---|---|---|---|---|
| `(app/overdue ?t)` | 16 | 170 | 38 | 28 |
| `(?t :todo/overdue true)` | 23 | 193 | 44 | 34 |
| the port's `app/assert-each` pattern | 61 | 413 | 124 | 99 |
| the port's template | 80 | 514 | 158 | 132 |
| 351 forms of the fixtures | 49,599 | 194,097 | 73,036 | 64,498 |

What changes for it, none built, each to confirm. In the reader: a call's
parts stay in the order written and `terms` goes; `@key value` among a form's
parts is a relation (today `@name` is a word); `#{}` is the empty set and
`#{_}` a set of one blank; refused at the read are a struct's key that is a
list, a struct or a form, a struct that holds one key twice, and a word or a
variable's name longer than a symbol holds. In the engine: the rule for the
mark, rule 3 for a quote, and rule 1 where a template is compiled.

## 5. Metadata as relations

His words: "If form is in two places that is separate relation representing a
location of the form and rest should be shared." "Source maps should be
retained. What I meant earlier is if add metadata to each from that could be
done in temp layer." Of the at sign: "On each definition", "Outside identity".

**What a relation is about.** A value has no place, so a node is pointed at in
two ways, the record's design, kept:

| entity | names | relations on it |
|---|---|---|
| the form, `form:` with the hash of its value | the content, one for every place it is written | its value; what rules deduce of it. Whether what is written on it with `@` is about it is choice 3 |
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
and each of the three ways to say it breaks something (choice 3, with the
review's finding 11). Proposal: 0.6 records what is written with `@` (the
source map, a definition's name) and no rule about syntax reads it yet, which
his words allow; and no stored value settles it by leaving the relation out.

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
- **The type.** Verified by the review: the ordinary rule with `:thing/size`
  claimed `integer` and claimed `any` is two entities; and a rule holds nothing
  of a claim at a constant's place, of a record it writes, of members it does
  not read or of an enum's cases, so there one text under two claims is one
  rule. R54: "two types under one identifier are two attributes". Two
  readings, his to choose. (i) R54 holds everywhere in a stored rule: the type
  is written at those places too, which moves every such rule's entity, 0.6 or
  a break (the review's). (ii) A rule's identity is what it does: a type is in
  it where it changes what the rule takes, at a variable or a blank, and R54
  is the check's. Then today is right and nothing moves. Proposal (ii),
  reasoned: no running rule reads a claim, so rules that differ only there
  take and write the same facts, as rules that differ only in a name do,
  which he put "Outside identity". Not checked for every type. Either way the
  fault is that nobody is told (#1484): `claim-stored-form.md` closes that.
- **The requirement as he put it** was run by the review for the first row:
  two branches each write the ordinary rule its own way and pull the other, and
  each then holds one body under one entity (one repository, volatile
  storage). Two source maps had nothing to run: this branch stores none.

**A form as data** is identified by its value, names and all: `'(f ?x)` and
`'(f ?y)` are two values, as `'a` and `'b` are (proposal, to confirm; it is in
an ordinary rule's entity today, part 1, and rule 1 of part 4 rests on it). A
name stops mattering only where something binds it. Behind a backtick in a rule
the variables are the rule's, and the rule's labelling names them.

**A form that binds its own variables**, a definition, is named as a rule is
(choice 1); its canonical form, to show and later to store, is its canonical
core form (part 7). The labelling runs on a form with no engine rule around
it. Measured, `what_identifies_a_form`: other names, a set's members
reordered, alike members are one entity each; a use exchanged, `(f ?x)`
against `(f _)`, `[a b]` against `(a b)`, two. Under 0.1 ms for rule (a), 1.1
ms for three sets of four alike members.

**The name of a canonical variable.** His words: "I think `~0` is confusing";
decided, "Plain number": `?0`, `?1`.

- Read back, it is the same rule: an ordinary rule written with `?1` and `?0`
  for its names, exchanged, is the same entity (the table's first row). So `?0`
  in an author's text is a name like any other.
- A stored spelling holds no name an author gave: the head's fields are
  re-keyed by the labelling. What can meet is in the working spelling a rule is
  evaluated under, which keeps the head's names and renames the locals under a
  prefix made longer while a head name is the prefix and digits
  (`canonical.rs:394-399`, `636-641`). Corrected by the review: with `PREFIX`
  empty that loop does not end for a head name of digits. So the change is two
  constants, an empty one for the stored spelling and the tilde for the
  working one, which is never stored and never hashed.
- Not run: a rule evaluated in a session with a head field named `0`. It moves
  every rule's entity, so it is done once, with #1526.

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
answer today: one value in the three rows where his words want one and today
gives more. It is not one value wherever the engine's rule is one. Verified by
the review,
`the_four_rules_on_the_form_give_two_values_where_the_engine_names_one_rule`:
several pairs in one premise against a premise each; the premises under one
`unless` exchanged; a struct pattern with and without `... _`. Each wants a
rule more that reads what the form means, so "nothing needed a lowering", said
here before, is withdrawn.

- Rule 4 is a search, not content: it is the engine's own function over other
  atoms, with its bound of 1,024 spellings. From text to canonical value: 52
  µs the ordinary rule, 72 µs (a), 157 µs (b).
- The form alone has no full names and no types: 167, 228 and 333 bytes so,
  beside 219, 241 and 345 printed from the bodies. Until a pass with the
  claims in force writes them, the value is one under two replicas' claims and
  names nothing (the review's). Not built.
- For rule (a), two names are also left of the lowering, `:syntax/form` stored
  as `:syntax.form/value` and `:syntax/expansion` as `:syntax.rule/expansion*`.
  Proposal, reasoned: they are short names of two claimed relations.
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
  the value of `(thing:1 :todo/overdue true)`, and takes no other word or
  length (asserted). (b) is one rule where today it is two, its 3 sets list
  patterns here.
- The premise over the form's word is left out (choice 4). Kept, (a) is 473
  and (b) 603.

**What the engine needs to read it.** Read, `rule/deductive.rs`,
`read_stamped`: a stored body is decoded into a descriptor, the descriptor
compiled into a rule, the rule's patterns checked. A walk over the value takes
the place of the first step. The prototype's walk goes by way of the wire
form, which is the 25 to 56 µs of the table.

- A plain value has no format number inside: the attribute that holds it says
  what it is, and a 0.6 replica has to pass over it (#1525's reader, part 1).
- Inside a pattern there is no spelling for a symbol with a mark, as there is
  `'?t` where a term stands (rule 2 of part 4): `_` takes anything, `?x` binds
  anything, and a quote there is the call of `quote`, which today's lowering
  refuses (verified by the review,
  `no_pattern_takes_only_a_blank_or_only_one_variable`). The spelling is owed,
  and it wants an unquote, `~'_`, which the reader does not have.

**Which bytes are stored.** His words, of storing the canonical form itself: "I
prefer this option, but ok with the other one also". Proposal: the canonical
core form, a plain value, is stored and read by the engine a construct at a
time, after 0.6, as choice 1 has it under B. The measure does not argue
against it: the value is about two thirds of the body. For the body, to keep
it honest: it is built, gated and migrated to, and a replica reads it without
the passes above. Of the other design's first choice, compiled rules or the
rule as written: for rule (a) the two are one thing, the core form above. The
choice is left only where a definition holds what an engine cannot run as one
rule, a set pattern or the port's pairs; his words point at closing that gap:
"if we find a need for a thing in syntax rule we probably have a need for it
in regular rules".

## 8. His choices

**1. What 0.6 fixes: one choice, of two answers.** What names a rule and what
a form's value is are not two choices. Verified by the review,
`the_canonical_core_form_under_the_two_layouts_of_a_call_is_two_values`: named
by its core form's value, a rule has the mark, the text keys and every
spelling of part 4 in its entity. Case: `(assert (thing:1 :thing/code '(f
?y)))` stores today's value of `(f ?y)` as a fact, and no upgrade rewrites a
fact, so today's value in a release is offered under neither.

**A. The value is 0.6's, and its hash names a rule.**

- 0.6 builds: part 4's value in place of `Syntax::value`, its three rules,
  the engine's rule for the mark, `quote` as a construct the engine knows and
  the reader's refusals. And a writer that prints the engine's canonical rule,
  not part 7's four rules over text, for 7 kinds of premise, 8 constraints,
  each formula, 3 patterns, `unless`, `reduce`, `induce`, triggers, layers,
  picks, optional reads and rules built through the Rust API (counted by the
  review), its bytes pinned, with a spelling for each. None exists for a
  constant symbol `_` or `?x` inside a pattern, a formula, a layer, a type no
  relation gives. Only a reader proves two rules never print one value. None
  of it is started.
- Fixed for good: the mark, the plain list (choice 2, needed at once), text
  keys and every spelling, in every rule's entity and every stored quote.
- Later with no break: storing the core form, and the engine reading it. His
  words for A: "canonicalization so variable names and spelled order wont't
  affect cononical form and therefor it's identifier (entity)".

**B. 0.6 refuses a form's value, and a rule is named as the engine names it**
(proposed).

- 0.6 builds: `?0`, two constants (part 6), with what #1526 lists; #1525's
  reader; the refusal, at the check, of a quote where a value stands; and a
  literal vector of the reference for every construct above (18 literal
  entities are in `reference.rs` today, more in the repository's tests; by a
  search). The vectors matter because an attribute premise, a formula, a
  constraint, a resolver, a typed variable, a pick and a reduction are named
  through `Serialize` (`wire_reference`, read): a field renamed moves entities.
- What the refusal takes: nothing from the fixtures (measured,
  `no_fixture_holds_a_quote`: 351 forms, none), and what the integration
  branch does today. Three public surfaces still hand today's value to an
  embedder, who can store it (read by the review: the `tree` cell of
  `syntax/read`, `Syntax::entity`, `Syntax::encode`). Proposal: they stay, and
  their documentation and the changelog say the value is not stable; dialog
  stores nothing made of it. Kept by an embedder, an old value is a map of
  text keys under part 4, data and never a call (reasoned).
- Fixed for good: the structure the reference is taken over, as format 6 has
  it, with `?0`. Not the code that makes it, where I part from the review:
  `term_reference` builds an untyped variable's reference by hand, "as the
  wire form's would be" (`reference.rs:613-624`, read), so the serializer is
  replaced construct by construct later, against the vectors, no entity
  moved. A tidier structure (a type as one word where it is a map of maps)
  only shortens the account of the function for a second implementation: 0.6
  or never, if he wants it.
- Later with no break: part 4's value and its rules, and with it choices 2, 3
  and 4; a quote where a value stands; stored rules about syntax; the set
  pattern; and the canonical core form printed from a rule, stored as one
  more body and read back, a construct at a time. That last needs the entity
  to stay that of the decoded rule (verified by the review, five bodies) and
  for each construct a test that print and read keep the reference, as
  measured for attribute premises, writes and the three patterns (part 7).
  His "I prefer this option", of storing the canonical form, is kept so.
- Given up for good: whoever holds a core form's value cannot name the rule
  by hashing it; he needs the engine's function. Names and order still do not
  reach the entity. To confirm that his "therefor" asks no more.

Why B, from this document's own record: every part of A is unbuilt; I cannot
show the writer smaller than the count; and the review found data read as
code, then broke the rule written to close it, so the value is not yet a thing
to fix for good. B leaves all of A open to a later release but naming by the
hash. Wrong if that is what he asked for: then A, or every entity moves later.

**2. Which of `( )` and `[ ]` is the plain list?** A needs it at once; under B
it waits for the value. A value has one sequence, and neither answer is free.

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
- What decides is which failure is worse: an eighth more bytes, or a leak of
  rule 1 reaching every stored list. Wrong if his "just it" and the bytes
  weigh more than that reach.

**3. Is a relation written on a form about the form, the place, or the form as
written?** Case: `(note "x" @doc/tag :draft)` on one line, `(note "x")` on
another, a rule reading `(?f doc/tag ?t)`. Not bound to 0.6 under B, nor
under A if part 5's proposal is taken; no answer is proposed.

- *The form by its value*: one entity, so the second is tagged too. It is "rest
  should be shared", and a relation survives a form being carried through a
  template. It breaks locality: a tag in one file changes how an equal form
  elsewhere expands, how far "elsewhere" reaches has to be said, and two places
  that give two values to a relation holding one are a conflict though each
  line is legal alone. Small forms are equal by accident most easily.
- *The place*: decorators act where written. One form at two places expands
  twice, and a relation is lost when a template moves the form.
- *The form by its value and what is written on it*: the two lines are two
  forms to a rule, and no rule about scope is needed. Measured,
  `a_form_told_by_its_value_and_what_is_written_on_it`: a template that
  carries the tagged form builds it without the tag, so the relation has to
  ride in the value, which ends "a map of one entry", or `Pattern::build` has
  to carry it. Proposed before; the review's finding 11 stands; withdrawn.

**4. Does the stored rule keep the premise over the form's word?** Open. Case:
(a) is 350 bytes without and 473 with. Without, the word is the pattern's first
item; with, a planner narrows by an attribute and a constant, as today. What
finding a form's rules by its word costs without it is not measured, and is
owed before either is proposed. A pattern such as `(?op ?x)` has no word
either way. The first release that stores a rule about syntax settles it.

To confirm for 0.6 under B: the reading of R54 in a stored rule (part 6); a
number tied by an equality is not lifted; `(?n > 3)` and `(3 < ?n)` are one
rule; the engine lifts a constant too; an inductive rule's scheme (part 1).
With the value, later: a field's name is text and has one spelling; the
variables of a form behind a plain quote are data.

## 9. What was not verified

- **Nothing of part 4's rules is built.** Its three rules are test code over
  the prototype's node; rule 3 is checked for patterns with no run before the
  part in question; that `syntax.form/value` is read from the temporary layer
  only was not run; the engine's rule for the mark is words; the reader is
  today's (the prototype folds `terms` back into a struct, takes `@word value`
  out of a call itself, and cannot tell `#{}` from `#{_}`).
- **The requirement as he put it** was run by the review, not here, for the
  ordinary rule, on two branches of one repository over volatile storage.
- **The core form** is written and read for three rules' constructs only, and
  through the engine's own decoder: no reader of plain data exists. **Made
  from the form alone**, it has no full names and no types, and its rule 1
  takes constants only. Whether the type printed on a relation is the type
  each occurrence carries, where two premises of one variable have claims
  that differ, was not looked at (the review's).
- **Under B**: the literal entities in today's tests were counted by a search,
  not matched to constructs. That the serializer can be replaced with no
  entity moved is reasoned from one case. That a type changes what a rule does
  only at a variable or a blank is reasoned, not checked for every type.
- **No spelling takes only a blank or only one variable** in a pattern (part
  7); unquote is not in the reader. **That the core form's shape is not
  lifted** is measured here and run by the review on the integration branch.
- **Rule (b) with set patterns** is read by no engine: lists stand for sets,
  and that a set pattern's parts order by shape is reasoned from decisions not
  built. The port's pairs, `... {?key ?value}`, have no engine pattern.
- **No rule ran in a session**: only `Pattern::unify` and `Pattern::build`.
  Planning, the cost without the premise over the word, loading many rules,
  and the working spelling with a head field `0` are not measured. **A
  writing's entity**, **a path through a set** and **the occurrence's entity**
  (part 5) are words only. **That 0.5's rules are stored again under a `?0`
  entity** is the upgrade module's own description, not run.
- **Times** are one test build on one machine and move by a third between
  runs. **The review** read `d0d7ae71`, `b86868e7` and `1c17e0aa`; this
  answers all three.
