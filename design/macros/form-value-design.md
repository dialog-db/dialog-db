# The value a form is, and what identifies it

2026-12-24. A design and a measuring prototype; nothing is built into a crate.
It follows from the open first choice of `stored-definitions-design.md`, part 12.

- **Measured**: a test prints or asserts it. A name in backticks such as
  `bytes_of_the_forms` is a test in `rust/dialog-notation/tests/form_value.rs`.
  Run `cargo test -p dialog-notation --test form_value -- --nocapture --test-threads=1`.
- **Reasoned**: argued here, run by nothing. **Proposal**, **to confirm**: this
  document's, not his.
- **His words**: the maintainer's, quoted from `design/macros/design-clauses.md`
  on `claude/spec-001-inner-forms` (entries of 2026-12-24 unless dated) and
  `design/notation-requirements.md` on `docs/notation-requirements`.

The prototype converts the tree today's reader gives; part 9 says what that
loses. This branch is cut from `design/stored-definitions` and does not have
what merged into `feat/notation-integration` today (#1460 among it).

## 1. What 0.6 has to carry

0.6 is the one break. A rule's entity is the merkle reference of its canonical
spelling as a structure, not the hash of its stored bytes
(`dialog-query`, `rule/reference.rs`, read). Measured,
`the_core_form_of_a_definition_beside_its_body`: a body built again from
another encoding of the same rule is the same entity. So a change that moves an
entity has to be in 0.6, and a change of the stored bytes alone can come later
as a format beside format 6 (#1525 already asks that two bodies of one rule in
two formats read as one). And since `?0`, decided, moves every rule's entity in
0.6, a second change of what an entity is costs a replica nothing more there,
and a break in any release after.

| change | an ordinary rule's bytes | its entity | in 0.6? |
|---|---|---|---|
| a canonical variable is `?0` ("Plain number", decided) | every rule | every rule | yes, with #1526 |
| a constant tied by an equality is lifted by the engine too, and where the rule is written in the core form's shape (parts 2, 7) | rules written so | the same | yes, it moves entities; #1526 lists the engine's |
| a name leaves identity (#1481): a rule about syntax, an effect | an effect's | an effect's | yes; #1526 lists it |
| the value a form is (part 4) | none: only a rule that holds a form in a pattern | none | fixed by the first release that stores a rule about syntax, or a claim (`claim-stored-form.md`) |
| a set pattern (#1480, part 6) | none: a new construct | none | no, if a later format may hold it |
| the canonical core form as the stored bytes (part 7) | every rule | none | no |
| the hash of the core form's value as the entity (choice 3) | none more | every rule, in the one move | 0.6 or a break |

Under each answer of choice 3, for an ordinary rule:

- *The canonical core form is the rule in 0.6*, stored, read and hashed. Its
  bytes and its entity change once. 0.6 carries `?0`, the four rules of part 7
  on the value, the pass that writes full names and types into it, a reader
  and a writer for every construct, and `Branch::upgrade_rules` writing the
  value.
- *The entity stays the engine's*. Its entity changes once, for `?0`, and its
  bytes by that name only. 0.6 carries `?0`, the lifting and #1481, all on
  #1526's list. The core form can become the stored bytes in any later
  release, with no break.

The smallest that 0.6 has to carry is the second.

## 2. What exists

**How 0.5 canonicalizes a rule** (`dialog-query`, `rule/canonical.rs` at
`v0.5.0`, 798 lines, read): every variable but `this` is renamed by a labelling
that depends only on the rule's structure (colour refinement, then each of the
variables it cannot tell apart tried first, the smallest encoding winning), the
head's fields are re-keyed by it, and the premises are sorted under it.

**What 0.6 adds** (same file now, 3,758 lines, read): a variable used once is a
blank; a repeated premise is dropped; a conclusion's writes are canonical too;
a variable inside a pattern is addressed by its place; a rule whose search
passes 1,024 spellings is given no labelling. The body is
`{"format": 6, "rule": {"deduce": …, "when": […]}}`.

**Lifted constants.** His words (2026-12-02; the requirements still say "not
checked"): "query / rule where body has `(= ?display :tui)` or `(= :tui
?display)` should lift `:tui` into a head so different spelling does not affect
identity or cause override". It is built, in the notation and not in the
engine: `phase/closure.rs` of `dialog-notation`, also on the integration
branch. Measured, `a_constant_in_a_body_is_lifted_today`: the constant in the
head, `(?k = :small)`, `(:small = ?k)` and `(?j = :small) (?k = ?j)` are one
entity; another constant is another. Its limits, read there: only a positive
`=` among the definition's own premises; not under `unless`; not a variable
only an optional field binds. The engine alone does not lift: measured,
`the_engine_alone_given_a_constant_in_a_body`, the spellings given as stored
bodies are three entities on this branch (two after #1460, reasoned).

Two more limits, found here. **A rule written in the core form's shape is not
lifted.** Measured, `the_canonical_core_form_by_content_alone`: `(deduce
{:assert #{…} :when #{… (?k = :small)}})` is another entity than the same rule
with `:small` in place, and `(:small = ?k)` a third; with its premises in a row
the same rule is lifted. Read: the pass takes a call's parts as a head and a
body (`closed_definition_keeping`), and the core form has one struct and no
such parts. The integration branch has the same lines; it was not run there. So
a rule's entity depends today on which of the two shapes its author wrote. And
**a number is not lifted in a `deduce`**: it is kept and compared with `=`
(`closed_deduce`, #1145, read, not run).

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
(`git ls-tree v0.5.0 rust/`). How 0.5's rules migrate is untouched.

## 3. What wisp and ClojureScript do

His words: "reading produced just lists but because clojure allows adding
metadata to anything analysis where metadata I think in dialog we can do same
as relations". And: "wisp I pointed you at and clojurescript both had better
way of representing syntax tree than your example. I was imagining something
more like it where metadata is effectively relations on it".

Wisp, read today (`src/reader.wisp`, `src/analyzer.wisp`, master): the reader
gives a list, a vector, a dictionary, symbols, keywords, numbers, strings;
`#{a b}` reads as the list `(set a b)`, `'x` as `(quote x)`. `read-form` puts
`{:uri :start :end}` on what it read with `with-meta`, on all but booleans, nil
and keywords. The analyzer expands macros and makes nodes `{:op … :form …}`,
copying `:start` and `:end` from `(meta form)`. ClojureScript has the same
shape, and Datomic's queries are plain data where a variable is a symbol
beginning with `?`, a blank `_`, a run `...` (both from memory).

Carries over (reasoned): a form is plain data, a variable a symbol as spelled;
metadata is no part of equality, so a relation on a form is no part of what
identifies it; what the analyzer makes is derived and thrown away.

Does not (reasoned): metadata rides on an object in memory, and two equal lists
read at two places are two objects. A store has no objects; two equal forms are
one value, so where a form was written is a relation on something that names a
place (part 5). And Clojure has two kinds of sequence where a dialog value has
one, so one of `( )` and `[ ]` needs a mark (choice 1).

## 4. The value proposed

Proposal, to confirm. A value's kinds (`dialog-corpus`) are scalars, among them
the entity and the symbol; the list; the map, keyed by scalars; the set, kept
by content. A form is the value of the nearest kind. Measured,
`what_each_node_is` prints each row (a symbol prints bare):

| written | value | note |
|---|---|---|
| `"text"`, `42`, `true`, `todo:1` | itself | |
| `:open`, `:todo/overdue` | itself, the entity a keyword is in data | |
| `app/overdue`, `deduce` | the symbol | a word of no domain is the symbol of the empty domain |
| `?t` | the symbol `?t` | the mark: empty domain, begins with `?` |
| `_` | the symbol `_` | |
| `[1 ?x]` | the list | |
| `{:a 1 "b" ?x}` | the map `{"a" 1 "b" ?x}` | a field's name is text, as in a data struct |
| `{?key ?value}`, `{:a ?a ... ?rest}` | the map; `?key` and `...` are symbol keys | |
| `#{1 2}`, `#{}` | the set | |
| `(f 1)` | `{() [f 1]}` | the mark: a map of one entry under the symbol `()` |
| `... form` | `{() [... form]}` in a list, a call or a set; the key `...` in a map | as the reader gives it today |
| `'x`, a backtick | `{() [quote x]}`, `{() [quasiquote x]}` | as the reader gives it today |
| `@key value` | nothing | a relation on the form (part 5) |

**The mark of an application**: a map of one entry, its key the symbol spelled
`()`, its value the list of the operator and the parts as written. Why
(reasoned):

- *A map, not a list that begins with a tag.* A list pattern cannot take a map
  nor a map pattern a list, so a pattern for a call and one for a tuple never
  take each other's forms. Measured, `rules_a_and_b_as_stored`: rule (a) takes
  `(app/overdue thing:1)` and not `[app/overdue thing:1]`. A tagged list
  `[() f 1]` would be taken by `[?first ... ?rest]`.
- *The key `()`.* Parentheses end a token, so no word, variable or key an
  author writes is that symbol. A reserved word could be written.
- *One list, operator first.* There is no operand to have items. A rule that
  takes any call writes `(?op ... ?rest)`.
- It costs 10 bytes an application over a plain list (38 against 28).

**The mark of a variable** is its spelling. Why (reasoned): it stays a scalar,
so it can be a key (`{?key ?value}`) and a member of a set; the reader never
reads `?t` as a word; it is Datomic's. A map `{? "t"}` could not be a key, and
a text `"?t"` is a text an author can write. The blank likewise.

**`... form` is one node** (reasoned): in a set, `...` and its form as two
members would lose which form each `...` runs over, and two `...` would be one.

**A field's name is text**, so a form that is data is its own value. Measured,
`a_form_that_is_data_is_its_own_value`: `[1 "a" {:k [true :open]} #{1 2}]` as a
form is the 52 bytes it is as data; today's value of it is 266 bytes and
another value. The cost: `{:a 1}` and `{"a" 1}` are one value; which was
written is in the source map.

**It reads back.** Measured, `a_value_reads_back_as_its_form`: each of the 351
forms of the 13 fixtures is read back from its value. A map of one entry under
`()` always reads as a call; no text of the notation gives that map as data, a
data struct's keys being text (reasoned).

Measured, `bytes_of_the_forms`, which prints today's value of each in full:

| | written | today | proposed | call as the list (choice 1) |
|---|---|---|---|---|
| `(app/overdue ?t)` | 16 | 170 | 38 | 28 |
| `(?t :todo/overdue true)` | 23 | 193 | 44 | 34 |
| the port's `app/assert-each` pattern | 61 | 413 | 124 | 99 |
| the port's template | 80 | 514 | 158 | 132 |
| 351 forms of the fixtures | 49,599 | 194,097 | 73,036 | 64,498 |

```
(app/overdue ?t)
  {() [app/overdue ?t]}
(?t :todo/overdue true)
  {() [?t :todo/overdue true]}
(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)
  {() [app/assert-each #{{() [... ?fact]}} {() [... {?key ?value}]}
       {() [... ?premise]}]}
(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}})
  {() [app/do {"effect" #{{() [... {() [assert ?fact]}]}}
               "when" #{{() [... ?premise]}} ... {?key ?value}}]}
```

What the reader changes for it, none built, each to confirm: a call's parts
stay in the order written and `terms` goes; `@key value` among a form's parts
is a relation (today `@name` is a word); `#{}` is the empty set and `#{_}` a set
of one blank; a struct's key that is a list, a struct or a form (`{[1 2] 3}`)
has no value and is refused at the read (no fixture has one); a word longer
than a symbol holds (64 bytes, `dialog-corpus`) is refused or the limit goes.

## 5. Metadata as relations

His words: "If form is in two places that is separate relation representing a
location of the form and rest should be shared." "Source maps should be
retained. What I meant earlier is if add metadata to each from that could be
done in temp layer." Of the at sign: "On each definition", "Outside identity".
Of a rule reading one: "they become almost like decorators in other languages".

**What a relation is about.** A value has no place, so a node is pointed at in
two ways. The form by content and the occurrence are the record's design, kept;
what goes on which is the proposal:

| entity | names | relations on it |
|---|---|---|
| the form, `form:` with the hash of its value | the content, one for every place it is written | its value; what is written on it with `@key value`; what rules deduce of it |
| an occurrence of a top-level form | one place in one source | the form it is of, the source, the map of what was written |
| a node inside | an occurrence and a path into the form's value | none of its own: it is a key in the occurrence's map |

A path is steps: an index in a list or a call, a key in a map, and for a set's
member, which has neither, the member's value (reasoned, not prototyped).

**None of it enters identity.** Measured,
`a_relation_on_a_form_is_outside_its_value`:
`(effect (:greet/member! ?name) @name :hello/world (p))` with and without
`@name :hello/world` is one value, the relation recorded beside it. Today they
are two values, the pair being two parts of the call.

**Only while a document is compiled**, in the temporary layer: the occurrences,
their maps, each form's `syntax.form/value`; and, deduced and never asserted,
expansions, diagnostics and what a rule reads of a form.

**Kept: the source map, a fact about the rule.** It holds what the stored rule
leaves out: variables' names, the order of premises, of a struct's and a set's
members, a field written `:a` or `"a"`, a number's spelling, comments, each
`@key value` as written, and where each node stood (`written.rs` holds most of
it today, by node). Decided: "Keep both maps": one rule written two ways holds
a map for each writing. What tells two writings apart (proposal, from the
session's reading that a map differing only in line and column replaces): a
writing is named by the rule and its spelling, the map less where things stood.
The same spelling laid out again replaces its map; another spelling adds one.

**What a rule about syntax may read**: a form's value and a relation written on
the form, `(?f dialog.meta/name ?n)`. Proposal: not where it was written. What
`?f` is decides who else is seen to hold that relation (choice 2): if `?f` is
the form by its value alone, a relation written at one place is read at every
place an equal form stands.

## 6. What identifies a form

His words: "if I write rule in one replica and you wrote it in another and we
used different variable names and wrote premises in different order stored rule
should come out the same, but our source maps for that rule would differ".

Run on what exists (measured, `one_rule_two_spellings_is_one_stored_rule`), and
what this document makes of each:

| one rule, two spellings | today | proposed |
|---|---|---|
| an ordinary rule: other names and premises exchanged; the core form against premises in a row; `?1`, `?0` for names | one | one |
| an ordinary rule: `:small` written, `(?k = :small)`, `(:small = ?k)` | one through the notation; not in the engine alone | the engine lifts too, to confirm |
| rule (a) with a name, other names | one | one |
| rule (a) with no name, other names | **two** (#1481) | one: no name is in the body (measured, `rules_a_and_b_as_stored`) |
| rule (b) with a name, other names, its struct reordered | one | one (measured, same test) |
| a set pattern naming two members, in two orders | **two** (#1480) | one, reasoned below, not run |
| a quoted form alone, `(f ?x)` and `(f ?y)` | **two** | below |

**A form as data** is identified by its value, names and all: `'(f ?x)` and
`'(f ?y)` are two values, as `'a` and `'b` are (proposal, to confirm). A name
stops mattering only where something binds it, and nothing binds the variables
of a form alone. Behind a backtick in a rule the variables are the rule's, and
the rule's labelling names them.

**A form that binds its own variables**, a definition, is identified by its
canonical form, and the engine's labelling already gives it wherever a
pattern's variables are the rule's (the table above). The same labelling runs
on a form with no engine rule around it: measured, `what_identifies_a_form`,
the prototype's `canonical` names a form's variables `?0`, `?1` with the
engine's `labelling`, each member of a set an atom of its own. Other names,
names exchanged, a set's members reordered, alike members of a set: one entity
each. A use exchanged, `(f ?x)` against `(f _)`, `[a b]` against `(a b)`: two.
Under 0.1 ms for rule (a), 1.1 ms for three sets of four alike members.

Proposal: the canonical form of a definition is its canonical core form, which
part 7 makes with this labelling. The canonical form of the surface call, a
`deduce` with its premises in a row, is the lesser thing: a call's parts have
places, so two orders of premises are two values (measured, same test, parts
exchanged). The surface call is read into the core form first.

**The name of a canonical variable.** His words: "I think `~0` is confusing";
decided, "Plain number": `?0`, `?1`. Part 7 shows rule (a) with it.

- Read back, it is the same rule: an ordinary rule written with `?1` and `?0`
  for its names, exchanged, is the same entity (measured, the table's first
  row). So `?0` in an author's text is a name like any other.
- A stored spelling holds no name an author gave: the head's fields are
  re-keyed by the labelling. What can meet is in the working spelling a rule is
  evaluated under, which keeps the head's names and renames the locals with a
  prefix made longer until no head field is the prefix and digits
  (`canonical.rs:394-403`). With no prefix that loop has nothing to lengthen.
  Proposal: the working spelling keeps a prefix of its own, the tilde as
  today; it is never stored and never hashed.
- It moves every rule's entity, so it is done once, with #1526.

**What is left: the set pattern.** The engine has patterns for a list and a map
and none for a set. Compiled today, a set's named members are taken apart in
the order written, so two orders are two rules (the table). Decided for the set
pattern, none built: runs part the set, the more specific takes a member, "or
we reject spelling where two patterns have equal specificity". Reasoned from
it: two parts of one shape always fit one member, so they are rejected where
the rule is defined; so a legal set pattern's parts differ in shape and are
ordered by shape with no search. Alike members are left only in a template's
set, whose variables the pattern has bound.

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
          "where":{"is":{"entity:":"small:"},
                   "of":{"?":{"name":"~0","type":{"type":{"entity":{}}}}}}}]}}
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
entity and encodes the same body, byte for byte.

What the body holds that an author's core form does not (read from the JSON):
the relation's full name, where the author wrote `:thing/size`; whether it
holds many, the star; and types, which come from claims and are in a rule's
identity today (#1484): of a write (`"as"`), of a premise's variable or blank,
`entity` on every premise's `of`. The prototype writes a type as a claim's head
writes it, `(:xyz.thing/size int)`, and derives the `entity`. It covers
attribute premises, writes and patterns of calls, lists and structs. Formulas,
`unless`, concept premises, optional fields, `reduce`, `induce` and layers are
not written; nothing found says they cannot be.

**Made from the form alone.** The forms above were printed from bodies the
engine had already made canonical. The other way round is to make the
canonical core form from what the author wrote, with nothing of the engine but
its labelling, and ask whether one rule in two spellings is one value. Measured,
`the_canonical_core_form_by_content_alone`, with four rules on the form:

1. a constant an equality ties to a variable is put where the variable stands;
2. a variable written once, and that among the premises, is a blank;
3. `:when`, `:assert` and a set in a pattern are sets: a member is held once
   and in no order;
4. the variables left are named `?0`, `?1` by the labelling of part 6.

| the second spelling | one value | one rule in the engine today |
|---|---|---|
| the ordinary rule: other names, premises exchanged | yes | yes |
| a premise written twice; twice under two names for the variable used once | yes | yes |
| a blank for the variable used once | yes | yes |
| `(?k = :small)` among `:when`; `(:small = ?k)` | yes | **no** (part 2) |
| another constant; the variable used once now used twice | no | no |
| rule (a), other names; rule (b), other names and its struct reordered | yes | yes, with a name (part 6) |
| a set pattern naming two members, in two orders | yes | **no** (#1480) |
| a set pattern, its two members' variables exchanged; rule (a), another word | no | not asked |
| a pattern's variable the template leaves out, and a blank | yes | not asked |

So it holds: in every case run, the value is one where the engine's rule is
one, and it is one in the two rows where his requirement wants one and today
gives two. Nothing here needed a lowering. What it rests on, and what it
leaves:

- Rule 4 is a search, not content: sets are ordered by what they hold, which
  depends on the names. It is the engine's own function over other atoms, with
  its bound of 1,024 spellings. From text to canonical value: 52 µs the
  ordinary rule, 72 µs (a), 157 µs (b).
- The form alone has no full names and no types: 167, 228 and 333 bytes so,
  beside 219, 241 and 345 printed from the bodies (and beside 198 and 309 for
  the surface call of (a) and (b) as a canonical value). A pass over the value
  with the claims in force writes them (not built).
- For rule (a) as part 7 stores it, all that is then left of the lowering is
  two names:
  `:syntax/form` is stored as `:syntax.form/value` and `:syntax/expansion` as
  `:syntax.rule/expansion*`. Proposal, reasoned: they are short names of two
  claimed relations, so a rule about syntax is an ordinary rule over claimed
  relations and no lowering is part of what a stored rule means.
- The prototype's rule 1 takes a constant only. A variable tied to a variable,
  which the notation's pass follows, and what a number does (part 2) are not
  done.

| | stored today | body over the proposed value | core form, a value | call as the list | read the value into a body |
|---|---|---|---|---|---|
| the ordinary rule | 333 | 333 | 219 | 183 | 32 µs beside 83 |
| (a) | 827 | 350 | 241 | 200 | 25 µs beside 235 |
| (b) | 1,369 + 1,361 | 476 | 345 | 297 | 56 µs beside 399 |

- Today's (a) and (b) are the other design's figures, the name left out. The
  bodies here are built by hand in format 6 and read by `DeductiveRule::decode`.
- (b) is one rule where today it is two: a run takes none or more (asserted,
  `rules_a_and_b_as_stored`, with tuples where sets stand). The engine reads no
  set pattern, so its 3 sets are list patterns here.
- Rule (a) takes `(app/overdue thing:1)` and builds the value of
  `(thing:1 :todo/overdue true)`; it does not take `(app/other thing:1)` or
  `(app/overdue thing:1 2)` (asserted, `Pattern::unify` and `Pattern::build`).
- The premise over the form's word is left out, the word being the pattern's
  first item (choice 4). Kept, (a) is 473 and (b) 603.
- 191 bytes of a body are the frame of a rule of one premise and one conclusion
  (`the_rule_as_written_beside_the_rule_compiled`): the wire form writes each
  constant under a tag and each variable as `{"?": {"name": …}}`.

**What the engine needs to read it.** Read, `rule/deductive.rs`,
`read_stamped`: a stored body is decoded from dag-cbor into a descriptor; the
descriptor is compiled into a rule; the rule's patterns are checked. A walk
over the value takes the place of the first step and builds the same
descriptor; the other two stay. The prototype's walk goes by way of the wire
form and the first step, which is the 25 to 56 µs of the table.

- A plain value has no format number inside. The attribute that holds it says
  what it is: an attribute beside the one that holds a body, read under #1525's
  rule for two bodies of one rule.
- The wire form tags every constant; a value does not. In a pattern the symbols
  `?x`, `_` and `...` and a map under `()` always mean a variable, a blank, a
  run and a call. A pattern that means one of them as data has to say so with
  the quote, `'?x` inside the backtick (reasoned; the prototype's `pattern` has
  no case for it, and no fixture needs one).
- Not looked at: the type of a variable no relation gives, a formula's output;
  and a rule the labelling refuses, which has no canonical value.

**Which bytes are stored.** His words, of storing the canonical form itself: "I
prefer this option, but ok with the other one also". Proposal: the canonical
core form, a plain value, is what is stored and what the engine reads.

- The measure does not argue against it. The value is about two thirds of the
  body. Reading it adds 25 to 56 µs in a prototype that then still decodes the
  body, beside 83 to 399 µs for the decode. A reader of its own is not built
  and its time is not known; to store, the prototype goes through text, which
  says nothing.
- It costs the engine a reader and a writer for every construct, with tests
  that pin their bytes as #1526 asks for format 6; a format number; and one
  spelling of a type (the body has two, and says `int` where the notation says
  `integer`).
- It costs users no second migration in 0.6: a rule stored by 0.5 is stored
  again by `Branch::upgrade_rules` in any case (`rule/body.rs`, read).
- It need not be in 0.6 (part 1), unless it is also to name the rule (choice
  3). If it does not fit: format 6 stays what is stored, and the core form is
  what is printed from a body and read back to one, which the prototype does
  for three rules.
- For the body (argued, to keep it honest): it is built, gated and migrated
  to; every construct has its encoding; and a replica reads it without the
  passes above, so no replica's reading of a form decides what a rule means.
  The last holds of the canonical core form too, once it holds full names and
  types: what is left to a replica is the walk, a decode.
- What it gives beside bytes (reasoned): a stored rule is a value, so a rule
  can take a rule apart with an ordinary pattern, a source map's paths are
  paths in it, and one printer prints it.

**What it leaves of the other design's first choice**, compiled rules or the
rule as written. His words: "Storing as written means variable names matter now
and which they should not and metadata matters also which also should not."
For rule (a) the two are now one thing: the core form above is the rule as
written, its two quoted forms node for node, with the engine's names and no
metadata, and "Made from the form alone" shows it one value for the spellings
his requirement names. The choice is left only where a definition holds what a
release's engine cannot run as one rule: a set pattern, the port's pairs
`... {?key ?value}`. There either the stored form holds the construct and each replica
lowers what its engine lacks, or it holds the lowered rules. His words point at
closing the gap instead: "if we find a need for a thing in syntax rule we
probably have a need for it in regular rules".

## 8. His choices

Each stands alone.

**1. Which of `( )` and `[ ]` is the plain list?** A value has one sequence.

- *The tuple; a call is `{() [f 1]}`* (proposed). A form that is data is its own
  value. Rule (a)'s core form 241 bytes, the fixtures 73,036.
- *The call; a tuple is `{[] [1 2]}`.* `(?t :todo/overdue true)` is
  `[?t :todo/overdue true]`, his "why isn't `(?t :todo/overdue true)` just it".
  Rule (a) 200, the fixtures 64,498 (1,373 calls, 85 tuples). But a quoted
  `[1 2]` is not the list `[1 2]`, and data a template builds has to be read
  back to be data.
- Also his: "parenthesis is not data by default", of `@doc/tag* (:greeting :lobby)`.
- The proposal is wrong if what a value is for is mostly forms and seldom data
  built by templates. The second is then nearer to wisp too.
- It is fixed by the first release that stores a claim or a rule about syntax,
  being in their bytes (part 1), so it is the first of these to answer.

**2. Is a relation written on a form about the form, or about the place?**
Case: `(note "x" @doc/tag :draft)` on one line, `(note "x")` on another, and a
rule reading `(?f doc/tag ?t)`.

- *The form by its value alone*: one entity, so the second is tagged too. It is
  "rest should be shared", and an expansion stays a function of the form.
- *The place*: only the first is tagged. `?f` is then an occurrence, one form at
  two places is expanded twice, and an expansion is not kept by content.
- *The form by its value and what is written on it* (proposed; raised by the
  session that leads this work, weighed here): `?f` is named by the value
  together with the
  `@key value` written in it, each with the place inside the form it stands
  at. Measured, `a_form_told_by_its_value_and_what_is_written_on_it`: the two
  lines are one value and two such forms; two relations in two orders are one;
  a relation on a form inside tells the form around it apart. Only the first
  line is tagged, an expansion is still a function of what `?f` is, and two
  equal forms tagged alike at two places are still one. "Outside identity"
  holds where it was said, of a definition: a rule's entity leaves `@name` out.
- What the third costs: a written thing has two entities, the form a rule
  about syntax reads and, by its value alone, the form that is shared and that
  a quote gives; and a tag makes a form another form to every rule, also to
  one that does not read the tag, so its expansion is deduced again.
- The proposal is wrong if a relation written at one place is meant to be seen
  at every equal form, or if deducing a tagged form's expansion again costs
  more than a tag reaching a form it was not written on.

**3. Is the canonical core form the rule in 0.6: stored, read by the engine,
and what names it?** What is stored and what is read are part 7's, by measure;
this is asked because what names a rule cannot change after 0.6. Case: the
ordinary rule of part 7 is `rule:Hpqyw…`, the merkle reference of a structure
the engine builds from its wire form (`rule/reference.rs`).

- *Yes, all three in 0.6* (leaned to). One canonical form: the value is what is
  stored, and its hash, which every value has, is the entity. His words:
  "canonicalization so variable names and spelled order wont't affect cononical
  form and therefor it's identifier (entity)", and "I prefer this option".
  Every entity moves in 0.6 already. It needs, in 0.6, the four rules and the
  pass for names and types on the value, and a reader and a writer for every
  construct, where the prototype has those of three rules.
- *The entity stays the engine's*: 0.6 carries `?0` and what #1526 lists. The
  core form can be stored later, but then two things have to agree for good:
  the value two spellings come to, and the structure the engine names. Where
  they part, one stored value has two entities or two values one. The set
  pattern is such a place today.
- *The core form is only printed*: format 6 is the rule; nothing here but `?0`.
- The leaning is wrong if a construct turns up whose sameness the value cannot
  hold and the engine's structure can (formulas, `reduce`, `induce` and layers
  were not written), if a native reader is slow enough to show in the gates
  (not built), or if it cannot be built and reviewed inside 0.6. In the last
  case the second answer is the one to take, knowingly.

**4. Does the stored rule keep the premise over the form's word?** Case: (a) is
350 without and 473 with. Without (proposed): the word is the pattern's first
item. With: a planner narrows by an attribute and a constant, as today. Wrong
if finding a form's rules by its word reads this premise and not an index fact;
that cost is not measured.

To confirm with less at stake: a field's name is text; a struct's key that is
not a scalar and a word too long for a symbol are refused; the variables of a
form behind a plain quote are data; the engine lifts a constant too.

## 9. What was not verified

- **The requirement as he put it**, two replicas, one entity after a sync, two
  source maps, was not run: the cases of part 6 are one process, no sync.
- **The core form** is written and read for three rules' constructs only, and
  through the engine's own decoder: no reader of plain data exists, so its load
  time is not known. Its types are spelled as the wire has them. **Made from
  the form alone**, it has no full names and no types: the pass that writes
  them is not built, its rule 1 takes constants only, and the quote that says a
  symbol is data in a pattern is not prototyped.
- **That the core form's shape is not lifted** is measured on this branch and
  read, not run, on the integration branch.
- **A form told by its value and what is written on it** (choice 2) is an
  entity made in a test; nothing reads a relation through it.
- **Rule (b) with set patterns** is read by no engine: lists stand for sets, it
  ran with tuples, and that a set pattern's parts order by shape is reasoned
  from decisions not built. The port's pairs, `... {?key ?value}`, have no
  engine pattern: its rule was valued, not compiled.
- **No rule ran in a session**: only `Pattern::unify` and `Pattern::build`.
  Planning, the cost without the premise over the word, and loading many rules
  are not measured.
- **The reader is today's.** The prototype folds `terms` back into a struct,
  takes `@word value` out of a call itself, and cannot tell `#{}` from `#{_}`.
  The comma after `@key* value` is not read.
- **This branch lacks #1460** and the rest of today's integration; the engine
  alone was measured here only.
- **The working spelling's prefix** (part 6) is read in code; nothing was
  changed or run. **A writing's entity** (part 5), **a path through a set** and
  **the occurrence's entity** are words only.
- **The canonical form of a form alone** is test code; its largest case is three
  sets of four alike members. Unquote and `syntax/fresh` were not run.
- **ClojureScript and Datomic** are from memory; wisp was read today.
- **Times** are one test build on one machine and move by a third between
  runs. **#1480, #1481** were run as cases here; the reviews' findings, the
  other design's 22 vectors and the migration of 0.5's rules were not rerun.
