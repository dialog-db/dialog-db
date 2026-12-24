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
two formats read as one).

| change | an ordinary rule's bytes | its entity | in 0.6? |
|---|---|---|---|
| a canonical variable is `?0` ("Plain number", decided) | every rule | every rule | yes, with #1526 |
| a constant tied by an equality is lifted by the engine too (part 6) | rules that did not come through the notation | the same | yes if wanted; #1526 lists it |
| a name leaves identity (#1481): a rule about syntax, an effect | an effect's | an effect's | yes; #1526 lists it |
| the value a form is (part 4) | none: only a rule that holds a form in a pattern | none | fixed by the first release that stores a rule about syntax |
| a set pattern (#1480, part 6) | none: a new construct | none | no, if a later format may hold it |
| the canonical core form as the stored bytes (part 7) | every rule | none | no |
| the entity as the hash of the core form's value (choice 3) | none | every rule | 0.6 or a break |

The smallest that 0.6 has to carry: `?0`, in the pull request that closes
format 6 (#1526), with the engine's lifting if it is wanted. Nothing else here
moves an ordinary rule's entity unless choice 3 is taken.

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
the form, `(?f dialog.meta/name ?n)`. Proposal: not where it was written.
Because `?f` is the form by content, a relation written at one place is read at
every place the same form stands (choice 2).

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
Under 0.1 ms for rule (a), 1.1 ms for three sets of four alike members. It
knows nothing of what a form means; it is not needed if part 7 is taken.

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
- It need not be in 0.6 (part 1). If it does not fit: format 6 stays what is
  stored, and the core form is what is printed from a body and read back to
  one, which the prototype does for three rules.
- What it gives beside bytes (reasoned): a stored rule is a value, so a rule
  can take a rule apart with an ordinary pattern, a source map's paths are
  paths in it, and one printer prints it.

**What it leaves of the other design's first choice**, compiled rules or the
rule as written. His words: "Storing as written means variable names matter now
and which they should not and metadata matters also which also should not."
For rule (a) the two are now one thing: the core form above is the rule as
written, its two quoted forms node for node, with the engine's names and no
metadata. The choice is left only where a definition holds what a release's
engine cannot run as one rule: a set pattern, the port's pairs `... {?key
?value}`. There either the stored form holds the construct and each replica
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

**2. Is a relation written on a form about the form, or about the place?**
Case: `(note "x" @doc/tag :draft)` on one line, `(note "x")` on another, and a
rule reading `(?f doc/tag ?t)`.

- *The form* (proposed): one entity, so the second is tagged too. It is "rest
  should be shared", and an expansion stays a function of the form.
- *The place*: only the first is tagged. `?f` is then an occurrence, one form at
  two places is expanded twice, and an expansion is not kept by content.
- Wrong if decorators are meant to differ between two equal forms.

**3. Is a rule's entity the hash of its canonical core form?** It is asked only
because it cannot be changed after 0.6. Case: the ordinary rule of part 7 is
`rule:Hpqyw…`, the merkle reference of a structure the engine builds from its
wire form (`rule/reference.rs`).

- *As today* (proposed): 0.6 carries `?0` and nothing more. If the core form
  later becomes the stored bytes, the engine still builds the old structure to
  name a rule.
- *The hash of the core form's value*: who holds the value can name the rule
  with the hash every value has. Every entity moves, and the writer for every
  construct has to be in 0.6.
- Wrong if "canonical form and therefor it's identifier" is meant to the letter.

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
  time is not known. Its types are spelled as the wire has them.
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
