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

The prototype converts the tree today's reader gives; part 9 says what that loses.

## 1. What exists

**How 0.5 canonicalizes a rule** (`rust/dialog-query/src/rule/canonical.rs` at
`v0.5.0`, 798 lines, read): every variable but `this` is renamed by a labelling
that depends only on the rule's structure, the head's fields are re-keyed by
it, and the premises are sorted by their encoding under it. The labelling is
colour refinement, then individualisation: variables refinement cannot tell
apart are each tried first and the smallest encoding wins. The rule's entity is
the hash of that spelling.

**What 0.6 adds** (same file now, 3,758 lines, read): a variable used once is a
blank; a repeated premise is dropped; layer slots read one each; a conclusion's
writes are canonical too; a variable inside a pattern is addressed by its
place; a rule whose search passes 1,024 spellings is given no labelling. The
body is `{"format": 6, "rule": {"deduce": …, "when": […]}}` and the entity is
`rule:` with the reference of the canonical spelling.

**Lifted constants.** His words (2026-12-02; the requirements still say "not
checked"): "query / rule where body has `(= ?display :tui)` or `(= :tui
?display)` should lift `:tui` into a head so different spelling does not affect
identity or cause override".

- It is built, in the notation and not in the engine: `phase/closure.rs` of
  `dialog-notation`, called from `phase/document.rs`. Measured,
  `a_constant_in_a_body_is_lifted_today`: the constant in the head,
  `(?k = :small)`, `(:small = ?k)` and `(?j = :small) (?k = ?j)` are one
  entity; another constant is another.
- Its limits, read there: only a positive `=` among the definition's own
  premises ties; not under `unless`; not a variable only an optional field binds.
- The engine alone does not do it. Measured,
  `the_engine_alone_given_a_constant_in_a_body`: the spellings given as stored
  bodies are three entities, and `this == constant` is another than
  `constant == this`. A rule that reaches the engine by the Rust API, a JSON
  descriptor or a peer's store is not lifted.

**Nothing canonical exists for a form.** Its entity today is the hash of its
value, names included: `(f ?x)` and `(f ?y)` are two (measured,
`what_identifies_a_form`).

**The value of a form today** is `Syntax::value` (`dialog-notation`,
`syntax.rs`): the tree's enum written out, a map for each node.
`(app/overdue ?t)`, 16 bytes written, is 170 (measured, `bytes_of_the_forms`):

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
| a set as a `:map` keyed by the word of no name | the tree has no set; `#{}` is a set of one blank, so `#{}` and `#{_}` are one tree |

An effect nobody chose (measured, same test): rule (b)'s template struct goes
into `terms`; the port's, the same with `... {?key ?value}` in it, into `items`.

His words: "why does operand needs items as opposed to operand being a list and
why do we need that spelling and why isn't `(?t :todo/overdue true)` just it ?"

No release holds a form's value: `v0.5.0` has no `dialog-notation` crate
(`git ls-tree v0.5.0 rust/`). Rules stored by 0.5 are engine bodies; how they
migrate is untouched.

## 2. What wisp and ClojureScript do

His words: "reading produced just lists but because clojure allows adding
metadata to anything analysis where metadata I think in dialog we can do same
as relations". And: "wisp I pointed you at and clojurescript both had better
way of representing syntax tree than your example. I was imagining something
more like it where metadata is effectively relations on it".

Wisp, read today (`src/reader.wisp`, `src/analyzer.wisp`, master):

- The reader gives data: a list, a vector, a dictionary, symbols, keywords,
  numbers, strings. `#{a b}` reads as the list `(set a b)`, `'x` as
  `(quote x)`, a backtick as `(syntax-quote x)`.
- `read-form` puts `{:uri :start :end}` on what it read with `with-meta`, on
  everything but booleans, nil and keywords.
- The analyzer expands macros and makes nodes `{:op … :form …}`, copying
  `:start` and `:end` from `(meta form)`.

ClojureScript has the same shape, and Datomic's queries are plain data where a
variable is a symbol beginning with `?`, a blank `_`, a run `...` (from memory).

Carries over (reasoned): a form is plain data and a variable a symbol as
spelled; metadata is no part of equality, so a relation on a form is no part of
what identifies it; what the analyzer makes is derived and thrown away ("they
need to be deductions that way we compute as needed but don't retain").

Does not carry over (reasoned):

- Metadata rides on an object in memory: two equal lists read at two places are
  two objects. A store has no objects; two equal forms are one value. So where
  a form was written is a relation on something that names a place (part 4).
- Clojure has two kinds of sequence. A dialog value has one, so one of `( )`
  and `[ ]` needs a mark (choice 1).

## 3. The value proposed

Proposal, to confirm. A value's kinds (`dialog-corpus`) are scalars, among them
the entity and the symbol; the list; the map, keyed by scalars; the set, kept
by content. A form is the value of the nearest kind. Measured,
`what_each_node_is` prints each row (a symbol prints bare):

| written | value | note |
|---|---|---|
| `"text"`, `42`, `true`, `todo:1` | itself | |
| `:open`, `:todo/overdue` | itself, the entity a keyword is in data | |
| `app/overdue`, `deduce` | the symbol | a word of no domain is the symbol of the empty domain, as `data::symbol` has it |
| `?t` | the symbol `?t` | the mark: empty domain, begins with `?` |
| `_` | the symbol `_` | |
| `[1 ?x]` | the list | |
| `{:a 1 "b" ?x}` | the map `{"a" 1 "b" ?x}` | a field's name is text, as in a data struct |
| `{?key ?value}`, `{:a ?a ... ?rest}` | the map; `?key` and `...` are symbol keys | |
| `#{1 2}`, `#{}` | the set | |
| `(f 1)` | `{() [f 1]}` | the mark: a map of one entry under the symbol `()` |
| `... form` | `{() [... form]}` in a list, a call or a set; the key `...` in a map | as the reader gives it today |
| `'x`, a backtick | `{() [quote x]}`, `{() [quasiquote x]}` | as the reader gives it today |
| `@key value` | nothing | a relation on the form (part 4) |

**The mark of an application**: a map of one entry, its key the symbol spelled
`()`, its value the list of the operator and the parts as written. Why
(reasoned):

- *A map, not a list that begins with a tag.* A list pattern cannot take a map
  nor a map pattern a list, so a pattern for a call and one for a tuple never
  take each other's forms, and no pattern has to say "does not begin with".
  Measured, `rules_a_and_b_as_stored`: rule (a) takes `(app/overdue thing:1)`
  and not `[app/overdue thing:1]`. A tagged list `[() f 1]` would be taken by
  `[?first ... ?rest]`.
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

What the reader changes for it, none built, each to confirm:

- A call's parts stay in the order written; `terms` goes.
- `@key value` among a form's parts is a relation; today `@name` is a word.
- `#{}` is the empty set and `#{_}` a set of one blank.
- A struct's key that is a list, a struct or a form (`{[1 2] 3}`) has no value
  (measured, `what_each_node_is`) and is refused at the read. No fixture has one.
- A word or variable longer than a symbol holds (64 bytes with its domain,
  `dialog-corpus`, `model/relation.rs`) is refused at the read, or the limit goes.

## 4. Metadata as relations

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

**Kept**: each stored definition's source map, which holds what the values
leave out: where each node stood, the order of a struct's and a set's members,
a field written `:a` or `"a"`, a number's spelling, comments, variables' names
where the stored rule lost them, each `@key value` as written. `written.rs`
holds most of it today, by node. And, as facts on each definition a top-level
form gives, what was written on that form with `@`.

**What a rule about syntax may read**: a form's value and a relation written on
the form, `(?f dialog.meta/name ?n)`. Proposal: not where it was written, since
an expansion that follows a line would differ between two places of one form.
Because `?f` is the form by content, a relation written at one place is read at
every place the same form stands (choice 2).

## 5. What identifies a form

His words: "canonicalization so variable names and spelled order wont't affect
cononical form and therefor it's identifier (entity)"; "if two rules have same
entity then they are the same".

Two questions, two answers (reasoned).
**A form as data** is identified by its value, names and all: `'(f ?x)` and
`'(f ?y)` are two values, as `'a` and `'b` are. A name stops mattering only
where something binds it, and nothing binds the variables of a form alone. The
value already makes the order of a set's members and a struct's entries not
matter (measured, `what_identifies_a_form`).

**A form that binds its own variables**, a definition, is identified by a
canonical form. There are two ways to it.

*From the compiled rule.* Where a pattern's variables are the rule's variables,
the engine's labelling already gives what his words ask. Measured,
`rules_a_and_b_as_stored`: rule (a) under other names is the same body and
entity; rule (b) with other names and its struct's fields in another order is
the same body. The engine adds what only it knows: a variable used once is a
blank, a repeated premise is one, premises have no order.

*From the form as written*, for when the rule as written is what is stored
(part 7). The prototype's `canonical` uses the engine's own `labelling`: the
form is one atom with its variables at their places, each member of a set and
each entry under a variable key an atom of its own, and the variables are named
`?0`, `?1`, …. Measured, `what_identifies_a_form`:

| two spellings | canonical form | today's `form:` |
|---|---|---|
| other names; names exchanged | one entity | two |
| a set's members in another order | one | one |
| alike members of a set that a use elsewhere tells apart | one | two |
| alike members nothing tells apart | one | one |
| a rule about syntax respelled | one | two |
| a use exchanged; `(f ?x)`, `(f _)`; `#{}`, `#{?m}`; `[a b]`, `(a b)`; a call's parts exchanged | two | |

It takes under 0.1 ms for rule (a) and 1.1 ms for three sets of four alike
members (11 spellings compared), and refused none. It does not know what a
form means: `(f ?x)` and `(f _)` are two, and so are a `deduce`'s premises in
another order, a call's parts being in order. Only the compile knows better.

**What is left: the set pattern.** The engine has patterns for a list and a map
and none for a set (`dialog-query`, `pattern.rs`). Compiled today, a set's
members are in the author's order, so two orders are two rules (#1480, cited,
not run here). Decided for the set pattern, none built: runs part the set, the
more specific takes a member, "or we reject spelling where two patterns have
equal specificity". Reasoned from it: two parts of one shape always fit one
member, so they are rejected where the rule is defined; so a legal set
pattern's parts differ in shape and are ordered by shape with no search. Alike
members are left only in a template's set, whose variables the pattern has
bound, and the labelling orders those as it does two alike premises. This
rests on the rejection reaching two parts as it does two runs, and on a set
pattern existing.

## 6. Rules (a) and (b) stored under it

Measured, `rules_a_and_b_as_stored`. Each body is built by hand in format 6,
read by `DeductiveRule::decode`, spelled again by `encode`, printed from those
bytes. Today's figures are the other design's, the name left out (876, 1,422
and 1,414 with it, measured here).

Rule (a), `(app/overdue ?t)` to `(?t :todo/overdue true)`:

```
(deduce (?0 :syntax.rule/expansion* {'() [?1 :todo/overdue true]})
  (?0 :syntax.form/value {'() ['app/overdue ?1]}))
```

Rule (b), `(app/assert-each #{... ?fact} ... ?premise)` to
`(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}})`, a set pattern
shown as a list:

```
(deduce (?1 :syntax.rule/expansion*
          {'() ['app/do {:effect [... {'() ['assert ?2]}] :when [... ?0]}]})
  (?1 :syntax.form/value {'() ['app/assert-each [... ?2] ... ?0]}))
```

| | today | proposed | call as the list | premise over the word kept |
|---|---|---|---|---|
| (a) | 1 rule, 827 | 1 rule, **350** | 310 | 473 |
| (b) | 2 rules, 1,369 + 1,361 | 1 rule, **476** | 416 | 603 |

- **Run.** Rule (a)'s premise pattern unified with the value of
  `(app/overdue thing:1)` and its conclusion built gives the value of
  `(thing:1 :todo/overdue true)`. It does not take `(app/other thing:1)`,
  `[app/overdue thing:1]` or `(app/overdue thing:1 2)`. All asserted, with
  `Pattern::unify` and `Pattern::build`, not a query in a session.
- **(b) is one rule; its figure is not final.** Today it is two because the
  empty set is lowered apart. Here a run takes none or more: one rule takes a
  form with no fact and one with two (asserted, with tuples where the sets
  stand). The engine reads no set pattern, so the 476 bytes have list patterns
  for its 3 sets. With a set pattern of the same wire shape: 473, counted, read
  by no engine.
- **The premise over the form's word** (`syntax.form/operator`) is left out,
  the word being the pattern's first item. Proposal (choice 5).
- **Where the bytes are** (measured,
  `the_rule_as_written_beside_the_rule_compiled`): a rule of one premise and one
  conclusion whose patterns are one variable is 191 bytes. So 159 of (a)'s 350
  are its two patterns, whose values are 82: the wire form writes a pattern at
  about twice its value, each constant under a tag (`{"symbol:": …}`), each
  variable as `{"?": {"name": …}}`.

## 7. What it does to the open choice

The choice (the other design's part 12, not answered): store the rules a rule
about syntax compiles to, or store the rule as written and have each replica
compile it. "As written" here is data, the canonical value of part 5, never
text. His words: "Storing as written means variable names matter now and which
they should not and metadata matters also which also should not." Of the
compiled rule he was shown: "little too verbose it could be far less so I
think, maybe more like IR representation".

Measured, `the_rule_as_written_beside_the_rule_compiled`:

| | text | written, canonical value | compiled body | rule from the body | rule from the value |
|---|---|---|---|---|---|
| (a) | 92 | 198 | 350 | 238 µs | 264 µs |
| (b) | 158 | 309 | 476 | 338 µs | 388 µs |

The times say only that the compile is small beside the decode. The compile is
the prototype's `pattern`, a walk: a symbol `?x` is the rule's variable,
`(... x)` a run, the map under `()` a map pattern of one key. The value as
written and its canonical value compile to one body (asserted).

What the plain value changes for both answers:

- Cost no longer separates them: as written is the smaller, and compiling adds
  26 to 50 µs to a decode of 240 to 340.
- His two objections to "as written" are met by the value: names are not in the
  canonical value and metadata is not in the value.
- The compiled rule no longer hides the authored one: its patterns are the two
  forms node for node wherever the engine has the pattern, and it prints back
  with only the variables' names from the map.

For the compiled rule:

- R66, his words: "1. Store compiled form the most efficient representation for
  evaluating. 2. We store source mapping info".
- Its entity knows what the rule means: a variable used once, a repeated
  premise, premises reordered, a lifted constant are one rule. The canonical
  value knows names, sets and structs only, so two spellings of one rule are two
  stored rules unless it is taught what `deduce` means, which is the compile.
- A replica runs what is stored; no replica's compile decides what a synced
  rule means.

For the rule as written:

- Its entity does not move when the compile is corrected. Stored compiled, a
  release that fixes the compile stores the same rule under another entity and
  both are in force after a sync (the identity review's finding, cited).
- Where the engine lacks a pattern it stores the form, and each replica does
  what its engine can. Stored compiled, the gap is in the store: today a second
  rule for the empty set, and lists where sets stand.
- It is one value to store and sync. Stored compiled, a definition is two to
  four rules that other definitions share (the replication review's, cited).

Against each: as written, two releases whose compiles differ expand one stored
rule differently and nothing shows it. Compiled, they hold two entities, which
shows, and both answer.

Where it leaves the choice (reasoned): the plain value makes "as written" cheap
enough, and cost was not what separated the two. What separates them is which
sameness the entity honours and whose compile is trusted; no measurement here
settles that. A third answer shows in the numbers, not designed: a pattern's
wire form could be the plain value (choice 4), near the written rule's size.

## 8. His choices

Each stands alone.

**1. Which of `( )` and `[ ]` is the plain list?** A value has one sequence.

- *The tuple; a call is `{() [f 1]}`* (proposed). A form that is data is its own
  value. Rule (a) 350 bytes, the fixtures 73,036.
- *The call; a tuple is `{[] [1 2]}`.* `(?t :todo/overdue true)` is
  `[?t :todo/overdue true]`, his "why isn't `(?t :todo/overdue true)` just it".
  Rule (a) 310, the fixtures 64,498 (they hold 1,373 calls and 85 tuples). But a
  quoted `[1 2]` is not the list `[1 2]`, and data a template builds has to be
  read back to be data.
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

**3. What is stored: the compiled rules, or the rule as written?** Part 7.
Case: rule (b). Compiled: 476 bytes, one rule (two today), the engine's
sameness, R66 as it reads. As written: 309 bytes, one value, sameness of names
and order only, each replica's compile trusted. No proposal: this document was
asked to argue both and not lean. It turns on two things only he can say:
whether two spellings that mean one rule must be one stored rule, and what
should happen when a release corrects the compile.

**4. Should a pattern in a stored body be written as the plain value?** Case:
159 of rule (a)'s 350 bytes are two patterns whose values are 82. His words:
"if we find a need for a thing in syntax rule we probably have a need for it in
regular rules", and "more like IR representation" (part 7).

- *Keep format 6's tagged patterns* (proposed, for now): nothing stored changes.
- *A pattern is a value*, a variable the symbol `?0`: about 250 bytes for (a),
  estimated from the 191 and the 82. A new body format for every rule, and a
  pattern that means the constant symbol `?x` needs a quote.
- Wrong if the bytes of a stored rule are what he meant by verbose, and not the
  shape of a form's value.

**5. Does the stored rule keep the premise over the form's word?** Case: (a) is
350 without and 473 with. Without (proposed): the word is the pattern's first
item. With: a planner narrows by an attribute and a constant, as today. Wrong
if finding a form's rules by its word reads this premise and not an index fact;
that cost is not measured.

To confirm with less at stake, all in part 3: a field's name is text; a struct's
key that is not a scalar and a word too long for a symbol are refused.

## 9. What was not verified

- **ClojureScript and Datomic** are from memory; wisp was read today.
- **Rule (b) with set patterns** is read by no engine: 476 has lists for sets,
  473 is counted, and it ran with tuples. That a legal set pattern's parts order
  by shape (part 5) is reasoned from decisions not built. The port's pairs,
  `... {?key ?value}`, have no engine pattern: its rule was valued, not compiled.
- **No rule ran in a session**: only `Pattern::unify` and `Pattern::build`.
  Planning, the cost without the premise over the word, and loading many rules
  are not measured.
- **The reader is today's.** The prototype folds `terms` back into a struct,
  takes `@word value` out of a call itself, and cannot tell `#{}` from `#{_}`.
  The comma after `@key* value` is not read.
- **The canonical form of a form** is test code over the engine's `labelling`.
  Its largest case is three sets of four alike members; sets inside sets and
  the search's bound were not tried.
- **A path through a set** and **the occurrence's entity** are words only.
- **A backtick** is valued as the call `(quasiquote x)` and no more: unquote and
  `syntax/fresh` were not run. The 64-byte limit on a word is read, not run.
- **Times** are one test build on one machine. **#1480** and the two reviews'
  findings are cited from the record, not rerun. **The other design's 22
  vectors** were not remade, and **the migration of 0.5's rules** was not run.
