# What uses the old expander, and how each is written as a rule about syntax

Preparation for #1461 (the driver takes the expander's place) and #1462
(at about its cost). The old expander was read and measured on
`feat/notation-integration` at `c4792f82`, 2026-12-25. What is said of the
driver is of the joined branch, `claude/project-thread-b95erw`, at
`eb37248b0`, both ways of evaluating.

- **The corpus** is `rust/dialog-notation/examples/expander_corpus/`:
  each macro in both spellings (`corpus.rs`), and what the old expander
  gave (`expected.txt`). `cargo test -p dialog-notation --example
  expander_corpus` holds the driver to it. The joined branch's old expander
  no longer reads `(expand …)`; what wrote and measured its results is at
  commit `2666f9e2f`.
- **The decisions** are `design-clauses.md` and specification 001 on
  `claude/project-thread-b95erw`.

**The expander is removed** on `claude/project-thread-qu1iei`, 2026-12-25. The
section "The removal" says what was done with each thing below that was missing.
The rest is as it was found before that, and "today" in it is then.

0.6 is new notation, so what a decision removed is marked to drop and not
to port.

## Summary

The repository has 13 rules in the prelude, 19 in two fixtures, and about 90 more
in tests, nearly all of those the same few macros again. The corpus holds
them as 27 entries with 71 forms.

| | |
|---|---|
| Written, and the driver gives the old result, or what a decision says instead | all 25 entries that are written: `view`, `memo-kind`, `memo-claim`, `frob`, `declare-pair`, `pair`, `mc`, `both`, `toggle`, `title`, `title-each`, `mark`, `display-both`, `page`, `pages`, `go-page`, `panel`, `twice`, `endless`, `greet`, `core-form`, `core-form-keys`, `effect`, `concept`, `concept-bound` |
| Of those, refused by the engine alone (`SYNTAX_EVAL=engine`) | `effect`: a gathered set spread among the members of a set |
| To drop | the rule `bound`, `deduce` of a head, `deduce*`, most of `match_bound.rs` |
| Cannot be written yet | `max-field`, `min-field`; `view/html` |

## The prelude

`src/phase/prelude.clj`. Uses are counted over `rust/` and `guide/`, by a
text search that takes in comments and refused examples.

| Rule | Uses | As a rule about syntax |
|---|---|---|
| `effect` (3) | 199 in 48 files | Written, `corpus.rs` `EFFECT`: one relation a kind of part, each gathered with `distinct`. Passes; not on the engine alone (below). No formula `syntax/effect` is needed after that. |
| `deduce` of a head | 1048 in 108 files | **Drop** (#1625): `concept`, or the map form. |
| `deduce*` (2) | 19 in 8 files | **Drop** (#1625): the map form concludes several facts. |
| `bound` | a part of `concept` | **Drop.** `(?h = [:h1 ?t])` is an equality, and the compiler closes it. `syntax/bound` goes with it. A field bound twice, and a premise that cannot hold the list, are then for the compiler to refuse. |
| `max-field`, `min-field` | 63 in 17 files | **Cannot be written.** They name two relations by a hash of a third, and read the elector out of a record under a key that varies. As decided, `(max ?t)` belongs to the relation's claim, so this is work on claims (#1413) and these rules go. |
| `concept` (3) | 1038 in 121 files | Written, `CONCEPT`, as the guide's chapter on rules about syntax writes it. The driver gives its `deduce`. **Waits** for the compiler to infer the claim (below). The test `(relation ?r)` is not needed. |
| `the` | a refusal | Written the same way as any refusal. It matters only while `deduce` of a map is checked by a rule. |
| `view/html` | 312 in 91 files | **Cannot be written.** It is Rust (`phase/view.rs`), and what is missing is a rule that checks a tree of any depth. That is #1238, design first. Until then the driver has to call a built-in macro, as `Rules::with_macro` does. |

The 1048 short `deduce` are the largest single cost of the change, and none
of it is about macros. They can be rewritten before #1409 lands and
without the driver, since the map form and `concept` both work today.

## The fixtures

`core-form.clj` (11 rules) and `core-form-keys.clj` (8) are one set of 15
rules in the new spelling. Two fixtures existed because the first shape
folded effects one a step and the order of the rules chose between them.
With each kind of fact a relation of the form, both shapes are read into the
same relations. `app/do` is 11 rules and the forms over it 4.

Differences from the old rules:

- `... {?key ?value}` is gone (#1407, #1540). `:name :add :doc "…"` after
  the effects is `@name :add @doc "…"`, and no rule carries it.
- `(app/do {})` came to `(induce {})`, a rule that writes nothing. Here
  nothing is concluded, and the form is refused.
- `:when` left out needs `(option …)` (#1685). The driver at `49581136`
  still lets a key be left out; the branch that ends that is
  `claude/project-thread-fkceaa`.

`tests/core_form.rs` also swaps one rule by its text
(`it_hands_the_keyword_pairs_after_the_effects_to_the_do_as_keys`). It
tests what keyword pairs become, so it is **dropped**.

## Macros in tests

| Where | Macros | Corpus | Verdict |
|---|---|---|---|
| `notation.rs` | `app/memo-kind`, `app/my-kind` | `memo-kind` | port |
| | `app/pair` | `pair` | port; several forms |
| | `app/mc` (4) | `mc` | port; several forms |
| `view.rs`, `query_word.rs` | `app/view`, `app/query` | `view` | port |
| `query_word.rs` | bare `query` | none | port the refusal: a word without a namespace is Dialog's |
| | `app/title`, `app/aaa` | `title` | port |
| | `app/title*` | `title-each` | port; the star no longer matters, since every rule that fits takes part |
| | a clause refused alone (7 texts) | none | port three: a bad rule is set aside and the others stand. The other four are mistakes in the old spelling and are dropped |
| | two `(expand …)` in one rule | none | **decide by the driver**: two patterns over one form are now two premises, which is no mistake |
| `phases.rs` | `app/toggle` | `toggle` | port |
| | `app/twice`, `app/nothing` | `twice` | port |
| | `app/grow`, `app/nest` | `endless` | port |
| | `app/mark`, twice in turn | `mark` | **drop** as written: a later text no longer replaces a word's rules. The corpus has both rules in one text |
| | `core/mark` | none | port the refusal once it is said who may add a rule to a word of a library |
| | `app/many` | none | port the bound when the driver has one for forms a rule gives |
| | a word the notation keeps; a pattern that applies no word | none | port, as refusals |
| `display_macro.rs` | `app/page`, `app/pages`, `app/go-page`, `app/panel`, `app/frob` | the same names | port |
| | `app/both`, `app/nest` | `display-both` | port; several forms |
| | a rule named `concept`, `all`, `bound`, `command` | none | **drop**: a name is outside identity (#1481) and takes nothing |
| | a rule for `view/html` or `view/lines` | none | port the refusal while the macros are built in |
| `refusal_codes.rs`, `supplied.rs` | `app/greet` | `greet` | port without the codes |
| `retract_rule.rs` | `app/both` | `both` | port; several forms |
| `descriptions.rs`, `src/check.rs` | `app/declare-text`, `app/memo-claim`, `app/declare-pair` | `memo-claim`, `declare-pair` | port |
| `src/check.rs` | `app/mine` | none | port the refusal of a reserved relation in a template |
| `writes.rs` | `demo/copied` | none | port one, `:name 5`; the rest are attributes of the old spelling |
| `effect.rs` | `app/mark` (2) | none | keep: the compiler refuses these after expansion, whoever expanded |
| `not_accepted.rs`, `form.rs`, `parse.rs`, `syntax.rs`, `lib.rs` | `(rule (syntax …) (expand …))` | none | **drop**, or change the sample: they test the reader with an older spelling |
| `match_bound.rs` | about 12 words, 28 texts | `endless` in part | **mostly drop**, below |

`match_bound.rs` tests the bound on trying a set pattern in every order.
Its patterns put a bare variable for one member, `#{?x ... ?rest}`, which
is now refused where it is written, so there is nothing left to bound.
What stays is worth porting as cost and not as results: a large rule at
forms it does not fit, long strings, a template whose fill grows, and a
document's forms bounded together.

`inner_forms.rs` and `rule_relations.rs`, which #1461 names, are not on
integration. They are on `feat/set-pattern-joined`, already in the
relational spelling and run by the old expander, so they are not in this
corpus.

## Rust that calls the expander

| Where | What it needs from the driver |
|---|---|
| `phase/document.rs` | A document's rules and forms together, a form's claims beside its rules, where in the text a refusal is. The main caller. |
| `analyze.rs`, `check.rs` | `with_macro`, the rules in force by a number, a document's bound of work |
| `supplied.rs` | `syntax/expand` and `syntax/analyze`: a form expanded by the prelude **inside a query**, with no session at hand. The driver's `expand` is `async` and takes an operator, so this one cannot simply be switched. |
| `phase/view.rs` | The trait `Macro`, until #1238 |
| `pattern.rs` | The bounds `WALK_GRANT`, `FORM_WORK`, `DOCUMENT_WORK` are declared in `expand.rs` and used outside it |
| #1558 | `Rule::templates`, the names a word's rules write |

## What the driver has to learn

Found by running the corpus and probes beside it on `eb37248b0`. Settled
since `00dfd40e`: `(option …)`, an error with `{:at ?part :reason "…"}`, a
part tested against a pattern, in and out of `unless`, and a deep form,
which is refused alone and leaves the forms beside it standing.

A fault in the driver:

1. **An error at the form itself names it by the driver's own entity.** A
   rule that concludes `{:at ?f :reason "has no head: …"}`, `?f` the form,
   is refused with `(effect): form:0: has no head: …`. `form:0` is what the
   driver calls the form in that round.

Not built:

2. **On the engine alone, a gathered set beside other members of a set**,
   ``#{(?subject ?on ?value) ... ?premise}`` where `?premise` is gathered
   by `distinct`. `effect` needs it. The other way of evaluating reads it.
3. **A deep form.** The old expander takes a form nested up to 63 deep, the
   driver lists up to 60 deep and calls up to 40.
4. **A concept's claim.** The guide's rule for `concept` gives a `deduce`
   and no claim, since the claim follows from what the premises read. A
   macro that expands to that `deduce` is refused, `Undeclared`. Either the
   compiler infers the claim from the `deduce`, or the rule gives a claim
   beside it. On the lead's list for Irakli.

To decide, and no fault:

5. **A warning to look at.** An `app/do` that writes and derives is an
   `:syntax/induction*` by one rule and a `:syntax/deduction*` by another,
   and is warned of as two rules that differ. They are the two halves of one
   definition. An approval ends it (#1691), but a library that splits its
   kinds over rules has to approve its own pairs. On the same list.

Old macros that are dropped or cannot be written are in the summary.

## What it costs

Instructions by `valgrind --tool=callgrind`, each step alone
(`measure.rs` says how), with 50, 400 and 2,000 rules defined, one word
each. The dev profile without debug information. Two runs of a step
differed by less than 1 part in 100.

| Step | 50 | 400 | 2,000 | calls of the allocator |
|---|---|---|---|---|
| define a rule | 68,109 | 78,222 | 116,770 | 163 |
| the first form | 732,370 | 733,591 | 735,513 | 1,457 |
| a later form, each of another word | 734,828 | 734,689 | 736,031 | 1,455 |
| a form of the core-form fixture | 1,139,804 | 1,141,351 | 1,139,276 | 2,151 |
| a form of the corpus | 554,597 | 554,722 | 554,235 | 1,015 |

Reading the prelude, once a process, is 10.7 million.

In time on this machine: 8 to 16 microseconds to define a rule, about 0.25
to 0.8 ms for the first form, 60 to 100 microseconds for a later one, 115
to 175 for one of the fixture.

### The driver beside it

The same rules and forms on the driver (`driver_cost.rs`), 400 rules, one
word each, one form a call, in instructions. *Before* is the joined branch
at `eb37248b0`, *after* is with the two commits below.

| Step | Old expander | Before | After |
|---|---|---|---|
| read a rule | 78,000 | 8.7 M | 8.7 M |
| the first form of all | 0.73 M | 9,826 M | 44 M |
| the first form of a word | 0.73 M | 18.7 M | 5.8 M |
| a later form of a word | 0.73 M | 15.0 M | **1.83 M** |
| `app/greet`, one step, with its first use | not measured | 4.20 M | 0.43 M |
| 40 forms of 40 words in one call, each | 0.73 M | 5.3 M | 3.9 M |

A later form is **2.5 times** the old expander, from 20 times. It does not
grow with the number of rules (1.80 M at 2,000). The first form of all did:
1,464 M at 50 rules, 9,826 M at 400. It is 44 M at both now.

In time, on this machine and unloaded, a later form went from 3.6 to 0.6
ms, where the old expander takes 0.06 to 0.1, so time is further off than
instructions are. `app/greet` went from 1.1 to 0.08 ms.

The time went into compiling rules that were compiled already:

- **A read with no branch under it judged every rule laid over it, each
  time**, 70 to 90 parts in 100 of a use. #1631 refuses a laid rule no
  commit would take, and remembers what it found in the branch's cache; the
  driver reads memory alone and has none. It now remembers in what
  `QueryLayer::keeping` names. The same body laid for another word is not
  judged again (`KeptRules::beside`).
- **To name one rule with no name, every rule was compiled again** for the
  engine alone, to give the characters after `#`. That was the first form's
  1.4 seconds at 400 rules. The rule asked about is now compiled alone, and
  only when a name is read: `Expanded::through` holds places, and
  `Rules::names` what they are called. A refusal and a warning name their
  rules as before.

What is left of a later form is the query: two rounds, each a store of its
own, a plan run and its rows read back, with no part above a tenth but the
evaluation itself. Looked at and left:

- Rule sets are kept for 64 sets of words. A text that goes round 400 words
  a form at a time builds each again. Keeping 1,024 halves its time (1.9 to
  0.9 ms) and takes 180 MB more, about 0.6 MB a set.
- A compiled rule is stored and then judged from its stored form, about a
  sixth of the first form of a word. Handing the cache the rule compiled
  would save it, and would trust a body nobody read back.
- Reading a rule is 110 times the old `define`, and untouched here.

What follows for #1462:

- **The target for reading a rule was set about ten times too high.** The
  issue gives 0.12 to 0.13 ms for a rule defined on the old expander. That
  measurement writes its rules as `(deduce HEAD premise…)`, and most of the
  time is the prelude rewriting the short form. On
  `feat/set-pattern-joined`, 400 rules: 899,000 instructions each in the
  short form, 236,000 in the map form. Integration reads the older spelling
  in 78,000. "Within twice" is a different criterion against each of them,
  so the spelling has to be named with the number.
- **There is no separate cost of a first form** in the old expander beyond
  cold caches: 733,000 instructions, as any later one. The driver's, 44 M
  beside 1.8, is all its own.
- **Expansion does not grow with the number of rules, and definition does**,
  a little: about 50 instructions for each rule already kept. Each `define`
  walks every word to find the prelude's, and with 2,000 rules that walk
  heads the profile. Its total is therefore a square with a small factor, and the
  issue's criterion that the driver's is not is stricter than what it
  replaces.

### Reading a rule, from a text and from a branch

On the joined branch at `458ca0106`, which stores and syncs rules and names
a rule by its stored entity. In instructions, by the same means. Nothing of
the reading was changed.

At 400 rules a later form is 1.81 M, the first form of a word 5.4 M, the
first form of all 46 M and reading a rule 8.9 M, all as in the table above
within a tenth.

Where the 8.9 M of reading one rule from a text goes:

| Part | M a rule | of the whole |
|---|---|---|
| analysis of the lowered rules (`Analyzer::take`) | 2.5 | 28% |
| compiling them to look for shapes (`check::foresee`) | 1.4 | 15% |
| compiling them (`check::compiled_under`) | 1.4 | 15% |
| the rest of the check, and parsing the lowered rules as text | 1.0 | 11% |
| reading the rule as written (`lower::read`) | 1.0 | 11% |
| parsing the text | 0.4 | 4% |
| laying it out, its canonical spelling, its closure and the rest | 1.3 | 15% |

So 70% (6.3 M) is one step: the driver prints its lowered rules as a
document, and the whole check of a document reads them back. The engine's
own compile is 1.7 M of that, for two compiles of each rule.

A document checked against a branch that stores 100 rules
(`syntax_rules::check_on`), each form of another word:

| Document | Whole check | of it reading rules | Time |
|---|---|---|---|
| no stored word | 10 M | 0 | 2.2 ms |
| one word | 25 M | 16.5 M | 7 ms |
| 20 words | 269 M | 154 M | 62 ms |
| one form, a chain of 5 words | 216 M | 153 M | 50 ms |

With 400 rules stored the times are the same within the noise of the clock
(8 ms for one word, 56 for 20).

- **It is not a cost of a cold start.** A check reads only the rules its
  words lead to, never all that are stored, so a branch with many rules
  opens no slower. But **every check reads them again**: `check_on` begins
  with an empty `Branch::syntax_rules()` and builds its `Rules` from
  nothing, and the third check of a document takes as long as the first.
- **A chain reads its rules once for each step.** `stored::evaluate` builds
  the `Rules` of all words found so far each time a step brings a new one,
  so the reads grow with the square of the chain. Five steps cost as much
  reading as 20 words side by side.
- **Storing a rule reads it about three times**: 36 M a rule, of which 7 M
  reading the text's rules together, 20 M reading each alone, and 8 M
  reading them again to evaluate.
- Each check compiles again, too, the rules laid for its words, since what
  the driver keeps goes with its `Rules`.

Of three ways to spend less, two are built (below) and one is left: **give
the engine the lowered rule and not a text of it**. Its bound is about 4.9 M
of the 7.5 M a rule takes now. It takes the refusals of the check with it,
which would have to be asked for some other way. It would leave a first reading
above "within twice" of the old `define` (78,000) all the same.

### What a check holds for the next

`syntax_rules/reading.rs`, on `875e43c1f`. In instructions a check, and in
time, of the documents above, 100 rules stored:

| Document | Every check before | The first now | Each after it |
|---|---|---|---|
| no stored word | 16 M | 23 M | 16 M |
| one word | 37 M, 7 ms | 35 M, 7 ms | 17 M, 2.3 ms |
| 20 words | 268 M, 35 ms | 238 M, 30 ms | 63 M, 7.3 ms |
| a chain of 5 words | 225 M, 48 ms | 204 M, 43 ms | 28 M, 5 ms |

The documents claim 20 relations here, so the first row is higher than the
one above. *Before* is the first check with nothing held and forms compiled
twice; its first row is a later check, and the first now has the caches of
the process to fill.

- **What is held is a set of rules read together**, not a rule. How one is
  lowered depends on what the others conclude, and some are refused only
  beside each other, so a rule held alone could answer by another set's
  reading. The set is told by the entities of its rules in the order they
  were read, and by the evaluator. The order is part of it, since of two
  rules refused together the newer goes. The claims are made of the rules,
  so they need no place in it.
- The rules set aside are held with it, each with why, so a check that reads
  nothing warns as one that does. Approvals are not: each check asks the
  branch.
- It is held by the environment, as the node cache is, and so shared by the
  checks of a replica. At most 16 sets, and 256 rules in all: 16 sets of 20
  took about 85 MB, a quarter of a megabyte a rule. A document that uses
  more than 256 stored rules is read at each check, as before. The other way is
  to hold the last set whatever its size, and keep its memory.
- **A form is compiled once** where its document defines no shape, whatever
  the document. The look for shapes hands on what it compiled. Reading a
  rule went from 8.9 M to 7.5, and storing one from 38 M to 33.

What a later check of 20 words still spends: 27 M finding the rules on the
branch, 26 M checking what the forms come to, 5 M expanding.

### A chain, read once

`syntax_rules/ahead.rs`, on `1bbe349e9`. A template says which operators it
can write, so before any rule is read those are looked up, and those their
templates write, and the whole set is read once. The same documents, 100 rules
stored, in instructions:

| Document | First check, by steps | First check, read once | Each after it, before | Now |
|---|---|---|---|---|
| a chain of 5 words | 203 M | 77 M | 28 M | 24 M |
| 20 words, no chain | 238 M | 238 M | 63 M | 63 M |
| one word, whose other shape writes 5 words never reached | 46 M | 81 M | 19 M | 26 M |

By the clock the chain's first check is 17 ms, from 43 to 64.

- **It costs where a template writes what no form comes to**: about 7 M a
  rule in the first check, and 1.4 M in each later one, which looks them up
  and copies what it found. A step of a chain costs about 30 M more read by
  steps, so it loses where a document leaves unreached more than four rules for
  each step it takes.
- **An unreached rule may change nothing.** What the rules an author's
  relation joins say is found with them, so no other rule is lowered
  differently. Two things could differ, and where either can the answer is
  not used and the rules are read by steps: a rule that reads what others
  conclude of a form, which any rule may change, and a rule the driver
  refuses, which may put another out. With every rule reached neither
  matters, and the answer stands.
- **A lookup that fails** may be of a word no form comes to, so it fails no
  check: the rules are read by steps, and only a lookup those need is an
  error.
- More than 256 rules are read by steps, since no set of more is held.

The other way was to read by steps and keep each step's set, which costs the
chain its first check. That is what it was.

### A caution

One caution on the fixture's figures. `Rules::define` keeps one rule a
word, and what keeps several is private on integration, so the fixture's
rules are loaded as a prelude's are, whose matching is not counted
against a bound. The rows for `define` and the many words are of ordinary
rules; `app/do` inside them is not.

## Calls taken here

Each can be turned around by editing one entry of `corpus.rs`.

- One rule that gives several forms is the map form with several
  conclusions. The other way is a rule for each form, which cannot share
  the variables of its own between them, and which warns of itself (#1692).
- `app/do {}` is refused. The other way is to keep `(induce {})`.
- Results are compared without `:name` and without empty sets, a refusal
  only as a refusal. The driver words refusals its own way, and holding it
  to the old words would be a port of the wording.
- The corpus is an example of the crate and not a test, since `tests/`
  needs each file named in `suite.rs`, which others are changing.

- A refusal has no code. The guide says what an error is, a reason and the
  part it is about, so `(refusal ?who "…" :app/keyword-greeted)` becomes
  `{:at ?who :reason "…"}`. Nothing in the libraries reads a code but
  `syntax/expand`, which gives it back as the kind of the refusal. An
  optional `:code` can be added later without changing a rule that has none.
- "Within twice" in #1462 is of the same rule in the map form, the cheaper
  of the two to define and so the stricter target.

## The removal

Asked for by Irakli on 2026-12-25, which also answers the one question this
document had for him, whether a form may take twice as long to expand: "We can
do a slow version then optimize, but two expanders aren't the route."

None of what the driver could not do holds the removal up, because of what he
said the same day: "macros for core forms could be builtin to speed those up".

| What was missing | What was done | What a rule needs first |
|---|---|---|
| A claim for `concept` | `concept` is Rust (`phase/expand/word/concept.rs`) and gives its claim as before | The claim inferred from what the premises read, or a rule that gives one beside its `deduce`; and one of `concept` and `deduce` stays Rust, since rules are written with them |
| `max-field`, `min-field` | Part of the same module | The elector on the relation's claim (#1413) |
| `effect` on the engine alone | Rust (`word/effect.rs`) | The engine alone reading a gathered set beside other members |
| `deduce` of a head, `deduce*` | Rust (`word/deduce.rs`), until the last use is rewritten | Nothing: they go (#1625) |
| `view/html` | A built-in macro, as it was (`phase/view.rs`) | A rule that checks a tree of any depth (#1238) |
| `syntax/expand` inside a query, with no session | Expands Dialog's own words, as before | The rules in force handed to it |

The other way was to write each word as a rule now. It was not taken: the first
two cannot be, and a word evaluated by the engine is slower in every document.
Each word is one module and one line of a table (`phase/expand/word.rs`), so
making it a rule later takes out both and touches nothing else.

**One thing is lost.** `syntax/analyze`, a formula a query calls on the text of a
document, expanded by the rules that text defined. It is given facts and no
branch, so it cannot ask the engine. It refuses such a rule and says why. Only
tests of this repository use it that way. To give it
back, a query has to be able to evaluate rules inside a formula.

**One thing decided earlier is not built**, by the driver or by this: a rule
about syntax that an expansion gives is in force for its own document ("Same
document", 2026-12-23). It is refused.

**What an author notices**, found by running the expander's tests on the driver.
All of it was so on the joined branch already, wherever a document was checked
against a branch:

- A rule for one of Dialog's words, or under `view/`, is `Error::Refused`, no
  longer `Unnamespaced` or `Builtin`.
- A document with a refused rule says that refusal alone. Its other forms are
  not looked at until it is mended, unless the document is checked form by form.
- A `deduce` with a `:name` that a macro gives does not declare its relation. One
  written by hand never did; a `concept` does, either way.
- `:description` on a rule about syntax is refused, as the stored form has no
  place for it.
- An expansion that is one variable is written without the backtick, `?form`.
  With it, the rule is refused, saying so.
- A form nested deeper at each step is refused for its depth, 128, and not as
  endless. The bound of 32 steps is of one chain, so a rule that gives 33 forms
  at once is no longer refused for it; the bound on size holds.

**On the engine alone** (`SYNTAX_EVAL=engine`), seven of the tests moved to the
driver fail, by limits `engine-gaps.md` lists: a pattern of more than three keys
a form may leave out, which the core-form fixtures have, a template that writes a
whole part once for each part, and the words of the refusal of a form nested too
deep. The driver's usual way passes them all.

What became of the tests:

- **Moved to the driver:** the cases of `inner_forms.rs`, `rule_relations.rs`
  and `match_bound.rs` that say what a form means, and every other test that
  wrote a macro, through `tests/support/driven.rs`.
- **Both fixtures** hold the rules in the spelling the driver reads.
- **What the expander gave** for the forms that `syntax_rules_engine.rs`
  compared it on is kept as `tests/fixtures/expander-before.json`, written by the
  expander at the commit before its removal, and the driver is held to it.
- **Dropped:** `spike_engine.rs`, whose finding is the driver; the bound on
  trying a set pattern in every order, as such a pattern is refused where it is
  written; the budgets of a document's walks; the refusal of a rule named
  `concept` (#1481); and the timing beside the expander, whose numbers are above.
