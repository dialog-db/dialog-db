# The three phases, and what passes between them

**Decision:** what the parser, the analyzer and the compiler each take and give, so each can be asked for apart and later stand behind a formula or a resolver. **For:** every phase reachable from the query engine (maintainer, 2026-11-12), and an editor that asks what a name meant.

Decided by the maintainer: there are three phases and a command over them; the analyzer may be a resolver; a macro resolves its names when it is defined. The shapes below are the agent's, built in `rust/dialog-notation` and open to change.

```
 text ──parse──▶ syntax tree ──analyze──▶ analyzed tree ──compile──▶ what Dialog-DB runs
                 as written,              every form a rule          statements, rules,
                 names unresolved         of the primitive forms, names       queries
                                          resolved, and a table
                                          of what each name meant
```

| phase | takes | gives | reads the database |
|---|---|---|---|
| `parse` | text | a list of trees: applications, variables, constants, references, structs, tuples | no |
| `analyze` | trees, and the definitions in force | the analyzed trees, each a rule of the primitive forms; the name table: each name written and what it resolved to, or that it did not; diagnostics | yes: the definitions. Today they are held by the analyzer in memory |
| `compile` | an analyzed tree | steps: assert, retract, issue, deduce, induce, query | no |

Named by the maintainer: what analysis gives is the **analyzed tree**. What is the same in every phase is the tree. The notation as parsed (`Form`) is the parser's own and what a tree is printed as; nothing after `parse` reads it.

## Stages

Each ends with the tests passing.

1. **The boundary.** `parse`, `Analyzer::analyze` and `compile` take and give trees. Done.
2. **The compiler reads the tree.** `primitive.rs` and `compile.rs`. Done: neither names the notation as parsed, and a reported row is a tree.
3. **The analyzer reads the tree.** Patterns and templates match and fill trees; the walker walks trees. Done: nothing after `parse` names the notation as parsed.
4. **What was written, beside what was said.** Each phase gives its result and a mapping of what the result left out, and a printer takes both back to the source. See below.
   - Done, the parser's part: `parse_written` gives the trees and `Written`, the mapping; `print(trees, written)` gives the text, the same bytes for the prelude and both examples. A warning says the way to its form and an analyzed tree says which tree it came of, so the notebook says `5:1: warning: …` and where a refusal by the compiler is.
   - Done, diagnostics: the analyzer does not stop at a refusal. It goes to the end of the document and gives every refusal and every warning as a diagnostic, each with a severity and the way to the form it is about, for a language server to show. A document with a refusal in it is refused whole: nothing of it comes back analyzed and none of its definitions is kept.
   - Done, the other two phases: the parser goes on past a refusal and says each with its span; `check(analyzer, text)` runs the three phases and gives what the text compiles to and every diagnostic with a span. A later phase does not run on what an earlier one refused.
   - Not done: a refusal by the compiler is placed at the tree it came of and no closer; a reported row is still printed by label and not in the order asked; printing from the analyzed tree and from the compiled form.
   - Done, descriptions: `description:` is out of `concept`. What the comments about a form say is the `description:` of each analyzed rule that came of it. Dialog-DB keeps none of it, so nothing can be found by it yet.
5. **A pinned reference and the name table.** A resolved reference is the name and the entity it meant where it was written.

## The mapping, and printing back

Decided by the maintainer, 2026-11-12: there is a form that takes the analyzed tree and gives the source, and the test is that it prints the original; the same from the compiled form. The compiled form carries none of the mapping. The mapping does not hold the source: that is cheating. It holds what was named what, which invocation needs anyway, and the order things were written in, so they are easy to arrange back.

```
 text ──parse──▶ syntax tree   + written   each label's place in the order written, each
                                           name and number as spelled, where each node is
      ──analyze─▶ analyzed tree + origin    which definition was applied at which node, and
                                           what each name resolved to
      ──compile─▶ compiled form + sites     which analyzed node each rule, premise and
                                           variable came of

 print(syntax tree, written)                    says the text
 print(analyzed tree, origin, written)          says the text
 print(compiled form, sites, origin, written)   says the text
```

A macro call is not in the analyzed tree: after `(query (todo ?t text: ?x))` only `?t` and `?x` are left. It does not have to be held either. A definition is a pattern and a template, and both run both ways: matching the template against the analyzed node gives back what the pattern's variables took, and filling the pattern with them gives back the call. So `origin` holds which definition was applied where, and beside it only what the template threw away: a part the pattern bound and the template did not use.

| lost at | what | held as |
|---|---|---|
| parse | the order of labelled parts | a permutation a node |
| parse | `of:` written or left out | where `of:` is, in the node's order |
| parse | a number's digits, a text's escapes, a struct's key written as a label or not | the token as spelled, a node, only where a printer would spell it otherwise |
| parse | where a node is in the text | a range a node |
| parse | a comment | its text, on the node it is about. Decided by the maintainer: comments matter more than anything else here, to document source and to find things by their documentation. A comment is not derived from anything, as a name is not, so holding it is not holding the source |
| parse | space between tokens | not held, and not needed: it is what lies between where one token ends and the next starts. So the test is the same bytes. Two things are lost: space at the end of a line, and a tab, which is written as a space |
| analyze | the call a definition was applied to | the definition, by entity, at the node; what its template dropped |
| analyze | the name a reference was written as | the name, beside the entity |
| analyze | the names a template's own variables were given | derived from the site, as now |
| compile | which rule, premise and variable is which node | a path a compiled part |

Built as the maintainer decided it:

```
 ; about the concept                      above a form: about the form below
 (concept (todo ?t
            ; about text                  above a label: about the part under it
            text: ?x  ; about text too    ends a line a form ends on: about that form
            list: ?l)                     
   (xyz.todo ?t text: ?x list: ?l))  ; about the concept too
```

A comment after a bracket that opens or after a label ends no form, so it is about what is below. A comment no form is below and none ends before, before a closing bracket or at the end of the text, is kept on what it is inside.

Proposed by the agent, not decided: this table; that order is held a node and not once a definition, since a call may write its labels in another order than the definition does; that a comment with a blank line under it is about the document; that what a comment says of a concept, a rule or a labelled part is what Dialog-DB keeps as its description, and is kept as a fact so it can be found. Decided by the maintainer: a comment is metadata on the form below it and takes no place among the parts, and `description:` does not belong in a concept.

## Not in these stages

- A template that holds the entity of what it names, with the name beside it (decided 2026-11-12): needs a definition to have an entity, and a group that refers to itself named as one unit.
- A kept form's relations to what it references: needs syntax kept on the branch, which waits on the composite value (#778, #748).
- The phases behind a formula and a resolver in `dialog-query`, and `(dialog/evaluate (source "…"))`.
- An application lowered to a query of the definition's concept, in place of the reads it stands for.

## Every phase as a query

**Decision:** how a notebook cell parses a text, gets its diagnostics and gets completions with ordinary `select`s, and what dialog-query needs for that. **For:** the maintainer, 2026-11-26: "I also want us to manifest LSP we talked about through query engine … it would not be a separate thing but rather leverage regular queries utilizing formulas and resolvers to do it." It is his decision of 2026-11-12 (claims: "every phase is available to the query engine"), decided and not built. **Not decided:** the matrix below, for the maintainer.

**Renamed, 2026-12-08, by the maintainer:** "Should be syntax/read not notation/read." The formula written `notation/read` below is `syntax/read` in the code, the same cells; the text below keeps the name it had when it was written. **And, 2026-12-08, the supervising session's call on his behalf:** `notation/analyze` is `syntax/analyze`, so every phase a query asks is in one `syntax/…` family; it is still the temporary analysis over in-memory definitions described below.

**Built, 2026-12-08: `syntax/expand`.** The expand phase by the prelude alone, a formula: `tree` in, one row out, `expanded` (the claim a form declares, then its core form, each as data) and `said` (a refusal, a record of `code`, `message`, `path`). A refusal is a row, as `syntax/analyze` says one, so a query over many texts answers for each. It is the one phase after read that is a function of its input alone today: resolving needs the claims in force, compiling and showing back need a primitive form or an engine rule as a value, which the "three typed names" proposal below leaves open (`rust/dialog-notation/src/supplied.rs`, `tests/supplied.rs`).

### What the code is today

Read at `87e56fdc0`; facts unless marked.

- Formulas are a closed set: `define_formulas!` in `dialog-query/src/formula/query.rs` lists every one, and `FormulaQuery` is an enum of them. `dialog-notation` depends on `dialog-query`, so it cannot add one without a change below it.
- A formula yields any number of rows for one row in: `Formula::compute` returns a `Vec` (`formula.rs`). A diagnostic a row, a completion a row, needs nothing new of the shape.
- A pure formula may keep its outputs: `#[formula(cached)]` keeps them by its input values in a cache the environment holds (`formula/cache.rs`).
- A resolver, by its admission rule, selects only from content-addressed storage (`resolver.rs`): what is read from the branch head is a scan, which records demand. So nothing that reads the definitions in force is a resolver; it is a scan, and a formula fed by one.
- The definitions a document's forms are checked against are held by `Analyzer`, in memory, across the documents it has checked (`expand.rs`). The driver installs compiled rules and keeps no concept, query or macro on the branch (`apply.rs`). The 2026-11-12 blocker, "the analyzer reads definitions from memory, not the branch", holds.
- The parser and the analyzer (`form.rs`, `syntax.rs`, `written.rs`, `expand.rs`) import nothing from `dialog-query`; the analyzer calls the crate's own `compile` module (`write_refusal`, `DESCRIBED`), which does. Diagnostics are `Diagnostic { severity, message, path, span, refusal }`, a span's column counted in characters (`written.rs`); an editor speaking LSP counts UTF-16 units by default.

### How a cell writes it

Proposed spellings, the agent's; the names are open.

```clj
; (a) parse: a row a form, its tree a composite value a pattern can read
(select (cell/form of: ?f at: ?n tree: ?tree)
  (xyz.cell/source of: cell:1 is: ?src cardinality: :one)
  (notation/parse text: ?src at: ?n tree: ?tree form: ?f))

; (b) diagnostics: a row a diagnostic
(select (cell/diagnostic of: cell:1 from-line: ?fl from-column: ?fc
                         to-line: ?tl to-column: ?tc severity: ?s code: ?k message: ?m)
  (xyz.cell/source of: cell:1 is: ?src cardinality: :one)
  (notation/check text: ?src from-line: ?fl from-column: ?fc to-line: ?tl
                  to-column: ?tc severity: ?s code: ?k message: ?m))

; (c) completions at a place: what the text expects there, from the formula,
;     and the candidates the branch holds, joined
(select (cell/completion label: ?l kind: ?k detail: ?d)
  (xyz.cell/source of: cell:1 is: ?src cardinality: :one)
  (notation/complete text: ?src line: 3 column: 7 label: ?l kind: ?k detail: ?d))
```

What each reads. (a) is the text alone. (b) and (c) are the text against the prelude alone, as the formula is pure: refusals of the text as written (names, wrappers, shapes, a read's `...`, a view's markup) and the words of the notation. What a document checks against the branch, the concepts, queries and macros it uses, is not in the text and is not a formula's to read. Where it is needed, an unknown concept's diagnostic or a concept's labels as completions, the formula yields what the text uses at a place (`notation/use`: a name, a kind, a span) and the query joins it with a scan of the definitions on the branch: unknown is `unless` a definition holds; candidates are the definitions that do. That needs the definitions on the branch, which the driver does not write today.

### Approaches

| Decision: how `notation/*` reaches the query engine, for: a notebook cell parses, checks and completes with `select`s |
|---|---|---|---|---|
| criterion \ approach | A. Status quo: `check(analyzer, text)` from Rust, beside the queries | B. An extension point: dialog-query evaluates a formula an embedder registers by name, in queries only | C. Below the engine: the parser and the analyzer move into a crate dialog-query depends on, their formulas built in | D. The notation's own driver evaluates `notation/*` premises and lays their rows for the engine, as it lays a write's rule (`TransactionQuery::with_rule`) |
| a cell asks with a `select`, a view and a subscription alike | 🔴 a separate API | 🟢 a formula like any other; `Live` re-asks it | 🟢 | 🟡 a `select` and a view through the notation's driver; an engine query or subscription that did not come from the notation cannot |
| a replica or a rule that does not have the notation | | 🟢 a stored rule holding one is refused, so no replica holds a rule it cannot run | 🟢 every replica has them | 🟡 only the notation's driver runs them |
| what changes in dialog-query | none | 🟡 a `FormulaQuery` variant evaluated through a registry the embedder fills, with each formula's cells known when a query is planned | 🔴 a new crate below the engine, and the analyzer's calls into `compile` cut first | none |
| sound: rows are a function of the inputs, demand recorded for what is read from the branch | | 🟢 pure formulas; branch reads stay scans in the same query | 🟢 | 🟢 |
| wasm, and the engine with no notation | | ? a registry filled at start in a browser worker: not tried | 🟢 | 🟢 |
| cost of a keystroke | each cell's `check` is the caller's | 🟢 the changed cell's formula runs again; the others hit the formula cache | 🟢 the same | 🟡 the driver computes again what it laid, a cell at a time |

Recommendation, the agent's: **B**, queries only, the formulas pure. It is the smallest change that makes `notation/*` an ordinary formula wherever a query runs; C is B with a crate split it does not need; D answers only what comes through the notation's driver, which is not "not a separate thing". The branch-dependent half (definitions on the branch, joined) is a later step either way.

**Corrected, 2026-11-26.** B as written above rested on a claim the engine contradicts: that an embedder's formula can stand in any query and be refused only in a stored rule. In dialog-query every query of several premises is a rule (`Application` is implemented for a concept, attribute queries, a fold and a resolver only), and even a rule laid over one query only is written as facts and read back from its body (`TransactionQuery::with_rule` asserts it into the query's changes). So a query's rule and a stored rule are one mechanism. Two ways to make B sound were put to the coordinator: B1, bodies that name an embedder's formula, with the registry passed to every place a query reads a rule back and a refusal at commit; B2, a query of premises that is no rule, an embedder's formula allowed there alone and refused at rule compile.

**Decided, 2026-11-26.** B2, by the coordinating session on the agent's recommendation: the refusal sits at rule compile, where no stored or laid rule slips past; no registry is threaded through rule hydration, where a missed site would be a silent no-rule; nothing about the parser's behaviour is frozen into what replicas store. Built in dialog-query as `Extension`, `Extensions` (a value the embedder owns, no global) and `PremiseQuery`, on its own pull request. **What B2 gives up:** a `notation/*` formula can never stand in a rule, so a command a rule answers, the maintainer's `(dialog/evaluate (source "…"))`, cannot reach the notation this way. That would take a formula every replica has, with its behaviour versioned in what a replica stores: the door is described here, not built, and not closed. A select or a view over a premise query is evaluated again in full when what it reads changes, not maintained incrementally.

**Superseded, 2026-11-26: built on #900.** The engine owns the names and the cells, `notation/read` (a formula: `text` in, a row a form out) and `notation/analyze` (a resolver: a document's `forms` in, a row a thing said out, `at` naming the form), and their code is supplied to the environment a query runs in (`dialog_query::supplied`, `Holds`), not registered as an `Extension`. A rule holding either is refused at rule compile; a premise query, which needs no entity, asks them.

**Built, 2026-11-26** (`rust/dialog-notation/src/supplied.rs`, `tests/supplied.rs`): `dialog_notation::supplied::supply(env, analyzer)` holds the notation's code in `env`.

- **read** (`Read`, the crate's reader): a row a form [`parse_document`] reads, `at`, `tree` (`Syntax::value`), and its range, a line and a character from zero, the character in UTF-16 units. A document asks it in a `select`, or a `query` a select asks, alone: such a report compiles to a `PremiseQuery` with no rule (`asked` in `compile.rs`), read by `answer`, `Live::select` and `Live::standing`; a rule, a write's premises and a view's layer holding it are refused, saying it is asked in a `select` alone. What a query gathers beside it is gathered in memory.
- **analyze** (`Analyze`), **temporary**: the forms decoded from their values and analyzed together by a clone of the `Analyzer` given to `supply`, against the definitions that analyzer held then. A row's `at` is its form's place; `path` the way into the form, a list (a natural for a part with no label, `label:`, `operator`, `key N`, `value N`); `code` the refusal's kind as a word. A value that is no form is said to be one at its place. It reads nothing through `Facts`. A document does not ask it: its `forms` is a list of trees, and how a document gives one is the maintainer's decision below (no fold gathers an ordered list, and a quote gives the forms a document writes, not a text's), so it is refused there, naming that. A query built in Rust gives it a constant list.

What a real `notation/analyze` needs before definitions are facts: nothing it can be built on. Its answer depends on the definitions in force, and while they are in an `Analyzer`'s memory, (1) what it says does not move with the branch: a subscription over it is not told when a definition changes, since no read of a definition is demand; (2) it is not a function of the revision, so two replicas holding the same facts are told different things; (3) it reads the definitions of whichever analyzer was supplied, the embedder's choice, not the query's. Each goes once the definitions are facts the analyzer resolves through `Facts` at the query's revision (`definitions-plan.md`, steps a to d; `design-boundary.md`, step 4). The temporary one is there so the pipeline can be driven end to end meanwhile; nothing should be built on what it says of definitions outside the forms given.

**Open, for the maintainer: how `notation/analyze` gets a document's forms.** Asked 2026-11-26; nothing is built for it.

**First, the LSP path works today with nothing new, in two queries the host makes.** (1) A premise query of `notation/read` with the cell's text as a constant gives a row a form: `at`, `tree`, its range. (2) The host puts the trees in order of `at` into a list and asks a premise query of `notation/analyze` with that list as its constant `forms`; each row's `at` names the form, so its range is the read's row of that `at`. `tests/supplied.rs` asks each of the two on an empty branch. What it does not give: a range for the part of a form a diagnostic is about, since `path` is a way into the tree and the read's rows carry each form's range only; a diagnostic is placed on its whole form. And the second query's input is a new constant per keystroke, so it is asked afresh, not kept standing. What it lacks is only a document spelling it as one `select`.

For one `select`, three ways, each three lines:

- **An ordered-collect fold in the engine.** A fold that gathers a group's values into a list in the order of another field, `(list ?tree by: ?at)`, so one select reads and gathers, and a premise query, or a second one, analyzes. It is engine work in `reduce.rs` (an aggregator whose state is ordered, where `Distinct` sorts by bytes) and a notation spelling; nothing a replica stores changes. It also has to say what a fold feeding a premise in the same query means, which a premise query does not do today: the gathered list is the input of a later premise, so it is a query in two stages, not one.
- **Quote** (`design-quote.md`), **built 2026-11-30**. `'(…)` is the form as data, equal to `notation/read`'s tree, so a document can give forms it writes as a constant list, `forms: ['(concept …) '(rule …)]`; the refusal of `notation/analyze` in a document is what still stops that. It serves a document analyzing forms it writes, not a cell's text: the text is data, and a quote is written source, so it does not by itself close the notebook's case.
- **`notation/analyze` also takes `text`.** A second input cell, `text`, read by the analyzer's own reader, so `(notation/analyze text: ?s code: ?k at: ?n)` stands in a select beside the cell's read. It is the smallest: the engine's cells and one branch in the implementation. It is two ways to say one input, and an analysis keyed by text re-reads it, so the reader's cache should be its too. Its `at` and `path` are then of the forms of that text, which places a diagnostic as `notation/read`'s rows do.

**Proposed, 2026-11-30: three typed names in place of `notation/pipeline`.** The coordinator asked for it after the review of #911. A design note, not built; the agent's. The maintainer's requirement is parse, analyze and compile pipelined in a rule, nothing in between stored or separated by ticks. Whether that rule is stored and synced was his open question; his answer, 2026-11-30, is below ("Every rule should be storable and syncable"). Every input and output below is a declared cell with a declared type, and no cell holds a phase name or Debug text.

The shape: each name gives **one row** for its input, holding lists, so the next premise takes the whole of what the last gave and nothing has to gather rows:

```clj
(notation/document text: ?text forms: ?forms ranges: ?ranges read-said: ?r)
(notation/analyze forms: ?forms analyzed: ?analyzed origin: ?origin said: ?s)
(notation/compile analyzed: ?analyzed origin: ?origin steps: ?steps said: ?c)
```

| name | in (required) | out, each one value | what the next one needs of it |
|---|---|---|---|
| `notation/document`, a formula | `text`: text | `forms`: a list of trees, in the order written, each what `notation/read` gives as `tree`; `ranges`: a list, one range record `{:start-line :start-character :end-line :end-character}` per form, the same order; `read-said`: a list of what the reader refuses, each a record `{:at :severity :code :message}` | `forms` is `notation/analyze`'s input as it stands; `ranges` is how anyone places what is said, by `at` |
| `notation/analyze`, a resolver | `forms`: a list of trees | `analyzed`: a list of the primitive trees the forms come to, each `Syntax::value`; `origin`: a list of naturals, the form each analyzed tree came of; `said`: a list of records `{:at :severity :code :message :path}`, `at` a form's place and `path` the way into it (as today) | `analyzed` and `origin` are `notation/compile`'s input; `said` and the read's `ranges` place a diagnostic |
| `notation/compile`, a formula | `analyzed`, `origin`: as analyze gives them | `steps`: a list of step records, each `{:at :kind :step}`, `kind` one of `:deduce`, `:induce`, `:assert`, `:retract`, `:select`, `:query`, `:view`, and `step` the step as the engine reads it from data: a rule's descriptor as a `dialog.rule/source` holds it, a statement as `ConceptStatement` serializes, a query as `ConceptQuery`/`PremiseQuery` do; `said`: what compile refuses, as analyze's | a step record is data the engine already reads back (a rule from its body, a statement from its fields), so whoever runs the steps deserializes them; no Debug text, no `syntax:result` entity |

What each needs, and what is open:

- **`notation/document` beside `notation/read`.** Today's read gives a row a form, which a document cannot gather into a list (no ordered-collect fold). A second name that gives the whole document as one row is the smallest change that composes. `notation/read` stays for a select that wants a row a form. Fact.
- **`notation/analyze` reads definitions through `Facts`**, at the query's revision, so what it says follows the branch and is the query's demand (`#900`'s `Facts`). That is what replaces today's temporary analyzer, and it needs definitions as facts first (`definitions-plan.md` a to d). A concept the document defines is in its own `forms`, so analysis takes the document's definitions from the forms and the rest from `Facts`. Its `forms` cell is today's; its outputs change from a row a diagnostic to one row of lists, which breaks #900's declaration: a minor version, and the `at` per row moves into each `said` record.
- **`notation/compile` is pure**: a function of the analyzed trees alone, as `compile` is today, so a formula, not a resolver, and cacheable by its inputs as the reader is.
- **A step record's `step` is the engine's own data form.** Hypothesis: every step the compiler makes has one today (a rule's descriptor, `ConceptStatement`, `ConceptQuery`, `PremiseQuery`), and a composite carries it; to confirm, round-trip each `Step` variant through a composite and back. A view's `Plan` has no data form today; it is left out until it has one, or the view step stays the notation's.
- **In a rule.** All three in one rule body is what the maintainer asked for. Today the engine refuses a rule holding a supplied formula (`TypeError::SuppliedInRule`). What storing and syncing such a rule takes is the next part.
- **Intermediates not stored**: the lists are values bound within one evaluation of the body, not facts, so nothing is written between the three; a rule's head decides what, if anything, is written of `steps` or `said`.

**Answered, by the maintainer, 2026-11-30: "Every rule should be storable and syncable."** And: "We assume that the notation thing would be in all the replica ... it is not an optional dependency." So a rule holding `notation/*` is to be stored and synced as any rule is, and the reader, the analyzer and the compiler are treated as built-ins: a change to what they give is a change to what stored rules mean. What follows is read from the code at `feat/notation-poc` with main `771eb9a6f` merged; each point says whether it is a fact or a hypothesis.

**(a) How a supplied premise is spelled in a rule, and what storing one changes.**

- Fact. A premise asking `notation/read` is spelled as any formula's: `{"assert": "notation/read", "where": {"text": …, "tree": …}}` (`#[serde(rename = "notation/read")]`, `dialog-query/src/formula/query.rs:62`), and `notation/analyze` as any resolver's. A descriptor holding one decodes today (`it_reads_a_declared_formula_written_as_data`, `supplied_tests.rs`); what refuses it is the analyzer, after decoding (`rule/analyzer.rs:452`, `AnalysisError::SuppliedInRule`, mapped to `TypeError::SuppliedInRule` at `rule.rs:289`).
- Fact. A body's format is chosen by one thing, whether the rule holds a pattern (`rule/body.rs:133-136`): format 5 if it does, format 4 if not. The formulas a body names do not enter it. So storing a rule that holds `notation/read` needs no new format: removing the `SuppliedInRule` refusal is the whole change to what is written. The descriptor is the same dag-cbor envelope, `{format, rule}`, as any rule's.
- Fact, by precedent. A release that does not know a formula's name does not read such a body, and the rule is inert there: the entry for `entity/derive` says "a rule that uses the formula `entity/derive` is read by no older release, which does not know the formula" (`CHANGELOG.md`, Unreleased, compatibility notes), and no format moved for it. Every release before #900 is such a release for `notation/*`.
- Follows from #903, not pinned by a test of its own: today a transaction writing a `dialog.rule/source` that holds `notation/read` is refused with `CommitError::InvalidRule`, since the body does not compile here. A body holding one that arrives by a pull is not judged and stays inert where it is read (#903's entry).
- What the format does not hold: which reader, analyzer or compiler a stored rule was meant with. That is (c).

**(b) Who supplies, so that no replica is built without it.** `Unsupplied` is a wiring fault; the question is where the wiring can be made impossible to miss.

- Fact. The implementation is read from the environment a query or a commit is performed with, through `Holds` (`dialog_query::supplied`). The environment is a type parameter, not a value the engine builds: `Branch::open().perform::<Env>` takes any `Env: Provider<Resolve> + Holds` (`branch/open.rs:35-37`), `Stack` opens through any `Env: OpenStackEnv` (`stack.rs:308`), and a query reads `Holds` through its `QueryEnv`, which delegates to the environment it was given (`session.rs:678`).
- Fact. **dialog-repository cannot depend on dialog-notation.** dialog-notation depends on dialog-repository under its default `repository` feature. With `dialog-notation = { path = …, default-features = false }` added to dialog-repository, `cargo metadata` refuses: "cyclic package dependency: package `dialog-repository` depends on itself", through dialog-notation's `dialog-repository` dependency. Cargo builds the package graph from every dependency, optional ones included, so turning the feature off does not help. Tried in a scratch worktree, not committed.
- Fact. **dialog-peer can.** Its dependents are dialog-baseline, dialog-diagnose, dialog-perf and dialog-soak; dialog-notation takes it only as a dev-dependency. With `dialog-notation` added to dialog-peer, `cargo metadata` resolves and `cargo tree` shows `dialog-notation` under `dialog-peer`. Resolution only, not built. The place would be the peer builder, where a peer's `Holdings` are made (`peer/builder.rs:834`): supplied there, the peer's state branch (`Opening`, `builder.rs:628`, which shares those holdings) and every query through the peer (`Peer`'s `Holds`, `peer.rs:620`) and its access walks (`AccessEnv`, `peer/access.rs:283`, through the operator's) have it.
- Fact. Supplied by the peer, these public ways still end up unsupplied:
  1. **Any environment an embedder writes.** Every `Branch` and `Stack` operation is generic over it, so any type with the providers and a `Holds` opens a branch, queries it and commits to it. This set is open.
  2. **`Volatile`** (`dialog-storage`, `volatile.rs:101`): its `hold` drops what it is given, so it cannot be supplied at all; `supply_read` on it is a no-op and every ask is `Unsupplied`.
  3. **dialog-baseline's `Replica`** (`replica.rs:73`): holds nothing, the same.
  4. **dialog-repository's own environments**, made with fresh `Holdings`: `MigrateEnv` (`repository/access.rs:104`, made at `:287`, `:449`, `:637`) opens and commits to the access branch, and `fetch.rs:426` makes one too. Not public, but they open branches, and they are in the crate that cannot depend on the notation.
  5. **Test helpers that make their own `Holdings`** (`dialog-query/src/helpers.rs:383`, `dialog-search-tree/src/helpers/blocks.rs:192`). The wrappers (`Counting`, `Interposing`, `Metered`, `JoinEnv`) delegate and inherit whatever they wrap.
- So, a finding, for the maintainer: **while the implementation comes through `Holds`, no crate can make an unsupplied replica impossible**, since the engine takes its environment from the caller and any caller can build one. A facade crate that supplies at construction covers the replicas it builds and no others. The arrangement under which no replica can be without it is the one where the engine holds the code itself: the implementations in dialog-query or in a crate below it, and `notation/read`, `notation/analyze` and `notation/compile` built-ins like `math/sum`, with no `Unsupplied` left. That is approach C in the matrix above, rejected on 2026-11-26 for its cost when the notation was not to be on every replica; the maintainer's answer removes that reason. Its cost, read from the code: dialog-notation cannot sit below dialog-query as it is, since its reader reaches the compiler (`syntax.rs` calls `crate::expand`, `crate::select` and `crate::compile` at lines 889, 981, 1253 and 2082) and `compile` builds dialog-query's types, so the reader and the analyzer would be cut out from `compile` first, or dialog-query would take the crate in. Not decided here.

**(c) How a built-in formula's change across releases is handled today: it is not.**

- Fact. Nothing a replica stores records how a formula behaves. A stored body names the formula; its format records the descriptor's shape (above). When a built-in's behaviour changed, the rule kept its identity and its answers moved: for #892, "a stored rule keeps its identity and now derives the rows its formula dropped; an older release still drops them, so a mixed fleet differs in what such a rule derives until every replica upgrades" (`CHANGELOG.md`, Unreleased, compatibility notes). Before it, in 0.4.0, `math/difference` came to yield an integer for integer operands, where "the difference used to be a non-match on underflow": the same rules, other answers.
- Fact. A formula new in a release is unknown to the older ones, and a rule holding it is inert there (`entity/derive`, above). That is the only line between releases the engine draws, and it is drawn by the name, not by behaviour.
- So, treated as built-ins, a change to what the reader, the analyzer or the compiler gives is a change to what every stored rule holding them derives, with no identity moving and nothing in the store saying which release derived which fact. Hypothesis: they change far more often than `math/sum` does; this branch's quote change (`65fcb2c93`) is one, since it changes what the compiler makes of `'form`. To confirm or refute: count the commits to `dialog-notation/src` that changed a test's expected tree, analysis or compiled step, against the commits to dialog-query's formulas, over 0.5.0 to now.

**(d) An inductive rule over a supplied premise.** The premise given was that derived writes are made by the committing replica and arrive elsewhere as plain facts. That is half of it.

- Fact. A replica that receives the premise's facts fires the rule again itself. `Branch::induce` "catches inductive rules up over `(watermark, head]`, the facts that entered the branch through pulls, raw commits, or a crash-interrupted instant" (`branch/transaction.rs:540-551`), and every transaction commit runs that catch-up first (`transaction/induce.rs`, module docs; `notes/inductive-rules.md`, item 4). The watermark is the replica's own, so the originator's derived facts arrive, and the receiver evaluates the rule over the same premise facts with its own implementation at its next commit.
- Fact. Where the receiver's implementation gives what the originator's did, its catch-up writes nothing: a durable head that leaves the view unchanged contributes nothing (the novelty check, `induce.rs` docs, step 3). This case is safe.
- Where they differ, a receiver on another release: its catch-up derives other facts from the same text and commits them. Under a cardinality-many head both derivations stay, side by side, and neither is retracted; under a cardinality-one head the receiver's replaces the originator's, and the two compete as any concurrent writes to one cell do. Follows from the two facts above; not pinned by a test.
- On upgrade nothing is derived again: a replica's watermark is past the facts it already caught up over, and induction fires forward only (`inductive-rules.md`, item 4). So what an old reader derived stays, under the new one's facts, with nothing saying which is which. The same as (c), made durable.
- Hypothesis, once `SuppliedInRule` is lifted (today no such rule compiles, so this cannot arise): a replica whose environment is unsupplied cannot commit once such a premise fact reaches it. Its catch-up evaluates the rule, the ask is `EvaluationError::Unsupplied`, and the commit's induction step returns its error (`induce::induce(…)?`, `transaction.rs:460`). To confirm: an inductive rule holding `notation/read`, its premise fact pulled into a branch opened on an unsupplied environment, then any commit; confirmed if it fails with the evaluation error, refuted if the rule is set aside and the commit lands.
- So an inductive rule over a supplied premise is safe while every replica that commits to the branch gives the same output for the same input, and only then. Releases that change the output split what the fleet stores, and a replica without the code stops committing. Nothing in the engine today prevents either; what would is not proposed here.

**Required of the change that lifts `SuppliedInRule`** (coordinator, 2026-11-30), so none is lost meanwhile:

- An unsupplied replica's commit with a rule over `notation/read` present: an inductive rule holding it, its premise fact reaching a branch opened on an env that supplies nothing, then a commit. It must be refused by name (the evaluation's `Unsupplied`, carried by `CommitError`), not panic and not skip the rule silently. This is the hypothesis above; the test confirms or refutes it.
- A deductive rule holding `notation/read`, stored, read back and answered on a supplied replica, and answered `Unsupplied` on an unsupplied one, never with no rows.
- A rule holding it written by a transaction on a replica that cannot compile it (#903) is refused with `CommitError::InvalidRule`, as today.


**Measured, 2026-11-26**, on #900 (`db9739e68` merged into `feat/notation-poc`), release build, one run on this session's machine (4 cores, Xeon 2.1GHz), harness outside the tree; a fact of this machine, not a gate:

| what | time |
|---|---|
| `notation/read` of `fixtures/todo.clj`, 57 lines (`Read::read`) | 1.8 ms |
| the temporary `notation/analyze` of its trees (`Analyzer::analyze`, parse included) | 3.0 ms |
| `check` of the same text, as `notation/check` was | 8.7 ms |
| a standing select of a query asking `notation/read`, after one cell's text changes, 1 / 10 / 50 cells of `todo.clj` | 3 / 25 / 98 ms |

What this says:

- The keystroke cost is still every cell: 98 ms for 50 is 50 reads, since a subscription over a premise query evaluates it again in full and a supplied formula's rows are not kept by their inputs. The 440 ms for 50 cells of `notation/check` is not comparable row for row: it ran `check`, analysis and declaration included, per cell; this is the reader alone, and no select runs analysis per cell (above).
- Of the 1.8 ms a read takes, parsing is 0.2 ms (measured before, `check`'s breakdown); the rest is making each tree a value and its range, which the cache below saves.
- **What the caching would take** (not built; dialog-query, its own pull request): in `NotationReadQuery::expand`, compute the reader's rows through the `FormulaCache` the environment holds (`formula/cache.rs`, as `#[formula(cached)]` does), keyed by the formula and the text, under a key type of the read's own so no formula shares its entries. The reader is a pure function of the text, so this is sound; a keystroke would then read one cell and find the other 49 in the cache. Hypothesis, to measure when built: the 50-cell keystroke falls from 98 ms to the cost of one read and 50 lookups plus the full re-evaluation's own work, a few ms. It is one function's body and a test that a second evaluation over the same text calls the reader once; half a day with the engine's gate. `notation/analyze` cannot be cached by its inputs alone once it reads definitions through `Facts`: what it read would have to be in the key, which is the engine's demand, not a formula cache's.
- **Built, 2026-11-30, on `perf/notation-read-cached`** (main `771eb9a6f`, not merged; bundle in `scratch/engine-patches/`): the reader's rows kept by the reader's supplying and the text, 128 entries of their own. Measured on this branch at `c77ec2b97` without and with it, three runs each, release: a keystroke's poll at 1 / 10 / 50 cells, 2.6 / 23.9 to 25.7 / 122.7 to 132.3 ms without, 2.6 to 2.8 / 5.2 to 6.4 / 20.9 to 22.3 ms with, and the reader called once a poll in place of once a cell. The hypothesis above ("a few ms") is refuted at 50 cells: what is left, about 21 ms, is the subscription evaluating the query again in full over 550 rows, which a cache of the reader does not touch.

**Narrowed, 2026-11-26.** The maintainer questioned the extension point, "it makes spaces tied to embedder where built-in formulas do not", then decided: "allowing to add formulas from other crate is reasonable same for resolvers for that matter. What I'm least convinced of is exposing this to every dialog user". So #894 keeps it for dialog's own crates: behind `dialog-query`'s `extensions` feature, off by default and hidden from the docs, with the rationale at the trait and at the rule-compile refusal. Cargo unifies features, so it is not offered and not stable rather than out of reach.

**Resolvers, on the same terms, not built.** A crate of dialog's own may supply a resolver as it may a formula, held to the same limits: in a premise query alone, no stored form, not offered to embedders. The engine's admission rule still holds for it: a resolver reads only content-addressed storage (`resolver.rs`). So an analyzer that reads the definitions in force is not a resolver of the branch head, which is mutable and read by a scan that records demand; it is a resolver only over a revision's tree, addressed by its handle, and a standing query must bind that handle again on every commit.

### Rows

Proposed, to be checked against what tonk's plugin consumes (forwarded by the coordinator):

- **diagnostic:** `from-line`, `from-column`, `to-line`, `to-column` (from zero), `severity` (`:error`, `:warning`), `code` (a stable word for the kind, `refused`, `reserved`, `unknown`, ...; today `Error`'s variant), `message`. Columns in characters, as `Span` counts them; if the plugin speaks LSP's default, UTF-16, the formula converts, and the rows say which.
- **completion:** `label`, `kind` (`:concept`, `:field`, `:form`, `:type`, `:attribute`), `detail` (a concept's head, a form's shape), and the span it replaces.
- **form:** `at` (its place among the forms), `tree` (the tree, `Syntax::encode`, a composite value), and its span.

### From #911, not built here

Ported 2026-11-30 from `origin/feat/notation-query-pipeline` at `dbfe4d922` (#911), documents only: of #911's code the poc took the quote change alone (`65fcb2c93`). What follows is #911's text as it stands there, describing #911's code, which the poc does not have.

**Calling the phases from a query** (#911, `design-pipeline.md`):

```clojure
(select (syntax/parse "(select (xyz.note/text of: note:1 is: ?x))" is: ?forms))
(select (syntax/analyze '(select (xyz.note/text of: note:1 is: ?x)) is: ?analyzed))

(assert (xyz.syntax/source of: syntax:example
  is: "(select (xyz.note/text of: note:1 is: ?x))" cardinality: :one))

(query (pipeline/inspect ?example is: ?result)
  (xyz.syntax/source of: ?example is: ?source)
  (syntax/parse ?source is: ?forms)
  (syntax/analyze ?forms is: ?analyzed)
  (syntax/compile ?analyzed is: ?steps)
  (is ?result {:forms ?forms :analyzed ?analyzed :steps ?steps}))

(select (pipeline/inspect syntax:example is: ?result))
```

> The reader returns an ordered list of syntax values. The analyzer accepts one form or a list and returns a record with lowered `forms` and source `declarations`. The compiler takes that record, an analyzed form, or a list of analyzed forms and reports each step's kind, form index and preview. Each phase can project `diagnostics:` beside `is:`. Analysis can take an explicit `context:` list of preceding source texts. Parsed and analyzed forms are ordinary composite values. A top-level assertion can take them straight from its premises, and a later query can read them back. To apply a saved analyzed value, a host calls `check_analyzed` and uses the normal staging and evaluation driver. These supplied phases can run together in a select or a named query. A stored rule still requires a versioned implementation that replicas can validate.

Superseded in part: by "Proposed, 2026-11-30: three typed names in place of `notation/pipeline`" above, where every input and output is a declared cell of a declared type and no cell holds a phase name or Debug text (a step's "preview" and an untyped `is:` are what it replaces); and, for the last sentence, by the maintainer's "Every rule should be storable and syncable", 2026-11-30 (above). Superseded too, for "Parsed and analyzed forms are ordinary composite values. A top-level assertion can take them straight from its premises, and a later query can read them back": by the maintainer, 2026-11-30, relayed by the coordinating session, that parse, analyze and compile are pipelined in a rule and "intermediate states shouldn't be delimited by ticks or get stored". Of tree edits, which #911's text does not speak of: the maintainer's decisions of 2026-11-30 on editing a rendered tree are in `design/views/claims.md` on `origin/feat/tree-edits-by-path` (at `c6365e68a`), rows 20 to 28 (edits by path, path IDs, the generation a subscription carries); the agent found no row there that names occurrence IDs by that word.

**The read cache** (#911, replacing the "What the caching would take" bullet):

> `NotationReadQuery::expand` now remembers the reader's validated output rows in the environment's `FormulaCache`. The cache keys each set of rows by the formula, the installed reader, and the exact source text. It uses the existing entry limit and SIEVE eviction. In a standing select over 50 distinct cell texts, changing one cell calls the reader once after the initial poll. The standing select still evaluates its premises and binds the cached rows to each matching input. Analysis will depend on the definitions it reads through `Facts` once those definitions are stored, so its results need revision-aware invalidation.

Superseded in part: by `perf/notation-read-cached`, 2026-11-30 (above), where the read's rows have a bound of their own, 128 entries, and do not share the `#[formula(cached)]` entries' limit.

**A keystroke** (#911, replacing the paragraph below):

> A cell's text is a fact (`xyz.cell/source`) or a constant in the query. A standing reader query reevaluates its premises after a change. Cached source texts reuse their reader rows, while a miss parses the whole cell. Analysis also requires the definitions in scope.

### A keystroke

A cell's text is a fact (`xyz.cell/source`) or a constant in the query. A keystroke changes it, so the query is asked again: under a subscription only the row of that cell's text changes, and the formula runs again on that text alone, parse and analysis whole, as `check` does today; there is no incremental parser. Every other cell's text is unchanged, so its formula is a cache hit when the formula is marked cached. What a keystroke costs is one `check` of one cell; how long that is for a cell of tonk's size is not measured (hypothesis: under a frame for a cell of 50 lines, release build, the prelude analyzed once and kept, not per call; `Analyzer::new` analyzes the prelude every time today).

### What a query left out

Since #889 a query's `perform` returns `Answered`, its rows and a `Report` of the rules its derivation reached and did not evaluate here (`Entry::RuleSkipped { rule, concludes, reason }`), filled as the query runs. The notation drains every `perform` with `.try_vec()` (`live.rs`, `apply.rs`), which reads the rows and drops the report. Surfacing it, in this order, none of it built (agreed with the coordinator, 2026-11-26):

1. **A write.** The read inside a write (`stage` in `apply.rs`) is a transaction's `perform`, also `Answered`. A write whose read left a rule out writes fewer statements than the document says, and nothing says so. It takes `.try_report()` in place of `.try_vec()`, the entries carried on the step's `Did`, and `DocumentReport` gathering them. **Decided, by the maintainer, 2026-11-26:** "Write partial and report." Such a write is applied with the statements its read gave, and what its read left out is reported beside it; it is not refused. Not built.
2. **A one-shot answer** (`answer`, `Live::select`, a view's layers). One form runs several `perform`s, its query, one per fold, one per layer of a view, so the entries are gathered per form and deduplicated by rule. They are said in the author's terms: `concludes` is the `on:` entity a rule is indexed under, mapped back to the concept or attribute name the form read, a mapping the compiler has when it lowers the form and keeps nowhere today; `rule` is an entity, shown by its `dialog.rule/source`. Where they go is a change to `Answer` (or `Applied`); cheaper once diagnostics are rows, where a rule left out is a warning at the form's span.
3. **Live.** `Branch::subscribe` returns a `Subscription` with no report. `Live` could report only what a separate first `perform` left out, and a rule that compiles later (after `upgrade_rules`, under a newer release) would stay reported, as a `Report` only grows. A subscription's report per evaluation, one that can say a rule is no longer left out, is a change to the engine, and `Live` does not stand one in.

**Designed, 2026-11-30, not built:** [design-partial-writes](design-partial-writes.md), what the engine's report gives today, where the notation drops it, what an evaluation should return, and the tests.

What reaches a left-out rule from a document: not the rules the notation lays itself (`layer.with`), but a rule the branch holds that this replica does not compile, a newer release's formula or another embedder's. No notation test produces one yet; the first would be a branch holding a rule of a formula this release does not know, read by a document.

### Not in this step

An HTTP endpoint, the LSP wire protocol, `(dialog/evaluate …)`, the definitions on the branch, and completions (after parse and diagnostics).
