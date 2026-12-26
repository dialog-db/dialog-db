# Prior art: metaprogramming as rules

Five surveys made on 2026-12-21, one a strand. Every claim is reported from the source it links, none measured. The quotes the exploration relies on were checked against their pages the same day (Cinch reference 14 and part 2, jerd, Julia methods, syntax-parse intro); the rest are as each survey reported them.



---

## Cinch (Ian K. Duncan): relational metaprogramming

All claims are **reported** (from the blog series and cinch.systems docs, fetched 2026-12-21), none measured.
Sources read in full: Part 2 [P2], Part 1 [P1], Part 8 [P8]; docs pages [REF14] (metaprogramming reference),
[LRN18] (tutorial ch. 18), [REF07] (modules/instances), [REF16] (support status), [REF21] (diagnostics),
[REF27] (language server), [LRN09] (instances). Parts 3-7 were skimmed by keyword only (verification,
perf, effects, upgrades, targets); nothing in them bears on Q1-Q4 beyond what is cited.
The GitHub repo (github.com/iand675/cinch) could not be read from this session (access not enabled).

- P1  https://www.iankduncan.com/engineering/2026-11-24-introducing-cinch
- P2  https://www.iankduncan.com/engineering/2026-12-07-introducing-cinch-part-2-metaprogramming
- P8  https://www.iankduncan.com/engineering/2026-12-07-introducing-cinch-part-8-builds-and-roadmap
- REF14 https://cinch.systems/reference/14-staging-and-macros/
- LRN18 https://cinch.systems/learn/18-staging-and-macros/
- REF07 https://cinch.systems/reference/07-modules-and-packages/
- REF16 https://cinch.systems/reference/16-support-and-roadmap/
- REF21 https://cinch.systems/reference/21-editors-and-diagnostics/
- REF27 https://cinch.systems/reference/27-language-server/
- LRN09 https://cinch.systems/learn/09-signatures-and-instances/

### The model in one paragraph

Cinch has no syntax-to-syntax macro expander in the Lisp sense. "Macros" are monotone Datalog-style rules
(`meta rule`, `meta lint`) that query the compiler's own catalog (types, fields, attributes, calls, effects)
as tables and *insert rows* into writable `compiler/*` sink tables: generated declarations, diagnostics,
wrappers, tests, artifacts. [P2] "Cinch's metaprogramming engine is what happens when you smush those two
ideas together: typed spreadsheet formulas running over your compiler's information_schema." [P2] "Generating
a type, instance, or function, reporting a lint warning, registering a test, outputting supporting artifact
like an openapi.json file, or wrapping a function for observability are all ordinary insert statements into
built-in compiler/* tables." Code is produced with typed, hygienic quotations (`quote-value`, `[| … |]`,
`$(…)`) [REF14]. Note: the triggering "form" is usually an attribute or `deriving` clause that becomes a
row (`compiler/DeriveRequest`, `attr/<name>`), not an arbitrary expression; `sql!{…}` islands are shown in
P8 but I found no docs on how user-defined syntax islands are declared.

### Q1. Several rules/clauses apply: what happens

1. **Default: union (set semantics), order-free.** Tables only grow; every matching rule adds rows.
   [REF14] "Every meta rule adds rows or joins values into lattice cells until nothing changes; rules never
   delete rows." [P2] "evaluation converges to the exact same answer regardless of file order, import order,
   or parallel CPU scheduling." Output is canonically sorted: [REF14] "The engine interns symbols
   deterministically and sorts emitted rows canonically, so identical inputs always yield bit-identical .cpk
   interfaces".
2. **The *table* declares how competing contributions combine** (this is the "tables that declare how
   expansions combine" the maintainer recalls):
   - `#[key(...)]` + `#[check-conflicts]`: [REF14] "Declares a unique key (#[check-conflicts] turns
     conflicting values for the same key into an error)."
   - `meta lattice Name (k: K): L`: one cell per key, merged by a declared join. [REF14] "Defines a
     key-indexed map whose values combine monotonically using a Lattice." Built-ins: `BoolOr/BoolAnd`,
     `Max/Min`, `Set`, `Map`, `Const a` = "Bottom | Value a | Conflict a a" for "Coherence and conflict
     detection", and `Priority p a` "Priority-ordered value" for "Precedence selection and wrapper ordering".
     Laws are required: [REF14] "join must be associative, commutative, and idempotent, with bottom as
     identity."
   - P2 frames it as the merge question directly: "what about facts that need to merge instead of piling up
     separate rows? … we use a lattice." and "Const which flags conflicting values as an error".
3. **Generated instances are coherent by construction**: two derivations of the same instance collide.
   [REF14] generated instances register "into compiler/InstanceIndex so overlapping instances fail coherence
   (E-META-CONFLICT)"; `compiler/InstanceIndex` is "(Internal) Const coherence lattice for global instance
   uniqueness". Hand-written overlap is likewise an error, not a pick: [LRN09] "ambiguous instances for Score
   Ticket"; fix by "mark the alternate implementation as a named instance."
4. **Ordering, when it matters, is declared as relative edges, never as position or magic numbers.**
   Wrappers: [P2] "Notice wrap/outer-of instead of a CSS-style magic priority number: wrappers declare their
   order relative to one another, so cycles and ambiguous middleware orderings fail at compile time".
   [REF14] "two Around wrappers without a directed path fail E-META-WRAP-UNORDERED".
   Exclusivity is a declared property: "conflicting exclusive wrappers fail E-META-CONFLICT"; "two mocks on
   one target fail E-META-CONFLICT".
5. **The `resolve instance` ladder (clause order) — status "Coming soon", and only for typeclass
   resolution, not metaprogramming.** [REF07] "Clauses fire in order only when earlier clauses are
   universally unsatisfiable for every ground substitution (prefix apartness), suspending on polymorphic
   variables instead of falling back early." Winners are audited: "winning clauses are recorded in
   meta/resolved-instances for audit." Extension by others uses a partial order, not position: "extending
   (OtherLadder args) splices clauses with relative (before ...) / (after ...) partial-order edges". It is
   one *closed* declaration [REF07] ("introduces a closed, coherent ladder with named clauses") and
   [REF16] lists it "Coming soon". So even Cinch's ordered choice is (a) authored in one place, (b) blocked
   rather than falling through while undecided, (c) recorded as data.

### Q2. Errors and where they land

- A diagnostic is just a row in `compiler/Diagnostic` with `{ severity, code, span, message, notes,
  code_flow, suggest_edit, target }` [REF14]; the rule chooses the `span` (node) it lands on, e.g.
  `diag/error "duplicate-route" first.span …` with notes pointing at every other contributor [P2].
- Error vs. expansion is **not** a choice between them: both are rows; a refusal is a separate lint rule
  (P2's JSON deriver has "a 6-line companion rule that rejects duplicate flattened wire keys as a compile
  error").
- Negation/aggregation waits for settled inputs (stratification), so "no rule handled this" is expressible
  and checked: [REF14] "E-META-UNHANDLED-DERIVE — compiler/DeriveRequest left unhandled after Step 2b fixed
  point." [REF14] "Positive edges may cycle inside one stratum, while any negative or aggregate edge … across
  a cycle fails with E-META-STRATIFY."
- Errors *in generated code* are reported at two sites: [REF14] "When generated code fails typechecking, the
  compiler reports both the template location and the generating site"; every node "carries a
  DerivationTrace (ExpSite) linking the rule back to the target declaration."
- Explanations are queries over provenance: [REF21] "cinch meta explain <Table> <key> prints the compiler's
  recorded DerivationTrace: the exact rule, evaluation stratum, iteration, and source spans that produced
  that diagnostic or row". Suppression is also data: `#[allow]`/`#[deny]` "write to compiler/AllowLint and
  compiler/DenyLint" [REF21].
- Nothing found on "furthest-progress" style failure reporting for pattern macros.

### Q3. Semantic info in, language-server output out

- **In:** rules read resolved semantics, not tokens. [P2] "Most languages lock that information away and
  hand macro authors a raw token stream instead … Cinch simply unlocks its information_schema and lets you
  query it." Tables include `meta/types`, `meta/calls`, `meta/fn-effects`, `meta/attrs`, Core CFG tables
  [REF14]. Derivers read settled analyses: `derived-constraints` "reads the settled lattice" [REF14].
  External schemas come in as pinned data: `snapshot … into DbColumn` "pins its content digest in the
  build's lockfile" [REF14]; P8 uses a Postgres catalog snapshot so `sql!{…}` is typechecked against it.
- **Out (LSP):** the same tables drive the editor. [REF27] "Because the server runs on the same incremental
  analysis engine as the CLI and REPL, editor feedback never drifts from compiler checks."
  - Diagnostics + verified quick-fixes: "before offering an edit from compiler/Diagnostic.suggest_edit, the
    server applies it to an in-memory buffer and runs an incremental typecheck" [REF27].
  - Completion from user-declared vocabularies: `meta attr name (params) on Target` "Registers a typed
    #[name(...)] attribute validated by the compiler and editor autocomplete" [REF14]; "Attribute completion
    (#[): suggests declared meta attr names, valid targets, and typed field names, while typo checking
    suggests near matches" [REF27].
  - Completion pruning from rules: "subtracting any symbol suppressed by compiler/HideSymbol" [REF27].
  - Inlay badges from any lattice: "any meta lattice annotated with #[lsp-badge("Label")] renders its
    non-bottom cells the same way. Hovering any badge unpacks the 12-byte derivation trace" [REF27].
  - CodeLens with `[inspect]` / `[why?]` over generated things [P2], and hover in a rule body shows "the
    exact intermediate row count and three sample rows flowing past that step" [REF27].
  - Status: [REF16] says the Rust seed server has "#[lsp-badge] inlays, CodeLenses, and verified
    quick-fixes", the self-hosted one "diagnostics, hover, definition, completion, semantic tokens".

### Q4. Coherence with the rest of the language

- One mechanism replaces deriving, linters, macros and AOP [P2]: "one tiny relational foundation replaces
  procedural macros, hardcoded deriving passes, standalone linters, external CodeQL pipelines, and AOP proxy
  frameworks". Deriving is not special: [P2] "Writing deriving (Eq, ToJson (json/snake-case)) simply drops
  a derive request row into a table."
- Generated code is checked like hand code: [LRN18] "Every emitted declaration is checked by the ordinary
  Cinch type, effect, and ownership checker after expansion."
- Table data is content-addressable: [REF14] "Every MetaData type gets structural equality and ordering, a
  canonical 128-bit meta-hash, and binary .cpk serialization automatically"; closures are excluded.
  Modules are "content-addressed .cpk" archives [P8]. `cinch meta diff main..HEAD` diffs converged tables
  [P2].
- Trust boundary: [P2] "Pulling in a third-party dependency can never silently execute rules, inject code,
  or wrap your functions behind your back." Writes to sinks need grants: "E-META-CAPABILITY — Rule writes to
  a compiler/* sink not listed in .cinchpkg meta_plugins" [REF14]; rules activate only via `use meta`.
- Termination is bounded and reported: `#[meta-limit(...)]`, `E-META-NONCONVERGENT` [REF14].

### What dialog could take (suggestions)

- **Q1: put the combination policy on the *relation*, not the macro.** Dialog already has starred
  (keep all) vs. unstarred (elect one). Cinch suggests a third, safer option for syntax: a `Const`-like
  cardinality where all derivations must *agree* (identical expansion, which content-addressing makes a
  hash compare) and disagreement is a refusal (`E-META-CONFLICT` analogue) instead of an election. Then
  "one expansion" means "unique", and newest-wins never decides what code a form means. "Several concepts
  with alternative bodies" becomes a starred `expand` relation the author opts into.
- **Q1: no positional priority.** If precedence is ever needed, model it as Cinch does: relative
  before/after edges stored as facts (like `compiler/WrapOrder`), with "no directed path" and cycles as
  errors; ladders block on unknowns rather than falling through ("prefix apartness").
- **Q2: refusals and expansions are both just conclusions; decide the verdict by a stratified rule over
  them.** E.g. a form is refused if any matching rule concludes `refusal` (or if expansions disagree), and a
  form with neither is "unhandled" (cf. `E-META-UNHANDLED-DERIVE`), computed after the expansion stratum
  settles. Diagnostics carry span, code, notes (other contributors' spans), and a derivation trace to the
  rule; errors in expanded output report both the rule's template and the use site.
- **Q3: schema-aware markup macros as data, not core.** `view/html` could ship facts (allowed elements and
  attributes) the way `meta attr` declares a typed vocabulary, and lint rules conclude warnings at the
  offending attribute node; the same facts feed completion and typo hints ("did you mean"). Dialog's store
  is already the "information_schema", so editor features can be queries over it.
- **Q3: quick-fixes verified before offering** (apply in memory, re-check) fits "what is accepted runs".
- **Q4: provenance as queryable data** (`why?`/`explain`) and **semantic diff of derived tables** map
  naturally onto a replicated fact store.
- **Q4: capability-gated sinks.** A synced rule from a peer should not be able to write into sinks
  (diagnostics, generated code) the local replica has not granted; ungranted rules are set aside and
  reported, matching dialog's quarantine principle.

### What does not fit (and why)

- **Clause-order ladders (Q1):** `resolve instance` is ordered by written position, which dialog's hard
  requirement forbids; also it is unimplemented ("Coming soon") and scoped to typeclasses. Only its
  partial-order extension and audit row are borrowable.
- **Build-phase pipeline (Q4):** Cinch's fixed Steps 1-4 and whole-program sealing at link assume a
  closed build; dialog replicas never reach a final "link" — conflict detection must work incrementally
  and tolerate peer data rather than fail a build.
- **Attribute/row-triggered generation (Q1/Q2):** Cinch generates *declarations* from rows; it does not
  rewrite arbitrary expression forms in place, so it says nothing about expansion of nested forms,
  re-expansion of output, or hygiene across nested expansions in a Lisp-shaped notation. Racket/Turnstile
  remain the source for that.
- **Failing the build on conflict (Q2):** fine for a local author at check time; for synced rules dialog
  needs quarantine-and-report instead.


---

## Racket lineage (Turnstile, syntax-parse) and Clojure: prior art notes

All claims are **reported** (from docs and papers), none measured. Sources:

- [TSaM] Chang, Knauth, Greenman, "Type Systems as Macros", POPL 2017. PDF: http://www.ccs.neu.edu/home/stchang/pubs/ckg-popl2017.pdf (landing page https://www.ccs.neu.edu/home/stchang/popl2017/)
- [TG] Turnstile Guide: https://docs.racket-lang.org/turnstile/The_Turnstile_Guide.html
- [TR] Turnstile Reference: https://docs.racket-lang.org/turnstile/The_Turnstile_Reference.html
- [FM] Culpepper, "Fortifying Macros", JFP 22(4-5) 2012 (journal version of the ICFP 2010 paper with Felleisen): https://www.cambridge.org/core/services/aop-cambridge-core/content/view/2AC116FC3DD38075BDF61C464ED35507/S0956796812000275a.pdf/fortifying_macros.pdf
- [SPi] syntax-parse intro: https://docs.racket-lang.org/syntax/stxparse-intro.html · [SPp] patterns: https://docs.racket-lang.org/syntax/stxparse-patterns.html · [SPs] syntax classes: https://docs.racket-lang.org/syntax/stxparse-specifying.html · [SPP] https://docs.racket-lang.org/syntax/Parsing_Syntax.html
- [RSC] syntax-case/syntax-rules: https://docs.racket-lang.org/reference/stx-patterns.html
- [CS] DrRacket Check Syntax: https://docs.racket-lang.org/tools/Check_Syntax.html
- [CLJ-spec] https://clojure.org/guides/spec · [CLJ-mac] https://clojure.org/reference/macros · [CLJ-sf] https://clojure.org/reference/special_forms · [CLJ-cs] https://github.com/clojure/core.specs.alpha

Not fetched: two syntax-parse doc pages returned HTTP 403 (`syntax-parse-intro.html`, `Specifying_Syntax_with_Syntax_Classes.html`); the alternate pages above were used. The Turnstile reference was read only up to 100k of its 135k characters.

### 1. Turnstile / "Type Systems as Macros"

**Q4: type rules are macros.** Type checking is done by macro expansion. [TSaM §1]: "we embed a type system in a host's macro system. In other words, type checking is computed as part of macro expansion." Rules look like judgments ([TG]: a rule "resembles a conventional Racket macro definition") and they rewrite as well as check ([TSaM abstract]: "simultaneously type check and rewrite a surface program into a target language"). Types are themselves macros, and kinds are checked by the same technique ([TSaM §3.4]: "To check kinds, we use the same type checking technique from our term-checking macros."). The type environment is the macro environment ([TSaM §3.3]: "reusing the compile-time macro environment as the type environment"). Rules from different languages can be combined ([TSaM §1]: "libraries of mixable and matchable type rules"). Conclusion [TSaM §9]: "perhaps languages should come equipped with a general framework for defining macros and type rules".

**Q3: how a macro learns a subterm's type.**
- Types are stored as *syntax properties* on the syntax objects. [TSaM §3.2]: "These functions utilize syntax properties, which are arbitrary key-value pairs stored with a syntax object's metadata." In Turnstile, `assign-type` "attaches it to e using key1" and `typeof` returns the "type of e, at key1"; the default key is `:` [TR].
- To find a subterm's type, a rule expands that subterm and reads the property. [TSaM §3.2]: "to compute an arbitrary expression's type, we simply invoke that expression's macro and retrieve the attached type from its output." It does this depth-first with `local-expand`: "local-expand … [expands] just one syntax object without considering other parts of the program." The premise `[⊢ e ≫ e- ⇒ τ]` "expands expression e, binds its expanded form to e-, and its type to τ" [TG].
- The expected type flows *down* through a property attached before expansion (bidirectional checking). [TSaM §7]: MLISH "propagates 'expected type' information from an expression's context by attaching a syntax property before expansion". Turnstile "uses an implicit ⇐ rule" (subsumption), and an explicit ⇐ clause replaces it [TG].
- Other information travels the same way. [TR]: "A programmer may use this generalized form to specify propagation of arbitrary values." Hooks such as the subtyping relation are overridable: `current-typecheck-relation` "defaults to type=?" [TR], and STLC+SUB installs its own `τ<:` "enabling reuse of #%app and λ from STLC" [TSaM §5.2]. These hooks are Racket parameters, that is, dynamic binding.

**Q2: errors.** A failed premise stops expansion ([TG]: "Macro expansion stops with a type error if e_fn does not have a function type"). Rules can also give their own messages and choose where they land: `#:fail-unless` with a format string [TSaM §4.2], or `(type-error #:src #'x #:msg "Unsupported literal: ~v" #'x)` [TG]. Output names the offending subterm and the form around it, e.g. "#%app: type mismatch: expected Int, given (→ Int Int)" with `at:` and `in:` lines [TG]. The errors are in surface terms ([TSaM §1]: "they report type errors with surface language terms").

**Q1: several clauses.** The clauses are ordered. [TSaM §7]: "Multiple clauses comprise λ, whose input patterns are checked in order." `#:mode` "is unaware of the backtracking behavior of syntax-parse" [TR]. I did not find whether a type error inside a matched clause falls through to the next clause.

### 2. syntax-parse / "Fortifying Macros"

**Q1: order.** Clauses and syntax-class variants are tried in order, and the first success wins. [FM §4]: "in general the clauses are tried in order." [SPp] `~or*`: "The alternatives are tried in order." `syntax-case` [RSC]: "Finds the first pattern that matches"; `syntax-rules` is defined in terms of `syntax-case`. **None of these has an order-independent choice among successes.** `~!` (cut) and `~commit` change only how backtracking works [SPp]: "eliminates backtracking choice points and commits parsing to the current branch."

**Q2: choosing which error to report. Furthest progress, and this part does not depend on order.**
- A failure does not raise at once. It is recorded, and matching moves to the next alternative. [FM §4]: "When an alternative fails, syntax-parse records the failure and backtracks to the next alternative." If every alternative fails, "the attempts that made the most progress are chosen to explain the syntax error."
- Progress is a path into the *input term*, ordered First < Rest < Late. Side-condition failures (`#:fail-when` / `#:fail-unless`) get an extra **Late** step, so "the term was well-shaped but violates a check" outranks "wrong shape". In [FM §5.1], `(let ([x 1] [x 2]) …)` reports the duplicate-name error, not the named-let mismatch. `~fail` is an "early" check with no Late step [FM §6.4]. `~post` failures are "considered to have made greater progress than a normal failure" [SPp].
- Ties are all reported. [FM §5.1]: "both failures are selected, and the error message includes both descriptions": `let: expected identifier or sequence of binding pairs in: 5`.
- Progress into a computed term (`~parse`) is incomparable with other progress, so progress is a **partial order**: "select the set of failures with maximal progress" [FM §6.4].
- The underlying model is the "RF (remember failures)" monad: "a list of successes together with a set of maximal failures … we remember our failures even when we succeed" [FM §5.3]. Failures that a vacuous success hides can still win: a misleading "expected expression, got #:name" becomes "expected identifier, got "bob"" [FM §6.5].

**Q2: where an error lands, and its wording.**
- The failure names its term. [SPs] `#:fail-when`: "If the value of the condition expression is a syntax object, it is indicated as the cause of the error."
- Messages are built only from **descriptions**, never from the patterns themselves. [FM §5.2]: "Error reporting should be based on documented concepts, not implementation details." Unexplainable ("ineffable") compound patterns use "the nearest enclosing description". `#:description` is "used in error messages involving the syntax class". `#:opaque`: "errors should not be reported with respect to the internal structure of the syntax class" [SPs].

### 3. Racket Check Syntax: IDE information from macros (Q3)

Macros give IDE information by attaching syntax properties to their *output*. DrRacket reads them from the fully expanded program [CS]: "For each syntax object that appears in the fully expanded program, DrRacket traverses it". The properties are `'disappeared-use` and `'disappeared-binding` (for identifiers a macro dropped), `'sub-range-binders` ("Each vector is interpreted as a single arrow."), and `'mouse-over-tooltips` (it may hold a procedure that is called "to compute the string"). The page does not cover warnings or diagnostics.

### 4. Clojure

- **Q4:** macros are ordinary functions over code. [CLJ-spec]: "As macros are functions that take code and produce code, they can also be spec'd like functions." `&env` is "a map of local bindings at the point of macro expansion" [CLJ-mac], which is the only semantic context a macro gets (Q3).
- **Q2:** specs on macro arguments are checked when the macro is expanded, not when the code runs. [CLJ-spec]: "The Clojure macroexpander will look for and conform :args specs registered for macros at macro expansion time (not runtime!)." The error gives a location and a path into the form: `Syntax error macroexpanding clojure.core/declare at (REPL:1:1). 100 - failed: simple-symbol? at: [:names]`. The core macros are spec'd in core.specs.alpha [CLJ-cs]: "specs to describe Clojure core macros and functions" (the page names no particular macros).
- **Q1:** a multi-arity `fn` or `defmacro` dispatches only on arity, and overlaps are refused at definition. [CLJ-sf]: "The arities of the overloads must be distinct." and "One and only one overload can itself be variadic". Order cannot matter because overlap is ruled out.

### What dialog could take (my suggestions)

1. **(Q2) Choose the error as "maximal failures of a partial order", since this part of syntax-parse is set-based.** Collect every rule's failure to match a form. When nothing expands, report the *set* of failures with maximal progress, with ties sorted deterministically. Progress is a path into the form (element index or map key), so it depends on the form, not on rule order. Map keys would make it a partial order, which [FM §6.4] already handles.
2. **(Q2) Keep two kinds of "no".**
   - *"This rule does not apply"*: a pattern or premise fails. It is silent and only feeds the explanation used when nothing applies.
   - *"This rule applies and the form is wrong"*: the rule concludes `(refusal ?part "why")`. It is a ranked, **Late** failure, like `#:fail-unless`.

   In Datalog a derived refusal is a fact that another rule's success cannot retract. So "any refusal refuses the form" follows monotonically from "keep all deductions", and needs no cut or order.
3. **(Q1) An alternative to electing a winner, from Clojure: refuse overlap at the check.** When two macro rules can match the same form (decidable for pattern-only heads; for `fn` overloads Clojure decides it by arity), refuse the second at staging. An author who wants several expansions declares the relation starred, and gets the union.
4. **(Q2) Wording from descriptions.** Errors use the description of a concept ("expected a binding pair"), never the pattern text. They land on the node the failure names (`?part`), with `in:` the form that was expanded.
5. **(Q3) Turnstile's "types as syntax properties" becomes, in dialog, "facts about syntax nodes".** `(type ?node ?t)`, `(expected ?node ?t)` (pushed down, as with ⇐) and `(diagnostic ?node :warning "…")` are relations derived by rules. A macro premise reads facts about its sub-nodes, and those facts come from the sub-nodes' own expansions, as `local-expand` gives Turnstile. IDE output (Check Syntax's arrows and tooltips) is the same kind of data on the output. A `view/html` macro could derive `diagnostic` facts from a library concept that lists allowed elements and attributes. Nothing about HTML needs to be in the core.
6. **(Q4) Make hooks relations, not parameters.** Turnstile's overridable `current-typecheck-relation` becomes a relation (`subsumes`) that a library adds rules to.

### What does not fit

- **First-match clauses, `~or*`, `~!`/`~commit`, syntax-case fenders (Q1):** they depend on written order, which dialog's requirements rule out.
- **Exceptions as errors (Q2):** Racket's `raise-syntax-error` / `type-error` abort expansion. Dialog has no control flow to abort, so refusals have to be facts. This is my reading; I did not verify whether a raise in a matched clause skips the remaining clauses.
- **Depth-first `local-expand` and dynamic parameters (Q3, Q4):** these are procedural and run in a set order. Dialog would compute expansion as a fixpoint. That needs a check, at staging, that a macro does not read facts about its own output (a cycle). Turnstile does not need this because it expands in a fixed order.
- **Pure left-to-right progress (Q2):** this does not fit unordered maps. Use the partial-order variant.


---

## Prior art: Shen and Lux

All claims are **reported** (from docs or source read on 2026-12-21), none measured.
Kernel and stdlib sources were read from the `master` branches of
`Shen-Language/shen-sources` and `luxlang/lux`. Each may differ from a released version.

### Shen

### Q1: several macros match one form
- **One global rewrite function, applied over and over until nothing changes.** All macros are composed into one function, and every token the reader produces is rewritten until it stops changing (reported). [OSM Macros](https://shenlanguage.org/OSM/Macros.html): "All macros are applied to a fixpoint to every token read by the reader." and "let m1,...mn be the list of macros existing in the system and let f be the composition of m1,...mn."
- **The order is the order of definition, and the first macro to change the form wins** (reported, from source). `macroexpand-h` tries each macro over the whole tree. When one changes something, it starts again from the first macro: `(if (= X Y) (macroexpand-h X Fs Macros Handlers) (macroexpand-h Y Macros Macros Handlers))` ([macros.shen](https://github.com/Shen-Language/shen-sources/blob/master/sources/macros.shen)). `record-macro` adds a new macro at the end of `*macros*` with `update-assoc`. Redefining a name replaces that macro where it stands. The kernel's own `macros` comes first. So when two macros could rewrite the same node, load order decides.
- **Macros are ordinary functions.** Inside one macro, the first clause that matches wins (reported). `defmacro` compiles through `define` with a catch-all clause added: `(let Default [(protect X) -> (protect X)] Def (eval [define F | (append Rest Default)])` ([macros.shen](https://github.com/Shen-Language/shen-sources/blob/master/sources/macros.shen)). The manual says: "The default rule X -> X is inserted by Shen when compiling the macro." ([OSM Macros](https://shenlanguage.org/OSM/Macros.html)).
- **Children are rewritten before their parent.** `walk F [X | Y] -> (F (map (/. Z (walk F Z)) [X | Y]))` ([macros.shen](https://github.com/Shen-Language/shen-sources/blob/master/sources/macros.shen)).
- **A macro has no effect in the file that defines it** (reported). [OSM Macros](https://shenlanguage.org/OSM/Macros.html): "It cannot be used to macroexpand expressions inside the file within which it is is defined."
- **The fixpoint can loop.** A user thread describes a macro whose output matches its own pattern, so it expands forever ([Qilang group](https://groups.google.com/g/Qilang/c/OH0OoRdC0Ws), user discussion, reported).
- **No merging and no union.** The macro tried first that rewrites the node wins, and nothing in the docs or source reports a conflict.

### Q4: types defined as logic rules (`datatype`)
- **Type rules are sequent-calculus rules compiled into Shen's Prolog.** Each rule becomes one Horn clause (reported). [Wiki: Sequent Calculus](https://github.com/Shen-Language/wiki/wiki/Sequent-Calculus): "The body clauses are then tested in turn." The same page says the rule "fires" when "an expression matches the head of a clause". Side conditions are written `if` and `let`, and premises take the form `X : A` ([OSM Recursive](https://shenlanguage.org/OSM/Recursive.html)).
- **The search is ordinary Prolog: depth-first with backtracking, newest datatype first, and the first proof found wins** (reported). The wiki says: "all generated datatype functions are called in the reverse order of their definition." In the source, `search-user-datatypes-h` calls each datatype in `*datatypes*` and falls back to the next one ([t-star.shen](https://github.com/Shen-Language/shen-sources/blob/master/sources/t-star.shen)).
- **Datatype theories can be switched on and off** (reported). [Glossary](https://shenlanguage.org/OSM/Glossary.html) on `include`: "Includes the datatype theories or synonyms for use in type checking." `preclude` and `include-all-but` exist in [sequent.shen](https://github.com/Shen-Language/shen-sources/blob/master/sources/sequent.shen).
- **The search has a budget.** `system-S` fails when `(maxinfexceeded?)`, which compares `(inferences)` against `*maxinferences*` ([t-star.shen](https://github.com/Shen-Language/shen-sources/blob/master/sources/t-star.shen)). The wiki's examples show "maximum inferences exceeded".
- **`datatype` is itself a macro.** `[datatype F | Rules] -> (process-datatype F Rules)` sits in the kernel's `macros` ([macros.shen](https://github.com/Shen-Language/shen-sources/blob/master/sources/macros.shen)). `defprolog`, `defcc` and `defmacro` are kernel macros too. So types, logic programs and macros all enter Shen through the same rewrite.

### Q2: reporting errors
- **Type errors are coarse: a rule number and a function name, with no position** (reported). In source: `(error "type error in rule ~A of ~A~%" N F)` ([t-star.shen](https://github.com/Shen-Language/shen-sources/blob/master/sources/t-star.shen)). In use: "type error in rule 1 of get-age", and a bare `type error` for expressions ([bluishcoder](https://bluishcoder.co.nz/2019/10/03/defining-types-in-shen.html)).
- **Master adds a failure hook that replays a failed check and records each goal it tries.** A tool can use the trace to find where the check failed (reported). [doc/type-failure-hook.md](https://github.com/Shen-Language/shen-sources/blob/master/doc/type-failure-hook.md): "When a rule of a definition, or an expression, fails to typecheck, the checker checks it once more, at the point of failure." It also says: "Checks that pass cost what they did before". The events are `[shen.goal X A Hypotheses Continuation]`, `[shen.rule-failed F N]` and `[shen.expression-failed X]`. Only failures pay for the trace.
- **Macros have no error channel of their own.** A macro reports a problem by raising an ordinary `error`. Neither the manual nor the source shows anything else (reported).

### Q3: semantic information inside macros
- I found no Shen facility that lets a macro query types. Macros run at read time, before type checking (`(macroexpand X)` precedes the type pass in `sys.shen`'s eval path). Shen does not address Q3.

### Lux

### Q1: several macros match one form
- **No overlap is possible.** A macro is found through the form's head name, which resolves to exactly one global definition (reported). In `expansion.single`, the head `name` is looked up with `(binding.macro name)`. If no macro is found, the form is left alone ([expansion.lux](https://github.com/luxlang/lux/blob/master/stdlib/source/library/lux/macro/expansion.lux)). `binding.macro` follows aliases to a `Definition`. It fails with `not_a_macro` unless the type is `Macro` ([binding.lux](https://github.com/luxlang/lux/blob/master/stdlib/source/library/lux/meta/binding.lux)). The choice among alternatives therefore lives inside the macro, for example through parser alternation.
- **Expansion repeats until no macro is left** (reported). [Book ch.10](https://github.com/luxlang/lux/blob/master/documentation/book/the_lux_programming_language/chapter_10.md): "If any macros are used in the output, they will be _expanded_ further until only primitive/native syntax remains". One macro can return several forms: the type `Macro'` is `(-> (List Code) (Meta (List Code)))`.
- **Alternatives inside a macro are ordered: the left one is tried first** (reported). `meta.or` and `and/or` run `left` and fall back to `right` when it fails ([meta.lux](https://github.com/luxlang/lux/blob/master/stdlib/source/library/lux/meta.lux)). The syntax parsers use `<>.or` and `<>.either` in the same way ([Book ch.11](https://github.com/luxlang/lux/blob/master/documentation/book/the_lux_programming_language/chapter_11.md)).

### Q2: errors
- **A macro fails by returning `Failure` in `Meta`. The error is text, stamped with the provenance of the current form** (reported). `(the .public (failure error) ... {try.:Failure (provenance.with (its .:provenance lux) error)})` ([meta.lux](https://github.com/luxlang/lux/blob/master/stdlib/source/library/lux/meta.lux)). The first failure aborts. There is no accumulation and no severity level: no warnings, no hints.
- **`syntax` macros say which binding failed to parse** (reported). `self_documenting` wraps parser errors as `"Failed to parse: " (code.absolute binding)`, and the whole message is prefixed with "Invalid syntax:" ([syntax.lux](https://github.com/luxlang/lux/blob/master/stdlib/source/library/lux/macro/syntax.lux)). This gives one level of location by naming the binding. It does not report how far the parser got.
- **Quasi-quote checks its names at expansion time** (reported). [Book ch.10](https://github.com/luxlang/lux/blob/master/documentation/book/the_lux_programming_language/chapter_10.md): "Any identifier that does not correspond to any known in-scope definition or variable will trigger a compile-time error." An error in a macro's own template is therefore caught early.

### Q3: semantic information inside macros
- **A macro runs inside the compiler's state and sees the real state, not a copy** (reported). [Book ch.9](https://github.com/luxlang/lux/blob/master/documentation/book/the_lux_programming_language/chapter_9.md): "It is not a reflection of that state, or a subset of it. It **is** the state of the Lux compiler". The `Lux` record holds `#modules`, `#scopes`, `#type_context`, `#expected` and `#eval`. The `Meta` type is `(-> Lux (Either Text [Lux a]))`. That is a state monad, so a macro can also change the state ("careful with that one").
- **What a macro can ask** (reported, from [meta.lux](https://github.com/luxlang/lux/blob/master/stdlib/source/library/lux/meta.lux) and [binding.lux](https://github.com/luxlang/lux/blob/master/stdlib/source/library/lux/meta/binding.lux)):
  - `binding.type name`: the type of a local variable, or else of a global definition;
  - `binding.definitions module`: the definitions in a module;
  - `meta.expected_type`: the type the checker expects at this position, which fails with `not_expecting_any_type` when there is none;
  - `meta.eval`: evaluate code at compile time.
  `#expected` shows that expansion is interleaved with type checking and does not run as a pass before it (my inference).
- **Type-directed macros exist.** `a/an` picks an implementation by type (reported). [Appendix F](https://github.com/luxlang/lux/blob/master/documentation/book/the_lux_programming_language/appendix_f.md): "at compile-time, it does some type-checking and some look-ups and selects an implementation for you". [README](https://github.com/luxlang/lux/blob/master/README.md) on types: "They can also be accessed from within macros to generate all sorts of type-driven code."
- **A macro can expand its arguments before inspecting them.** It calls `expansion.complete` or `expansion.one` on a sub-form ([expansion.lux](https://github.com/luxlang/lux/blob/master/stdlib/source/library/lux/macro/expansion.lux)).
- **Inferring the type of an arbitrary sub-expression is done by an *analysis extension*, not by a macro** (reported). An extension receives `phase` and calls `type.with_inference` / `type.infer`. [Book ch.18](https://github.com/luxlang/lux/blob/master/documentation/book/the_lux_programming_language/chapter_18.md): "Macros, however, don't extend any of these other aspects of compilation; only the syntax of the language." The same chapter warns: "the compiler **cannot verify** that _your extension_ is not doing something that it shouldn't."

### Q4: coherence
- **Macros are ordinary values whose type is `Macro`.** Types are ordinary values that get evaluated. Special forms are named by text strings so that no name is reserved (reported, [README](https://github.com/luxlang/lux/blob/master/README.md); [ch.10](https://github.com/luxlang/lux/blob/master/documentation/book/the_lux_programming_language/chapter_10.md); [ch.18](https://github.com/luxlang/lux/blob/master/documentation/book/the_lux_programming_language/chapter_18.md)). The stated aim: "Not only should syntax be extensible, but also type-checking, optimization, and code-generation."

### What dialog could take (my suggestions)

- **Q1, from Lux: make overlap impossible where it would be ambiguous.** Lux has no rule for choosing among matching macros because one name resolves to one macro. For dialog, the matching analogue would be to treat "what a form becomes" (`syntax`) as an *unstarred* relation per form. Several rules that produce different `syntax` for one form would then be a conflict, reported at the check. They would not be resolved by election, which would depend on arrival order. Only explicitly starred, union-style outputs, such as several concept alternatives, would accumulate.
- **Q1, Shen as the warning.** Shen's composition in definition order with first-change-wins is exactly the order dependence dialog rules out. The lesson is to keep the fixpoint and drop the ordered composition. In Datalog terms, expansion is the least fixpoint of all `expand`/`syntax` rules together, and any disagreement is itself a derived fact.
- **Q2, from Lux:** stamp every refusal with the provenance of the form being expanded by default (`meta.failure`), and let the rule name a narrower `?part`. Also from Lux's `syntax`: name the pattern binding that failed. Lux lacks severities and accumulation. dialog can have both cheaply, because refusals and warnings are just derived facts, not a `Failure` that aborts.
- **Q2, from Shen's failure hook:** keep the fast path free of tracing. When a form is refused or no rule expands it, re-derive it once in a watched mode that records which premises each candidate rule satisfied. Report the candidate that got furthest. Only failures pay for this.
- **Q3, from Lux:** the useful things a macro reads are the *expected* type or shape at the call site, the types of names in scope, and the definitions in a module. In dialog all three can be premises over facts (schema, concept definitions, inferred attributes). A `view/html` macro could then read an allowed-elements relation that a library asserts, instead of compiler state. The difference from Lux is that dialog premises are read-only. Lux lets a macro *modify* the compiler state, and dialog should not allow that. Its macros should only derive facts.
- **Q3/Q4, from Shen:** types written as logic rules are the strongest precedent for "everything is a rule". Shen's `include`/`preclude` scoping of datatype theories suggests that checking rules such as `view/html` element rules should be scoped and switchable data. Shen's `maxinferences` budget matches dialog's need to bound the cost of macro and check rules.
- **Q4, from Lux:** separate *syntax macros*, which only rewrite, from *analysis extensions*, which may infer. dialog can draw the same line as rule kinds: `syntax` rules versus `refusal`/diagnostic rules that read inferred facts. Both remain rules.

### What does not fit

- **Shen's order of composition and first-clause-wins** (Q1): both depend on written or arrival order, which dialog's hard requirements rule out.
- **Shen's macros run at read time, blind to types** (Q3), and a macro cannot be used in its own file. dialog's macros are synced rules that need schema facts, so they cannot run blind.
- **Lux's ordered `or`** (Q1/Q2): an ordered choice is a written order. dialog needs alternatives that do not overlap, or an explicit conflict.
- **Lux's mutable `Meta` state and its "promethean" extensions** (Q3/Q4): an extension can lie to the type checker. In dialog that would break both "accepted runs" and "data never breaks", because a peer could sync such a rule.
- **Single-text, abort-on-first errors in both systems** (Q2) do not suit an LSP-like flow that reports many diagnostics with severities.
- **Gaps.** Neither system documents what happens when two macros conflict. Lux avoids it by name; Shen resolves it silently by order. Neither offers warnings or hints. *The Book of Shen* was not available online, so I could not check its account of macros.


---

## Inference results as data, and tooling over a database of facts

Strand: "Type inference that sticks" (Jared Forsyth, jerd), then a short pass over
query/fact-database tooling (salsa + rust-analyzer, Unison, IncA, Glean, Roslyn analyzers).
Every claim is reported (from docs, papers, threads), not measured.

### 1. "Type inference that sticks" (jerd)

Source: https://jaredforsyth.com/posts/type-inference-that-sticks/ (Feb 2023, with a 2025 update).

**The 2025 update matters most.** The author tried the design and abandoned it (reported).
> "yeah so I tried implementing this, and was in fact a bad user experience."

The note gives no reason and links nothing. I found no later post that explains it. The best
record of *why* is the Hacker News thread (below).

**What is stored (Q4).**
- References: picking a name from autocomplete pins the target's ID onto the node, so later
  passes do no name resolution. IDs are hashes of the definition's syntax tree, as in Unison.
  > "the ID of that term is stuck onto the identifier node (e.g. `myFn#4ea8ff`)."
- Types: each binding carries a stored type. It starts as the universal type 𝕌 and narrows
  with each new use. The post says this is persisted in the tree, not re-inferred.
  > "Type inference is therefore incremental and reified in the program source"
- This depends on projectional editing: "there is no provision for editing source code as
  'flat text.'"

**How errors and ambiguity are shown (Q1, Q2).** When a new use conflicts with the stored
type, the *new use* is the error, at that node. A dropdown lets the user re-point the
annotation instead, and the other uses then become the errors.
> "If there is no intersection, then the new usage is marked as an error, but you're also given the option (via dropdown)"
> "such that ambiguity doesn't have to be an error – it can just be a dropdown."

Lamdu's editor is cited as doing the same: "the new usage is marked as the error." The post
does not mention macros or metaprogramming, and does not discuss sync.

**Why persisting inferences went wrong.** From the HN discussion,
https://news.ycombinator.com/item?id=34658021 (reported; commenters' views):
- Path dependence (brundolf): with persisted types, "it matters not just what code is on
  screen, but _how it got there_." Reverting the visible code can leave a different type,
  "because it was partially based on the _previous_ inferred type."
- Showing is not storing (brundolf): "the desire to _show_ the inferred types is orthogonal
  to the desire to _persist_ them on disk."
- Merges (IshKebab): "Some inferred types in Rust can be pages long. Have fun with those
  merge conflicts!"
- The author's test for failure (jaredly): "If the transitions get at all complex or
  unobservable, I'll probably call it a failed experiment." He also conceded that if the extra
  data got out of sync with the source, that would "break the guarantees that this system needs."

The jerd type doc (https://github.com/jaredly/j3/blob/main/docs/Types.md) covers type syntax
and some type-level macros (`@loop`, `@typeof`, "(@typeof value) -> the typeof that value").
It says nothing about how types are stored or how errors are reported.

### 2. Tooling as queries over a fact database

### salsa and rust-analyzer (Q2, Q3, Q4)
- In salsa, derived data is a pure function of the inputs
  (https://salsa-rs.github.io/salsa/overview.html):
  > "Everything else in your program is ultimately a deterministic function of these inputs."
- Diagnostics are a side channel of a query, not its return value. They are collected per
  query with `type_check::accumulated::<Diagnostics>(db, item)`.
  > "Accumulators are a way to report errors or other" side-channel information
- rust-analyzer: expansion and inference live in the same query layer, and an analysis
  returns a result together with its errors
  (https://github.com/rust-lang/rust-analyzer/blob/master/docs/book/src/contributing/architecture.md):
  > "Name resolution, macro expansion and type inference all happen here."
  > "various analysis compute `(T, Vec<Error>)` rather than `Result<T, Error>`."
- Non-deterministic proc macros are the known weak spot: "they may be non-deterministic which
  conflict how `salsa` works, so special attention is required." They run in a separate
  process because "Bad proc macros may panic or segfault accidentally."

### Unison (Q1, Q4)
Source: https://www.unison-lang.org/docs/the-big-idea/
- Code is content-addressed: "Each Unison definition is identified by a hash of its syntax
  tree." Names are "separately stored metadata that don't affect the function's hash."
- Type-checking results are stored and never recomputed. This is safe because a hash fixes
  the content and every dependency:
  > "we can parse and typecheck definitions once, and then store the results in a cache which is never invalidated."
- Alternatives can coexist and be merged later: "it's perfectly fine to have two different
  Email types floating around the codebase."
- Refusal at the check: "A Unison codebase is never in a broken state, even midway through a
  refactoring."

### IncA (Q1, Q3)
Paper: Szabó, Erdweg, Voelter, "IncA: A DSL for the Definition of Incremental Program
Analyses", ASE 2016 (https://www.pl.informatik.uni-mainz.de/files/2019/04/inca-incremental-analysis.pdf).
- Analyses are Datalog-like patterns over the AST. They run inside the projectional IDE
  (MPS) and update with each edit: "each AST change triggers an incremental update of the
  analysis results."
- Several alternatives for one function give a *union*, not a choice: "A function may define
  multiple alternative linearizations for the same input". The compiler combines them "using
  an alternative constraint Alt(p,vi vo)".
- Language-specific checks are user analyses, not compiler built-ins. The paper's case study
  is "domain-specific wellformedness checks" for mbeddr C extensions, such as cyclic module
  dependencies and conflicting globals.
- An analysis written in IncA gets IDE support from the analysed language: "use its types and
  language concepts in the IncA code".

### Glean (Q3)
Source: https://glean.software/docs/introduction/ (Meta)
- Code facts are stored under user schemas, with derived predicates written in a Datalog-like
  language: facts are "immutable terms described by user-defined schemas, and form a DAG".
  Angle is "a logic language with similarities to Datalog".
- Each language keeps its own detail, and language-neutral views are built on top.
- Angle queries are non-recursive only. The page does not cover incremental indexing.

### Roslyn analyzers and code fixes (Q3)
Source: https://learn.microsoft.com/en-us/dotnet/csharp/roslyn-sdk/tutorials/how-to-write-csharp-analyzer-code-fix
- An analyzer registers on a syntax kind, asks the semantic model questions, and reports a
  diagnostic (with a descriptor id) at a location. The core supplies the editor UI:
  > "showing squiggles in the editor, populating the Visual Studio Error List, creating the "light bulb" suggestions"
- A code fix is attached to a diagnostic ID, and the user picks it: "The user chooses it from
  the light bulb UI in the editor and Visual Studio changes the code."
- Analyzers have to cope with broken input: "It's often the case that your analyzer is
  called for code that doesn't compile."

### What dialog could take (my suggestions)

1. **Store decisions, derive inferences (Q4).** jerd failed on path dependence: stored
   inferences made results depend on edit history. That is the same thing dialog's "no
   arrival order may change any result" forbids. So derived facts (expansions, inferred
   premises, diagnostics) should come from rules and never be asserted as stored facts. Only
   an author's *explicit decision* should be stored, such as a pinned reference or a chosen
   alternative. jerd's ID pinning (also Unison's) is the part that holds up, because it
   records intent rather than an inference.
2. **Ambiguity as a choice, not an election (Q1).** IncA's `alt` and Datalog both default to
   union. Following jerd ("ambiguity... can just be a dropdown") and Unison (two Email types
   coexist), dialog could keep every matching expansion as a candidate. Where the form's
   relation needs exactly one, more than one candidate becomes a *diagnostic offering
   choices*. An authored pin (content-addressed, so order-free) resolves it.
3. **Diagnostics as a derived relation beside the result (Q2, Q3).** This follows salsa
   accumulators and rust-analyzer's `(T, Vec<Error>)`. A macro rule could conclude
   `(syntax …)` and also `(warning ?part "…")`, `(hint …)` or `(fix ?part (syntax …))`.
   Only a refusal blocks acceptance. Warnings travel with an accepted expansion.
4. **Error location (Q2).** jerd and Lamdu put the error on the use that conflicts with the
   established reading, not where the checker gave up. For a refusal from one clause, the
   refusal's `?part` gives that location directly.
5. **Language knowledge as data that macros query (Q3).** In IncA's well-formedness checks
   and Glean's per-language schemas, knowledge about a language lives in user-defined
   facts. `view/html` could ship its allowed element and attribute combinations as facts,
   and its macro rules would test them in premises. That is the same shape as Roslyn's
   semantic-model questions, but as ordinary queries.
6. **Caching expansions safely (Q4).** Unison can cache forever because a hash covers all
   dependencies. If dialog caches an expansion, the key has to cover the form *and* the set
   of rules that can match it, since synced rules can change the answer.
7. **Determinism by construction.** salsa's weak spot is non-deterministic proc macros.
   Macros written as Datalog rules avoid that. It argues against any escape hatch that runs
   arbitrary host code during expansion.

### What does not fit

- **jerd's persisted inferred types** (Q4). The author reported it as a bad experience, and
  it breaks dialog's order-independence. It also needs projectional-only editing, and
  dialog's notation is text.
- **Imperative analyzer callbacks (Roslyn)** (Q3). Registration order and side-effecting
  `ReportDiagnostic` calls are not declarative. Take the data model (ID, severity, location,
  fixes), not the mechanism.
- **salsa revisions and cancellation** (Q4). This model assumes one in-memory writer. dialog's
  inputs come from peers, so it can borrow the "pure function of inputs" discipline but not
  the runtime.
- **Glean's non-recursive restriction** (Q3). Fine for indexing, but macro expansion and
  checks need recursion over nested forms.
- **Unison's "never invalidated" cache as-is** (Q4). It is valid only because names are not
  part of identity and dependencies are pinned by hash. A dialog macro form is matched by
  open, synced rules, so its expansion is not fixed by its own content.


---

## Several rules match one term: how rule systems decide or combine without written order

Strand: overlapping rules (Q1, Q2, with notes on Q4). Every claim below is **reported** (from docs or papers), none measured. Quotes are verbatim, at most two sentences.

### 1. Term rewriting: confluence and strategies

**Critical pairs / Knuth–Bendix.** Overlap between two rules is detected statically as a *critical pair*; if every pair joins, the order rules fire in does not matter (Q1).
- https://en.wikipedia.org/wiki/Critical_pair_(term_rewriting): "A critical pair arises in a term rewriting system when two rewrite rules overlap to yield two different terms." / "The critical pair lemma states that a term rewriting system is weakly (a.k.a. locally) confluent if and only if all critical pairs are convergent." (Global confluence also needs termination, Newman's lemma. That page does not state it.)

**Maude Church-Rosser Checker.** It is a tool that runs over a module and reports the pairs it cannot join as obligations. It does not refuse them (Q1, Q2).
- https://maude.cs.illinois.edu/maude1/tools/crc/: the tool "checks whether an equational specification satisfies the Church-Rosser property." That page does not say what it returns. Secondary summaries of Durán & Meseguer (https://maude.cs.uiuc.edu/w/images/9/9e/CRChC.pdf, not fetched in full) say it returns unjoined critical pairs as proof obligations and assumes termination. Treat this as unverified.

**Stratego/Spoofax.** Rules are named. *Choice between rules is a strategy*, not built into matching (Q1).
- https://www.spoofax.dev/references/stratego/strategy-combinators/: "The left choice or deterministic choice `s1 <+ s2` tries to apply `s1` and `s2` in that order." Same-name definitions in one module: "This has been replaced by interpreting such compositions with the textual order of the definitions." Across modules they merge with `+`, and "The order in which this is done is undefined, i.e., arbitrarily chosen by the compiler or runtime system." The docs advise "not to use this combinator, but rather use the left choice combinator `<+` to avoid surprises."
- So Stratego falls back on written order (`<+`) or on arbitrary choice (`+`). dialog rules out both.

### 2. Constraint Handling Rules

**Committed choice, plus confluence as a checked property** (Q1).
- https://en.wikipedia.org/wiki/Constraint_Handling_Rules: rules "are executed in a committed-choice manner using a forward chaining algorithm." / "A terminating CHR program is confluent if all its critical pairs are joinable." The refined semantics "removed much of the non-determinism so that application writers can rely on the order of execution". That is the textual-order escape hatch again.
- Survey (https://arxiv.org/pdf/0906.4474, via search summary): Frühwirth 1998 gives "a decidable, sufficient and necessary test for confluence of terminating programs". Abdennadher & Frühwirth add *completion*, which adds rules until the critical pairs join. I did not read the completion paper.
- **Observable confluence** (Duck, Stuckey, Sulzmann, ICLP 2007, https://www.comp.nus.edu.sg/~gregory/papers/iclp07.pdf, abstract via search): "the states that illustrate non-confluence are not observable from the initial goals of interest". Their test needs only "join-ability of critical pairs satisfying the invariant". This is relevant because dialog macro inputs are well-formed syntax, not arbitrary terms.

**CHR^rp, rule priorities** (Q1). From De Koninck, Stuckey, Duck, FLOPS 2008 (https://www.comp.nus.edu.sg/~gregory/papers/flops08.pdf):
- Syntax `1 :: reflexivity @ leq(X,X) <=> true.` and `2 :: transitivity @ ... ==> leq(X,Z).` The paper explains: "We have given the transitivity rule a lower priority (2), because we should only apply it if other rules do not apply."
- Dynamic priorities: "Dynamic rule priorities allow the priority of a rule to depend on the variables occurring on the left hand side of the rule."
- Among rules of equal priority the semantics stays non-deterministic. The scheduler picks "one of its highest priority elements". Priorities are an explicit order in place of written order. They do not remove the need for confluence among equals.

### 3. Datalog with lattices: a declared merge per relation

**Flix.** A relation splits into key columns and one lattice column. Every derivation for the same key is joined with the declared least upper bound (Q1).
- https://doc.flix.dev/lattice-semantics.html: `LocalVar(r; sum(v1, v2)) :- AddStm(r, x, y), LocalVar(x; v1), LocalVar(y; v2).` and "Note the careful use of `;` to designate lattice semantics."
- PLDI 2016 paper (https://plg.uwaterloo.ca/~olhotak/pubs/pldi16.pdf): "An interpretation I is compact iff every cell S in the partition of I has one unique element." The head "is then made compact by computing a least upper bound for each cell S." Monotone functions are required: monotonicity "is necessary to ensure that the immediate consequence operator is also monotone."

**Bloom^L.** The merge is stated outright as the way to resolve a key conflict (Q1). This is the closest analogue to dialog's unstarred relations.
- https://www2.eecs.berkeley.edu/Pubs/TechRpts/2012/Archive/EECS-2012-167.pdf: programs work over any type "as long as they have commutative, associative, idempotent merge functions ("least upper bound")". On several derivations for one key: "those facts are merged into a single fact using the lattice's merge function. This is similar to specifying a procedure for how to resolve key constraint violations". Order independence comes from ACI plus CALM: "logically monotonic programs are guaranteed to be eventually consistent" (abstract, https://www2.eecs.berkeley.edu/Pubs/TechRpts/2012/EECS-2012-167.html).

**Datafun.** It carries the same idea in types. https://www.rntz.net/files/datafun.pdf: "Datafun's key feature is to track monotonicity with types." Fixed points are allowed only at "semilattice types", which have "a least element ε and a least upper bound operator ∨".

**Contrast: Soufflé.** One relation elects arbitrarily, another subsumes by a declared order (Q1).
- https://souffle-lang.github.io/choice: with `choice-domain`, "Soufflé only chooses arbitrary one of them (the first one in the evaluation order)" and "It is a non-deterministic choice, which tuple will be inserted first." This is what dialog forbids.
- https://souffle-lang.github.io/subsumption: "Subsumption permits to delete more specific tuples by more general tuples." It is declared as a rule, `atom '<=' atom ':-' body`. The order is data, not position.

### 4. Instance and method resolution: specificity, ambiguity, orphans

**Haskell (GHC)** (Q1, Q2). https://ghc.gitlab.haskell.org/ghc/doc/users_guide/exts/instances.html
- Matching looks at the head only: "When matching, GHC takes no account of the context of the instance declaration".
- Specificity elimination: "IY is a substitution instance of IX but not vice versa." / "If more than one non-incoherent candidate remains, the search fails." When neither is most specific, "the program would be rejected, unless IncoherentInstances is enabled, in which case it would be accepted and (A) or (C) would be chosen arbitrarily."
- Where the error lands: "Errors are reported lazily (when attempting to solve a constraint)". That is, at the use site, not at the declaration.
- Orphans: https://ghc.gitlab.haskell.org/ghc/doc/users_guide/using-warnings.html. An instance is an orphan if "it appears in a module in which neither the class nor the type being instanced" are declared. GHC only warns. The cost is that it "must pro-actively read the interface files for all orphan modules."

**Rust coherence, orphan rule, specialization** (Q1, Q4, third parties).
- https://doc.rust-lang.org/reference/items/implementations.html: "A trait implementation is considered incoherent if either the orphan rules check fails or there are overlapping implementation instances." Orphan rule: an impl is valid only if "`Trait` is a local trait" or a local type appears in the right position.
- https://rust-lang.github.io/rfcs/1210-impl-specialization.html: "The coherence rules ensure that there is never an ambiguity about which impl to use". Also: "The orphan check is needed, in particular, so that overlap cannot be created accidentally when linking crates together." Specialization allows overlap only along specificity ("one must be truly more specific than the other"). Overlapping impls must form chains. The future "lattice rule" would allow partial overlap if the intersection impl is supplied. Overriding is opt-in through `default`.
- https://rust-lang.github.io/rfcs/1023-rebalancing-coherence.html: "the ability to define impls is a zero-sum game". An impl downstream can block an impl upstream.
- Rust checks overlap eagerly, at the impl. GHC checks lazily, at the use.

**Julia** (Q1, Q2). https://docs.julialang.org/en/v1/manual/methods/
- "The order in which the methods are defined does not matter and neither is more specific than the other." / "In such cases, Julia raises a MethodError rather than arbitrarily picking a method."
- The fix is a method for the intersection: "You can avoid method ambiguities by specifying an appropriate method for the intersection case". The error is raised at the call. A separate audit tool exists, https://docs.julialang.org/en/v1/stdlib/Test/: `detect_ambiguities` will "Return a vector of `(Method,Method)` pairs of ambiguous methods defined in the specified modules."

### 5. Where the error lands when one alternative fails and another succeeds

**Racket syntax-parse (Fortifying Macros, JFP 2012)** (Q2). https://doi.org/10.1017/S0956796812000275
- Clauses are tried in order and the first success wins. That part is ordered. On total failure, though, the error choice does not depend on order: "If the whole matching process fails, the attempts that made the most progress are chosen to explain the syntax error."
- Progress is a path into the term, plus `Late` for side conditions. "we consider a side-condition check—in contrast to a pattern-matching check—to occur after traversal of the term". So a failed premise outranks a failed shape at the same node.
- Ties are combined, not picked: when "both failures are selected, ... the error message includes both descriptions" ("expected identifier or expected sequence of binding pairs").
- Progress into computed terms is incomparable (`Base(stx)`), so the order becomes partial: "select the set of failures with maximal progress."
- A failure is reported only when **no** clause succeeds. A refusal never blocks a sibling success.

**Attribute grammars: collection attributes (JastAdd)** (Q2). https://arxiv.org/pdf/2002.01842
- Errors are contributions sent from the node that is wrong to a set at the root: `Identifier contributes "undefined variable" when !lookup(getName()).isPresent() to Program.nameErrors();` The paper says collection attributes "allow to propagate values up the AST by "sending" them directly to the destination attribute." The error is anchored at its node and collected as an unordered set.

**Silver/ableC modular analyses** (Q4, third parties). These are reported via search summaries only. The UMN PDFs returned 503 and the conservancy page returned 403, so I could not quote them. Per those summaries: if each extension passes a modular determinism analysis, run against the host alone, the composed language has no parse conflicts. A companion modular well-definedness analysis does the same for attribute equations. The check is conservative: new infix operators fail it.

### What dialog could take (my suggestions)

- **Q1: elect by specificity, refuse ties, never by order (GHC, Julia, Rust specialization).** Among rules whose `expand` pattern matches, drop any rule whose pattern is strictly more general than another's. If one rule survives, it expands. If incomparable rules survive, that is an *ambiguity diagnostic*. Following Julia and Rust, the fix is a rule for the intersection, not a priority. Measure specificity on the pattern only. GHC ignores contexts, which keeps the check decidable and the same on every replica. Premises then act as guards *after* election.
- **Q1: a declared policy per macro head, the way dialog already has starred and unstarred.** Default: one expansion, elected by specificity, with ties refused. `*` (starred): keep all expansions as a union. This fits "generate several alternative concepts" and is order-free trivially. Merge: a declared ACI join (Flix, Bloom^L), for cases like attribute sets or diagnostics. Bloom^L's "procedure for how to resolve key constraint violations" is exactly the unstarred election, written as data. The declaration belongs to whoever owns the head (see orphans).
- **Q1: confluence instead of election, as an analysis (CHR, Maude CRC).** When rules overlap but their expansions are equal, there is no conflict. Check this by comparing expansions per form, not by symbolic critical pairs. Report unjoined overlaps as obligations, the way CRC does, rather than picking one. Observable confluence suggests checking only forms that actually occur in documents.
- **Q2: refusals are candidates in the same election.** Treat `(refusal ?part ...)` as one more conclusion about the form. If the most specific surviving rule refuses, the form is refused, even if a more general rule expands. That matches the user's intuition that an error should stop the expansion. If a refusal and an expansion are incomparable, report an ambiguity, not a silent pick. syntax-parse does the opposite (a refusal shows only when nothing succeeds). Either is order-free. Choose deliberately.
- **Q2: where the error lands.** Anchor each refusal at its `?part`, like JastAdd collection attributes. Store refusals as an unordered *set* of facts about the document. When nothing expands, report the maximal-progress set (deepest `?part`, with a premise failure outranking a shape failure at the same node). Combine ties with "or", as syntax-parse does, rather than choosing between them.
- **Q4: third parties and the orphan rule.** Only the owner of the head's namespace (for example `tonk.view/…`), or the owner of a part's type, may write rules that compete in the election or declare its merge policy. A rule from anyone else is an orphan. An orphan written locally is refused at the check (Rust), so the author can act on it. An orphan arriving from a peer is quarantined and reported (Julia's `detect_ambiguities` applied on read), never elected silently. This keeps "no arrival order changes a result": an orphan can never change which local rule wins.
- **Detect eagerly where possible.** Rust detects overlap at the impl, GHC and Julia at the use. dialog's "what is accepted runs" principle favours Rust's choice. Check pattern overlap when the rule is staged, and refuse incomparable overlaps there. A peer's rule cannot be refused, so the replica still needs the lazy, per-form check as a backstop.

### What does not fit

- **Written order or first match** (Stratego `<+` and same-module order, CHR refined semantics, syntax-parse clause order): ruled out by the hard requirement (Q1).
- **Arbitrary choice** (Stratego `+` across modules, GHC `IncoherentInstances`, Soufflé `choice-domain`): its results depend on evaluation or arrival order (Q1).
- **Numeric priorities** (CHR^rp): order-free in principle. But two authors pick numbers without seeing each other's, equal priorities stay non-deterministic, and a peer can outbid a local rule. That breaks the orphan argument (Q1, Q4).
- **Symbolic Knuth–Bendix completion** (adding rules automatically until critical pairs join): it assumes termination and an ordering on terms. It generates rules nobody wrote, which clashes with "refuse where the author can act" (Q1).
- **Lattice merge as the default for syntax:** expansions are code, and most code has no meaningful least upper bound. A merge fits only declared cases such as sets of attributes or diagnostics (Q1).
