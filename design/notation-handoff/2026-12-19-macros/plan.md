# Macros as data: plan

Written 2026-12-19 from reading `origin/feat/layered-todo-m1` at
`d9745cad`. Sizes come from reading the code, not from a build. The plan
assumes the recommendations in `decisions.md`. Where an answer changes a
pull request, that pull request says which decision it depends on.

No pull request starts before milestone 1 is met (the maintainer,
2026-12-13). Criteria numbers are the milestone's acceptance criteria in
`design/notation-requirements.md`.

## The gaps table, re-checked

| Gap | Estimate on record | From the code | Note |
|---|---|---|---|
| Rules about syntax only in memory | large | **large**: agreed | It also needs milestone 1.2's mechanism for system-only `dialog.` writes (R39), since `dialog.syntax/*` must be written by the system only. If a stored macro's check clauses read stored claims (D3), it also needs C5 of `design/updates/target-notation.md` (claims stored, decided 2026-12-16). |
| Redefining replaces; first applicable wins | small once the order is decided | **small**: agreed | Today's replacement is by `:name`, not by word. Two names for one word both stay, and push order picks between them. Under D1 the lookup is by word. |
| Set matching backtracks without bound | small to medium | **small to medium**: agreed | No bound in `src/pattern.rs`. `Bound` limits size, not matching time. |
| A rule applies only to a whole top-level form | medium | **medium**, uncertain | `Rules::step` tries the form and the members of `SEVERAL` only. Paths into a form (`parts_of`, `node_at`, `written_path`) exist, so expanding at marked inner sites is reachable. The size is uncertain until a spike (below). |
| No formulas over a keyword's name | small | **small**: agreed | `phase/expand/formula.rs`, 393 lines, already holds `syntax/max-field`. |
| Expansion cannot see declared claims | medium to large | **medium** for check clauses; **medium** more for obligations | `Macro::check` already runs after the claims are declared. Obligations depend on milestone 1.1's type check. |
| A rule's refusal is always `Refused` | small | **small**: agreed | |
| `dialog-html` refuses `svg`; no namespace | medium | **medium**: agreed | The floor must also refuse SVG animation of attributes (D7), and the wire needs a namespace field and a version bump. |
| **Missing: `view/html` rewritten as data** | none | **large** | `phase/view.rs` is 2,691 lines: keyed and inlined markup, handler lowering (`events`), command checks (`commands`, `bound_types`), formula result types. Under D4 (decided) the command checks become `view/html`'s check clauses, like the rest. This is the largest piece, and the table had no row for it. |
| **Missing: the display's vocabulary as data** | none | **medium** | Elements and attributes are checked from a host-supplied `Policies` keyed by display, in `view/shape.rs` `templated`. The display's sets have to move into the macro while the floor stays in `dialog-html`. |

## Pull requests, in order

Each pull request comes from a `wip/macros-<topic>` branch into the
integration branch, which is to be named when work starts (`feat/macros`
is proposed).

| # | Pull request | Criteria | Files | Size | Depends on |
|---|---|---|---|---|---|
| 1 | **A refusal carries its author's code.** `(refusal ?part "why" :code :ns/word)`; a new `Error` variant holding the code; matched with `matches!` | 5 | `src/lib.rs` (`Error`), `src/phase/expand.rs` (`Answer::Refusal`, `Rule::read`), `src/diagnostic.rs`, a test file | small | none |
| 2 | **A bound on set matching**, refused as `Endless`, with the rule named | 3 (part) | `src/pattern.rs`, `src/phase/expand.rs` | small to medium | none |
| 3 | **One definition per word, clauses in written order; two definitions of a word refused at the check, each listed** (D1, option C); namespaced words only (D2) | 2 (in memory), D2's refusal | `src/phase/expand.rs` (`Rules::define`, `define_all`, `forget`, `read`, `step`), `src/phase/document.rs` (`define`), `tests/query_word.rs` | small | D1, D2 |
| 4 | **Stored macros**: `dialog.syntax/*` written at commit by the system; two definitions of a word in force refused per D1, each listed; what a document compiled to stored inlined (C5), so a later definition changes nothing compiled; the analyzer reads the definitions in force before a check; what cannot be read is set aside and listed beside quarantined rules | 1, 2, 3 | `dialog-repository` (a module beside `src/rules.rs`; install in the transaction), `dialog-notation/src/store.rs` and `store/repository.rs`, `src/analyze.rs`, `src/phase/document.rs`; peer tests on both providers | large | 3; D5, D6; milestone 1.2's reserved-prefix work |
| 5 | **Nested rewriting and keyword formulas**: a clause marks inner sites the expander expands with the same word table, plus `syntax/keyword` (split and join a keyword's namespace and name) | 4 (first half) | `src/phase/expand.rs` (`step` sites), `src/phase/expand/formula.rs`, `src/pattern.rs` if a marker pattern is needed | medium | 3; the spike |
| 6 | **A posted payload that does not fit its claim is refused** (the R1 backstop under D4's decision): a test that a fired event whose datum does not fit the field (text into `natural`) is refused at the host's check with `Mistyped`, nothing staged; the payload check itself stays in `view/html` | R1 backstop; D4 | `rust/dialog-notation/tests/layered_todo.rs` (through `Host::fire`), `examples/layered_todo/host.rs`: `HostError::Refused(String)` flattens the refusal to text, so the test cannot assert `Mistyped` with `matches!` (`authority-tests.md`) until the host keeps the `Error` | small | none (can run beside 1.1 and 1.2) |
| 6b | **The commit refuses a posted command whose payload does not fit its claim**, for a host that skips the analyzer (D4's backstop, taken to confirm): refused with a specific variant, nothing written, as the principal posting | R1 at the commit | `dialog-repository/src/stack/invoke.rs` and the transaction's commit, plus where claims reach the stack | medium, uncertain | 6; change C5 of [`target-notation.md`](https://github.com/dialog-db/dialog-db/blob/design/target-notation/design/updates/target-notation.md) (claims stored on the branch, decided 2026-12-16 as OQ5); a perf measurement of the write path, brought to the maintainer before building |
| 7 | **Check clauses and obligations**: check clauses read declared claims after declaration; `(fits ?x type)` obligations are discharged by the type check with the macro's code | 4 (second half, as written: `view/html` checks the payload against the claim) | `src/phase/expand/builtin.rs` (the seam as data), `src/phase/claim.rs` (`Relations` read as premises), `src/check.rs`, the type check | medium | 3; D3; milestone 1.1's type check |
| 8 | **`dialog-html` draws SVG**: namespace on the wire, `createElementNS`, the floor extended to SVG (animation of attributes, script, handlers). The display's element sets leave the floor and become per display | 8 (driver half) | `rust/dialog-html/src/policy.rs`, `src/applier.js`, the wire types and `VERSION`, `dialog-notation/src/view/policy.rs`, `src/view/shape.rs` (`templated`) | medium | D7 |
| 9 | **`view/html` as data**: the built-in `Html` macro removed; its clauses in a prelude document; milestone 1's (and 1.5's) view tests pass with their documents unchanged | 6 | `src/phase/view.rs` (mostly deleted), `src/phase/expand.rs` (`Rules::prelude`), a new `.clj` for the display, `tests/display_macro.rs` | large | 4 to 8 |
| 10 | **`view/svg` as a document**: its elements, attributes and checks; `dialog-html`'s floor for any display (no script, no handler attributes, no `foreignObject`, no SVG animation of another element's attributes) and a policy that accepts SVG's namespace; a row view spread into a parent of another namespace refused at the check (from #1112's review: today a row view is read on its own, from HTML's namespace); the string renderer writing an SVG root it is given alone; a browser test of `namespaceURI` and ops; the demo | 7, 8, 9 | a fixture `.clj`, `rust/dialog-html/tests/` (a browser test), the layered todo example's demo script | medium | 9 |
| 11 | **Inline SVG in `view/html`** (the maintainer's decision, option B, `notation-requirements.md` at `954b04f87`, "I'm ok with B"): `view/html` accepts `[:svg …]` in a template and checks everything inside it by `view/svg`'s rules and floor, as the HTML parser switches namespace at `<svg>`. Until then `svg` stays refused under `view/html`, as #1112 has it. It sits on D10 (namespace by ancestry plus a root's `:xmlns`): the HTML display's policy accepts SVG's namespace inside `svg` only, and hands that subtree to `view/svg`'s checks | (f) | `src/view/markup.rs` (the policy asked per subtree), `rust/dialog-html/src/policy.rs`, `view/svg`'s document; tests that `[:div [:svg [:circle …]]]` is accepted under `view/html` and `[:div [:svg [:div …]]]` refused with `view/svg`'s code | medium | 7, 10 |

## State

- **6:** PR #1098 (`wip/macros-fired-payload` into `feat/macros`, cut from `feat/layered-todo-m1` at `e541ba47`, 2026-12-19).
  - Head `70e721a5`. The second independent review read READY. Lint Rust, Lints and native debug are green, so it meets the integration-branch merge rule. The merge was blocked by this session's permissions and waits on someone allowed to merge.
  - The first review read NOT READY: a doc comment was moved off its test, and the test checked the page instead of the data. Both were fixed.
  - Native release failed in `dialog-remote-fs::archive it_does_not_answer_an_abandoned_get_after_an_upload`. It is untouched by this PR: a timing assumption in the test, explained on the PR. The failed jobs were re-run once, and every check on `70e721a5` passed.
  - Finding: a fired value that fits no claim of its relation is refused as the generic `Error::Refused` (`phase/claim.rs`, `Relations::fitting`), not a specific variant. The test matches that variant and its message.
  - A specific variant would be a user-observable change of its own, proposed as a follow-up: `Error::Unfit`, or reuse `Error::Unfitting`, which already covers the case of several claims.

- **1:** PR #1105 (`wip/macros-refusal-codes`), stacked on #1098; it moves to `feat/macros` once #1098 merges. It adds `Error::Coded`, the code in the analyzer's rows, and refuses a code without a namespace at read (D9). Its independent review read READY; the findings it raised are pushed, including the title marked breaking (`feat(notation)!:`, since `Error` is not `#[non_exhaustive]`). Every check is green on `16c11e8c` except native debug, which is still running at 15:53Z.
- **2:** PR #1108 (`wip/macros-match-bound`), stacked on #1105. Its review read NOT READY: the bound counted tries, not work, and a fresh budget per rule application let a peer's document run for minutes. Being fixed: work is charged by the parts tried and copied, and one budget covers a form's whole expansion.
- **8:** PR #1112 (`wip/macros-svg-namespace`), stacked on #1108. The namespace now runs from the template through the wire (version 5) to the applier (D10). The safety floor every display keeps moves to item 10, where `view/svg` first admits SVG. Under review.
- **6** merged into `feat/macros` as `eea09f7dd` (#1098).
- **Beside the plan:** #1103, a flaky `dialog-remote-fs` test, filed. Its fix is PR #1104 into `feat/notation-integration`: `simulation::hold_gets`, a deterministic hold. Its independent review read READY; the two should-fixes it raised are fixed. Merged into `feat/notation-integration` as `5a900be05`. #1103 stays open until that reaches `main`.

## Running beside milestones 1.1 and 1.2

**Can run in parallel**:

- **1. Refusal codes.** It touches `Error` and `Answer::Refusal`, which
  neither milestone changes.
- **2. Set-match bound.** It touches only `pattern.rs`.
- **8. SVG in `dialog-html`.** It stays inside `dialog-html` and the
  view's policy. It bumps the wire version, so coordinate with any
  milestone 1.2 change to the wire. None is planned there.

**Collide, so wait or coordinate**:

- **3 and 5** collide with milestone 1.2's item 2 (criterion 4a): the
  older pipeline `src/expand.rs` is removed. `phase/expand.rs` uses its
  constants and shape tests (`SPARE`, `GROWTH`, `DEEPEST`, `SHAPES`,
  `is_shaped`) in 8 places, so the removal moves them and 3 edits the
  same code. Take 3 after item 2 lands, or agree who moves the constants.
- **4** collides with milestone 1.2's item 3 (R39, the `dialog.`
  prefixes). Stored macros need that mechanism to write `dialog.syntax/*`
  as the system. Wait for it.
- **9** collides with milestone 1.2's item 5 / the updates
  realignment (`!` instead of `command`, open decision 14). That changes
  what a handler posts and what claim it is checked against. Wait for it,
  or for its decision.
- **7** collides with milestone 1.1 (the type check and number typing,
  #1071, #1077 to #1079). Obligations are discharged by that type check.
  Wait for 1.1.

So the first pull requests that can start the day milestone 1 is met are
1, 2, 6 and 8. 3 follows milestone 1.2's item 2.

## Spike: proposed, not run

Nested rewriting (pull request 5): whether a clause can mark inner sites,
such as the handler key under markup, and the expander can reach them
with the word table, without a source-map rewrite.

The choice itself can be judged without a spike: explicit marked sites,
not every inner application of a macro word. A value is data, and a
datum that happens to read like a macro use must not be rewritten. So no
decision waits on the spike.

What the spike would settle is the size of 5. It belongs on
`spike/macros-nested`, never merged, and is not run under this brief,
since the brief allows a spike only where a decision cannot be judged
without one.

## Lessons from Cinch: a proposal, to confirm

The maintainer asked us to learn from ["Introducing Cinch, part 2:
metaprogramming"](https://www.iankduncan.com/engineering/2026-12-07-introducing-cinch-part-2-metaprogramming)
(2026-12-07). The M1 supervisor session summarized it, and this session
checked that summary against the article. The article is a design essay
with no implementation or spec linked, so what it describes is its
author's design, not observed behaviour. Nothing here is built before
milestone 1 is met.

**What the article says, as read:**

- Checks are rules over tables the compiler owns: modules, types, fields,
  signatures, call edges. Their diagnostics carry spans:
  `insert compiler/Diagnostic (diag/error "duplicate-route" first.span …)`,
  `error-at r.span`. That `error-at` writes into `compiler/Diagnostic` is
  implied, not stated.
- "Because rules only add facts until nothing new appears, evaluation
  converges to the exact same answer regardless of file order". Nothing
  is said about whether rewriting terminates.
- A dialect could be restricted with a "10-line rule inserting forbidden
  symbols into `compiler/HideSymbol`". This is proposed in the text, not
  shown in code.
- "`Const` which flags conflicting values as an error". Two tests that
  mock one function "fail loudly".
- "Every table materializes in canonical sorted order".
- "Pulling in a third-party dependency can never silently execute rules".
  Going further takes "an explicit capability opt-in". Grants are named
  for wrapping a function (`wrap-observe`, `wrap-around`), not for rules.
- Tooling: `meta explain` (a derivation tree down to file and line),
  `meta test … |> expect-diagnostic`, and `meta diff main..HEAD` over
  converged tables.
- No new surface syntax is defined. Extension is by rows (deriving
  clauses), by quoted code with splices, and by `open data` / `extend`.
  For defining a form like `view/html`, Turnstile remains the closer
  prior art (`decisions.md`, D3).

**What carries over:**

1. **Split rewriting from checking, and make checks rules that conclude
   only diagnostics.** This is D3's option A in Cinch's terms. A check
   clause matches an expanded form, reads resolved claims and the
   display's vocabulary, and concludes a refusal that carries the
   author's code and the written part.

   *Sizing both ways, as asked:*
   - **As the notation's own rules** (D3 A): check clauses read by the
     expander's matcher, with premises over the resolved claims. This is
     **medium**, as already estimated for pull request 7. The seam
     (`Macro::check`, asked after claims are declared) exists.
   - **As query-engine rules**, as Cinch runs them: the expanded document
     and the resolved claims would have to be stored as facts the engine
     reads. That is D5's option B, syntax as facts, so it is **very
     large**.

   So Cinch's framing does not make gap (c) smaller by itself. What makes
   it smaller is C5: once claims are stored (decided 2026-12-16), a check
   clause's "resolve the claim" is a read of the branch, not a new
   analyzer interface. Proposed: the notation's own rules now, with the
   same shape (match, read, conclude a diagnostic) so they can move to
   the engine later if D5 B is ever taken.

2. **Termination, D6, narrowed.** Check clauses conclude diagnostics only:
   no rewrite and no recursion. So they end, in any order. Only rewriting
   clauses can loop, and rewriting already has a step bound (`STEPS`)
   and a size bound (`Bound`), and pull request 2 adds a matching bound.
   D6 then concerns rewriting alone. Proposed as a constraint in pull
   request 7: a check clause that concludes `(syntax …)` is refused when
   it is read.
3. **A vocabulary is facts.** `view/svg`'s elements and their attributes
   are facts its document asserts. "Not allowed" is a check clause with
   `unless`, concluding a refusal with the macro's code. This is criterion
   7, and pull request 8's split: the display's sets become data, and
   `dialog-html`'s floor stays Rust. The article proposes the same for
   dialects (`HideSymbol`) without showing it, so it gives the idea, not
   an implementation.
4. **Conflicts are errors.** `Const` and exclusive mocks agree with D1
   option C, now taken. They add no new decision.
5. **Determinism.** Canonical sorted order is what criterion 2 needs where
   order would otherwise leak: definitions in force are read in key
   order, and the list of choices in an ambiguity refusal is sorted. Under
   C no result depends on order, so this matters only for how refusals
   and listings are printed.
6. **Capabilities: an open question, with a recommendation.** Should a
   peer's synced macro apply to a document only when the document uses
   its word, or should a library also need an explicit grant?
   - Today a macro runs only on forms of its own word. A peer's macro
     cannot touch a document that does not use that word. D2 makes the
     word namespaced, and D1 C refuses a second definition rather than
     letting it win.
   - What remains: the *only* definition of a word may be a peer's, and a
     document that uses the word trusts it. What it expands to is still
     checked by the core, and drawn under `dialog-html`'s floor.
   - **Recommendation: no grant in this milestone.** A namespaced word,
     ambiguity refused and the floor bound what a peer's macro can do.
     Revisit when information flow control is taken up. The requirements
     list "going deep into information flow control now" as out
     (2026-12-12T02:15Z), so the design should not close that door.
     **Taken by the macros session 2026-12-19, to confirm** (the M1
     supervisor session's instruction, the maintainer away): no grant in
     this milestone.
7. **Tooling, later, not in this milestone.**
   - *An explain view:* why a form was refused or expanded as it was,
     step by step to the written part. `Expansion` already records each
     step, its rule and its path; this connects to source maps (#1056).
   - *Refusals expected in a document*, `expect-diagnostic` style, for
     macro authors.
   - *A diff of what is set aside across commits*, beside quarantine
     reporting.
8. **Gap.** The article defines no surface form, so it informs checking
   and vocabulary, not rewriting. For rewriting, D3's reading of
   Turnstile stands.
