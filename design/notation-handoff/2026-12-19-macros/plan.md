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
| 6 | **A posted payload that does not fit its claim is refused** (the R1 backstop under D4's decision): a test that a fired event whose datum does not fit the field (text into `natural`) is refused at the host's check with `Mistyped`, nothing staged; the payload check itself stays in `view/html` | R1 backstop; D4 | `rust/dialog-notation/tests/handlers.rs` (or a new test file), `rust/dialog-html/src/event.rs` only if a gap is found | small | none (can run beside 1.1 and 1.2) |
| 6b | **The commit refuses a posted command whose payload does not fit its claim**, for a host that skips the analyzer (D4's backstop, taken to confirm): refused with a specific variant, nothing written, as the principal posting | R1 at the commit | `dialog-repository/src/stack/invoke.rs` and the transaction's commit, plus where claims reach the stack | medium, uncertain | 6; change C5 of [`target-notation.md`](https://github.com/dialog-db/dialog-db/blob/design/target-notation/design/updates/target-notation.md) (claims stored on the branch, decided 2026-12-16 as OQ5); a perf measurement of the write path, brought to the maintainer before building |
| 7 | **Check clauses and obligations**: check clauses read declared claims after declaration; `(fits ?x type)` obligations are discharged by the type check with the macro's code | 4 (second half, as written: `view/html` checks the payload against the claim) | `src/phase/expand/builtin.rs` (the seam as data), `src/phase/claim.rs` (`Relations` read as premises), `src/check.rs`, the type check | medium | 3; D3; milestone 1.1's type check |
| 8 | **`dialog-html` draws SVG**: namespace on the wire, `createElementNS`, the floor extended to SVG (animation of attributes, script, handlers). The display's element sets leave the floor and become per display | 8 (driver half) | `rust/dialog-html/src/policy.rs`, `src/applier.js`, the wire types and `VERSION`, `dialog-notation/src/view/policy.rs`, `src/view/shape.rs` (`templated`) | medium | D7 |
| 9 | **`view/html` as data**: the built-in `Html` macro removed; its clauses in a prelude document; milestone 1's (and 1.5's) view tests pass with their documents unchanged | 6 | `src/phase/view.rs` (mostly deleted), `src/phase/expand.rs` (`Rules::prelude`), a new `.clj` for the display, `tests/display_macro.rs` | large | 4 to 8 |
| 10 | **`view/svg` as a document**: its elements, attributes and checks; a browser test of `namespaceURI` and ops; the demo | 7, 8, 9 | a fixture `.clj`, `rust/dialog-html/tests/` (a browser test), the layered todo example's demo script | medium | 9 |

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
