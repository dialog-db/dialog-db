# Worker "view macro" notes (branch feat/m1-view, worktree .claude/worktrees/m1-view)

## Step 1 inventory: what `view` did that `concept` did not (read at 2bb3d887f)

| What | Where | Becomes |
|---|---|---|
| Starred head refused, `Error::StarredView` | `phase/view.rs` `shaped` | html display's check (the `view/html` macro) |
| Markup bound by `(?h = [...])` moved into the head | `phase/view.rs` `inlined`, prelude `:markup` + formula `syntax/view` | html display's (macro); `:markup` rule and `syntax/view` formula dead, removed |
| Markup written in the head, handlers lowered | `phase/view.rs` `literal` | html display's (macro) |
| Handler lowering `:onclick (send)` -> `:on/click (cmd! f: …)`; `EventKey`, `Handler` (options shape), `Inert`, `EventRead`, `Refused` (not a send) | `phase/view.rs` `events`/`kind`/`handler` | html display's (macro `expand`) |
| A handler in a view's premises (not its markup) refused `Handler` | `document.rs` after `shaped` | html display's (macro `expand`) |
| Commands a handler posts: declared, field set, `EventType` (html event read types), `Unfilled` | `phase/view.rs` `commands`/`posted` | html display's (macro `check`, needs the declared claims) |
| Spreads of rows collapsed before reading | `document.rs` pre-pass word list (`view`) | macro collapses its own form; `view` removed from the list |
| Claim `:cardinality :many` (relation in full) | prelude `:view` | dead: the defect. Macro expands to `concept`, whose rule declares `:one` |
| `:view` rules (claim + deduce / deduce for a short name / refusal of a non-fact head) | prelude | dead: `concept` rules; the macro refuses a non-fact head with the same message |
| `derives` counts `view` steps | `document.rs` | dead: counts `concept` |
| A handler anywhere outside a view's markup refused `Handler` | `phase/expand.rs` `stray_handler` | stays, generic: a handler outside a display macro's markup (no display checked it) |
| Primitive `deduce` whose head holds lowered events: commands checked | `phase/view.rs` `primitive_commands` | stays (core form written by hand, not a view) |
| Value kept as a shape (`is_view`: `{:html [..]}`; or any repeat) | `view/shape.rs` | not view-specific: any concept/rule whose value holds markup; stays |
| `ShapeError::Redefined` (two shaped rules of one relation in one document) | `check.rs` 610-630 | not view-specific (shape); stays |
| Element/attribute vocabulary (renderer `Policy`, `Unsafe`, `Template`) and placement | `check.rs` `compiled_under` -> `Shaped::templated`, keyed on the `:html` field | html display's check, but runs at check time where the compiled shape exists (needs `Shaped`), keyed by the field; unchanged |
| `Binding.posts`, wire VERSION 4 fields | dialog-html | host's rendering; unchanged |
| `(view …)` in a template / `{:view …}` map refused | `view/markup.rs` 218/271 | legacy refusals (L18 track); untouched |
| older walker `(view todo :item …)`, `retired_view` | `expand.rs` 1682, `expand/gather.rs` 76 | older pipeline; `retired_view` removed with plain `view` (step 7) |

## Done (pushed feat/m1-view): 53ec90c9e macro, fef7a671a host (C19 F), bc63e60cd rename + NI + CHANGELOG
C20 probe outcome recorded in NI calls table ("worker finding (C20 probe)"): type discrimination does not hold; displays use different relation names.
