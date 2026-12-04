# Storing macros

**Problem it serves.** A library defines a macro and its documents use
it. A replica that pulled the library, or the same one reopened, meets
those uses as unknown forms. The prelude's macros are compiled in and
are not the case in point.

## What a macro is today

Read at `7aea9d73`:

- A macro is a rule about syntax: `(rule (syntax TEMPLATE) (expand PATTERN) PREMISE…)`.
  Where a form matches the pattern, the template stands
  (`rust/dialog-notation/src/prelude.clj`).
- A concept is itself turned into one by the prelude: `(concept (todo …) LINES)`
  becomes a rule whose pattern is `(todo ?this ... ?fields)`. So the
  analyzer already treats a concept as a macro with a name.
- A macro is kept in the expander's memory. `Definition::of` refuses a
  `rule` form ("rule defines nothing"), so a macro has no canonical form
  and no entity.
- Most patterns apply a word, `(expand (text-field ?name))`, and that
  word with the pattern's labels is a signature. A pattern that applies
  a variable has none.
- Expansion substitutes and matches; it runs no code. An expansion that
  does not end is refused (`expand.rs`, the `loop` and `ping`/`pong`
  tests).

## Decision 1: what of a macro is stored

| Decision: what a library's macro leaves on the branch, for the problem above |
|---|---|---|---|
| criterion \ approach | **Status quo**: nothing | **A. The three facts**: a `definition:` of kind `:macro` made of its canonical form, a `source:`, and a `binding:` under the word its pattern applies | **B. Only its results**: each use is expanded and what it produced is stored; the macro is not |
| a second replica reads a document that uses it | 🔴 unknown form | 🟢 the word resolves through the binding as any name does | 🔴 the documents already applied are fine; the next one that uses the macro is an unknown form |
| two spellings of one macro | not applicable | one entity, by the labelling a rule's variables get | not applicable |
| redefining it | in memory only | the binding moves; the earlier macro stays, found by its entity | not applicable |
| taking it back | restart the process | retract the binding or the definition ([design-retraction.md](design-retraction.md)) | nothing to retract |
| what has to be built | nothing | a canonical form for a `(rule (syntax …))` form; today there is none | nothing |

## Decision 2: what a stored definition holds where a macro was used

| Decision: what a definition holds in the place a macro was applied, for: nothing stored follows a name |
|---|---|---|
| criterion \ approach | **X. The expansion**: the form is expanded first, and the definition holds only kernel forms | **Y. A reference**: the definition holds `(definition:<macro> …)` and is expanded when read |
| the macro is redefined later | 🟢 no stored definition changes | no stored definition changes, since the reference is by entity |
| the macro's definition is retracted | 🟢 stored definitions that used it are unaffected | 🔴 every definition that used it can no longer be read |
| two authors reach one meaning through different macros | 🟢 one definition | two definitions |
| what a reader needs to evaluate a stored definition | the definition | the definition and every macro it reaches, in the form they had |
| where "which macro was used" is kept | the source map: the form as written and `{name, entity}` for the macro | the definition itself |
| a form the macro turns into several definitions | each is stored as itself, and all share one source | needs a definition that stands for several |

## Opinion (the supervising session, 2026-12-03)

A with X. A macro is then stored exactly as a concept is, and a stored
definition is closed over macros as it is over names. X is the same rule
the queries follow when a callee is inlined.

## Open

- `?` A macro whose pattern applies a variable has no word to bind
  under. It could be stored with no binding and loaded by every analyzer
  on open, or refused outside the prelude. The prelude's warning rule is
  one (`(expand (?name ... _) in: :head)`); whether any library fixture
  has one was not checked.
- `?` `(rule (warning …))` forms are kept beside macros today. Whether
  they are stored as kind `:macro` or have their own kind.
- `?` Whether the prelude itself should be stored on the branch or stay
  compiled in. Stored, two releases read one document the same way;
  compiled in, a release can fix it.
