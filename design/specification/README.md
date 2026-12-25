# Specifications

A specification states what an implementation must do, so that a person who
was not part of the work can build a compatible implementation. Start with
[specification 000](000-foundation.md), which holds the conventions that every
specification follows: the requirement words, the order of precedence, the
statuses, and how specifications build on each other.

| Number | Title      | Status | Implementations | Explored in | Notes |
| ------ | ---------- | ------ | --------------- | ----------- | ----- |
| 000    | [Foundation](000-foundation.md) | draft  | none            | none        |       |
| 001    | [Rules about syntax](001-rules-about-syntax.md) | draft  | none            | [macros](../macros/design-clauses.md) | `dialog-notation` implements an earlier design, where the first clause written wins |
| 002    | [Relations and their definitions](002-relations-and-their-definitions.md) | draft  | none            | [types across definitions](../exploration/types-across-definitions/README.md) | `dialog-notation` stores types inferred from other rules (#1295) |
| 003    | [Written forms and commands](003-written-forms-and-commands.md) | draft  | `dialog-notation`, on the 0.6 branch | requirements R7, R45 to R62 on `docs/notation-requirements` | what `!` means; there is no `command` form |
