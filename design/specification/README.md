# Specifications

A specification states what an implementation must do, so that a person who
was not part of the work can build a compatible implementation. Start with
[specification 000](000-foundation.md), which holds the conventions that every
specification follows: the requirement words, the order of precedence, the
statuses, and how specifications build on each other.

| Number | Title      | Status | Implementations | Explored in | Notes |
| ------ | ---------- | ------ | --------------- | ----------- | ----- |
| 000    | [Foundation](000-foundation.md) | draft  | none            | none        |       |
| 001    | [Rules about syntax](001-rules-about-syntax.md) | draft  | none            | [macros](../macros/design-clauses.md) | `dialog-notation` on main implements an earlier design, where the first clause written wins. Revised 2026-12-23 to rules about syntax as ordinary rules evaluated by the engine; state in [the handover](../macros/handover-2026-12-23.md) |
