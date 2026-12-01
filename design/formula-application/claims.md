# Claims

| claim | kind | backing | status |
|---|---|---|---|
| The registry of formulas, constraints and resolvers is closed, and each takes fixed, named cells | fact | [inventory](inventory.md); `formula/query.rs:134-167`, `constraint.rs:33-67`, `resolver.rs:288-311` | holds |
| Ten formulas have no `of` cell, and seven have no `is` | fact | [inventory](inventory.md), Q3 | holds |
| Every rule is plannable with nothing bound, or is refused when it compiles (`TypeError::RequiredBindings`, `TypeError::UnboundVariable`) | fact | `rule.rs:376-425`, `planner.rs:228-241`; tests `it_refuses_a_rule_whose_pattern_can_never_be_bound`, `it_refuses_a_head_field_the_body_does_not_bind` | holds |
| A binding pattern only picks a plan; no concept requires a bound parameter | fact | `concept/query/adornment.rs:41-45`, `rule/deductive.rs:314-318` | holds |
| No formula runs backwards; `==` is the only premise that binds in either direction | fact | `formula/cell.rs:14-17`, `constraint/equality.rs:129-147` | holds |
| An inverse is sound for integer `+` and `−`, `text/concatenate` with one side bound, `boolean/not`, `position-parts` and `attribute-parts`, and for no other formula | fact | [inventory](inventory.md), Backwards column, from each formula's `compute` | holds |
| A stored rule body holds each formula premise's cell names | fact | `formula/query.rs:45-52` (serializes as `{"assert", "where": <params>}`); `DeductiveRuleDescriptor.when` (`rule/deductive/descriptor.rs:39-58`) | holds |
| Renaming a formula cell changes the identity of every stored rule that uses it, so it is a stored-format change needing a migration such as `Branch::upgrade_rules` | hypothesis | the identity colours each variable by "which premise shape, under which parameter" (`rule/canonical.rs:24-26`). Confirmed if a rule's identity differs after one formula cell is renamed; refuted if it does not | open; not blocking, since the decision (C, spelling only) renames no engine cell |
| Allowing a concept that requires a bound parameter takes three engine changes: (1) modes chosen by binding pattern, (2) a plan that may fail for one binding pattern instead of `expect`, (3) an error at query time when a required parameter is free | hypothesis | from Q1 and Q2 of the [inventory](inventory.md). Confirmed by a sketch that compiles such a rule and answers it bound; refuted if another place assumes "plannable with nothing bound" (the cache key, subscriptions, `upgrade_rules`) | open |
| `(+ 2 with: 3 is: ?f)` is tedious | opinion | the maintainer, relayed by the coordinating session, 2026-12-01 | - |
| Positional parameters are not wanted just for formulas | opinion | the maintainer, relayed, 2026-12-01 | - |
| A formula or resolver application should not be mistaken for a concept read, or the difference should not matter | opinion | the maintainer, relayed, 2026-12-01 | - |
| Respelling costs nothing until 0.6 ships, and costs something after | opinion | the maintainer, relayed, 2026-12-01: "None of this has shipped so costs of change are negligible today, they become non negligible as soon as 0.6 ships." | - |
| Binding-pattern modes are not wanted now: a concept's body holds attribute lines, a rule's head is a concept, and the compiler requires a formula's inputs to be bound in the body | opinion | the maintainer, relayed, 2026-12-01 | - |
