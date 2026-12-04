# Stored definitions: claims

| claim | kind | backing | status |
|---|---|---|---|
| a `concept`, a `query`, a view and a macro write no fact; a `rule` writes `dialog.rule/*` | fact | `definitions-on-the-branch.md` section 1; the facts printed for the worked example on 2026-12-03 at `7aea9d73` | holds |
| two spellings of one concept, under other names and labels, are one `definition:` entity, and their signatures differ | fact | `rust/dialog-notation/tests/canonical.rs`; `todo` and `task` both printed `definition:EjS9qm…` | holds |
| a body equality to a constant and the head constant are one signature and one entity | fact | `tests/signature.rs`, `tests/closure.rs` | holds |
| a definition's canonical form keeps a callee as its name today, so a query's entity is not yet closed | fact | `definition.rs` module doc; `(todo ?v1 done: false title: ?v0)` in the printed form of `open` | holds; the proposal changes it |
| `Definition::of` refuses a `(rule (syntax …))` form | fact | printed `Refused("rule defines nothing")`, 2026-12-03 | holds |
| a stored rule points at the engine's concept entity, which is made of attributes and holds no field name | fact | `dialog.rule/conclusion` printed as `concept:EH1Q7P…`; `rust/dialog-query/src/concept/descriptor.rs`, `identify` | holds |
| the engine's `concept:` entity and the notation's concept `definition:` agree on when two concepts are the same | hypothesis | confirmed if, over the fixtures' concepts and their respellings, two have equal `definition:` exactly when they have equal `concept:`; refuted by one pair that differs (a candidate: lines with constants, keys, or `in:`) | open; decides decision 5 |
| the write gate refuses `dialog.definition/`, `dialog.source/` and `dialog.binding/` today | fact | `rust/dialog-corpus/src/tree.rs`, the reserved-prefix gate and its six carve-outs | holds |
| a release without those carve-outs accepts the facts on a pull | hypothesis | confirmed or refuted by a pull into an older build of a commit that holds one such fact | open |
| facts of cardinality one on one entity are elected separately after a concurrent write, so two of them can come from two writers | hypothesis | confirmed by a two-replica test that writes two attributes of one entity concurrently and reads a mixed pair; it is what tonk's per-field concepts show (`definitions-on-the-branch.md`, "What this avoids of tonk") | open; decision 1 rests on it |
| a retraction retires only the claims its replica had seen | fact | `rust/dialog-repository/src/repository/branch/transaction/migration/convergence.rs`, module doc | holds |
| retracting a stored rule removes every fact it is stored as, on this replica and on one that pulls | fact | `rust/dialog-notation/tests/retract_rule.rs` | holds |
| every attribute a rule's premises name is a trigger of it, `unless` included | fact | `rust/dialog-query/src/rule/statement.rs`, `on_entities`, `reads_entities`; read by the previous session's worker, not re-read here | holds as reported |
| a rule can be left out at resolution by a fact beside its body, with the rule-set cache moved when that fact moves | hypothesis | confirmed or refuted by reading rule resolution and its cache (`rust/dialog-repository/src/rules.rs`) | open; option 3 of the skip decision rests on it |
| a callee can always be inlined into a query's canonical form, a nested view included | hypothesis | confirmed when piece 4's tests store a view that calls a view and a fresh analyzer renders it | open |
| a pattern over a record value selects among the values of a many-valued attribute | hypothesis | the test for `syntax.form/is` shows it for one value; a test over `dialog.source/references` would confirm it | open |
| macro expansion runs no code and an expansion that does not end is refused | fact | `rust/dialog-notation/src/expand.rs`, the `loop` and `ping`/`pong` tests | holds |
| a binding should point at its source | opinion | the supervising session, 2026-12-03 | - |
| stored forms are retracted by entity | opinion | the supervising session, 2026-12-03 | - |
| a macro is stored as a concept is, and its uses are expanded before storing | opinion | the supervising session, 2026-12-03 | - |
| everything is under `dialog.`; macros are stored; a silent winner on a concurrent rebind is expected; stored forms must be retractable | opinion, deciding | Irakli, 2026-12-03 | - |
