# Glossary

| term | meaning here |
|---|---|
| premise | One clause of a query or a rule body: a concept read, an attribute scan, a formula, a constraint or a resolver, written `{"assert": <name>, "where": {<cell>: <term>}}`. |
| formula | A built-in pure function from its input cells to its output cells, giving 0, 1 or N rows per input row (`rust/dialog-query/src/formula/query.rs:134-167`). Its inputs must be bound before it runs. |
| constraint | A built-in row-local test or binding: `==`, `coalesce`, `type`, `starts-with`, `<`, `<=`, `>`, `>=` (`constraint.rs:33-67`). Only `==` binds in either direction. |
| resolver | A built-in reader of content-addressed storage, given a handle (`of`) that must be bound, because a hash cannot be enumerated (`resolver.rs:1-29`). |
| application | One premise naming a formula, constraint or resolver, with a term for each of its cells. |
| concept read | One premise naming a concept, with a term for each field it binds or tests. No field must be bound by the caller. |
| cell | One named parameter of a formula, constraint or resolver: an input (required) or an output. |
| subject | The operand an application is "of": the one a reader takes the call to be about. For `math/quotient` it is `of`. `dialog/position` has none that reads as one. |
| binding pattern (adornment) | Which of a premise's operands are bound when it runs. Today it only picks a plan (`concept/query/adornment.rs:41-45`). It never decides whether a read is allowed. |
| mode | A binding pattern under which a relation can be answered. Today every concept has one mode, everything free, and every formula one, its inputs bound. |
| backwards | Running a formula to bind an input from its output and its other inputs. |
