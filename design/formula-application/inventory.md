# Formulas, constraints and resolvers the engine registers

Read on main 65ea77b55. Paths are relative to `rust/dialog-query/src`.

**Names the request assumed that do not exist:** there is no `text/split`, no `entity/derive`, and no `position` other than `dialog/position`. The registry is closed (`formula/query.rs:134-167`, plus `notation/read` at `:62`).

**How a name is resolved:** a premise's `assert` string is tried first as a constraint, then as a resolver, then as a formula (`proposition.rs:195-209`).

## Shared behaviour

These columns are the same for every formula, so the formula table below does not repeat them.

| Situation | Formula | Constraint | Resolver |
|---|---|---|---|
| **Inputs** | Every field not marked `#[output]` is a required cell (`formula/cell.rs:14-17`). | Each operand is hard-required, except `==`, whose two sides form one choice group (`constraint/equality.rs:129-147`). | `of` (the handle) is required (`resolver.rs:166-168`); every other cell is an output. |
| **Output already bound** | Computed, then compared. A different value is a `Conflict`, which drops the row (`formula/query.rs:286-292`, `formula/bindings.rs:101-120`). A constant matches by number value across types (`bindings.rs:103`). | `==` compares by number value; `coalesce` compares with strict `==`. A different value drops the row (`equality.rs:195-209`, `coalesce.rs:270-279`). | A different value drops the row; numbers match by value (`resolver.rs:684-703`). |
| **Input unbound, at planning** | The premise stays infeasible (`Infeasible::NeedsAll`), so the planner defers it until something binds its inputs (`planner.rs:97-119`). If nothing ever can, planning fails with `TypeError::RequiredBindings` (`planner.rs:228-241`), and a rule fails that way when it is compiled (`rule.rs:376-380`). | Same. Only `==` with neither side bound also has `estimate() = None`. | Same. An unbound handle is infeasible, and `estimate()` is `None` (`resolver.rs:127-133`). |
| **Input unbound, when the premise is built** | Omitted: `OmittedRequirement`. Blank: `BlankRequirement` (`cell.rs:169-175`). | | |
| **Input unbound, at run time** | Only a guard: `UnboundFormulaVariable` (`bindings.rs:52-70`). | `EvaluationError::UnboundVariable` | |
| **Input is `Absent`** | Drops the row (`query.rs:254-262`). | | |
| **Input of the wrong type** | Drops the row (`query.rs:291`). | | |
| **Partial operation** (overflow, integer division by zero, a parse that fails, a record that does not verify) | No row: a non-match, never an error (`formula/number.rs:9-15`). | | |
| **Arity** | Fixed for every formula (the struct's fields). | Fixed. | Fixed. |

## Formulas

| Name, `file:line` | Inputs → outputs | Could take more operands | Backwards (an input from the output and the other inputs) | Rows per input row |
|---|---|---|---|---|
| `math/sum`, `math.rs:14` | `of: N`, `with: N` → `is: N` | yes (associative) | Integers: yes (`of = is − with`, checked; none on underflow). Floats: no, because of rounding (`(a+b)−b ≠ a`). | 0/1 |
| `math/difference`, `math.rs:49` | `of: N`, `subtract: N` → `is: N::Signed` | no | Integers: yes (`of = is + subtract`), but `is` is signed where `of` may be natural, so a negative result has no natural `of`. Floats: no. | 0/1 |
| `math/product`, `math.rs:146` | `of: N`, `times: N` → `is: N` | yes | Integers: only if `times ≠ 0` and `times` divides `is`. `times = 0` admits any `of`, so it is not a function. Floats: no. | 0/1 |
| `math/quotient`, `math.rs:174` | `of: N`, `by: N` → `is: N` | no | No: integer division truncates (`checked_div`, `number.rs:123`), so `of` lies anywhere in `[is·by, is·by+by−1]`. Floats: no, because of rounding. | 0/1 (none for an integer `/0`) |
| `math/modulo`, `math.rs:202` | `of: N`, `by: N` → `is: N` | no | No: infinitely many `of`. | 0/1 |
| `math/floor` `:79`, `math/round` `:102`, `math/truncate` `:125` | `of: N` → `is: i128` | no | No: lossy. | 0/1 |
| `text/concatenate`, `string.rs:11` | `first: String`, `second: String` → `is: String` | yes | Yes with `is` and one side bound: strip the prefix or suffix, and no row if it does not match. With `is` alone: `len+1` splits (several rows). | 1 |
| `text/length`, `string.rs:34` | `of` → `is: u32`, counting **bytes** (`:44`) | no | No: lossy. | 1 |
| `text/upper-case` `:54`, `text/lower-case` `:74` | `of` → `is` | no | No: case is lost. | 1 |
| `text/like`, `string.rs:100` | `text`, `pattern` (glob) → `is`, which is `text` itself | no | No: a pattern stands for a set of texts. It is a filter with an echo. | 0/1 |
| `boolean/and`, `logic.rs:11` | `left`, `right` → `is` | yes | Only from `is = true` (both sides true). `false` is ambiguous. | 1 |
| `boolean/or`, `logic.rs:34` | `left`, `right` → `is` | yes | Only from `is = false`. `true` is ambiguous. | 1 |
| `boolean/not`, `logic.rs:57` | `value` → `is` | no | Yes: one-to-one. | 1 |
| `text/from`, `conversions.rs:10` | `value: Any` → `is: String` | no | No: lossy (`Bytes(n bytes)`) and ambiguous (`"1"` comes from a natural, an integer or a text). | 1 |
| `unsigned-integer/parse` `:43`, `signed-integer/parse` `:66`, `float/parse` `:89` | `text` → `is` (u128 / i128 / f64, NaN gives no row) | no | No: input is trimmed and many texts give one number (`"01"`, `" 1"`). The only inverse is a canonical text, not the text read. | 0/1 |
| `dialog/revision`, `revision.rs:58` (cached) | `of: Record` → `this`, `branch`, `issuer`, `authority`, `edition` | no | No: needs a signature and hashes. | 0/1 (none if unverified) |
| `dialog/revision-parent`, `revision.rs:108` (cached) | `of: Record` → `this`, `parent` | no | No: a child from a parent would need a reverse index over stored facts, which makes it a scan. | **N**, one per distinct parent |
| `dialog/revision-slot`, `revision.rs:154` | `of: Entity` → `is: Entity` | no | Possible from a legacy name, but not offered. | **1 or 2** |
| `dialog/key-part`, `key.rs:43` | `of: Bytes` → `part`, `at`, `kind`, `text`, `bytes` | no | No: `part` hashes `of`. Rebuilding a key from its parts is an aggregate over many rows. | **N**, ≥1 for non-empty input |
| `dialog/separator-part`, `key.rs:87` | the same cells | no | No, for the same reason. | **N** |
| `dialog/position`, `position.rs:51` | `member`, `after`, `before` → `is` | no | No: `after` and `before` are not determined by `is`. | 0/1 |
| `dialog/position-parts`, `position.rs:99` | `of: Relation` → `namespace`, `position` | no | Yes, in principle: `namespace/position` rebuilds the attribute. Not offered. | 0/1 (a filter on positions) |
| `dialog/attribute-parts`, `attribute.rs:21` | `of: Relation` → `domain`, `name` | no | Yes, in principle: `domain/name`, with the name's kind told apart by its first character. Not offered. | 0/1 |
| `notation/read`, `query.rs:62`, cells `supplied.rs:207-228` | `text` → `at`, `tree`, `start-line`, `start-character`, `end-line`, `end-character` | no | No. Its code comes from another crate, and a rule that holds it is refused (`TypeError::SuppliedInRule`). | **N**, one per form |

## Constraints

Written `{"assert": name, "where": …}` (`constraint.rs:33-67`). Each yields 0 or 1 rows per input row.

| Name | Operands | Behaviour | Backwards |
|---|---|---|---|
| `==` (`constraint.rs:37`, `equality.rs:56`) | `this`, `is`, each a term, a map or a list; one choice group | Either side bound binds the other, and maps and lists are taken apart (`:272-308`). Both bound: compares by number value. Absent equals Absent; Absent against a value drops the row. | **Yes**: symmetric by design. It is the one premise that binds in either direction. |
| `coalesce` (`:41`, `coalesce.rs:65`) | `source`, `fallback` (in) → `is` (out) | Arity 3. Not a list of sources. | No: `is` equal to the fallback could come from either the value or Absent. |
| `type` (`:45`, `type_of.rs:43`) | `of` (in), `is` is a kind, not a term | Filter | No |
| `starts-with` (`:49`, `starts_with.rs:55`) | `of`, `prefix` (in) | Filter. A constant prefix narrows the scan range. | No: infinitely many matches. |
| `<` `<=` `>` `>=` (`:53-66`, `compare.rs:105`) | `of`, `with` (in) | Filter. A constant side narrows the scan range. NaN or Absent drops the row. | No |

## Resolvers

A resolver "selects by content address over the immutable block universe … a resolver's rows are a pure function of the handle it is given". It reads only content-addressed storage, so it needs its handle bound: a hash cannot be enumerated (`resolver.rs:1-29`). Its cost is 50,000 (`:127`), so the fact reads that bind its handle are planned before it.

| Name, `resolver.rs` | Handle → outputs | Rows | Backwards |
|---|---|---|---|
| `tree/node` `:292` | `of` (node) → `kind`, `size`, `count`, `scale`, `novelty`, `version`, and the 10 format cells | 0/1 | No |
| `tree/span` `:295` | `of` → `span`, `at`, `node`, `separator`, `until`, `scale`, `rank`, `novelty` | N, one per child | No: a parent from a child needs a reverse index over mutable state, which makes it a scan. |
| `tree/entry` `:298` | `of` → `entry`, `at`, `span`, `key`, `rank`, `state`, `retraction`, `origin`, `edition`, `cause`, `collapsed`, `supersedes`, `spill`, `blob`, `blob-size`, `blob-version` (absent where they do not apply) | N | No |
| `tree/block` `:301` | `of` → `bytes` | 0/1 | Possible in principle (the handle is the hash of the bytes), but not offered. |
| `tree/value` `:304` | `of` (`asset:`) → `size`, `bytes` | 0/1 | Same as `tree/block`. |
| `notation/analyze` `:309`, `supplied.rs:230` | `forms` (List) → `at`, `severity`, `code`, `message`, `path` | N | No. Its code is supplied by another crate, and a rule that holds it is refused. |

## Q1. A relation answerable only under some binding patterns

**No. Every rule must be plannable with nothing bound, or it is refused when it is compiled.**

`concept/query/adornment.rs:41-45` is one bit per operand (bound or free, plus ranged). It only picks a plan and keys the plan cache (`concept/query/rules.rs:157-165`, `:336-345`). The module doc cites magic sets, but there is no rewrite and no "must be bound" mode. `DeductiveRule::plan` treats planning under every adornment as infallible: `.expect("an analyzed rule is plannable by construction")` (`rule/deductive.rs:314-318`).

Of a rule's premises, only a positive scan, a concept, `==`, a formula's or resolver's outputs, and `coalesce`'s `is` bind. A negated premise never binds (`planner/feasibility.rs:17-18`), and neither does a formula input.

| Head field | Refused at compile | Error | Test |
|---|---|---|---|
| Bound by nothing | `rule.rs:388-425` | `TypeError::UnboundVariable` (`error.rs:197`): "A rule's conclusion references a variable that no premise binds." | `rule/canonical.rs` `it_refuses_a_head_field_the_body_does_not_bind` |
| Bound only by a formula input, a negation or a resolver handle | `rule.rs:376-380`, an empty-scope plan; `Planner::fail` | `TypeError::RequiredBindings` (`error.rs:428`): "Required bindings are not bound in the rule environment." | `pattern/tests.rs:1432` `it_refuses_a_rule_whose_pattern_can_never_be_bound`; `dialog-repository` `branch/session.rs:5680` `it_refuses_a_rule_that_names_no_nodes`, whose doc reads "cannot be installed: nothing in it says which nodes" |

Optional head fields are exempt in a plain rule (left out of the conclusion) and checked in a reducing rule (`rule.rs:394-410`).

## Q2. A read of a concept whose rule puts a head parameter through a formula, with that parameter free

| Shape | Planner | Outcome | Test |
|---|---|---|---|
| Head parameter is the formula's **output** (`math/sum of: ?a with: ?b is: ?total`) | The formula is infeasible until `?a` and `?b` are bound, so it is planned after the scans that bind them. A bound `?total` is compared against the computed value instead. | Rows derived | `planner.rs:715` `it_orders_formula_after_its_input_scan`; `rule/deductive/descriptor.rs:505` `it_compiles_rule_with_formula` |
| Head parameter is a formula **input** that another premise also binds | The formula runs after that premise. | Plannable under every adornment | the ordering tests |
| Head parameter is **only** a formula input | The empty-scope plan at compile finds nothing feasible. | Refused at install: `TypeError::RequiredBindings`. Binding it at read time cannot rescue the rule, because it never installs. No error at query time, no wait, no silent empty answer. | no test of this exact shape; the nearest is `it_refuses_a_rule_whose_pattern_can_never_be_bound` |

So a formula is never run "backwards" to serve a read. A concept whose head parameter only a formula's inputs can reach does not exist in the engine today. Allowing one would take three things:
- a binding-pattern-dependent mode;
- a plan that is allowed to fail per adornment;
- an error at query time for the free case.

## Q3. The candidate spelling

The candidate: bare parts pack into `of` (one part is that value, several are a tuple), the result is always `is:`, and everything else is named.

| Formula | Engine cells today | Under the candidate | Reads badly or is ambiguous? |
|---|---|---|---|
| `math/sum` | `of`, `with` → `is` | `(+ ?a ?b is: ?s)`, so `of = (?a, ?b)` | **A cell mismatch:** the engine has `of` and `with`, not a tuple `of`. Reads fine as a commutative operation. Both "one bare part plus a named rest", `(+ ?a with: ?b is: ?s)`, and "a tuple" are legal for one call, so there are two spellings for one meaning. |
| `math/product` | `of`, `times` | `(* ?a ?b is: ?p)` | The same as sum. |
| `math/difference` | `of`, `subtract` | `(- ?a ?b is: ?d)` | **Ambiguous** without a convention: which is the subject? A "first is `of`" convention is only implied by tuple order. `(- ?a subtract: ?b is: ?d)` is clear. |
| `math/quotient` | `of`, `by` | `(/ ?a ?b is: ?q)` | **Ambiguous** in the same way. `(/ ?a by: ?b is: ?q)` reads well, and that is the engine's own shape: one bare part = `of`. |
| `math/modulo` | `of`, `by` | `(mod ?a ?b is: ?r)` | **Ambiguous**, as above. |
| `math/floor`, `round`, `truncate` | `of` → `is` | `(floor ?x is: ?i)` | Fine. |
| `text/concatenate` | `first`, `second` | `(text/concatenate ?a ?b is: ?t)` | **No `of` cell:** the tuple would have to map to `first` and `second`. Order matters (not commutative) but reads naturally left to right. |
| `text/length`, `upper-case`, `lower-case` | `of` → `is` | `(text/length ?t is: ?n)` | Fine. |
| `text/like` | `text`, `pattern` → `is` (echo) | `(text/like ?t pattern: "a*" is: ?t2)` | **No `of` cell** (it is `text`). `is` is a copy of the input, so "the result" says little: it is a filter. |
| `boolean/and`, `or` | `left`, `right` | `(and ?p ?q is: ?b)` | **No `of` cell.** Fine as commutative, and the natural candidate for more operands. |
| `boolean/not` | `value` → `is` | `(not ?p is: ?b)` | **No `of` cell** (it is `value`). Reads fine. `not` also collides with negation (`unless`) as a word. |
| `text/from` | `value` → `is` | `(text/from ?v is: ?t)` | **No `of` cell** (it is `value`). Fine otherwise. |
| `*/parse` | `text` → `is` | `(float/parse ?t is: ?f)` | **No `of` cell** (it is `text`). Fine otherwise. |
| `dialog/position` | `member`, `after`, `before` → `is` | `(dialog/position ?m after: ?a before: ?b is: ?p)` | **No `of` cell**, and the subject (`member`) is not what the operation is "of". Three inputs; the tuple form `(dialog/position ?m ?a ?b …)` would be unreadable. |
| `dialog/revision-slot` | `of` → `is` | `(dialog/revision-slot ?r is: ?slot)` | Fine, but it yields 1–2 rows, so `is` is "a result", not "the result". |
| `dialog/revision` | `of` → 5 named outputs | `(dialog/revision ?rec this: ?r branch: ?b …)` | **No `is`:** several outputs, all named. "The result is always `is:`" does not apply. |
| `dialog/revision-parent` | `of` → `this`, `parent` | `(dialog/revision-parent ?rec parent: ?p)` | **No `is`**; N rows. |
| `dialog/key-part`, `separator-part` | `of` → 5 named outputs | `(dialog/key-part ?k at: ?i text: ?t)` | **No `is`**; N rows. |
| `dialog/position-parts`, `attribute-parts` | `of` → 2 named outputs | `(dialog/attribute-parts ?a domain: ?d name: ?n)` | **No `is`.** |
| `notation/read` | `text` → 6 named outputs | `(notation/read ?src at: ?i tree: ?f)` | **No `of` and no `is`**; N rows. |

What the table shows:
1. **Mismatches with the engine's cells.** "One bare part is `of`" matches the engine wherever an `of` cell exists: math, `text/length` and the case changes, every `dialog/*` formula but `position`, and every resolver.
   - Nine formulas have no `of` cell: `concatenate`, `like`, `and`, `or`, `not`, `text/from`, the three parses.
   - `dialog/position` has none either, and its first input is not what it is "of".
   - Six, plus `notation/read`, have no `is`: `revision`, `revision-parent`, `key-part`, `separator-part`, `position-parts`, `attribute-parts`.

   So either the engine renames cells, or the spelling maps differently per formula.
2. **The tuple rule changes arity, not just spelling.** Several bare parts as one tuple `of` is a cell shape the engine does not have, since every formula takes fixed, named operands. It would be sound for `+`, `*`, `concatenate`, `and` and `or`, which are associative and could take more operands. For `−`, `/` and `mod`, the subject is position 0 only by convention. Keeping "one bare part is `of`, the rest named" (`(/ ?a by: ?b …)`) avoids the ambiguity and is the engine's existing shape.
3. **`is` is overloaded.** `==` already uses `is` as an operand that either side can bind, so `(… is: ?x)` on a formula means "output" and on `==` means "the other side". Several formulas yield many rows (`revision-parent`, `revision-slot`, `key-part`, `separator-part`, `notation/read`, and the resolvers `tree/span`, `tree/entry` and `notation/analyze`), so `is` names "each result", not "the result".
4. **Backwards.** The one premise that binds in both directions is `==`. No formula runs backwards today. The candidates where an inverse is sound:
   - integer `+` and `−`;
   - `text/concatenate` with one side bound;
   - `boolean/not`;
   - `position-parts` and `attribute-parts`.

   Under Q1, a concept relying on one would need a binding-pattern mode the engine does not have.
