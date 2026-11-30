# The crate's boundary: what it takes in place of a `Branch`

**For:** the maintainer, 2026-11-26. He said the notation "should not be messing with branches at all except perhaps for resolution", through a trait. The audit (`audit-2026-11-26.md`, Part 2) lists where the crate holds a `Branch` today. Not built: this note is what building it has to settle.

**Given,** decided: definitions are facts. A definition is written into the primary by default, and into `session:` when the document names it. A bare name resolves over both, and the session's shadows the primary's.

## Decided, 2026-11-30: three traits, in the notation

The goal, the maintainer's: `dialog-notation` has no dependency on `dialog-repository`, and reaches storage only through traits `dialog-repository` implements, so nothing in the notation assumes a branch. The end state: `dialog-repository` depends on the notation for the trait implementations alone (the maintainer: "trait should live in notation crate and repo will provide an implementation of it"), re-exports nothing of the reader, the analyzer or the compiler, and supplies nothing; `dialog-peer` supplies them to the replicas it builds, through its builder's holdings. An embedder that brings its own env and supplies nothing gets `EvaluationError::Unsupplied`, never an empty answer: the maintainer would rather that than a fallback that costs every query. The table below is the earlier proposal; what is decided differs from it in four ways.

- **Three traits, defined in `dialog-notation`**, implemented by `dialog-repository` once it may depend on the notation. Not in dialog-query, where they would be engine API with one caller, and not in a crate of their own.
  - `Read<E>`, the rows of a query with what is laid over it, implemented for `Branch`, `Stack`, `Transaction<&Branch>` and `StackTransaction<&Branch>`. One `Read` serves a one-shot answer and the read-through of what a transaction stages, as tonk's `Source` and `Pending` do (`tonk-schema/src/query_source.rs:104-123`).
  - `Watch<E>`, a standing query or fold with what is laid over it, its feed polled with the env by a method of `Watch`.
  - `Stage`, assert, retract and dispatch only, since its read is `Read`'s.
  - The env's provider bounds (`live::Reader`, 13, and `apply::Writer`, 18) leave the notation and sit on the implementations.
- **No `Resolve` trait.** Resolution is a `Read`: once definitions are facts, `notation/analyze` reads them through `dialog_query::supplied::Facts` at the query's revision. Tonk's YAML analyzer resolves through a trait with a method per kind of name (`tonk-analyzer/src/analyzer/graph.rs:142-173`); the notation's definitions are facts read by a query, so it has no use for one.
- **The overlay lease goes, by an engine change first.** A subscription takes a rule laid over every evaluation (`Subscription::with`, `FoldSubscription::with`, on `feat/subscribe-with-rule`), so `Watch` passes the rule and nothing is laid on the session overlay. `live.rs`'s `HOLDERS`, `LAYING` and the `dialog.n.live/*` facts go with it.
- **`apply::apply`**, the commit and its retry, moves to `dialog-repository`. No trait for it.

**Why not capabilities.** The maintainer would have liked these as `Provider<C>`, the way dialog expresses effects, if they fit. They do not, for three reasons read from the code:

1. `Provider::execute(&self, input)` takes no env (`dialog-capability/src/provider.rs:168-171`). In dialog the env is the provider, and a branch is a value performed against it. A command that reads a branch's facts through the env's storage needs a provider that pairs the two, a new type in `dialog-repository`, since the orphan rule forbids implementing a foreign `Provider` for a tuple.
2. `Watch` returns a handle polled again and again, each poll needing the env. As a command's output the handle must be a type the notation can name, so a trait object, which cannot carry a generic `poll<E>`. Either it holds the env borrowed for its whole life, or a second command polls it through a downcast.
3. `Stage` is a builder held by value across several calls, each generic over the statement, and the caller commits. As commands each call would take the transaction and a `dyn Statement` and hand the transaction back.

A one-shot `Read` would fit, at the cost of the pairing type; one boundary with two mechanisms was judged worse than three traits.

## Four traits, three of them the engine's

| trait | what it does | `Branch` today | `Stack` today |
|---|---|---|---|
| `Read` | rows of a `ConceptQuery`, or of a `Fold`, at the current state, with a rule laid for this read alone | `query().with(rule)` | `query().with(rule)`, every layer |
| `Watch` | the same, kept current, as deltas | `subscribe`, `subscribe_fold`; no rule, so `Live` leases `overlay()` | `subscribe` (shared, `settle`), `fold_subscription`; no rule |
| `Stage` | assert, retract, dispatch; read through what is staged | `Transaction` | `StackTransaction` |
| `Resolve` | the definitions in force for the names a document uses, at one state | none: the `Analyzer`'s memory | none |

`Stage` is `apply.rs:133` as it is: sealed, so only the engine's two transactions implement it, and the caller commits.

`Resolve` is not an engine trait. Definitions are facts, so resolving is a `Read` of the definition attributes (`definitions-plan.md`, (1)) over `memory:` and `session:`, the session's row kept where both name the same thing. It lives in the crate, generic over `Read`. It needs no engine change, only the facts to exist.

The analyzer stays synchronous. `Resolve` is asked once per document, before analysis, for every name the document uses, and gives a snapshot. The crate has no walk that collects those names yet: `check.rs:358` collects only derived attributes. It is a walk of the read trees, done before expansion. The `Expander` analyzes against that snapshot as it analyzes against its memory today. A definition the document makes is added to the snapshot as the document is analyzed, as it is added to memory today. The alternative, an analyzer that awaits each name, makes `check` async and its order of reads the order of names. Nothing needs that.

## What each module would call

| module | today | after |
|---|---|---|
| `parse`, `form`, `syntax`, `pattern`, `data`, `print` | nothing | nothing |
| `expand`, `analyze`, `check`, `declare` | the `Analyzer`'s memory | a `Resolve` snapshot. The memory remains, as a cache of it |
| `compile`, `view/plan`, `view/markup` | nothing | nothing |
| `apply::stage` | `Stage` | `Stage` |
| `apply::apply` | `Branch::transact`, `refresh` | stays a `Branch` convenience, or moves to the embedder: the commit and its retry are the caller's |
| `apply::answer`, `apply::rows` | `Branch::query` | `Read` |
| `live` (`Live`, `Standing`, `Watched`) | `Branch::query`, `subscribe`, `subscribe_fold`, `overlay` | `Read` and `Watch` |
| `select` | rows `live` gives it | the same, and `Read`/`Watch` of a `Fold` for what moves (below) |
| `view/tree` | rows `live` gives it | the same. Whether it belongs to the renderer is a separate decision |

## What needs an engine change

1. **A subscription that takes its rule.** `Stack::subscribe(query)` and `Stack::fold_subscription(groups, inputs)` take no rule. `Read` has one (`QueryLayer::with`), and `Watch` needs the same. With it, `Live`'s overlay lease goes: the `HOLDERS` and `LAYING` statics (`live.rs:161`, `170`), the `dialog.n.live/*` facts and about 245 lines. This is what the audit found, and it is the one change everything waits on.
2. **Rules held in `session:`: no change needed** (the rules session, from the engine's code, 2026-11-26). A rule statement placed `.at(session_layer())` lands its own `dialog.rule/*` facts in `session:`. Only a stack's *selection* skips `dialog.` writes (`batch.rs:1239-1253`, `placement.rs:191-192`). A stack's rule set takes rules held only in `session:` or a declared memory layer (`resolve_rules`, `session.rs:2533-2543`; `Stack::query`, `stack.rs:796-809`), and `session:` never syncs (`stack/sync.rs:117-172`). So a definition is placed by `.at(layer)` on the statement that writes it, not by a descriptor's `in`, which places a rule's *head cells*. Today the notation has no spelling for the first. `in: :session` on a line (c00bd87f3) is the second: a rule whose head line says it concludes into `session:`, while the rule itself is written to the primary. A definition's layer is the driver's argument, or a `Stage` that places what it writes (`definitions-plan.md`, (2)), never `in:`.
3. **Not needed to move:** a query that nests (#837). Without it, the evaluator keeps nesting (below).

## The order, each step building with its tests green

1. **The traits, implemented for `Branch` and `Stack`, called by nothing.** `Watch` on `Branch` keeps today's overlay lease inside its implementation. `Watch` on `Stack` leases the primary's overlay too, which a stack reads as `memory:` (`stack.rs:107-112`). The bookkeeping rows show there, as they would today.
2. **`answer` and `rows` take `Read`.** Tests pass a `Branch` unchanged. A new test on a stack: a document that writes `in: :session` then selects it answers its own write (it cannot today).
3. **`Live` takes `Read + Watch`.** The overlay code moves from `live.rs` into the `Branch` and `Stack` implementations of `Watch`, and `Live` names no `Branch`. `tests/live.rs` and `tests/view.rs` run on both implementations.
4. **Definitions written as facts** (`definitions-plan.md`, commits a to d). `Resolve` over `Read` gives the snapshot, and `Analyzer::open` builds one. `tests/model.rs`: an analyzer opened from the facts gives the same `Checked` as the in-memory one on every document it runs.
5. **`session:` definitions** (plan commit e): the driver places a definition's statements `.at(session_layer())` when asked to. Tests: a bare name defined in both resolves to the session's; one in the primary alone resolves to it.
6. **Engine change 1 lands.** Each `Watch` implementation drops its lease and passes the rule. The statics and `dialog.n.live/*` go. Every earlier test stands.
7. **`select` hands what it can to folds** (below). The standing-select tests gain a counter of how often an answer is rebuilt whole.
8. **The `repository` feature holds the implementations alone.** `Branch` is named only there and in tests.

Steps 1 to 3 need nothing from the engine and nothing from the maintainer. Step 4 needs the plan's open questions answered: who owns `db.*`, and what is written for `pick`. Step 5 needs the spelling of "define this in the session" decided, and it is not `in:`.

## What `select`'s evaluator keeps

My reply to the audit corrected its F5. Here it is as an estimate. Not measured: it is what the code's shapes say, and the line counts are guesses from the evaluator, `select.rs:586-1112` by the audit's count.

- **Moves to engine folds:** a select whose answer gathers one level, a count or a `(distinct ?x)` per row of its conditions. That is one `Fold`, with the conditions as its group query, the collected read as its input query, and `Count`, `CountDistinct` or `Distinct` as its fold (`reduce.rs:122-153`). Several collected reads of one answer are several `Fold`s over the same group query, joined on the group's fields. Standing, each is a fold subscription, maintained per group, in place of today's rebuild of the whole answer whenever any row moves (`live.rs:700-737`).
- **Stays:** an answer that nests, a collected record whose own fields are collections (`{:title ?t :tags (distinct ?g)}` gathered per list). A `Fold` folds the values of one input query per group. It has no group within a group, so the evaluator builds the inner sets and places them in the outer ones. It also keeps the join of several folds by group key, and building the answer's records. Estimate: about half of the 520 lines stays, and nesting stays whole-answer until #837.
- **Goes either way:** the `count`-only refusal (`select.rs:1106-1111`). `Fold` has the six folds a rule head already takes.

## Not decided here

- Whether `view/tree` and the HTML checks move to the renderer (audit, Part 3).
- Whether `apply::apply` stays in the crate as a `Branch` convenience.
- What a definition in another repository's layer means (deferred by the maintainer).
