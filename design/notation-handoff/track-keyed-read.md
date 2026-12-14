# Track "keyed read": a stored rule reading a keyed collection sees what another stored rule concluded into it

Read `/Users/gozala/.bb/thread-storage/thr_c4retia4dz/common-rules.md` and the repo's `.claude/rules/*.md` first.

Defect (breaks "what is accepted runs"): a stored concept, or a `deduce`, whose premise reads a keyed collection `(?l :list/item* {?k ?r})` answers the ASSERTED entries but none that a stored `deduce` CONCLUDES, even with a constant key. A select with two reads (whose own rule is laid at ask time) reads both; non-keyed chaining of rules works. Reproduction: `rust/dialog-notation/tests/paged_query.rs` (the comment that replaced `it_takes_bounds_as_the_querys_own_parameters`; original at `git show 849b05e16:rust/dialog-notation/tests/paged_query.rs`). Suspected, unverified: dialog-query's `relation_read` returns `None` when the attribute is not a constant (a keyed entry's attribute is `<domain>/<key>` with the key a variable).

K1 Reproduce with a minimal failing test at the lowest level that shows it (dialog-query if possible, else dialog-notation), select AND subscription.
K2 Find the cause; report file:line. Fix it so a rule's keyed read sees derived entries exactly as it sees stored ones: variable key, constant key, key range/comparison, starred and unstarred entries, a recursion through the keyed read (terminates), and under subscription (an entry appearing/disappearing as the concluding rule's premises change; select == fold of edits).
K3 Restore the paged test as a concept with bounds read from `session:` facts (track-concept.md C9), assertions kept, and remove the comment.
K4 No stored-format change; no perf/soak baseline or tolerance touched (if a gate moves, fix or report numbers). If the fix is larger than a few hundred lines or needs a planner cost-model change, stop after K2's diagnosis and report the design and size.
Checks before the report: `cargo fmt --all`; `cargo clippy --all --all-targets --all-features -- -D warnings`; `cargo test -p dialog-query -p dialog-notation -p dialog-repository --all-features --no-fail-fast`.

## REVIEW of d34cea71e (coordinator, 2026-12-13). A new worker starts HERE. NOT landable until V1 is fixed.

State: branch `feat/m1-keyed-read` at 765c1965f, worktree `.claude/worktrees/m1-narrow`. K1–K3 built. An independent review reproduced the following (its probes: an archive of dba0cd6dc with `rust/dialog-notation/tests/zz_probe.rs`; rewrite them as real tests).

V1 BLOCKING regression: stack overflow on select when the rule closing a negation cycle is installed AFTER the rule reading the collection. Two transactions, both accepted at check with no diagnostics:
  tx1: (claim (:list/item* {text entity}) :xyz.list.item) (claim (:todo/title text) :xyz.todo/title)
       (concept (?l :list/keyed* {:key ?k :member ?r}) (?l :list/item* {?k ?r}))
       (claim (:todo/done text) :xyz.todo/done) (assert (todo:b :todo/title "b"))
       (deduce (?t :todo/done "y") (?l :list/item* {?k ?t}))
  tx2: (deduce (list:todos :list/item* {?x ?t}) (?t :todo/title ?x) (unless (?t :todo/done _)))
  then `(select (?t :todo/done ?x))` or `(select (?l :list/keyed* {:key ?k :member ?r}))` aborts "has overflowed its stack" (unbounded: `SelectRules` alternates between the collection's attribute concept and `todo/done`, top-down, no fixpoint, no quarantine). The same rules in ONE document, or with the concluding rule first, are detected: newest rule set aside, `dialog.rule/quarantined` reported. At base 49d583f44 both selects answer `[]`. Likely: `resolve_bundle` (dialog-repository `session.rs` ~3279) rewrites the reader into a concept premise on the collection AFTER the cycle analysis saw the unrewritten keyed read (no `rule_edges` edge: `dependencies.rs` ~276, `relation_read()` is `None` for a variable attribute). A peer syncing the second rule produces the same state, so peer data crashes a replica.
  Fix at the cause: the dependency analysis must see the same edges evaluation follows, whatever the install order: give an unrewritten keyed read (variable key, text key, OPTIONAL keyed read, a `key_split` that returns `None`, a peer-written rule body with a refined variable attribute) an edge to the collection's cover key, so stratification/quarantine decides identically in every order, local and synced. Evaluation must never recurse unboundedly on any rule set a peer can write: if a cycle is ever missed, it ends in a reported set-aside or a bounded error, not a stack overflow. Tests: this cycle in all three orders (one document; reader first; concluder first) and as a PEER (second rule arriving by sync onto a replica holding the first): replica opens, unrelated reads answer, the rule is reported set aside; the same through an optional keyed read and a text key.
V2 Wrong answers (pre-existing, same at base; fix here since you are in the code): a relation derived both by NAME (`(deduce (list:todos :item/b todo:z) …)` with `(claim (:item/b entity) :xyz.list.item/b)`) and as a collection ENTRY at key "b": a concept `(?l :list/item* {"b" ?r})` answers only the named rule's `todo:z`, a select answers only the entry `todo:a`, a variable-key concept never answers `todo:z`. Every reader must answer the union for a starred collection (one elected for unstarred), identically from a concept, a select and a view. Cause: `dynamic.rs` `derived()` ~421–445 returns the named rules' read without adding `collection_read()`; `resolve_bundle` resolves only `derives_keys(..).next()`.
V3 Cost. The review read these as NEW allocations; remove each or show it is not on a gated path: (a) `resolve_bundle` runs `reading_collections` over every head at every bundle assembly, cloning (`Relation::try_from(the.clone())`, `to_string()`): skip the pass entirely when no rule concludes into any collection (one check), and do not allocate per premise; (b) subscription demand recording now builds a `Vec` and a second `format!` per read (`session.rs` ~2601): no second key unless a collection rule exists for that domain; (c) `affected.rs` ~823 builds `collection_read()` eagerly for every attribute premise: build it only after the check says something derives it; (d) `RuleRegistry::derives_relation` on a miss does `half()` + `on_entity()` (`format!`); (e) variable-attribute reads now call `kind()` (owned clone) and allocate for a refined keyed read. Then RUN the perf scenarios locally before/after (`rust/dialog-perf`; at least `rule-dispatch`, rule-install, rule-overlay, first-query, the subscribe-* ones) against 49d583f44 and report the numbers: target no metric worse. The open gate failure on the PR is `rule-dispatch` +1.0% instructions; this change must not add to it. Baselines and tolerances are not to be touched.
V4 Tests the review found missing: a concluding rule installed and retracted while a view is open; written and derived entries at one unstarred key; odd keys ("", "1", "a b", "x/y"); integer and position-marker keys on positional collections (the uppercase position-name vs Symbol/Position choice in `collection()`); rules in different layers of a stack.
V5 CHANGELOG: mention that `DeductiveRule::reading_derived` (exists at v0.5.0) now also rewrites collection reads. A stored-format change is NOT forbidden if a correct fix needs one (compatibility is owed only to v0.5.0 data; say so in the entry's compatibility bullet and mark `!`).
Order: V1, V2, V3, V4, V5. Merge `origin/feat/m1-legacy-removal` before each push; push only `feat/m1-keyed-read`. Checks as before, plus the perf numbers.

## STATE after the V1–V5 worker (feat/m1-keyed-read at b8d7c6c07, pushed)

Done per its report (to be independently reviewed with your work): V1
(cycle through a fact read set aside from every end; `Polarity::Opaque`;
`ProgramAnalysis::reads`; 8 tests in `tests/keyed_read_cycle.rs`), V4
(tests in `tests/keyed_read.rs`, `stack/keyed_read_layers_tests.rs`), V5
(changelog). Merged `origin/feat/m1-legacy-removal` as of that time.

Remaining, in order:

W1. **The nesting limit is a defect.** 5930793eb added `MAX_NESTING` (48):
concept reads nested deeper end in `EvaluationError::NestingTooDeep` at
evaluation. That is a limit that first shows when the result is used
("What is accepted runs"), and the requirements say there is no nesting
limit. A chain of 49 concepts each reading the next, with no cycle, must
answer. Required: evaluation of an acyclic chain of any depth does not
overflow the stack and is not refused (make the descent iterative or
heap-allocated, or evaluate bottom-up); a true cycle is what analysis sets
aside. If a bound must remain for a peer's data that analysis cannot
classify, it sets that rule aside and reports it, and never fails a read
of an acyclic program. Tests: a 200-deep acyclic chain answers through
select, subscribe and after reopen; as a peer too.

W2. **V2** (named relation and collection read as one bundle, one
election; the design in the previous report: the named relation's bundle
installs the collection rules' heads re-headed onto key `name`, and the
collection's bundle installs the named rules for each derived
`domain/<symbol>`). First write the failing tests that pin V2 (a select,
a concept and a view must answer the same for a named write, a keyed
write and a concluded entry at one key), then build.

W3. **Perf leftovers.** Allocation calls against 49d583f44: rule-pinned
+1.81% (bytes +1.47%), rule-install +0.79%, rule-ranked +0.35%,
rule-point +0.28%, rule-scan +0.23%, rule-session +0.21%. The brief's bar
is no metric worse on scenarios that use no keyed read. Find where the
+60 to +135 calls come from (bisect d34cea71e's pieces with the perf
tool's allocation counters) and remove them. Do not touch
`perf/baseline/` or any gate setting; if a cost cannot be removed, stop
and report the before and after numbers and what the cost buys.

Then merge `origin/feat/m1-legacy-removal` and
`origin/feat/layered-todo-m1` again (both moved), run the suites, push.
