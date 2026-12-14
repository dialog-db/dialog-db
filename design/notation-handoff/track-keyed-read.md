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

## STATE 2026-12-13 late (W worker)

- W1 DONE, pushed: `8a6510b8e` fix(query)!: nest concept reads to any depth on a bounded stack.
  `dialog-query/src/concept/query/nesting.rs` rewritten: a read polled inside 16 (INLINE) others hands
  itself to the outermost read (the driver), which polls it from the top of its own poll; no limit.
  `NestingTooDeep`/`MAX_NESTING` removed; `EvaluationError::ReadsItself` when, deeper than 48, the
  enclosing read's concept appears 8 times on the descent (missed cycle). Reads named by
  `ConceptDescriptor::identity_cell()` (memo Arc, no hashing). Tests: unit tests in nesting.rs
  (5000-deep chain, x3-repeat chain, cycle -> ReadsItself); `dialog-notation/tests/deep_chain.rs`
  (200-deep chain: select, view kept live, reopen, peer pull; volatile + filesystem).
  Worker call recorded in NI calls table. CHANGELOG updated. Suites on 8a6510b8e: qn 2460 passed/0 failed,
  repository (helpers,integration-tests) 1662 passed/0 failed; fmt + clippy clean.
- W3 IN PROGRESS (uncommitted in worktree): `ProgramAnalysis::reads` skips written-only attribute reads;
  new `ProgramAnalysis::reads_relations(rule)`; `resolve_bundle` fetches `derivations()` only when some
  rule's body has a non-written-only attribute premise. Cause found by allocation-stack capture: the
  analysis/resolve_bundle computed `gather_derivations` (and builtin_derived OnceLock) in reads that
  never needed it, and walked attribute concepts of written-only scans (extra resolve_bundle spans).
  A lazy gate in `referenced` (session.rs program_analysis) was tried: it moves derivations into
  subscribe-repoll's measured poll (+420 calls), so it is being reverted (build perf-w3b running).
  Perf (allocation calls, base = merged base cbd2390a5 -> w3a):
  rule-pinned 7593->7111, rule-install 139084->138873, rule-point 47256->47155, rule-session 63551->63450,
  rule-scan 59791->59689, rule-ranked 44519->43684, rule-overlay 281416->281295, rule-dispatch 424857->424862,
  rule-recursive 791621->791405, read-keyed-range 31109->30130; subscribe-repoll 10820->11240 (being fixed);
  counters resolve_bundle/resolve_rules go DOWN (e.g. rule-pinned 7->5). Bytes still up <1% on read-point
  (+0.73%, from d34cea71e, no rules involved: probably larger per-read future/stream state from `Reach`
  in DerivesRelation), rule-point +0.58%, subscribe-recursive +0.63%: not yet investigated.
  Perf binaries in $TMPDIR/perfbin (perf-cbd2390a5, perf-w1, perf-w3a, ...), script $TMPDIR/perfcmp2.py BASE NEW scenarios.
  No valgrind on this machine: instruction counts not measured.
- W2 NOT STARTED beyond failing tests: `rust/dialog-notation/tests/keyed_named.rs` (untracked) pins V2
  (union for starred across select/concept by key/any key/by name, view follows named member, unstarred elects one);
  all 3 fail today. Design as in the previous report (re-head collection rules onto the named relation's bundle
  with `(key = "b")`, and named rules onto the collection bundle), in `resolve_bundle` (session.rs ~3290, only
  `derives_keys(..).next()` is resolved) and RuleRegistry::bundle.
- Not yet done: merge origin/feat/m1-legacy-removal and origin/feat/layered-todo-m1.

## STATE 2026-12-14 (W worker, final; supersedes the "late" section above)

Branch feat/m1-keyed-read head `fc7cc6024`, pushed. Worker stopped on the coordinator's instruction (no W2).

- W1 DONE `8a6510b8e` (see section above).
- W3 DONE `fc7cc6024`: `ProgramAnalysis::reads` skips written-only attribute reads; new
  `ProgramAnalysis::reads_relations`; `resolve_bundle` and the analysis walk (`referenced`) ask
  `derivations()` only when some rule body reads a relation that may be derived (concept premises
  are still walked). Earlier attempt that returned early from `referenced` was WRONG (skipped concept
  premises, dropped resolve_bundle spans, moved cost into subscribe-repoll +420); not committed.
  Perf, allocation calls, `perf run` (no valgrind here, instructions not measured),
  base = merged base cbd2390a5 -> fc7cc6024 tree (perf-w3c):
  rule-pinned 7590->7595, rule-install 139083->139082, rule-point 47257->47259, rule-session 63551->63553,
  rule-scan 59791->59794, rule-ranked 44519->44523, rule-overlay 281415->281416, rule-dispatch 424859->424857,
  rule-recursive 791621->791625, subscribe-repoll 10820->10820, subscribe-recursive 866022->866024,
  subscribe-premise 7968->7970, read-point 20883->20883, commit-derived 71837->71838, first-query 940->940,
  read-keyed-range 31109->31113, window-joined/constant flat. All counters (spans) equal to base.
  (Before W3, b8d7c6c07 vs cbd2390a5: rule-pinned +1.78%, rule-install +0.78%, rule-point +0.72%,
  read-point +0.96%, rule-dispatch +0.71%.)
  REMAINING, not fixed: alloc BYTES still up <1% vs cbd2390a5 with equal calls: read-point +0.73%
  (+80 KB, ~400 B per read, no rules involved), rule-point +0.66%, rule-session +0.61%, subscribe-recursive
  +0.63%, commit-derived +0.58%, rule-dispatch +0.40%, rule-recursive +0.36%, rule-pinned +0.37%,
  subscribe-repoll +0.36%. Present since d34cea71e (cbd->b8d7 read-point bytes +0.97%); likely larger
  per-read stream/future state (Reach in DerivesRelation, dynamic.rs evaluate stream). Within the gate's 1%
  but not "no metric worse".
- W2 NOT STARTED. Failing tests saved: wip/keyed_named.rs (all 3 fail on fc7cc6024). Design notes in the
  section above.
- Suites on fc7cc6024 tree: `cargo test -p dialog-query -p dialog-notation --all-features --no-fail-fast`
  2460 passed / 0 failed / 7 ignored; `cargo test -p dialog-repository --features helpers,integration-tests
  --no-fail-fast` 1662 passed / 0 failed / 9 ignored; fmt and clippy (-D warnings, all features) clean.
- Not done: merge of origin/feat/m1-legacy-removal and origin/feat/layered-todo-m1.
- wip/ holds keyed_named.rs only.
