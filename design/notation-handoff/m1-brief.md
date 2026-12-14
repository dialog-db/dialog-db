# Milestone 1 remaining work (PR #1025, branch feat/layered-todo-m1)

Re-read this file whenever you resume. Tick items off in your reports, not here.

Worktree: `/Users/gozala/Documents/Codex/2026-11-30/i-w/dialog-db/.claude/worktrees/agent-a11716cac174efa96`. Touch no other worktree.

Rules: `.claude/rules/*.md` (design-principles.md first). Plan: `design/views/differential-subscriptions.md`, `design/notation-integration.md` (§3 election table, A1–A4, calls table).

Mechanics: git network ops, `gh`, signing need `dangerouslyDisableSandbox: true`. Never disable commit signing. No Co-Authored-By lines (hook rejects). Never touch `perf/baseline/`, `soak/baseline/`, tolerances or gate config; if a perf gate fails, report numbers and stop that item. Small conventional commits (`!` for breaking), push as you go. Before each push: `cargo fmt --all`, `cargo clippy --all --all-targets --all-features -- -D warnings`, affected crates' tests. Compatibility is owed only to what v0.5.0 stored; port fixtures, carry no legacy forms. Failing test first for every fix. Never narrow or weaken a test to get green. Uncovered decisions: smallest call consistent with the docs, recorded in the calls table dated 2026-12-13 as "worker call, to confirm"; invent no new language constructs. Disk: check `df -h /System/Volumes/Data`; below 40 GB free, remove `target/debug/incremental` in this worktree only.

Done and pushed (1066eee13): P1-P7, H, B, Q1 (two gaps left, see R), Q2, Q3, Q4 (partial, see R), Q5, Q6, Q9. Sections A, B, H and Q1-Q6/Q9 below are history: read them for context only.

REMAINING, in this order: J (section J at the end, top priority, absorbs I), then R4, R1, R2, R3 (section R at the end), Q7, Q8, the "also verify" list at the end of Q, then C, D, E, F, I, G.

## A. Review findings

P3 The remedies the Undetermined message names must exist and be tested in a concept head, a plain rule head and a view: `(max ?x)`, `(min ?x)`, `(distinct ?x)`. `distinct` is reportedly only a read-term word (`expand.rs` ~2536). Name only remedies that exist and are tested. Do NOT change the rule; write up in your report, with examples, legitimate shapes now refused with no natural remedy: a unique inverse the analysis cannot see, `(rule (?t :todo/list-name ?n) (?l :list/todo* ?t) (?l :list/name ?n))`; an unstarred concept whose caller binds the layer.

P4 `functional()` changed from "unstarred" to "cardinality one", and grocery.clj was bent (`:cardinality :many` without a star became `:one`, rule identities re-recorded). Decide by the star rule whether `:cardinality :many` without a star is legal for a document's claim (`Claim::unstarred_many`), restore the fixture to mean what it meant (star it if that is the legal spelling), give the change its own Breaking bullet. Fix the CHANGELOG sentence "Before, a concept elected one of the candidates silently" (wrong: before, the prelude declared concept claims `:many`, reads returned every candidate and views failed at poll).

P5 Table vs tests: (a) pin that two LAYERS at equal editions break the tie the same way on two replicas; (b) the tree-head test says "unstarred or starred" but exercises only unstarred: add a starred concept tree head; (c) refusals for A2 and `:in (max ?layer)` are asserted only as generic `Error::Refused(_)`: specific variants; (d) a key added BELOW the current least is a `move`: pin it; (e) `induce` heads are exempt from the singular rule while the table and CHANGELOG say "any rule head": make them agree, stating why.

P6 `tests/accepted.rs`: no row reaches `ShapeError::Asked` or `Unlowered` (remove unreachable variants or add rows); `Then::Runs` only checks non-empty HTML: assert it equals the select's answer drawn; `templated` (shape.rs ~614) skips when the analyzer has no renderer, so one document is accepted without and refused with: make the check independent of configuration.

P7 `leveled.rs` `one()` shows the least value when a hole holds several; make the fallback the same election the read makes, or make the oracle and a debug assertion catch divergence. Add data to the renamed-levels test that changes which name wins.

## B. Collection claims (maintainer, 2026-12-13; calls table, spec, CHANGELOG)

1. A collection claim (text-, keyword- or position-keyed) names the DOMAIN its entries are stored in, because an entry is stored as `<domain>/<key>` (the key or position is the attribute name), as on main and in tonk: `(claim (:todo/item* {position entity}) :app.todo.item)`, read `(?list :todo/item* {?at ?item})`. The star says what it says everywhere: how many values ONE attribute holds, here the attribute `<domain>/<key>`. So: a positional relation is always starred (several members may share a position; main's position marker is an uppercase first byte; tonk declares it cardinality many); a text- or keyword-keyed collection is unstarred when a key holds one value (the read elects it like any single-valued attribute: `(claim (:list/item {text entity}) :app.list.item)`) and starred when a key holds many. An unstarred positional claim is refused. Check this against main's dictionary cardinality and say in the report if main means something else by it. (Coordinator call, to confirm, calls table 2026-12-13; it resolves your open question.) Today the branch takes an attribute-shaped name (`:app.sidebar/at`) and rewrites it to the domain `app.sidebar.at` (`member_domain` in `phase/resolve.rs`): remove the rewrite. Keep what existing fixtures store unchanged (`:app.sidebar/at` becomes `:app.sidebar.at`).
2. Refuse at check, specific variants and tests: an unstarred positional claim (message points at the star); an attribute-shaped name on a collection claim; a bare domain on a non-collection claim.
3. Do NOT refuse a collection sharing its domain with ordinary attributes or another collection. Maintainer: a separate domain is best practice only; reading a domain's ordinary attributes as dictionary entries is intended; a position's attribute name carries a marker that tells it from other names; the entry's value type filters what does not fit. Pin with tests and spec: a keyed read over a shared domain returns ordinary attributes whose value fits and skips the rest without error; a positional read returns only position names (`app.todo/title` in the same domain is not a member; peer-written non-position names or wrong-typed values are skipped, never an error); a text key equal to an attribute's name writes that attribute (state it as the consequence, one test, recommend a separate domain in docs). Fixtures keep separate domains.
4. Port every fixture's keyed collection to the starred, domain-named form.

## C. Repetition in trees

Replace the worker-invented `(... ROW)` repeat with spreading a collection, aligned with the existing `...` spread (`{... ?entries}`, `#{... ?effect}`, `?first ... ?more`): `[:ul ... {?at ROW}]` (keyed or positional: rows ordered by key; for a position key it is an ordered bag, several rows at one position all show, none overrides) and `[:ul ... #{ROW}]` (set, no author order). Identity stays natural (the row's own undetermined variables); a key or position change alone is a `move`. Port fixtures, then remove `(... ROW)`. Rewrite §3.11 of differential-subscriptions.md as the decision record (it still shows an `(at …)` illustration). This form is the maintainer's leaning, not finally confirmed: mark the calls-table row "to confirm".

## D. Layered todo on positional relations

Move the fixture `rust/dialog-notation/tests/fixtures/layered-todo.clj` and example `rust/dialog-notation/examples/layered_todo/` sidebar and list onto positional relations; add a test that two replicas reordering concurrently converge to one order.

## E. A4

One name defined as both a claim and a concept with different types: build neither option. Add peer tests showing what happens today when the two arrive from different replicas and that nothing breaks (set aside and reported if anything is unusable).

## F. Stage 5 deletions

Per differential-subscriptions.md §6/§2: `Step::View`, `Plan`, `Markup`, `:html/render`, `Watched::poll` Maintainer/Patch, legacy query/view spelling, `Live::watch_plan`; restore parked ports via `scratch/park.py unpark`. One rendering path only.

## G. Browser tests and PR body

Focus kept on rename, on an election change, on reorder; sibling spreads. Update the PR body's op counts (body ends with `🤖 Generated with [Claude Code](https://claude.com/claude-code)`).

## H. Spec only: Milestone 1.5 — reorder layers by dragging

Add the section between milestones 1 and 2 in notation-integration.md, with a calls-table row (2026-12-13, maintainer). Do not implement.

Purpose (maintainer): dragging proves the view system can handle a complicated event sequence (start, over, drop, cancel) and temporary state held in the session layer, without host JavaScript ("we should be able to express this kind of thing to build actual UIs"). It is a try with a stated fallback: if the notation cannot express it and adding support is a large effort, the drag is exposed through a web component (sapling PDD019/021 direction). Say what would trigger that pivot.

Shape: a drag drops a layer between two others; one command writes one position between its neighbours (`dialog/position`); the subscription emits one `move`; Up/Down stay as the keyboard path; handlers are in the notebook, reading DOM drag or pointer events through the event-binding paths (`design/views/event-bindings.md`), row data from `data-layer`, transient drag state in the session layer.

Gap list (the main deliverable): for each need, say whether it works today, is a small addition, or is large, with evidence: binding dragstart/dragover/drop or pointer events; `preventDefault`; reading `dataTransfer` or the target row; session writes at dragover frequency and what each costs in commits and edits; clearing transient state on drop, cancel and page reload. The spec currently says drag needs a custom element's `.detail`; check whether that is true.

Acceptance: a drag reorders with one `move` and focus kept; two replicas dragging concurrently converge; a drop on itself or an unchanged slot writes nothing.

## Follow-ups after C

- The Undetermined message (P3) names `(... ?x)` as a remedy; when C removes `(... ROW)`, name the spread form instead and update the test.
- Milestone 1.5 gap rows stay spec only.

## Not to start

Recursion (stage 6), either A4 option, a read-only star `(?t :rel* ?s :in ?layer)`, cross-layer "last" election, milestone 1.5 or 2 implementation, stylesheets as data.

## Final report

Exact, and say what is NOT done: commits pushed with SHAs; per item done/partial/not done; every refusal variant added and its test name; decisions made and recorded; the P3 examples; what main and tonk store for positions; test, clippy and fmt results with commands; `gh pr checks 1025` for the pushed head. If budget runs low, push what is green and report the remainder; leave nothing uncommitted.

## Q. Second review (of 3512fad43..b6c5657ef). Failing test first for each. Do Q1-Q5 before F.

Q1 (high) A peer's rule can still make local commits fail, against the CHANGELOG ("data a replica did not write never makes its commits fail") and the comment at `batch.rs` ~1452. (a) `batch.rs` ~1457 `route_shares(round, &held)?` on what rules derived returns `CommitError::UnboundLayer` for a layer the stack does not hold: a peer-planted inductive rule with head layer `?at`, bound from a peer fact to `memory:nope`, premised on something every stack commit stimulates, fails every local stack commit. (b) `induce.rs` ~481 `refuse_derived_invalid_rules`: a peer rule whose head writes a `dialog.rule/source` that is not a rule fails any commit that fires it with `InvalidRule`. Coordinator call (to confirm, calls table): the derive step never fails a commit for what a rule derived; a derivation that cannot be placed or is not valid is skipped, and reported where a query can see it, following the rule-quarantine model (say which rule, what it derived and why it was set aside). A locally authored rule is refused where it is written when the problem is knowable from the rule alone. Test both as a peer (planted through `arrive`, layers the stack does not hold).

Q2 (medium) The install-time refusal is bypassable. (a) `batch.rs` ~1301 `changes.take_shares()` runs before `refuse_invalid_rules(&changes, …)` at ~1399, so a rule body asserted `.at(layer)` through `stack.transaction()` is never judged by `refuse_body` or `refuse_layered_declaring`, yet layers hold and fire rule bodies. Judge rule bodies written into layers too. (b) a local rule whose head writes `dialog.rule/source` can install a declaring rule; `refuse_derived_invalid_rules` calls only `refuse_body`. Under Q1 a derived invalid rule is set aside and reported, not installed: make that cover this.

Q3 (medium) `one_layer` (`phase/compile.rs` ~133-180) counts ANY other premise mentioning the layer variable as binding it. Accepted but binding nothing: a type premise `(entity ?layer)`; a check-only equality `(?layer = ?other)` where `?other` is only another unstarred read's free layer; a formula taking `?layer` as input. Count only premises that can produce the variable: a fact read that is not an unstarred read's own `:in`, an equality with a bound side, a formula output. Also `(?t :todo/tag* _ :in ?layer) (?t :todo/status ?s :in ?layer)`: a starred read in the same free layer counts as binding, which ranges the unstarred read over every layer holding a tag. Run it and report what the engine answers; if it yields one row per layer it is the unbuilt "every layer's value" through a side door: refuse it and say so in the spec, unless the engine's answer is well defined and you can state it in the §3 table with a test.

Q4 (medium) A peer's layered declaration that lands in a non-primary layer is "read by nothing" and reported by nothing: `placement.rs` ~921-955 builds `SetAsideLayer` only from the primary and the session store. Report it as set aside (queryable), and assert the report in the peer test (`stack.rs` ~4908).

Q5 (medium) `misnamed_durable_by_rule_scenario` (`stack.rs` ~6114) was flipped: a local command whose locally installed rule derives a misnamed layer declaration used to fail the commit with `InvalidPlacement`, now it lands and the layer is set aside on reopen. With Q1's call this is the intended behaviour (derived, so set aside and reported), but it must be reported at the time, not first on reopen: the set-aside must be visible to a query right after the commit. Assert that, and state the rule in the spec: what a commit writes directly is refused; what a rule derives from it is set aside and reported.

Q6 (low) `claim.rs` ~784 exempts any claim with `layer == "control"` from the star rule, so an ordinary document can write `(claim (:todo/tag text) {:the :app.todo/tag :cardinality :many :in :control})`. Close it: exempt only what the notation itself writes, or say precisely who may declare into `control`.

Q7 (low) Tests weaker than their claims: `two_layers_at_equal_editions_…` has "there" pull the same pointers in one repository in the same layer order: build the two replicas so layer order and arrival order differ; the induce-head test asserts only `rows.len() == 1`: assert which value and on a second replica; the remedies test never runs a rule head or view head that reads the `(max ?x)` concept, and never a repeat in a concept; `election.rs` ~829 `starred.watch(...).is_err()`: `matches!` on the variant. State in the spec that independent (unsynced) replicas can elect differently and synced ones cannot.

Q8 (low) `Leveled::one` (`leveled.rs` ~457): confirm shape lowering reads a bare unstarred claim through the engine's cross-layer election, not a raw per-layer scan, with a test (two layers, different values, view equals select). In release the fallback must be the same election, not the least value.

Q9 (nit) CHANGELOG: removing `ShapeError::Asked` and `Analyzer::new()` refusing every view are breaking: mark the bullet "Breaking:". The markup check now fails closed without a UI policy; say in the spec that accepting a view requires a policy.

Also verify and report (from the reviewer's "not verified"): markup bound through an `(?view = [...])` premise is checked under the policy at compile; a member of a starred positional relation left at two positions after concurrent moves shows once at its lesser position (D's convergence test should cover it); whether `host.rs` `fire`'s restore `Set` on an event that changes nothing would disturb an in-progress native drag (add as a row of the 1.5 gap list).

## R. Left over from Q (do first)

R1 A peer rule that loops still fails the commit: `InductionDivergence`. A rule this replica did not write must not fail its commits. Set the diverging rule's firing aside and report it (`dialog.rule/set-aside`, the same channel Q1 built), and let the commit land with what the other rules derived. A locally written rule that diverges on the commit that installs it may still be refused there if that is knowable; say what you built. Test as a peer (planted through `arrive`), assert the commit lands, unrelated rules still derive, and the report is readable.
R2 A snapshot commit has no `session:`, so a set-aside firing there is reported nowhere. Make the report reachable (say where a snapshot commit's set-asides can be read), or state precisely in the spec why none is needed, with a test.
R3 (rest of Q4) A `dialog.layer/type` that arrives in a synced durable non-primary layer as plain data (not through a rule) is read by nothing and reported by nothing. Report it as set aside (`Stack::set_aside` scanning each held layer, or an equivalent), tested as a peer.

R4 (maintainer, 2026-12-13, overturns the worker call recorded for P1) A rule head whose layer is a variable is fine: the body binds it, the layer cannot be known statically, and that is how the todo's own rules write. `refuse_layered_declaring` must refuse at install only what is knowable from the rule alone: a head asserting `dialog.layer/type` into a CONSTANT layer that is not the primary. A variable layer and `active:` are accepted at install; if a firing then lands the declaration in a non-primary layer, the derive step sets that firing aside and reports it (Q1's channel), and a firing that lands it in the primary works. Update `it_refuses_a_rule_declaring_a_layer_into_a_layer` (constant cases stay refused; `?layer` and `active:` become accepted, with a test each for the firing that lands in the primary and the one set aside), the calls-table row (mark the worker call overturned), the §3 text and the CHANGELOG. Confirm nothing else refuses a variable head layer for ordinary (non-declaration) heads.

R4 correction: ignore every mention of `active:` in R4. The `active:` alias and the selected layer are RETIRED by decision (notation-integration.md lines ~172, ~201, ~217: "Ambient selection and `:active` have been retired", "There is no `active:` alias and no selected layer"); the code still carries them only because the port has not been done. Add no new test, doc or code path that uses `active:`. R4 is about a variable head layer only.

## I. Remove `active:` and the selected layer (after F, before G)

The spec says they are gone; the branch still has about 70 mentions (`dialog_repository::ACTIVE`, `active_layer`, `placement.rs`; `dialog-notation` `primitive::ACTIVE`, `phase/resolve.rs` ~660 where a write naming no layer defaults to it, `phase/compile.rs` ~525). Read the spec's layer section (around lines 160-220: "Every write must resolve to one exact eligible layer per firing", "No selection", the implementation-source note naming #1012) and remove the alias, the selection state and every path that reads it, so that a write's layer is always what its claim's declaration and the rule say. A write that resolves to no exact layer is refused at check with a specific variant. Port fixtures and tests (the layered todo's edit destination is already a session fact the rules read; confirm). CHANGELOG Breaking entry; nothing since v0.5.0 shipped it, so no migration beyond what the spec already says about `Branch::upgrade_rules`. If the spec's section also requires renames or model changes beyond removing `active:` (for example `control:` to `channel:`, declarations from #1012), do NOT do them here: list them in your report as what remains of the #1012 port. If removing `active:` turns out to need those first, stop and report what blocks it rather than half-doing it.

## J. Build L0 as the spec says (TOP PRIORITY: do this next, before everything else remaining; it absorbs item I)

The maintainer settled this long ago and it is written in `design/notation-integration.md` §2 "L0. What a layer is, and when it exists". The code does NOT do it (the #1012 layer-model port was never done) and tests assert the opposite (e.g. `rust/dialog-notation/tests/layers/end_to_end.rs` ~771-790 and ~859-890 assert `UnboundLayer` for `session:nowhere`). The spec is right; the code and those tests are wrong. Read L0 and the bullets under it, then make the code match, with a test for every row and edge below. Look at PR #1012 (`gh pr view 1012`, `gh pr diff 1012`) as the implementation source the spec names; port its model rather than reinventing it.

The rule, in the maintainer's words (2026-12-13): "reading from unknown session or channel is reading from empty layer, writing to unknown session or channel creates it and writes into it, also creating layer record with a write. Opening channel or session from rust side also creates (if it doesn't exist already) writing layer record so subscription engine can react."

Build:
1. Read of an unknown `session:<name>` / `channel:<name>`: empty, never an error.
2. Write to an unknown session or channel: creates it, writes the fact, and writes the layer record `(session:<name> dialog.layer/type session:)` (likewise `channel:`) into the stack's `session:` layer, in the same step.
3. Opening one from Rust: creates it if absent and writes the record; opening one that exists changes nothing and writes nothing.
4. `active:` and the selected layer removed entirely (former item I: a write's layer comes from its claim's declaration and the rule; a write resolving to no exact layer is refused at check with a specific variant). `control:` is renamed `channel:` and `Branch::upgrade_rules` renames it in stored rules, as L0 says.
5. `memory:<name>` stays declared-only for now (see the investigation below): read before it exists is empty; a direct write is refused with `UnboundLayer`, nothing written; a rule-derived write is set aside and reported (Q1).
6. Any other scheme: per the L0 table.
7. Reconcile with the refusals added earlier on this branch: the stack's own layer record lives in `session:`, so `refuse_layered_declaring`, the "declaration the session store would hold for nothing" refusal, `InvalidPlacement` and `Stack::set_aside` must not refuse, set aside or report the stack's own records. Say exactly what a USER commit or rule writing such a record by hand does (L0 or the calls table must state it; if it does not, propose the smallest rule, record it "worker call, to confirm").

Tests (every one on the volatile AND the filesystem provider where storage is involved; specific variants with `matches!`; nothing-written asserted on refusals). Put them in one place, e.g. `tests/layers/existence.rs`, one test per line of this list, named after the L0 row:
- read of unknown session: select answers empty; a subscription opened on it emits nothing, then emits when a later write creates the layer (no resubscribe).
- same for an unknown channel.
- direct write to unknown session: lands; the record exists after the same commit; a query enumerating `dialog.layer/type` lists it; a subscription on the layer records reacts.
- same for a channel, including what the record does when the channel's tick ends (state it in the spec if L0 does not).
- write by a rule head with a constant unknown session layer; and with a variable layer bound from data to an unknown session name: both create it.
- two writes to the same unknown session in one commit: one layer, one record.
- a retraction naming an unknown session or channel: say what it does (creates nothing, or creates an empty layer) and pin it.
- open from Rust: creates and records; second open is a no-op (no commit, no edit emitted).
- a write and a Rust open racing on two handles of one stack: one layer, one record.
- the record's lifetime: closing the stack discards layer and record together; reopening shows neither (or what a backup keeps, per L0).
- another stack on the same branch does not see this stack's session layers or records.
- odd names: empty name (`session:` itself), names with `/`, `:`, spaces, very long, non-ASCII, a name that looks like another scheme: each either works or is refused where written with a specific variant; none panics. Filesystem provider included.
- a layer record for a session or channel arriving from a peer inside durable data (primary or a memory layer): tolerated, creates nothing here, reported as set aside, unrelated reads unchanged.
- undeclared `memory:<name>`: read empty; direct write `UnboundLayer`, nothing written; rule-derived write set aside and reported; declaring it on a live stack builds it and a subscription that read it as empty then reacts.
- no `active:`: a document or rule naming it is refused at check with the specific variant; a stored rule from before is handled by `Branch::upgrade_rules` or quarantined, never a failure.
- the layered todo fixture and example run with no `active:` and no selected layer.
Then delete or rewrite the tests that assert the old behaviour, listing each in your report with why.

Spec: L0 already states the rule; add under it a table "L0 is pinned by" mapping every row and edge above to its test name, so nobody has to ask again, and fix any other place in the spec, CHANGELOG or code docs that says a write to an unknown session or channel is refused (grep for `UnboundLayer`, "unbound", "not declared").

Investigation only (report, build nothing): should an undeclared `memory:<name>` also be created on first write? The maintainer's two concerns: what would its base be, and if a remote also creates one how would sync choose the right revision. Find out what happens today when two replicas each DECLARE the same `memory:<name>` and write into it before syncing: what the base of a newly declared layer is, how the primary's pointer to the layer merges on pull, whether both replicas' facts survive and converge. If declared layers already converge, say what create-on-demand would need beyond writing the declaration implicitly; if not, say what breaks. Give evidence (code paths and, if cheap, a test).

After J: push, report, then continue with R4, R1, R2, R3, Q7, Q8, also-verify, C, D, E, F, G as before (item I is absorbed by J).

## K. Two points from the maintainer, 2026-12-13 (part of J)

K1 Layers must converge. "I think layers should converge or we have a problem that declaration doesn't solve." The memory-layer investigation in J is therefore not only about create-on-demand: two replicas that each declare the same `memory:<name>` and write into it before syncing MUST end, after sync in either order, with the same layer holding both sides' facts and the same election. Write that test first (two replicas, both delivery orders, cold reopen). If it passes, say so and add it to the L0 "pinned by" table. If it fails, that is a defect in declared layers today: report exactly what diverges or is lost (base of a new layer, how the primary's pointer to the layer merges on pull), propose the fix, and stop for the coordinator before building it, since it may touch what is stored. Then state what create-on-demand for `memory:<name>` would need on top.

K2 Rules run only from the local session and memory layers, not from anywhere else. Find where the spec says which layers' rule bodies are loaded and fired; if it does not say, add it under L0 (maintainer, 2026-12-13) with a calls-table row. Make the code match and pin it: a rule body stored in `session:`/`session:<name>` or in `memory:`/`memory:<name>` runs; a rule body stored in a `channel:` layer or in any other place does not run, is not an error, and does not affect unrelated reads. Check the earlier work on this branch against it: the install-time rule checks (Q2: bodies written `.at(layer)`), the set-aside of derived rule bodies, and quarantine should apply exactly to the layers rules run from. Report anything in the code that loads or fires rules from elsewhere.

## SCOPE CHANGE (2026-12-13 night): three workers now run in parallel

You keep the LAYER track in this worktree: J, K, then R1, R2, R3, Q7, E, and the items in section L below. Items C, D, F, G (spread form, positional todo, stage 5 deletions, legacy `(query …)`/`:on/` removal, drag, CHANGELOG rewrite) now belong to two other workers on branches `feat/m1-spread` and `feat/m1-legacy-removal`: do not do them, and when you port a fixture change only layer words. Read `/Users/gozala/.bb/thread-storage/thr_c4retia4dz/common-rules.md` (shared rules: spec is the authority, `CARGO_INCREMENTAL=0`, disk discipline, merge origin before pushing, never force-push). The other branches will be merged into `feat/layered-todo-m1` by the coordinator; before each push, fetch and merge `origin/feat/layered-todo-m1` if it moved.

## L. From the spec audit (layer track)

L-a The discovery record vs the placement refusals (your J item 7): NI line ~198 puts `(session:<name> dialog.layer/type session:)` in the stack's `session:` layer, while rows 465/468 refuse any `dialog.layer/type` outside the primary and row 479 sets aside derived ones. Coordinator call (to confirm): the refusals and set-asides are about declarations of DURABLE layers (`memory:<name>`), which take effect only in the primary. A record whose subject is a `session:`/`channel:` name is the stack's own discovery record: it lives in `session:`, the stack writes it, and it is never refused, set aside or synced. A user commit or rule writing such a record by hand for a session/channel name is equivalent to opening that layer (creates it if absent); one for a `memory:` name outside the primary stays refused / set aside. A session/channel record found in durable data (v0.5.0 stored declared session layers and channels, row 450; or a peer) creates nothing, is set aside and reported, and is not an error. State this under L0 and fix rows 465/468/479/450 to agree.
L-b NI says "any other scheme: no layer" (L0 ~196) while code lets a channel be named by any entity not under `memory:`/`session:` (`placement.rs` `LayerType::Channel` doc). Make the code follow L0.
L-c Row 445: an engine write naming no layer goes to `memory:`; code sends it to the selected layer (`induce.rs` `selected`, `stack.rs` ~2228 `it_lands_a_rule_head_naming_no_layer_in_the_selected_layer`). Build to row 445. Variant declarations (`:in [:memory :session]`, L1-L7) are not built: do not build them; say in NI which of L1-L7 are untestable today.
L-d NI's free `:in ?layer` is both decided and withdrawn: L9 (~230) middle row, row 470, line ~245 ("a layer obtained by … enumeration"), L10 (~249 "the all-free L9 subscription"), line ~499 ("enumerates single layers") versus row 473 and the §3 table (~363), which refuse it with `Error::EveryLayer`. The refusal is the maintainer's decision: rewrite L9, L10, ~245, ~499 and row 470 to agree, and say L10 has no all-free read until the starred read proposal (~382) is decided. Also NI ~368 still exempts a claim written out in full in `control` from the star rule; row 467 and the code no longer do: fix the table row.
L-e Undeclared `memory:<name>` written by a rule: L0 ~193 and row 446 say the whole dispatch fails with `UnboundLayer` ("a dropped head hides a routing mistake"); row 479 and the code set the firing aside. Do not change the code. Write both sides into a short "Open: a rule's write into an undeclared memory layer" note under L0 for the maintainer, together with your K1 convergence result and what create-on-demand would need, since create-on-demand would dissolve the question.
L-f Set-aside visibility (R2): `dialog.rule/set-aside` lives only in `session:`, is not synced, does not outlive the session, and a snapshot commit reports nothing. "Dropping it silently is not tolerating it." Make every set-aside reachable by a query from the replica that set it aside, including after a snapshot commit; say in the spec where.
L-g K2 detail from the audit: deductive rules are assembled from every layer a query reads including channels (`QueryEnv::rule_key`, `repository/branch/session.rs` ~2777); inductive rules staged in a commit fire from the whole change set whatever layer they target (`OverlayTriggers::scan`, `transaction/induce.rs` ~284), so a rule body written into a channel fires in that commit; suspicion: rules held only in `memory:<name>` or `session:` do not fire on LATER commits although deductive ones there derive. The maintainer's rule: rules run from the local session and memory layers, and from nowhere else. Make both kinds obey it, in the commit that stages them and in later ones, and pin each case.
L-h Row 476: a peer's non-`dialog/position` position key is ordered by its text and not reported. Confirm it is harmless (cannot break ordering or convergence) and say so in the spec, or report it.

## M. Third review (b6c5657ef..d778d09bb), layer track. Failing test first. M1-M3 right after J/K.

M1 (high) A rule this replica did not write can still fail every local commit through a reserved relation: Mint (`rust/dialog-corpus/src/tree.rs` ~1825-1838, reached from `batch.rs` ~1540 and the snapshot path) refuses a `dialog.*` attribute outside the exempt prefixes with `DialogCorpusError::ReservedRelation`, and `set_aside_derived` (`rules/error.rs` ~306) does not judge it. Input: a synced inductive rule whose head asserts `dialog.asset/size`, premised on an app attribute every commit touches. Set such a firing aside and report it; refuse a locally written rule with a reserved head attribute where it is written (knowable from the rule alone). Then enumerate EVERY error a derived fact can still raise between derivation and the commit landing (Mint, routing, key shape, evaluation errors returned straight up at `induce.rs` ~539, ~1367, ~1602 such as `EvaluationError::UnorderedLayers`, `InductionDivergence` at ~269 including a local rule that ping-pongs with a synced one) and give each the same treatment or say precisely why it is data/I-O. Put the list in the spec so it is closed, with a test per entry planted as a peer.
M2 (medium) Set-aside granularity: a "firing" is every match of one rule in one round, so one bad synced row (a layer bound to text, a non-text key) suppresses the rule's derivations for unrelated entities (`induce.rs` ~530-539, ~2118-2157; `rules/error.rs` ~354-357). Data must not change what unrelated data answers: set aside per match, keep the good matches, report the bad one. If per-match is not feasible for a reason, say so with evidence before settling for less.
M3 (medium) `one_layer` (`rust/dialog-notation/src/phase/compile.rs` ~159-204) collects `produced` from every fact read with only its own `:in` blanked, including the read being checked: `(?t :todo/route ?layer :in ?layer)` is now accepted (it was refused before) and ranges over every layer; also `(?t :todo/route ?r :in ?layer) (?r = ?layer)`; and an `(option ?r)` value counts as producing `?r` though it may be absent. A read must not bind its own layer, directly or through an equality that leads back to itself, and an optional value does not produce. Tests for each.
M4 (medium) Shared-domain writes: with `(claim (:todo/done boolean) :app.todo/done)`, `(claim (:todo/tag* text) :app.todo/tag)`, `(claim (:todo/field {text text}) :app.todo)`, `(assert (todo:a :todo/field {"done" "yes"}))` writes text under the boolean claim's attribute and `{"tag" "x"}` writes a cardinality-one entry into the many-valued cell. The maintainer's rule: sharing a domain is allowed and value types filter what does not fit. Pin what happens, do not add a refusal: after each write, `(select (todo:a :todo/done ?d))`, `:todo/tag*` and the keyed read answer sensibly (the typed read skips the value that does not fit, nothing errors, nothing panics, earlier tags are or are not superseded: state which, in the spec's shared-domain paragraph). If a read errors or an existing value is silently lost in a way a peer could trigger against unrelated data, report it under spec questions.
M5 (low) Tests for the `HeadKeyNotText` / `CommitError::Key` set-aside paths; `tests/positional.rs` ~269 "nothing was written" must check the refused relation (`app.list.slot`), and `collections.rs` `!matches!(CollectionAttribute)` must name the expected variant; `durable.rs` ~594-626 `read_held` now range-scans each moved durable layer on every resolve and propagates errors with `?`: a missing block in a synced tree must not fail stack resolve (test as a peer); `transaction.rs` ~567 the snapshot report is applied after the commit landed, so a failing `apply` returns an error for a commit that did land: never report failure for a landed commit; set-aside reports accumulate without bound in `session:` and duplicate across rounds: one report per rule and reason, replaced not appended; the divergence restart can run 16 rounds per synced rule: say what bounds the total cost.

## N. Fourth review (d778d09bb..787147f85), layer track. Failing test first.

N1 (high) On a bare branch (no stack) a rule head into `session:x` / `channel:x` fails every commit that fires it: `set_aside_derived` (`rules/error.rs` ~328, ~384-387) treats `held: None` as "holds every layer", so nothing is set aside and the write fails with `UnboundLayer`; `stack/layer_names_tests.rs` ~2066-2110 `no_stack_rule_head_scenario` pins it and the L0 table lists it. That pin is wrong: what a rule derives never fails a commit, and a synced rule must not stop a bare branch committing. With no stack the held layers are `memory:` only (plus whatever the bare branch really has): set the firing aside and report it where a query on that branch can read it (this is L-f). Check the undeclared `memory:x` head on a bare branch too. Fix the test and the L0 table; mark your call 7 overturned in the calls table.

N2 (high) A memory layer two replicas wrote apart does not converge the way facts do. `stack/durable.rs` ~894-990 `merge` folds the remote revisions and replays OURS last ("our writes win where they touch", ~963) and mints with one parent (~968), so: (a) the winner of a shared single-valued cell is whoever merged last (your K1 test's two orders end "b" and "a" for the same writes; it only asserts the two replicas agree with each other), where a fact in the primary elects one winner whatever the sync order; (b) concurrent mutual pulls (A pulls B while B pulls A, repeated) leave the replicas on different trees with different elected values each round, because neither merged revision descends from the other; (c) three replicas peer to peer likewise. The maintainer's requirement: "layers should converge or we have a problem that declaration doesn't solve".
  Do: (1) write the tests that state the requirement: same writes, every sync order, including the symmetric concurrent exchange repeated for several rounds and three replicas, end in the SAME tree pointer and the SAME elected value on every replica, and that value is the one the engine's ordinary election picks (edition, then tiebreak), not the last merger's; on both providers; with a cold reopen. They will fail. (2) Read how the PRIMARY converges when two replicas' branches are merged on pull (the branch merge the repository already has) and make a durable layer's tree merge the same way: a merge that is commutative, associative and idempotent, with election deciding a contested cell, and a merged revision that descends from both sides so a second round is a no-op. Reuse the existing branch merge machinery; do not invent a second merge. (3) If that can be done WITHOUT changing what a replica stores or syncs in a way v0.5.0 or the current format cannot read (a layer revision with two parents may already be a shape the format has), build it, make the tests pass, write the CHANGELOG entry with its Compatibility bullet, and correct the "Open" note under L0 and the create-on-demand argument. (4) If it requires a stored or wire format change, STOP that item: do not build it, do not commit failing or ignored tests; put the tests in a patch file under `/Users/gozala/.bb/thread-storage/thr_c4retia4dz/` and report the exact failing sequences, the cause, the proposed design and what it changes on disk, for the maintainer. Either way correct the spec sentence "both always end on the same one" to what is true.

N3 (medium) `rule_identities.rs`: the header says "Every fixture's were recorded again" and the report said 47; in fact 5 identities changed, for two causes (a command claim's `:control` became `:channel`; a short-form write naming no layer moved from `:active` to `:memory`). Make the header say exactly that.
N4 (medium) Leftovers of the retired selection: `stack/invoke.rs` ~240-241 doc comment; `CHANGELOG.md` Unreleased ~1544-1551, ~4668-4728 (`### A stack names its selected layer active:`, `Stack::select`, `AliasRead`, `Stack::selected()`), ~1668, ~1680 state retired behaviour as current (the legacy track is rewriting Unreleased to the end state on its branch: fix these here anyway so the merge is easy, keeping every Compatibility and migration bullet about what an older replica or backup holds); `design/layer-resolution/claims.md` ~44, ~53, ~56 and `design/views/direction.md` ~265-278 state `control:` in the present tense; `dialog-query` `rule/reference.rs` ~26 and tests use `control:` as the example layer; CHANGELOG ~125 says `Stack::legacy_layers` where the code says `Stack::set_aside`. CHANGELOG ~68-72 "Nothing stored or synced changes" is not exact: `Stack::backup` carries the records and an older release restoring one reads them as session declarations: say so.
N5 (medium) L0 test gaps: `Stack::arrivals`/`arrivals_rows` creating a channel and its record (the scenario calls it only after the channel exists); rule-DERIVED records: wrong-typed, into the primary or another layer, a derived retraction of a record, a subject that is a non-layer entity bound from data; install-time `InvalidPlacement` for a constant `session:` head whose rule shows a non-record (constant subject `memory:x`, or constant type `branch:`; today a variable subject with a constant non-discovery type is installed and only set aside at run time: refuse it at install since the rule alone shows it) and for a constant `memory:<name>` head (`it_refuses_a_rule_declaring_a_layer_into_a_layer` lost its `session:` case in the merge: restore); `undeclared_memory_scenario` must assert the layer is built and the subscription reacts on the DECLARATION, before any write; `write_and_open_race_scenario` is a single-threaded `join!` that may run in sequence: make it a real race (threads on native; say what wasm does) or rename it honestly and point at the registry-level test; `rule_write_creates_scenario` must read the fact in the created layer and check a subscription; `no_active_scenario` must assert the stored `active:` rule's firing is reported under `dialog.rule/set-aside`.
N6 (low) `registry.rs` ~137-158 `bind_session` publishes the layer before its record is written (`bind_channel` records under the lock ~203-207): record under the lock too; `recorded()` drops the apply error (`let _ =`, ~114): do not swallow it; a hand-written record of the bare scheme (`(session: dialog.layer/type session:)`) lands though L0 says the bare schemes are never recorded: refuse or ignore per L0, with a test.
N7 (low, report only) Nothing bounds how many session layers or channels a stack creates: a rule with `in: ?layer` bound from synced data creates one per distinct value for the stack's life; lookups are linear (`registry.session` linked list, channels a `Vec`); `land_in` (`batch.rs` ~526) wakes every channel on every dispatch; channels and their records are never removed. Measure the cost at 1k and 10k layers (a quick test, not a perf-gate scenario), say whether synced data alone can drive it, and put an "Open: how many layers" note under L0 with options (a cap with a specific refusal/set-aside; indexed lookup; removing an empty channel after its tick). Do not build a cap.
N8 (report only) Answer by test: does creating a session layer re-evaluate fixed-layer subscriptions; does a subscription that joins the layer records to a layer read pick up the first write into a layer created after it was evaluated; does an inductive rule premised on `dialog.layer/type` in `session:` fire on a record (records are written by `own.apply` outside the dispatch's induced changes). The maintainer wants the record "so subscription engine can react": a rule or subscription that never sees the record is a defect: fix it if so.

Order now: N1, N2 (investigate and decide build-or-stop early, since it may be large), then K2 with L-g, L-f, M1-M3, N3-N6, M4-M5, N7-N8, E.

## P. Reorderable lists are modelled with a position attribute (maintainer, 2026-12-13)

The maintainer's direction on the duplicate a concurrent move leaves (one member at two positions): no special move handling in the engine. A positional relation `:rel* {position entity}` is an ordered LIST: a member may appear at several positions, nothing dedupes, and it is for large append-mostly collections (chat messages) that are paged in position order and not reordered. A small reorderable SET (the todos of a layer, the sidebar's layers) is modelled as an ordinary starred relation of members, with the position an UNSTARRED attribute on the member (e.g. `:todo/position`, `:sidebar/position`, a fractional position text as today). A move is one write of that attribute; concurrent moves resolve by the ordinary election (last, then tie-break), so a member can never stand twice.

P1 First verify (read the code, then a test) that the keyed spread `[:ul ... {?pos ROW}]` orders rows by `?pos` when `?pos` is bound by an attribute read of the row's entity (not by a positional relation's key), under select AND subscription, including a row MOVING when its `?pos` changes (the edit stream must give a move or remove+insert at the right place, conformance: select == fold of edits), and two members sharing a position (order by identity, both shown). If it does not, that is the thing to build: ordering by a key the row reads. No CSS `order`, no new sort construct, unless you find the keyed spread cannot do it; then stop and report with the example.
P2 Port `rust/dialog-notation/tests/fixtures/layered-todo.clj` (todos and sidebar layers), the example, and the drag handlers to this model: a drop writes the dragged member's position attribute only. The `{:at (min ?at)}` rank and the "retract every old position" step go from the fixture. `(min ?x)`/`(max ?x)` stay supported (confirmed by the maintainer) with their own tests.
P3 Convergence tests (K1) restated for the model: two replicas move the same todo concurrently, after sync both show it ONCE at the elected position; two replicas move different todos; a move concurrent with a delete. Volatile and filesystem.
P4 Spec: NI gets a short section "Lists and reorderable sets" saying exactly the above (list: duplicates allowed, no dedupe; reorderable set: position attribute, last move wins), the calls-table row "maintainer, 2026-12-13", and the M1.5 section's drag description updated. An ordered-set relation with engine-side dedupe is recorded as NOT built, a possible later addition. Keep positional-relation tests that exist (they pin the list).
Place: after the CI failures and N1; before the rest.

## Q. Two items handed over from the set-aside worker (2026-12-13)

Do these after the Perf gate fix and before the rest of your list. Its
commits 59d73595e, 3c3c7f54e, 9483ea0e5 are already under your HEAD.

### Q1. A snapshot commit accepts session writes and lands them nowhere

Found by probe: a snapshot commit accepts a write staged `.at(session:)` or
`.at(session:<name>)`, and a rule head into `session:`, returns `Ok`, and
the facts are in neither the snapshot's overlay nor the tree. This breaks
"what is accepted runs". Fix: apply them to the snapshot's overlay (it has
one: `Snapshot::overlay`, read by `Snapshot::query`), the same as a bare
branch does. Only if a snapshot genuinely cannot hold a named session,
refuse that staged write at the commit with `UnboundLayer`, and set aside
the rule head. Tests on both providers: accepted write is read back through
`Snapshot::query`; a refusal asserts the variant and that nothing was
written. Remove the "Open" note in NI L0 when done.

### Q2. Set aside a synced definition that types a member otherwise

Coordinator call (recorded for the maintainer, do not wait on it): among
two or more non-builtin rule heads deriving one relation that type a shared
member differently, keep the one with the least (`Installed`, rule id):
lower edition, then lower version hash, then lower rule id. Quarantine the
others: reported under `dialog.rule/quarantined` and `dialog.rule/error`
with a new `RuleError::Unlike`, and collected in `assemble_quarantined`.
The rule must be the same on every replica; never prefer the local
definition (replicas would not converge). `Quarantine` in dialog-query
gains a reason (cycle or unlike); that is an API break, mark the commit `!`
and add the CHANGELOG entry. First check that a `{:v integer}` head and a
`{:v text}` head compare unequal through `content_type()`. Local authors
are still refused at the check with `Error::Unlike`; this is the peer
half. Test as a peer on both providers: both definitions arrive through the
sync path, the replica opens, unrelated reads answer as before, exactly the
later definition is reported set aside, and two replicas that received
them in opposite orders keep the same one. Record the call in the NI calls
table as "coordinator, to confirm".

### Q3. Stale module doc in induce.rs

`rust/dialog-repository/src/repository/branch/transaction/induce.rs`
module comment (lines ~66-69) lists "the `retract!` head polarity" as
deliberately not here yet. It is here (`Polarity::Retract`, lines
~2139-2143; test `it_consumes_a_message_via_a_retract_rule`). Correct the
comment when you next touch the file. No behaviour change.

## R. Review of the set-aside commits (head 09ee32035): fixes

Suites green (3127 + 1394 passed). Fix these; test each as the review
ran it, peer cases as a peer on both providers.

R-H1 (high). A rule deriving a durable layer's pointer
(`dialog.branch/tree`, `dialog.branch/revision`, exempt from `is_reserved`
at `rust/dialog-corpus/src/tree.rs:1685-1686`; not judged by
`set_aside_cell`, `rules/error.rs:505`) fails the commit through a stack
("the tree … holds no record of the revision …",
`transaction/batch.rs:1529-1578` `repointed`), and on a bare branch lands
a garbage pointer after which `branch.stack()` cannot open. Required: a
rule head into the pointer attributes is refused where written and set
aside when a peer's; and a stack resolve tolerates a pointer naming a tree
it cannot read (a peer can sync those two facts as plain data): that layer
is set aside and reported, the stack opens, other layers answer. Close the
list in NI L0 ("Nothing else a derived fact reaches raises") truthfully.

R-Ma. A peer's deductive rule makes a local single-valued write fail:
`CommitError::Read(UnorderedLayers …)` from `succession::settle`
(`transaction/succession.rs:531`), and a plain select of that relation
errors. The local author did nothing wrong. Required (coordinator call,
recorded to confirm; it resolves the open "unordered layers" decision the
way the design principle demands): a deduction that cites two unordered
layers is set aside for that read and reported; the commit lands and the
select answers from what is not set aside. Same for
`held_only_by_deduction` (`batch.rs`, `CommitError::Induction`) on a
retraction staged into a layer.

R-Mb. M3 incomplete: reads that bind each other's layer are accepted
(`(?t :todo/route ?a :in ?b) (?t :todo/back ?b :in ?a)`; a ring of three
closed by an equality). `phase/compile.rs:186-224` `produced_without`.
Required: `EveryLayer` unless there is an order in which each read's layer
is produced by reads already placed.

R-Mc. Q2: (1) a rule that is itself set aside (cycle) must not be the one
that types the relation: run the comparison among rules that survive, to a
fixpoint; (2) the report names an id no rule is stored under for a
record-headed rule (`rule:31LQw…` vs stored `rule:yPjGG…`): report the
stored rule's id (check the cycle quarantine for the same); (3) coordinator
call: when one member of a record definition is unlike, the WHOLE
definition is set aside (no hybrid row neither author wrote); (4) an
untyped head (`content_type()` None) deriving a value of another type
beside a typed definition: decide by reading whether the value's type can
be known at analysis; if not, the mismatching VALUE is set aside on read
and reported.

R-Md. A full firing that errors once disables the rule for every entity
on every later commit (one bad row silences 100 good). Required: the
erroring match alone is set aside. If the engine's stream stops at its
first error, make evaluation yield the error as an item and continue, or
re-evaluate excluding the offending binding; report which and its cost.

R-La. A deductive rule with a `dialog.*` head (`dialog.rule/set-aside`,
`quarantined`, `error`, `dialog.layer/type`) installs and its rows appear
in report relations: `refuse_reserved_heads` (`rules/error.rs:309-313`)
judges inductive rules only. Required: refused where written, set aside
when a peer's (the notation-side check is on `feat/m1-port-a`; this is the
engine side).

R-Lb. Set-aside reports: one row per bad match, never removed for a
retracted rule. Required: a retracted rule's reports go; say in NI what
bounds them (in memory, per session store).

R-Lc. `batch.rs:476-498`: after `head.publish`, `settle(&tip)?`,
`retract_from_overlay(..)?`, `apply_shares(..)?` can still return an error
for a commit that landed. Required: a landed commit returns its revision
(log, as the snapshot path does) or these run before publish.

R-Ld. `induce.rs:118` doc links a removed `set_aside_derived`;
`induce.rs:2331` boxes `resolve_against` before the "nothing asserted"
early exit (one allocation per match): move it after.

For the maintainer (do not build): lower edition wins, so a newly synced
lower-edition definition displaces a running one, and a retraction can
flip a relation's type.

### R-H1 amended by the maintainer (2026-12-14)

"Layers should be written under dialog. prefixed domain which should be
rejected even at compile time by everything hence rules should not be able
to move pointers."

So the fix is at the cause: `dialog.branch/tree` and
`dialog.branch/revision` lose their exemption from `is_reserved`
(`rust/dialog-corpus/src/tree.rs:1685-1686`). Nothing an application or a
rule writes may name a `dialog.` relation: refused at the notation's check,
at rule install (inductive AND deductive heads, R-La), and at the commit
gate. The system writes pointers, layer records and rule storage as
machinery, past the gate. Audit every exemption and every admitted
`dialog.*` name in `is_reserved` (`dialog.concept/…`, `dialog.layer/…`,
`dialog.command/…` are admitted today): each is either written only by
machinery, or you list it in your report with who writes it and why an
application must. The peer half stays: a stack resolve tolerates a pointer
it cannot read, and a peer's rule with such a head is set aside.

## S. Review of the layer mechanics (head 09ee32035): fixes

S-H1 (high, FIRST; the defect is on the pushed head). The durable-layer
merge can permanently drop a replica's own write on every replica, and a
later sync then fails with `SyncError::Commit` "Incomplete history:
missing claims for version …". `rust/dialog-repository/src/stack/durable.rs`
`merge` 859-952 (`kept` filter 903-912; `first = …unwrap_or(0)` 922-925),
`merge_two` 780-840, `rivals` 749-770.
Schedule (layer `memory:notes`, replicas a b c d, mailbox branches):
1. each declares the layer apart and commits; deliver all to all;
2. each writes one note (`inita` … `initd`); deliver all;
3. `b: sync; b: deliver`;
4. `c: +c1; d: +d1; c: deliver; d: deliver`;
5. `a: sync` → in 13 of 24 runs a reads `[c1 d1 initb initc initd]`:
   `inita` is gone, and stays gone on every replica.
Likely cause (reviewer, by reading): a's own revision is dropped from
`kept` because b's merge has seen it; `first` falls to an arbitrary side;
`merge_two` mints a merge on a's lineage over a tree that never held a's
revision; that merge's context then "observes" a's origin and the next
`merge_two` screens out b's copy of a's record. Required: first a seeded
schedule test that reproduces it deterministically (fix the keys or loop
seeds until it fails, then pin those seeds) on both providers, plus a
randomized property test (N replicas, random writes, retractions,
delivers, syncs; at quiescence every replica reads the union of surviving
writes, no sync errors, cold reopen equal) run over a fixed list of at
least 200 seeds; then the fix. No merge may claim a history its tree does
not hold.

S-M1. Two pointer claims landed without a merge are never merged while
upstream is unmoved (`stack/sync.rs` ~130-150: the merge runs only when
`primary.revision() != head` and only for layers captured before the
pull). A late joiner, or a plain `Branch::pull` then opening the stack,
reads one side only. Required: whenever a layer holds more than one
pointer claim it is merged (at sync and at open), primary moved or not.

S-M2. Facts a peer writes into a durable layer never fire rules on the
receiver, so two replicas hold different derived facts for the same layer
content ("a durable layer has no catch-up firing", worker call). Required:
the same catch-up the primary has (a watermark per durable layer), so
derived facts converge; a test with two replicas asserting equal derived
facts after sync.

S-M3. A position text `dialog/position` cannot parse (a peer writes
`"zzz"`) silently breaks every later `:todo/add!` (title written, no item
or position) and drops onto that member do nothing; nothing reported.
`rust/dialog-query/src/formula/position.rs` (malformed bounds project
nothing). Required: a bound it cannot parse is set aside and reported and
the formula answers as if that bound were absent; fixture test as a peer.

S-M4. Primary heads never settle when three or more replicas pull each
other at once (values converge; in-turn syncs settle in ≤3 rounds).
Investigate only: write the reproducing test (ignored is NOT acceptable;
make it a probe under `examples/` or a doc note) and report what a fix
would change and what the Perf gate scenarios would cost. Do not change
the perf-gated path without the maintainer.

S-L1. `it_shows_a_layer_moved_to_two_places_at_once_once_at_the_lesser`
was loosened to accept either of two orders: assert the elected value.
S-L2. Opening offline after a pull moved a layer: `read_held`
(`durable.rs:447-479`) and `Dispatch::resolve` propagate read errors with
`?`; a missing layer block fails the open. Required: that layer is set
aside and reported, the stack opens (same rule as R-H1's unreadable
pointer). Test by removing the block from the store on both providers.
S-L3. A restart with layered shares has no test (perf commits): add one.
S-L4. A channel rule body can be promoted to running if a session or
memory rule copies `dialog.rule/*` into a running layer, because rule
heads may write those attributes: closed by R-H1's amendment (nothing a
rule writes names a `dialog.` relation); add the test.

Order for the whole list: S-H1, R-H1 (amended), S-M1, R-Ma, S-L2, R-Mb,
R-Mc, R-Md, S-M2, S-M3, R-La..R-Ld, S-L1, S-L3, S-L4, S-M4 (report).
Push after each of the first four once green.

## STATE 2026-12-14 (layer worker)

Worktree `.claude/worktrees/agent-a11716cac174efa96`, branch `feat/layered-todo-m1`.

Done and pushed (head 56b78f962 on origin/feat/layered-todo-m1, which also carries the four set-aside commits fd2d03c43..09ee32035):
- S-H1: 56b78f962 `fix(repository): build a durable layer's merges on the side holding this replica's own revision (S-H1)`. Cause confirmed: `durable.rs` `merge` dropped this replica's own pointer from `kept` (another side's merge observed it, or the pull already retracted its claim), then `first` fell to `unwrap_or(0)`, an arbitrary side; `merge_two` minted a merge on this replica's line over that side, and `context.record` raised this replica's origin watermark past its latest revision, so the context "observed" a revision whose tree never held it; the next `merge_two` screened that revision's claims out as seen-and-removed. Fix: build on the kept side whose context observes `ours`; if none does, `ours` joins as a side. Tests: `stack/merge_history_tests.rs` — `it_keeps_a_replicas_own_write_its_merge_did_not_see{,_on_the_filesystem}` (the review's schedule, Seed 0..7 via `dialog_peer::helpers::Seed`; seed 0 lost `inita` on every replica before the fix, both providers) and `it_keeps_every_surviving_write_in_any_schedule{,_on_the_filesystem}` (4-5 replicas, 30 random steps, seeds 1000..1200; seeds 1115 and 1158 failed before the fix, both providers). Runs fully deterministic under Seed (keys, names, line ids). Perf: base 09ee32035 vs S-H1 tree, `perf sweep --no-callgrind`, all 44 scenarios "counters unchanged" (no scenario uses a stack). Suite 1 (`-p dialog-query -p dialog-repository --features helpers,integration-tests`): 1664 + 1351 + small crates passed, 0 failed. Suite 2 (`-p dialog-stack -p dialog-notation -p dialog-html -p dialog-corpus`): all passed, 0 failed. clippy --all --all-features clean.

In progress, NOT committed (saved as a patch `$TMPDIR/rh1-all.patch` = `/var/folders/1q/_9l588ld7bs6rk6clddd10l00000gn/T/rh1-all.patch`, taken against 09ee32035; re-apply with `git apply --3way`, the `mod merge_history_tests` hunk in stack.rs is already committed):
- R-H1 (amended): `is_reserved` drops the `dialog.branch/revision|tree` exemption (corpus tree.rs); the notation's `writes_into_dialog` now calls `dialog_corpus::tree::is_reserved`; pointer facts move to machinery: `StackContext::pointers`, `Stack::repointing`, `Invocation.pointers` + `Stack::pointing(changes)` (sync's merge dispatch uses it instead of `stack.assert(merged)`), `mint_link` collects pointers (sync's + `mint_durables`') and appends `pointers.into_instructions()` to the Mint's `machinery` list; test helper `arrive` now commits with `.machinery()` (a pull lands anything). Peer half: `Pinned.aside: Vec<SetAsideLayer>`; `resolve_in` sets aside a layer whose elected pointer's revision cannot be read; `read_held` sets aside a layer whose tree cannot be read (also S-L2's read_held half); `Durables::set_aside` reports them; `DurableLayer.aside` keeps the layer out of `held` in `mint_link`, so a staged write into it is `UnboundLayer` and a derived one is set aside; `merge` skips (and does not retract) claims it cannot read. New tests in `stack/derived_errors_tests.rs` (both providers via `cases!`): `it_refuses_writing_a_durable_layers_pointer`, `it_sets_aside_a_peers_rule_deriving_a_durable_layers_pointer`, `it_opens_a_stack_whose_pointer_names_a_tree_it_cannot_read`. NOT yet compiled or run. Expected expectation change: `layer_change_tests.rs` `q2_a_pointer_rewritten_by_a_dispatch_through_the_stack` writes Pointer facts through a dispatch and must become a refusal (ReservedRelation) — not yet changed. Still to do for R-H1: compile/fix, NI L0 closed list + calls table, CHANGELOG (breaking: `!`), audit list of remaining `is_reserved` exemptions for the report (dialog.rule/, concept/, layer/ written by apps via installs/declarations; dialog.command/ written by rules, e.g. `haiku-todo.clj` `:dialog.command/status` into `:channel`; provider/; site.param/ written by the page reader), and the perf comparison (commit path changed) against `target/perf-base-sweep` (base sweep of 09ee32035 already made, in the worktree's target/).

Not started: S-M1, R-Ma, S-L2 (beyond the read_held half above), R-Mb, R-Mc, R-Md, S-M2, S-M3, R-La..R-Ld, S-L1, S-L3, S-L4, S-M4.

Notes for the next person: a full dialog-repository test build takes ~10-15 min here (other workers compete for CPU); run background commands with a long timeout (the 30-min default killed one suite run). A scratch base worktree for perf is at `target/perf-base-tree` (detached 09ee32035; remove with `git worktree remove`).
