# Track "concept": finish the rename of `(query …)` to `concept`

Worktree: `/Users/gozala/Documents/Codex/2026-11-30/i-w/dialog-db/.claude/worktrees/m1-legacy`, branch `feat/m1-legacy-removal` (equal to `origin/feat/layered-todo-m1` at 596f99b25 when this was written; `git fetch origin` and merge `origin/feat/layered-todo-m1` first if it moved). Push to `origin feat/m1-legacy-removal`. Read `/Users/gozala/.bb/thread-storage/thr_c4retia4dz/common-rules.md` first (never `git add -A`/`.`/`commit -a`; add by path; check `git diff --cached --stat` before every commit).

The maintainer's decision, long standing, restated 2026-12-13: "We were supposed to rename query to concept". It is a RENAME. Everything `(query …)` can say, `concept` says, and `(query …)` is gone. Earlier workers kept `query` alive "because `(distinct ?x)` and `(count ?x)` have no home outside it" and a coordinator call recorded that (NI line 5 and the calls-table `(query ...)` row): that call is overturned. The missing home is the unfinished rename.

Not yours: the layer model (`dialog-repository`, `dialog-stack`, L0 text in NI), which another worker is changing.

C1 Inventory first, in your report and as a table in NI (under the `concept` section or the calls row): every capability the `query` definition has today (read `src/definition.rs`, `src/expand/query.rs`, `src/check.rs`, `src/expand.rs` ~2231, `phase/ask.rs`, and the tests that use it): head forms, each fold (`distinct`, `count`, `count-distinct`, `sum`, `avg`, `min`, `max`, `list`, any other), several bodies / union of definitions, parameters, `is:`/`as:` terms, ordering and paging terms, descriptions, `Declaration::Query`, how a `select` asks it. For each: does `concept` already do it, identically? Where not, that is what the rename owes.
C2 Make `concept` do each one, with the SAME meaning and the same stored rule where one is stored (check rule identities: a concept that says what a query said should store the same rule; if identities must change say exactly why; nothing shipped in v0.5.0 holds notation rules, so no migration, but say it in the CHANGELOG's compatibility bullet). The maintainer's own words on folds in a head: the compiler should tell an author whose head field is undetermined to "use either something like (max ?s) or (distinct ?s) … so you conform to singular relation", and a set of rows "#{[:li "a"] [:li "b"]} … when spread would appear as children". So `(distinct ?x)` in a concept field is a set value, `(count ?x)` a number, both determined; they are remedies the Undetermined message may name once they are accepted and tested there (concept head; read by a rule; read by a view, including a view showing a count beside its rows, DS §3.6; spread of a distinct set in markup `[:ul ... ?set]` if that is what DS/NI specify: read DS §3.6 and §3.11 and build what they say, not more). Respect the existing rules: no implicit winner, what is accepted runs (select AND subscribe, conformance: select == fold of edits), specific refusals with `matches!`.
C3 Port every use of `(query …)` in fixtures (`rust/dialog-notation/tests/fixtures/*.clj`), tests (about 150 uses in about 25 files in `rust/dialog-notation/tests`, `rust/dialog-html/tests`, examples, doc comments, `design/` examples that are tested) to `concept` + `select`, keeping every assertion. A test whose assertion cannot be kept is a finding to report, not a test to drop.
C4 Remove `query`: the definition form, `Declaration::Query` (replace by what a concept declares), `expand/query.rs` and every compatibility path. A document writing `(query …)` is refused at check with `Error::Retired` naming `concept`, tested with nothing installed. Then `git grep -n '(query' -- rust design CHANGELOG.md` must show only that refusal test, the CHANGELOG's history and decision records.
C5 Two defects seen by the last worker, fix as part of this: `(select (?b :board/name ?n) (?b :board/score* ?x))` (two reads of one subject) is refused at check with "the report holds ?n, which no premise binds"; a definition whose value is a spread, `(?view = [:ul ... #{[:li ?t]}])`, is accepted at definition while its select is refused "not supported yet": after the rename each is either supported or refused at check with a specific variant (accepted must run).
C6 Spec and CHANGELOG: NI line 5 (say the rename is complete, no "still accepts"); the calls-table `(query ...)` row marked overturned by the maintainer 2026-12-13 with what was built; the Undetermined row; DS §3.6 status; one CHANGELOG `## Unreleased` entry stating what is now true (`concept` is the one definition of a derived relation; `query` is refused) with "What this changes for you" and a Compatibility line.

Order: C1 (short), then C2 with tests, then C3 in batches (push each batch green), then C4, C5, C6. Before each push: fetch and merge `origin/feat/layered-todo-m1` if it moved; `CARGO_INCREMENTAL=0`; `cargo fmt --all`; `cargo clippy --all --all-targets --all-features -- -D warnings`; `cargo test -p dialog-notation -p dialog-html --all-features --no-fail-fast`; before the final push also the dialog-html wasm browser tests (`WBG_POOL_BROWSER=<Chrome binary>`, fresh `WBG_POOL_DIR=/tmp/claude-501/wbg-pool-concept`).

If C2 shows a fold that cannot be given the same meaning in a concept without a design decision the spec does not make, do everything else, leave `query` accepted ONLY for that fold, and report the exact question with an example and your recommendation. If your context runs long, stop at a clean pushed point and report what remains by file.

## C7 CORRECTION to C4 and C6 (maintainer, 2026-12-13): `query` gets NO special handling

The maintainer's words: "No need for special handling. It should naturally fail just like reference to any other form that isn't builtin an no macro is defined. It also should be possible to define query macro".

This overrides the `Error::Retired` part of C4 and the "`query` is refused" wording of C6:

- `query` is not a reserved word and has no dedicated refusal, message or variant. After removal the checker must not know the name at all. A document writing `(query …)` with no macro of that name fails EXACTLY as `(frobnicate …)` does: same variant, same message shape. Test: both forms, assert the same variant with `matches!`, nothing installed.
- A document may define a macro named `query` and use it. Test: define a `query` macro (for example one that expands to a `concept`), use it, check it, install it, select from it; it runs. If any reserved-name list, keyword table, parser branch, `Retired` arm or doc-comment still names `query`, remove it.
- If `Error::Retired` exists only for `query`, delete the variant. If it serves other retired forms, leave those and raise in your report whether they should fail the same natural way (do not change them without the question being answered).
- If you already built the `Retired` refusal for `query`, take it out, tests included, and replace with the two tests above.
- CHANGELOG / NI wording: "`query` is no longer a built-in form; `concept` defines a derived relation. `(query …)` now fails as any undefined form does, and the name is free for a macro." Not "refused with a message naming concept".
- `git grep -n '(query' -- rust design CHANGELOG.md` should then show only the two tests above, the CHANGELOG's history and decision records.

## C8 STATE and the two answers (coordinator, 2026-12-13). A new worker starts HERE.

State: branch `feat/m1-legacy-removal` at 849b05e16 (worktree `.claude/worktrees/m1-legacy`). Done: C1 (inventory in NI §6 "What `query` can say that `concept` cannot yet"), C5 part 1. NOT done: C2, C3, C4 (as corrected by C7), C6. The previous worker's design notes for C2: `Shape::Gathered` in `view/shape.rs` (a set level never placed); `Mount::apply` turns row edits under a gathered chain into a `Set` of a synthetic hole on the parent row so DOM hosts see only `set`s (DS §3.6); `ValueHost::render` prints `#{…}` or the count; `(distinct …)` in a markup position refused (the spread does that job there). Files: `view/shape.rs`, `view/mount.rs` (+ `Chain` literals in `tests/mount.rs`, `tests/places.rs`), `view/places.rs`, `phase/expand.rs`, `phase/prelude.clj`.

The two spec questions are answered so the rename can finish. Both are "coordinator call, to confirm" rows in NI's calls table (write them there, with the example), and both follow the standing rule: it is a RENAME, concept takes everything query did.

Q1, parameters the asker gives: (b), NOT (a). A concept may leave a head term to whoever asks it: `(concept (list/span ?l from: ?lo to: ?hi is: ?k) …)` asked `(select (list/span list:todos from: "b" to: "d" is: ?k))` keeps working exactly as the query did. Moving bounds into `session:` facts is a different design (DS milestone 3 may add it later); it is not what a rename does, and it would drop something authors have today. Requirements: (1) a head term no premise binds is a parameter; an ask that leaves a parameter unbound is refused AT CHECK of the asking form with a specific variant (accepted must run), tested; (2) such a concept works from a select, from another concept's premise, and from a view/subscription if the query form did so before: whatever the query form supported, same answers; (3) prefer storing it as a rule if the engine carries required head terms (look at how dialog-query plans a rule whose head variable must be supplied, and how formulas declare required inputs) so there is ONE kind of concept; if the engine cannot without real engine work, keep the query's answered-at-ask mechanism under the concept name, say so in NI, and report it. Do not stop for this.

Q2, two definitions of one name: A1's meaning (your recommendation). Definitions of one concept are sources of one relation; unstarred elects one whole record; a constant in a head is a union of rules. `Error::Several` and "later definition of a signature replaces the earlier" go with `query`. Port each `signature.rs` / `head_constants.rs` test to that meaning, keep every assertion that still has a meaning, and LIST each changed expectation (test name, before, after) in your report and in the CHANGELOG's "What this changes for you". If a ported test shows an answer an author would find wrong (not merely different), report it with the example instead of asserting it.

Order: C2 (distinct/count in a concept field, select AND subscription, conformance), then Q1's parameters, then C3 (port ~210 uses, heaviest: `query.rs` 42, `canonical.rs` 29, `signature.rs` 19, `optional.rs` 17, `chat.rs` 12, fixtures `haiku-todo.clj`, `chat.clj`), then C4 per C7 (no special refusal; the two tests), then C6. Push at each clean point (merge `origin/feat/layered-todo-m1` first, never `git add -A`, never commit `scratch/`). Before the final report: `cargo fmt --all`, `cargo clippy --all --all-targets --all-features -- -D warnings` (workspace-wide), `cargo test -p dialog-notation -p dialog-html --all-features --no-fail-fast`. If context runs long, stop at a pushed point and report what remains by file.

## C9 SCOPE CHANGE (maintainer, 2026-12-13). Overrides C8's Q1 answer and narrows C2/C3.

The maintainer's words: "rename query to concept now seems to mean something else because design has drifted significantly and concepts and claims and rules are defined relations whereas query seems to be on the older version where that was not a case. So maybe just drop query and we simply allow aggregators we have in concepts".

So it is no longer "concept takes everything query did". It is: DROP `query`; `concept` gains the aggregators.

- BUILD (C2 as written): the aggregators `query` has, `(distinct ?x)` and `(count ?x)`, accepted in a concept field beside `(max ?x)`/`(min ?x)`, under select AND subscription, conformance tested, read by a rule and by a view (a count beside rows, DS §3.6). Folds `query` itself refuses (`count-distinct`, `sum`, `avg`, `list`) stay refused, with a specific variant.
- DO NOT BUILD: parameters the asker supplies (C8 Q1 is WITHDRAWN: a concept's premises bind every head term, as today), selection of a definition by signature, `Error::Several`, supersession of a later definition, `(str …)`, `Declaration::Query`, answer-at-ask-time. They go with `query`. Two definitions of one concept mean A1 (already built).
- C3 changes from "port everything, keep every assertion" to: for each test/fixture using `(query …)`: (i) if what it tests exists for concepts (reads, optional reads, `unless`, calls between definitions, comparisons, distinct/count, shapes built when asked), port it to `concept` + `select` and keep its assertions; (ii) if it tests something dropped above (asker parameters, signature choice, `Several`, supersession, `str`), delete it WITH the feature and list it in the report (file, test name, which dropped capability). Deleting a test of a removed feature is allowed; weakening a test of a kept feature is not. When unsure which, port it.
- Fixtures `chat.clj` and the paged tests take window bounds as parameters today. Port them to bounds held as facts in `session:` that the concept's premises read (DS milestone 3 already says window bounds are session facts), if that runs with what is built. If it does not run without new engine work, do not build that work: leave those specific tests out, state exactly what is missing with the example, and report it as the one open item.
- C4 per C7 unchanged (no special refusal; name free for a macro; the two tests).
- C6 wording: "`query` is removed. `concept` is the one definition of a derived relation and accepts the aggregators `(distinct ?x)`, `(count ?x)`, `(max ?x)`, `(min ?x)` in a field." "What this changes for you" lists what went with it (asker parameters, signature choice, `Several`, `str`) and what to write instead. NI: replace the inventory's "owed"/"spec question" cells with "dropped with `query` (maintainer, 2026-12-13)", remove the two spec questions and the C8 "to confirm" rows if you wrote them, add one calls row for this decision.
Order: C2, C3, C4, C6.

## C10 A concept IS asked with fields given (maintainer, 2026-12-13)

The maintainer: "I expect to be able to parametrize concept queries … `(select (?todo :todo/item {:status :todo :title ?t}))`". This is not the dropped "asker parameter" (a head term NO premise binds). It is a read of a concept with some fields given as constants (or as variables bound elsewhere) and others asked: the premises bind every field, the asker narrows. It must work, and C9 must not be read as removing it.
Pin it with tests if they do not exist (find them first; name them in the report): a concept read with a constant field and a variable field, from (i) a `select`, (ii) a rule/concept premise, (iii) a view under subscription (a row enters and leaves as its field starts/stops matching); with the constant on a field that is an aggregator (`(count ?x)` given as `3`) either supported or refused at check with a specific variant; with the subject given; with every field given (answers the subject or nothing). The paged/chat ports of C9 may use this (bounds compared in premises, fields given by the asker).

## C11 Find out and pin what several definitions of one concept name do today (report; build nothing new)

The maintainer is deciding how same-name definitions with different shapes behave. History (human.md 2026-12-01/02): "same name could point to the multiple different concepts with different signatures and we should be able to disambiguate by signature. New concept with the same exact signature supersedes the old one"; "We need to support head constant discrimination in regular rules also". Later A1: definitions of one name are sources of one relation, unstarred elects one whole record.
Write probe tests (keep the ones that pass as pins, report the rest with the exact outcome; do not change behaviour) for concepts in the agreed spelling, each unstarred AND starred, select AND subscription:
 a. two definitions, same fields (A1; exists: name the tests);
 b. two definitions, DIFFERENT field sets, `(?d :doc/card {:title ?t})` and `(?d :doc/card {:title ?t :author ?a})`: accepted at check? what does a read naming `{:title ?t}` answer, and one naming `{:title ?t :author ?a}`, for a subject only the first matches / only the second / both?
 c. discriminated by a head constant, `{:kind :draft :title ?t}` and `{:kind :published :title ?t}`, a subject matching both, the draft older and the published newer: what does `(select (?d :doc/card {:kind :draft :title ?t}))` answer for an unstarred concept: the draft (narrow, then elect) or nothing (elect, then narrow)? And with `{:kind ?k …}`?
 d. same fields, different field TYPES.
Report a table of outcomes. This is input to a decision, not a build item; do it after C2 and before C3's signature tests.

## C12 Head-constant discrimination is REQUIRED, not only probed (maintainer, 2026-12-13)

The maintainer: "Discriminated ones are what html and tui views do basically" (and 2026-12-01: "We need to support head constant discrimination in regular rules also"). So C11 case c is a requirement: definitions of one concept name discriminated by a constant in the head (`{:kind :draft …}` / `{:kind :published …}`, or a view's `display: :html` / `display: :tui`) are accepted, and a read that GIVES the constant answers that alternative only: narrow to the definitions whose constant matches, THEN elect (unstarred) or union (starred). A subject with an older draft and a newer published card answers the draft to a `{:kind :draft}` read. A read leaving the field free (`{:kind ?k}`) sees every alternative: starred union, unstarred one elected whole.
If the C11 probe shows this already holds: pin it (select, rule premise, view under subscription, volatile). If it shows elect-then-narrow, or a refusal: build narrow-then-elect, if it is contained in dialog-notation's planning of the read; if it needs dialog-query engine work, stop at the probe table and report the size.
Views: the earlier removal of `display:`/tui left 11 tests out. Report (do not rebuild yet) whether, with discrimination working, an html and a tui definition of one view name can co-exist as two discriminated definitions with no view-specific machinery, and what restoring those tests would take.

## C13 Discrimination by FIELD, as views do with `{:html …}` / `{:tui …}`, generalised to concepts (maintainer, 2026-12-13)

The maintainer: "On views we do {:html … } and {:tui …} which gives us discriminant we could perhaps generalize it to concepts also". So the discriminant may be WHICH FIELD a definition has, not only a constant's value. One rule covers C11b, C12 and this:

  A name is one relation; every definition is a source. A read narrows to the definitions that can answer what it gives: those having EVERY field the read names, and whose head constants equal the constants the read gives. THEN it elects one whole record across them (unstarred) or unions them (starred).

So `(?v :todo/view {:html ?h})` reads only the definitions with an `:html` field, `{:tui ?t}` only those with `:tui`; `{:title ?t}` over definitions `{:title}` and `{:title :author}` reads both.
First READ how views spell and resolve `{:html …}`/`{:tui …}` today (code and NI/DS/EB; grep human.md at /Users/gozala/.bb/thread-storage/thr_efgcrzvpyg/human.md for "tui") and say in the report whether it is this rule already or view-specific machinery. Then for concepts: the C11b probes become requirements under this rule; pin if it holds, build if contained in dialog-notation, stop and report the size if it needs engine work. Two definitions with different field sets under one name must at least be ACCEPTED at check and each readable by its own fields. Record the rule in NI (A1's section, one paragraph + the table of cases) as "maintainer direction 2026-12-13, to confirm in detail".

## C14 STATE after the second worker (coordinator, 2026-12-13). A new worker starts HERE.

Branch `feat/m1-legacy-removal` pushed at 8724b1940: C2 built (`Shape::Gathered`, `ShapeError::Unspread`), C10 pinned, C11 probed, 13 files of C3 ported. Local unpushed branch `wip/c3-port` at d12f22b4f holds every C3 port incl. the 12 files still failing (query.rs 13, optional.rs 7, head_constants.rs 5, signature.rs 4, keyed.rs 2, notation.rs 2, pages.rs 2, within.rs, forms.rs, closure.rs, left_out.rs 1 each; haiku-todo.clj breaking engine_rules/round_trip/rule_identities). C4, C6 not started. C12/C13's engine part (narrow, then elect) is with ANOTHER worker in dialog-query: do not build it, and leave signature.rs / head_constants.rs tests that depend on it for last (see below).

Your order:
1. The defects the last worker found in its own C2 and around it. Each ends supported or refused at check with a specific variant, with a test:
   1a. reading a gathering concept by fewer fields (`{:title ?x}`) answers `[]` (breaks C10);
   1b. an `(option ?due)` member beside a gathered field prints `(option (text "monday"))`;
   1c. a concept gathering another concept's gathered value is accepted, then answers `_` (accepted must run);
   1d. `sum`, `avg`, `count-distinct`, `list`, `collect` in a concept field: a specific refusal variant, not generic `Refused`;
   1e. two definitions with different member TYPES: in one document refused at check (fine, but name the variant; it must not be a `query`-era "fits more than one definition" message once `Several` goes); in a LATER document the clash is accepted and the earlier rows vanish: that breaks "data never breaks a working system". Fix: refuse at that later check for a local author, and for a synced definition set the newcomer aside and report it (the rule quarantine model), the earlier rows keep answering. Test both paths.
   1f. gaps 5, 6, 8, 9, 10, 11 of the last report (agreed concepts reading older-spelling concepts/rule relations/derived attributes; a macro expanding to an agreed concept; optional-read refusals and absent members through a concept; engine errors leaking internal ids; equality closure for agreed concepts so identities agree; `left_out` through a concept; a concept reading a keyed collection a `deduce` concludes; `Selection::optional()` for a concept select). For each: is it a capability concepts must have (then build it) or one that existed only because of `query`'s ask-time evaluation (then its test goes with `query`, listed)? Decide by the spec; where the spec is silent, build what makes the ported test pass with its assertion kept, and record the call in NI "worker call, to confirm". `(distinct {?k ?b})` gathering a map: the keyed spread gives the rows; port those tests to it, do not build a map value.
2. Finish C3 from `wip/c3-port` (rebase or cherry-pick onto the pushed branch; do not push failing tests). For haiku-todo.clj: rule count 3 to 5 and new identities are expected if the document now stores concepts' rules; update `rule_identities` expectations and list them.
3. C4 per C7 (use `git grep -n '(query '`), then C6.
4. signature.rs / head_constants.rs: tests of field-set and head-constant choice are NOT deleted now (C12/C13 make that a kept capability, being built by the other worker). Port them to concepts under the C13 rule and, where they fail only for lack of narrow-then-elect or of the check accepting different member sets, keep them on `wip/c3-port` (unpushed) and list them precisely; they land when the engine work merges. Tests of `Error::Several` and of supersession by a later definition go with `query`.

An independent reviewer is checking the deletions in 8724b1940 (canonical.rs 14, live.rs 8, supplied.rs 2, others). If I send you a list of tests to restore, that takes priority over everything above.

## C15 REVIEW of 849b05e16..8724b1940: tests to restore. PRIORITY over C14's list (coordinator, 2026-12-13)

An independent review found the gather code (C2) correct in every case it ran, and no ignore/narrowing. But the port deleted the only tests of KEPT capabilities. Restore them (the originals are in `git show 849b05e16:rust/dialog-notation/tests/<file>`), ported to concepts, assertions kept:

R1 `Live` for a concept select. Keeping a select standing is a kept capability (views are not special against subscriptions). Today `Live::standing` (`src/live.rs:569`) takes only a `Selection`, which only `(select (some-query …))` produces; a select of a concept compiles to `Step::Query` and nothing in `Live` keeps it current, so the ported tests hand-wire `branch.subscribe(...)`/`stack.subscription(...)` and test dialog-repository instead. Build `Live::standing` (same API, same `Standing`) for a select of a concept / of facts, then restore onto it: live.rs `it_loses_nothing_of_a_selection_when_a_poll_fails`, `it_takes_off_the_overlay_what_it_laid_when_the_last_holder_goes`, `it_keeps_a_rule_two_lives_hold_until_both_let_go`, `it_leaves_nothing_laid_when_laying_fails_part_way`, `it_takes_off_a_rule_an_embedder_asserted_after_it_was_laid`, `it_refuses_a_report_two_sites_would_derive_alike` (`Error::Clash`), `it_answers_after_a_poll_failed_putting_the_answers_together`, `it_tells_an_evaluation_error_in_the_authors_terms`; un-hand-wire `it_keeps_a_select_standing_through_a_retract_of_every_claim` and `layers/end_to_end.rs` `Kept`; supplied.rs `it_keeps_what_read_reads_current_as_a_text_is_edited`; send.rs the select and standing parts of `it_reads_and_polls_live_in_a_spawned_task`; retract_rule.rs the select path of `it_moves_a_standing_selection_over_a_retracted_rule` (keep the view variant too). If part of the overlay machinery (`Live::lay`, holder counting) has NO role once a concept's rule is stored rather than laid at ask time, say exactly which functions become dead, delete them WITH their tests, and list them; do not leave public code untested.
R2 canonical.rs: restore 13 tests ported to PREMISED concepts (e.g. `(concept (?t :todo/card {:title ?x :tag ?g}) …)`), since `definition.rs` canonicalisation applies to concepts as to queries: `it_makes_one_entity_of_two_spellings_of_a_query`, `…_another_entity_of_a_query_of_another_field`, `…_of_another_head_constant`, `it_leaves_the_label_of_a_head_constant_out`, `it_makes_one_entity_of_a_recursive_query_under_two_names`, `it_keeps_its_own_name_under_other_labels_as_a_name`, `it_keeps_a_query_of_another_name_apart_from_one_of_itself`, `it_makes_one_entity_of_two_spellings_of_a_symmetric_query`, `it_makes_one_entity_of_a_map_of_variable_keys_in_either_order`, `it_makes_one_entity_of_a_set_in_either_order`, `it_makes_one_entity_of_a_head_constant_and_a_chain_of_body_equalities`, `it_refuses_a_definition_whose_chain_ties_two_constants`, `it_lifts_nothing_into_a_definitions_head_through_…`. Where a test cannot be said of a concept in the agreed spelling (labels made positional, perhaps), say why per test. `it_makes_one_entity_of_two_spellings_of_a_view` stays deleted.
R3 paged_query.rs: the comment that replaced `it_takes_bounds_as_the_querys_own_parameters` admits an ACCEPTED concept answers nothing ("a concept reading a keyed collection that a `deduce` concludes answers none of its entries, though a select and a view read them"). That is a defect (accepted must run): fix it, with the test; a comment is not a pin. (C14 1f gap 10.)
R4 election.rs `the_remedies_an_undetermined_head_names_are_accepted_and_run`: the gathered variants are only checked `refusal == None`; RUN each (rule head `{:best (count ?x)}` and `{:html [:p (count ?x)]}` included) and assert answers.
R5 chat.rs: where the query-only refusal of `math/sum` over a binding of a read query was removed, add the positive test: a concept doing it is accepted and answers.
R6 `(select (?b :x {:n (count ?x)}) …)` gives a misleading "(count ?x) where a value stands: a list is `[1 2 3]`…": say what to write instead. A concept comparing a gathered field (`(?n > 1)` on a count) is refused `Unsupported` "kept as a shape… no rule reads or writes it yet": keep the refusal at check but make the docs/test wording agree with it, and list it in NI as a known gap.
R7 supplied.rs `it_gathers_what_read_reads_of_a_text`: gathering `syntax/read` results was only possible in a query; concepts refuse `syntax/read`. Leave deleted, list it as a maintainer question in your report with the example.
The 1de499813 doc comment on unstarred elect-then-narrow: the maintainer is deciding the semantics; add a test PINNING today's answer (`[]` for the draft read) so a change is visible, marked in NI as awaiting that decision.
Order now: R1–R6, then C14.

## C16 STATE after the third worker (coordinator, 2026-12-13). A new worker starts HERE.

Branch `feat/m1-legacy-removal` pushed at 49d583f44. Done: C2, C10, C11 probe, C15 R1 (`live::Kept`, `Live::standing` for a select), R2, R4, R5, R6, the elect-then-narrow pin, C14 1a, 1b, 1d (`Error::Unfolded`). Local unpushed `wip/c3-port` (d12f22b4f): 44 ported tests still failing (closure 1, engine_rules 1, forms 1, head_constants 5, keyed 2, left_out 1, notation 2, optional 7, pages 2, query 13, round_trip 1, rule_identities 1, signature 4, within 1). Note: the sandbox cannot write to this worktree; cargo and git there need the sandbox disabled.

R3 (a stored concept / `deduce` reading a keyed collection `(?l :list/item* {?k ?r})` that a stored `deduce` concludes answers none of the concluded entries) is with ANOTHER worker in dialog-query (worktree m1-narrow, branch `feat/m1-keyed-read`). Do not fix it; the paged tests wait for it.

Your order (each ends supported, or refused at check with a specific variant and a test):
1. C14 1c: a concept reading another gathering concept's field answers `[]` (seen: `(concept (?todo :todo/heading ?title) (?todo :todo/card {:title ?title}))`, last assertion of pages.rs on `wip/c3-port`); also "a premise reading a gathering concept's field is refused `Unsupported`" recorded as a known gap: a concept must be readable by another concept, so prefer supporting the read of its NON-gathered fields at least; the gathered field read by a premise may stay refused at check if supporting it is large (say the size).
2. C14 1e (different member types across documents: later one accepted and earlier rows vanish; refuse for a local author at check, set a synced one aside and report it, earlier rows keep answering; test both paths).
3. C14 1f, deciding each gap by the spec as written there.
4. C14 step 2: finish C3 by cherry-picking from `wip/c3-port` file by file as each goes green. Tests waiting on R3 or on the maintainer's pending decision about same-name definitions (signature.rs / head_constants.rs choice-by-shape tests) stay on `wip/c3-port`, listed precisely. Tests of `Error::Several` and supersession go with `query`.
5. C4 per C7 (`git grep -n '(query '`): remove `expand/query.rs`, `Selection` and the `Kept::Selection` branches, `Declaration::Query`, `Kind::Query`, the query paths in check.rs/expand.rs/pattern.rs/lib.rs/prelude.clj; the two C7 tests (`(query …)` fails exactly as `(frobnicate …)`; a user macro named `query` checks, installs and runs).
6. C6 (NI line 5, inventory rewrite per C9, CHANGELOG entry).
Open question to carry in the report, not to build: the canonical.rs tests were restored in the OLDER positional spelling `(concept (pairs ?t is: …) …)` because `Definition::of` refuses the agreed spelling. Say whether the older positional concept spelling is still a supported form after C4 or itself a legacy form, with file:line, so the coordinator can decide.

## C17 Same-name definitions: DECIDED direction (maintainer, 2026-12-13). Overrides C12/C13.

The maintainer agreed ("makes sense to me and is coherent") with: an UNSTARRED relation holds one record a subject; several definitions are alternatives, one elected WHOLE by the ordinary election (A1), every read sees that same record (so a `{:kind :draft}` read of a subject whose elected card is published answers nothing: that IS the semantics, elect then narrow); a declared rank is A2 (specified, not built); alternatives that must all be visible are STARRED (starred already narrows to what the read gives). Narrow-then-elect is NOT built. Choosing a definition by signature/field set is NOT a kept capability; html and tui views are expected to be different relation NAMES (coordinator recommendation, the maintainer leaning the same way; `display:` stays removed).
For you:
- The pin `an_unstarred_concept_discriminated_by_a_head_constant_elects_then_narrows_today`: rename without "today", and NI's row changes from "awaiting the maintainer" to "maintainer, 2026-12-13".
- signature.rs / head_constants.rs: tests of picking a definition by signature or field set, `Error::Several`, supersession: go with `query`, listed. Tests of a head constant as a UNION of rules for a starred relation, and of two definitions of an unstarred one electing whole, are kept and ported.
- `Error::Unlike` (definitions of one name with different member sets refused at check) STAYS as is; add nothing.
- NI A1 section: one paragraph stating the above with the draft/published example, and "views for different displays are different relations, e.g. `:todo.html/card` and `:todo.tui/card`" marked "coordinator recommendation, to confirm".
- New pin (find the cheapest honest way to observe it; say how in the report): a view (and a concept) that nothing selects or subscribes to is never evaluated: with an html view and a second view of other markup defined over the same facts in one document, mounting only the first and committing facts causes no evaluation of the second (e.g. no subscription node / no read of its premises / a counting provider). If it IS evaluated, that is a finding to report with file:line, not to fix silently.

## C19 STATE after the fourth worker, and the calls that unblock the end (coordinator, 2026-12-13). A new worker starts HERE.

Branch `feat/m1-legacy-removal` pushed at cbd2390a5 (green). Done since C16: 1c, 1e local half (`Error::Unlike` also for member types and later documents), C17 (pins incl. `a_view_or_concept_nothing_subscribes_to_is_never_evaluated`), closure for agreed concepts, keyed-key typing, C3 for haiku-todo/forms/pages/engine_rules/round_trip/rule_identities/notation/closure/keyed/within. Local unpushed `wip/c3-port` at 7896ce968 (rebuilt on the branch): query.rs 13 failing, optional.rs 7, head_constants.rs 5, signature.rs 4, left_out.rs 1, within.rs 1. NOT done: C4, C6, C18. The sandbox cannot write to this worktree: cargo and git need the sandbox disabled.

Calls (coordinator, recorded "to confirm" in NI where they are judgement):
A. C4 redefined. The last worker found the agreed `select` is lowered through the analyzer's internal query machinery (`phase/ask.rs` header and 53/90/111; `expand.rs` 2231/2247), so deleting `expand/query.rs`/`Selection` wholesale would mean re-implementing select. C7's requirement is about the LANGUAGE: `(query …)` is not a form the notation knows. So: remove the user-facing definition form (the built-in that intercepts the head word `query`, its prelude entries, rank tables in check.rs/expand.rs, `Declaration::Query`, `Kind::Query` as a declared kind, docs), and keep whatever internal machinery `select` needs, renamed so no internal name intercepts or reserves the word (`ask`, `selection`, your choice; a rename-only commit, separate from behaviour commits). Then the two C7 tests: `(query …)` fails with exactly the variant and message shape of `(frobnicate …)`, nothing installed; a user macro named `query` (agreed spelling) checks, installs, selects and runs. `Selection`/`Kept::Selection` go if nothing but the removed form produced them; if `select` still produces them, they stay and you say so.
B. Finish C3 off `wip/c3-port` after A (the old-spelling `(query …)` tests cannot stay once the form is gone):
   - choice by signature / field set, `Error::Several`, supersession (head_constants.rs 5 + signature.rs 4 failing, `it_keeps_the_absent_answer_of_the_definition_a_read_fits`, and their kin): delete WITH the form, listed.
   - map-gather tests (`it_collects_a_keyed_collection_as_a_map`, `it_reads_back_a_set_or_a_map_it_answers`, `it_collects_a_concept_whose_answer_is_an_entry_as_a_map`, `it_folds_a_collected_entry_keeping_its_key_beside_its_value`): port to the keyed spread (rows in key order), assertions restated.
   - `Unfolded` replaced the older refusal in three tests: update the expected variant.
   - everything else failing is a defect or gap to fix or to refuse at check specifically: nested gather answering `_`; absent members through a concept (optional.rs); engine error leaking internal ids; `left_out` through a gathering concept (gap 9, `apply.rs` ~503 passes `Vec::new()`); gap 5 (agreed concept reading an older-spelling relation); gap 11 (`Selection::optional()`); `it_maintains_a_folded_read_for_the_entity_that_changed` node reads 41→43 (find why two more reads; do not just bump the number); `it_compares_what_a_concept_reads_from_another_as_dialog_db_does` (answers where a refusal was expected: decide by the spec which is right).
   - ACCOUNT FOR EVERY NAME: produce a table of every test function in the 1de499813 versions of query.rs, optional.rs, signature.rs, head_constants.rs, left_out.rs, within.rs, keyed.rs → kept (same name) / renamed to X / deleted (capability dropped: which) . The last worker listed ~40 names "missing, many renames, not sorted out". No name may be unaccounted for.
C. Keyed spread dedupes a member standing under two keys into one row; the maintainer decided (NI "Lists and reorderable sets") that a positional/keyed LIST dedupes nothing: the member shows once per key. Fix the spread (row identity includes the key), test select and subscription (the same member at two keys: two rows; one key retracted: one row; conformance), and resolve the NI contradiction row.
D. C18, `count` only: a premise of a rule, concept or view may read and compare a gathered `(count ?x)` field of another concept. `count` is already a stored deduce fold (`compile.rs` ~1347) and needs no format change; the empty group must answer 0 (read the gathered premises optionally, as you found). Recursion through the count refused at check with a specific variant. `(distinct ?x)` read by a premise STAYS refused at check with a specific variant (not generic `Unsupported`), because `Aggregator::Distinct` is `#[serde(skip_deserializing)]` and storing it is a stored-format change, which is the maintainer's decision: report the exact change it would need. If count-only still exceeds ~500 lines, stop on D with the size and continue.
E. C6: NI line 5, inventory rewrite per C9, CHANGELOG entry per C9 wording, the compatibility bullet.
F. Check and report (fix if it is a few lines): does the example host (`rust/dialog-notation/examples/layered_todo/host.rs`) and `dialog-html` render only a select whose field is `:html`, or whatever the document's select returns? A document holding an html select and a second select of another field must render the html one and ignore the other.
Not yours: the peer half of 1e (set a synced definition that types a member otherwise aside and report it) goes to the repository track; R3 keyed read of derived entries is the engine worker's. Question carried to the maintainer, not to build: whether the older positional concept spelling `(concept (name ?x label: …) …)` (prelude.clj:35/40, `Definition::of` definition.rs:126) is legacy to remove.
Order: A, B, C, D, E, F. Push at every green point.

## C20 QUEUED (after C19; do not start before `query` is gone): same name, different FIELD SETS, discriminated by the record's type

The maintainer asks whether `(view (?p :todo/page {:html ?h}) …)` and `(view (?p :todo/page {:tui ?t}) …)` can share a name, the disjoint root key discriminating. Coordinator's reading, to verify: yes, as TYPE discrimination, which is not the rejected narrow-by-constant. A record's type is its member names and their types; the engine already narrows candidates by the read's declared type BEFORE electing (`dialog-query/src/concept/query.rs` ~1391–1396), and the maintainer's rule is "value types filter out things that misalign". So the rule would be: one record a subject, a relation and a TYPE; a read sees the candidates of exactly its member set and elects among them. `{:title}` does not see `{:title :author}` records. Two definitions with the SAME member set remain A1 alternatives.
Probe first, then report before building: (1) lift `Error::Unlike` for different member NAME sets in a scratch probe (`phase/document.rs` 362–402): do the two shapes become two claims (`Relations::infer` `phase/claim.rs` 981–999, `fitting` 1070–1110) and does an UNSTARRED read of `{:html ?h}` answer the html record when the `{:tui}` record is NEWER (the case constants failed)? select, concept premise, view under subscription; (2) do the two shapes share one engine attribute and one rule set, or two; (3) what `ShapeError::Redefined` (`view/shape.rs:293`, `check.rs` 610–630) needs to let two views of one name with disjoint member sets co-exist while still refusing two with the same member set; (4) that mounting only the html one evaluates nothing of the tui one. Report the table and the size.

## C21 The older positional concept spelling is LEGACY and goes (maintainer, 2026-12-13). Part of this track, not a later one.

The maintainer, on `(concept (cell ?c source: ?s) …)` still being supported beside the agreed `(concept (?c :cell {…}) …)`: "No why are we resurrecting everything that we decided to move away from". The integration branch carries no legacy forms. So after C19 A and B:
G1 Remove the positional/labelled concept spelling `(concept (name ?this label: ?x …) body)` (prelude.clj:35/40 and whatever expands it) and every other spelling of a definition, read or claim that the agreed notation (NI's first sections) does not contain: e.g. labelled attribute reads `(xyz.cell/source of: ?c is: ?s as: :text cardinality: :one)`, the older `(rule (syntax …) (expand …))` macro form where the agreed `(deduce {:when … :assert …})` exists, positional calls `(cell/form ?c at: ?n …)`. An independent inventory of these is being made (the coordinator will send it); until it arrives, start from the concept spelling. No special "retired" refusals: a removed spelling fails as any malformed form of its head does.
G2 `Definition::of` (definition.rs:126) must take the AGREED spelling; the 13 canonical.rs tests restored in the positional spelling are re-stated in the agreed spelling (two spellings of one agreed concept make one entity: member order in the map, premise order, variable names, equality chains, head constants). Where canonical identity for an agreed concept IS the identity of the rule it compiles to, test it there and delete `Definition` machinery that only served the positional form, listed.
G3 Every test and fixture using a removed spelling is PORTED to the agreed one with its assertions (the rule on deletions is unchanged: only tests of a dropped capability go, each listed).
G4 CHANGELOG "What this changes for you": each removed spelling and what to write instead.
If G is too large for your remaining context, finish A and B, push, and report G's remaining size by file so the next worker starts on it immediately.

## C22 Electors and aggregators are two groups, and BOTH work in a body as well as in a head (maintainer, 2026-12-13)

The maintainer: "We should separate them into two groups electors min/max and aggregators like distinct/count those aren't just head related stuff either and can be used in body just as well".
- ELECTORS `(max ?x)`, `(min ?x)`: choose one candidate; in a head field (elect a whole record) and as a read's term in a premise (built: `Selector::Min/Max`).
- AGGREGATORS `(count ?x)`, `(distinct ?x)`: fold many into one value; in a head field (built, C2) AND as a read's term in a premise of a concept, rule, view or select: `(?b :board/score* (count ?n))` binds `?n` to how many scores `?b` has, `(?b :board/score* (distinct ?s))` binds the set; an empty group is `0` / `#{}` and does not drop the subject.
This OVERTURNS two things done on this track:
 1. R6's refusal of `(count ?x)`/`(distinct ?x)` in a select's read ("write a concept instead"): a select's read takes them. Remove the refusal and its test `it_refuses_a_gather_outside_a_concepts_field_naming_what_to_write`; replace with tests that it runs.
 2. The within.rs deletions as "`query`'s in-read `(distinct …)`": `it_asks_dialog_db_to_fold_a_read_named_by_distinct`, `it_points_a_keyed_read_collecting_its_value_at_the_named_read`, `it_refuses_a_distinct_over_two_reads` are tests of a KEPT capability: restore them (originals at `git show 49d583f44:rust/dialog-notation/tests/within.rs`) in the agreed spelling, with whatever the removed `query` machinery did for an in-read fold kept or rebuilt for premises of agreed forms. Check query.rs/optional.rs deletions for the same mistake (in-read `distinct`/`count`, `it_asks_dialog_db_to_fold_a_collected_read`, `it_maintains_a_folded_read_for_the_entity_that_changed`, `it_refuses_a_distinct_over_two_reads`) and restore likewise. The map gather `(distinct {?k ?b})` stays dropped (the keyed spread gives the rows).
Tests: each aggregator and each elector in a head field and in a premise read term, from a select, a concept, a rule (`deduce`), a view; under subscription (conformance); the empty group; two aggregators over one read; an aggregator over two reads refused at check with a specific variant (as the old test said). This subsumes C19 D (a premise comparing a count: `(?b :board/score* (count ?n)) (?n > 1)` is the direct spelling; reading another concept's gathered field must work too). NI: the notation section lists "Electors" and "Aggregators" as two groups, each "in a head field or a read's term".
Do C22 right after C19 A and B.

## C23 QUEUED with C20: `view` folds into `concept`; handlers are the HOST's interpretation (maintainer, 2026-12-13)

The maintainer: "Concepts can also hold things in a head and interpretation of even handlers as posts is view interpretation by something like dialog-html not something concept or view has to worry about." Direction: a view is a concept whose field holds markup. Markup in a head (or bound by `=` in the body) is DATA for any concept. A handler in markup, `:onclick (:todo/add! {…})` or `{:assert (:todo/add! {…}) :prevent-default true}`, with its event reads (`.currentTarget.value`), is data too: the send as a value, row variables filled by the concept, event reads kept as paths. Turning it into the event a page posts is what a host (dialog-html) does with the value it renders.
Probe and SIZE (report before building), together with C20: (1) everything `view` does today that `concept` does not (prelude `:markup`/`:view` rules, `syntax/view`, the `:cardinality :many` claim (suspected accident: say why it is many), `ShapeError::Redefined`, `phase/view.rs` `kind`/`handler`/`posted`, `Binding.posts`, wire VERSION 4 fields), each: needed by concepts too / host's / dead; (2) which handler checks (`Error::EventKey`, `EventRead`, `Handler`, `Inert`, `EventType`) are about the NOTATION (malformed data) and which are the HTML host's vocabulary (key names like `:onclick`, the closed set of event reads, payload types against the command's claim); the host's checks must still run at check time when a document is checked for that host ("what is accepted runs"): propose the interface by which a host contributes checks (dialog-html already depends on dialog-notation? say which way the dependency goes); (3) what a send-as-value and an event-read path are as dialog values (existing composite/quoted form values?), and whether they survive select/subscription/wire unchanged; (4) the steps and size to make `(view …)` a prelude macro for `(concept …)` with no behaviour of its own, or remove the word. Do not build until the coordinator answers.

## C24 DECIDED (maintainer, 2026-12-13, restating an earlier decision): `view` is a macro for `concept` that refuses the star

"Concepts can choose many vs one with * suffix and for views we basically said previously that it literally can be a macro expanding to concept and rejecting * suffix so you can't have several views for same entity." So, as a BUILD item (not the C23 sizing; do it right after `query` is removed and C22):
- `(view HEAD premise…)` is a rule about syntax in the agreed prelude expanding to `(concept HEAD premise…)`, with NOTHING of its own in the checker, compiler or mount.
- A starred relation in a view's head, `(view (?p :todo/page* {…}) …)`, is refused at check with a specific variant (the prelude rule concludes `(refusal …)`): one view a subject and name. Test with `matches!`, nothing installed.
- Its claim is cardinality ONE like any unstarred concept. Today's prelude `:view` rule declares `{:cardinality :many}`: that is the defect. Changing it makes two definitions of one view name A1 alternatives, one elected whole. Check what relied on many (the layered todo's views, `ShapeError::Redefined`, conformance tests): fix what breaks at the cause; list every expectation that changes.
- Whatever `view` did beyond `concept` (markup in the head via `syntax/view`, handlers) becomes available to `concept` or moves to the host per C23's sizing; until C23 is answered, the minimum is that a concept accepts exactly what a view accepts today, so the macro loses nothing.

## C25 (maintainer, 2026-12-13): the view macro KEEPS the compile-time checks. Amends C23 and C24.

"I think compile time checks and events is very relevant and desirable so I'd say we keep view macro and let that macro do that checking. Alternatively we could even define view/html and view/tui and let them ensure markup is valid at computational time."
So:
- C24 stands (view is a macro expanding to a concept, unstarred only, claim cardinality one), but the macro is NOT empty: it is where markup and handlers are checked, at check time: element/attribute shape, event keys (`Error::EventKey`), the closed set of event reads (`EventRead`), handler shape (`Handler`, `Inert`), payload types against the command's claim (`EventType`). All of these stay check-time refusals with their specific variants and tests. C23's idea of moving handler checks to the host at render time is WITHDRAWN.
- What changes from today: those checks hang off the view MACRO (the prelude rule and its syntax formula, today `syntax/view`), not off a separate kind of definition in the checker/compiler/mount. After expansion a view IS a concept; nothing downstream asks "is this a view".
- Structure it so the html vocabulary is one macro's business: the checks the html display needs live behind one rule about syntax + its syntax formula, so that a second display is a second macro with its own checks and no change to the first. Coordinator recommendation, recorded "to confirm", NOT to build yet: the display-specific macros are named `view/html` and `view/tui` (the macro's name states the display, its checks are that display's vocabulary, and a host crate supplies its macro), with plain `view` then removed. Until the maintainer answers, the form authors write stays `(view …)` and means the html one.
- Report with the build: can a rule about syntax (pattern + `(refusal …)` + a syntax formula) do every one of those checks, including the payload-type check that needs the command's resolved claim? If one check needs information expansion does not have, say which and where it runs instead (it must still be at check time).

## C26 (maintainer, 2026-12-13): build the display macros; if a macro cannot do a check, extend macros or make it a built-in macro

"We should do this and if we can't make macros do these checking we either extend them so they can or we make those into built-in macros as a shortcut allowing us to add such thing in the future."
BUILD (after `query` is out, C22, C24):
- The form is `(view/html HEAD premise…)`: a macro that checks html markup and handlers at check time (every check listed in C25, same variants, same tests) and expands to a `concept` (unstarred only, claim cardinality one). Plain `(view …)` is removed (fails as an unknown form; no alias, no special refusal); every fixture, test, example and doc is ported to `view/html`. `view/tui` is NOT built now, but the structure must make it a second macro with its own checks and no change to `view/html` (show this with a minimal second display macro in a TEST, e.g. one that accepts a tiny vocabulary and refuses an html-only attribute).
- Each check runs from the macro. Preference order when a rule about syntax (pattern, `(refusal …)`, syntax formula) cannot do one: (1) EXTEND what a rule about syntax can do (e.g. a syntax formula that may ask for a relation's resolved claim), if that extension is small and general; (2) otherwise make the macro a BUILT-IN macro: implemented in Rust behind the same interface a prelude macro has (takes a form, returns forms or a refusal at a part), registered by name, so more built-ins can be added later and a host crate can supply its own. Say which you chose for each check and why. Either way the result downstream is a plain concept.
- The html macro belongs with the html host: say whether it can live in `dialog-html` (which way the crate dependency goes; how a host registers its macro and prelude with the analyzer) and do that if contained; otherwise leave it in dialog-notation behind the registration interface and report what moving it needs.
- NI: the notation section lists `view/html`; "a display macro checks its markup and expands to a concept; built-in macros exist for checks a rule about syntax cannot do"; calls row "maintainer, 2026-12-13". CHANGELOG: `view` → `view/html` under "What this changes for you".

## C27 STATE after the fifth worker (coordinator, 2026-12-13). New workers start HERE.

`(query …)` is REMOVED: branch `feat/m1-legacy-removal` pushed at 2bb3d887f (23ee63b01 removal, 2bb3d887f rename `expand/query.rs` → `expand/gather.rs`). C7 tests in `tests/query_word.rs`. Local unpushed `wip/c3-port` at 05e556a60: 31 held tests. The full suite was not re-run after the last two fixes and the rename: run it first.

Two workers now, in two worktrees. Each merges `origin/feat/m1-legacy-removal` before each push and pushes its own branch only.

### Worker "aggregators" (worktree m1-legacy, branch `feat/m1-legacy-removal`)
1. C22 in full: electors and aggregators in a head field AND as a read's term in a premise (select, concept, `deduce`, view). The in-read fold machinery went with `Selection` (`Live::subscribe_fold` deleted; the engine's `subscribe_fold`/`fold_subscription` remain): rebuild the in-read fold for agreed premises, preferably as a STORED rule fold so a premise reads it like any derived value (`Aggregator::Distinct` may be stored: format change approved, see the earlier message; round-trip + peer tests, CHANGELOG compatibility bullet, `!`). Remove the R6 select refusal (`phase/ask.rs`, `phase/compile.rs`, test `it_refuses_a_gather_outside_a_concepts_field_naming_what_to_write`) and the messages "stands in a rule, where nothing gathers it" / "a count of rows" where the form is now valid. Restore: within.rs `it_asks_dialog_db_to_fold_a_read_named_by_distinct`, `it_points_a_keyed_read_collecting_its_value_at_the_named_read`, `it_refuses_a_distinct_over_two_reads`; query.rs `it_asks_dialog_db_to_fold_a_collected_read` (originals: `git show 49d583f44:…` / `1de499813:…`), in the agreed spelling. Held tests this unblocks: `it_answers_an_index_once_whatever_there_is` (nested gather answers `_`), `it_takes_an_answer_apart_by_its_keys_in_any_order`, `it_puts_a_read_grouped_beside_its_entity_together_in_memory`.
2. The 31 held tests, decided:
   - `it_keeps_two_definitions_of_a_concept_in_one_document` / `…_across_documents`: kept capability (starred union); port the DATA so both definitions type `:label` alike; land.
   - Unstarred choose-by-constant / by-signature (`it_answers_a_read_concept_by_the_definition_the_read_fits`, `it_answers_each_of_two_concepts_for_one_entity_by_its_own_constant`, `it_selects_one_of_two_concepts_for_one_entity_by_a_constant`, `it_keeps_two_definitions_of_one_name_side_by_side`, `it_answers_a_read_by_the_one_definition_its_constant_fits`, `it_resolves_each_path_to_a_leaf_by_its_own_constant`, `it_threads_a_read_constant_through_a_chain_of_concepts`, `it_keeps_the_absent_answer_of_the_definition_a_read_fits`): per C17 the semantics is elect-whole-then-narrow. Do not delete blindly: restate each as a STARRED relation where the test's point is "a constant in the read narrows to that alternative" (kept, pinned for starred) and land it; delete only what is purely about picking one of several UNSTARRED definitions by signature, listed.
   - optional.rs: `Query::optional()` returns `[]` because the select's report descriptor does not mark members optional: fix (gap 11), land the optional tests; the "engine error leaks internal ids" one: fix the message.
   - map-gather tests (`it_collects_a_keyed_collection_as_a_map`, `it_collects_a_concept_whose_answer_is_an_entry_as_a_map`, `it_folds_a_collected_entry_keeping_its_key_beside_its_value`, `it_reads_back_a_set_or_a_map_it_answers`): port to the keyed spread after item 3.
   - `it_maintains_a_folded_read_for_the_entity_that_changed` (node reads 41→43): find the cause; if the two extra reads are a real cost, fix it; if they are an honest consequence, say exactly which reads and why before changing the number.
   - `it_compares_what_a_concept_reads_from_another_as_dialog_db_does`: it now answers where a refusal was expected: an agreed concept comparing another's field is a kept capability, so answering is right if the answer equals what the engine gives for the same comparison over stored facts: assert that.
   - left_out.rs gap 9 (`apply.rs` ~503 passes `Vec::new()`): fix.
3. C19 C: keyed spread row identity includes the key (a member under two keys is two rows), `src/view/shape.rs` `assign`; then `it_spreads_entries_in_the_order_of_their_keys` and the map-gather ports.
4. C21 G2: `Definition::of` in the agreed spelling; canonical.rs restated in it.

### Worker "view macro" (NEW worktree `.claude/worktrees/m1-view`, branch `feat/m1-view` from 2bb3d887f)
C24 + C25 + C26 as written above: `(view/html HEAD premise…)`, a macro that does every markup/handler check at check time and expands to an unstarred, cardinality-one concept; extend rules about syntax or make a built-in macro where a rule cannot do a check; a test adds a second display macro without touching `view/html`; plain `(view …)` removed and everything ported (do the mechanical rename of fixtures/tests/examples/docs LAST, in its own commit, to keep conflicts with the other workers small; two other workers are porting fixtures and tests on `feat/m1-port-a`/`feat/m1-port-b`). Then C19 F: the example host (`examples/layered_todo/host.rs:303-312`) takes exactly one `Step::Subscribed` and refuses a document with two shaped selects (`HostError::Views(2)`): a host renders the select of ITS display's macro and ignores others (with `view/html` the host knows which those are; say how: the macro's expansion marks them, or the `{:html …}` field), test with a document holding an html view and a second display's view. Also report C20's probe result while you are in that code (same name, disjoint field sets `{:html}`/`{:tui}`: does type discrimination hold with the tui record newer?) since it decides whether two displays may share a relation name.

## C28. Review of the view macro branch (feat/m1-view at bc63e60cd): fixes

An independent review found no blocker (987 passed, clippy clean) and these
gaps. Paths under `rust/dialog-notation/`. Fix all; each fix has a test
asserting the specific variant with `matches!`.

- **V-F1.** A view reached through a document's own rule about syntax
  loses the macro's refusal: `src/phase/document.rs:229-254` (`macroed`)
  keeps a macro's refusal only at step 0 or after an earlier macro step, so
  `EventRead`, `Inert`, `EventKey` come out as `Handler` with a message
  telling the author to use `view/html`. Also `(all (all (view/html …)))`.
  Required: a built-in macro's refusal is kept wherever in the walk the
  macro is reached, and every form of an expansion (siblings inside an
  expansion to several forms too) gets the macro `check` or the
  stray-handler check, with the refusal located at the written part. This
  also closes the sibling gap (a sibling concept with a handler must be
  `Handler`, not `Shape(Template)`).
- **V-F2.** `view/html` checks handlers only in `:html`
  (`src/phase/view.rs:74-90`): a handler in another head field
  (`{:html [...] :side [:h1 {:on-click (:app/nope! …)} ?t]}`) is accepted
  unchecked, while the same head as `(concept …)` is refused. Required:
  refused with `Handler` in any head field that is not the display's.
- **V-F3.** Markup bound by a premise. `(concept (?p :app/page {:html ?h})
  … (?h = [:h1 ?t]))` is accepted as a plain query, not a page; the same
  body under `view/html` draws. C24 says a concept accepts what a view
  accepts and means the same. Required: the inlining of a head field bound
  by `=` to markup is done where concept is handled, not in the display
  macro, so the hand-written concept and the macro's output are the same
  thing and both draw. Markup bound twice for one variable
  (`(?h = [...]) (?h = [...])`) is refused at check with a specific
  variant, in both forms.
- **V-F4.** `macroed` finds a macro step by the rule's NAME
  (`document.rs:238`, `rules.builtin(&step.rule)`), so a document rule
  named `:view/html` for another word gets `Html::check` run on its forms
  and `stray_handler` skipped. Required: the step records that a built-in
  took it; and a document rule whose `:name` is a built-in macro's word is
  refused at check.
- **V-F6.** A document rule expanding to a command declaration and a view
  that posts it is refused "no command declared". Required: commands
  declared by an expansion are declared before the macro `check` runs. If
  this is not small, stop, say why, and record it as a limit in NI.
- **Host.** `examples/layered_todo/host.rs:298` builds the analyzer with
  no way to add a display macro. Leave the host as is, but
  `Analyzer::with_macro` must refuse (return an error) a macro whose word
  is a prelude rule's word or an already registered built-in, instead of
  silently replacing it. Test both.
- **Free functions.** `phase::expand`, `expand_all`, `steps`, `declare`
  and the `syntax/expand` formula (`src/supplied.rs:170`) use
  `Rules::prelude()` and so do not know a host's macro and never run
  `check`. Say so in their doc comments and in NI; do not change them.
- **Missing tests** (add): `ShapeError::Redefined` for two `view/html` of
  one relation in one document; a document rule for the word `view/html`
  refused; each of V-F1's variants through a document rule; a valid
  handler through a document rule draws.
- **Cosmetic.** `src/phase/expand.rs` module doc item 7 ends with two
  "Pinned by" sentences (second belongs to item 6);
  `src/phase/document.rs:204` `Rules::prelude().clone()` is a redundant
  clone.

Recorded for the maintainer (not work): the C20 probe showed two displays
cannot share a relation name by root key; two displays use different
names.

## C29. The view's head holds the markup directly (maintainer, 2026-12-13)

"I'm not sure we still need {:html [...]} there, seems like maybe it should
be [...] directly and `view/html` itself adds something its driver can
recognize."

- Written: `(view/html (?p :todo/page [:main …]) premise…)`, or the value
  a variable bound by a premise `(?h = [:main …])`.
- Expands to `(concept (?p :todo/page {:html [:main …]}) premise…)`: the
  macro adds the `:html` key its driver recognises. Reads are unchanged:
  `(select (?page :todo/page {:html ?h}))`.
- A head written with a record (`{:html …}`, with or without other
  fields) is refused at check by the macro with a message showing the
  direct form. This supersedes V-F2: there is no other field to check.
- Port every `(view/html … {:html X})` in fixtures, tests, examples, NI,
  DS, EB and src docs. Update NI and the CHANGELOG entry.
- Do this after the C28 fixes.

Also under investigation (not your work): whether `view/html` can be a
macro defined as data instead of a built-in. Keep the checks and their
tests independent of the mechanism.

## C30. State after the aggregators worker (feat/m1-legacy-removal at 831eceb43, pushed)

Done there (under independent review; fixes from it will be added below as
C31): C22 folds as a read's term in a premise (`src/phase/fold.rs`,
`check.rs::lay_folds`), `Aggregator::Distinct` storable, `Error::Twofold`,
R6 refusal removed, four within/query tests restored, merge of the layer
branch (a95944c17), closure naming fix (240c1c231), two head_constants
tests landed.

Remaining, in order:
1. Held tests still on local `wip/c3-port` (05e556a60): unstarred
   choose-by-constant tests (restate as starred per C17, or list each
   deletion with why); `tests/optional.rs` (gap 11: `Query::optional()`
   returns `[]`; the message leaking internal ids); 
   `it_maintains_a_folded_read_for_the_entity_that_changed` (41 vs 43 node
   reads: find the cause; do not change the expected number without one);
   `it_compares_what_a_concept_reads_from_another_as_dialog_db_does`;
   `tests/left_out.rs` gap 9 (`src/phase/apply.rs` ~503 passes
   `Vec::new()`); `it_answers_an_index_once_whatever_there_is`,
   `it_takes_an_answer_apart_by_its_keys_in_any_order`,
   `it_puts_a_read_grouped_beside_its_entity_together_in_memory`.
2. A premise reading a field another concept gathers in its head is
   refused `Unsupported` today. C22 says aggregators work in bodies; decide
   by reading whether this is the same capability (support it) or a
   distinct one, and say which with an example.
3. C19 C: row identity of a keyed spread includes the key
   (`src/view/shape.rs` `assign`); then
   `it_spreads_entries_in_the_order_of_their_keys` and the map-gather
   ports.
4. C21 G2: `Definition::of` in the agreed spelling; restate
   `canonical.rs`.

Worker calls recorded in NI awaiting the maintainer: an empty `distinct`
binds `[]` (the maintainer wrote `#{}`); a fold in a select's report
position is read non-optionally; the new refusals.
Logs: use `/Users/gozala/.bb/thread-storage/thr_c4retia4dz/agg-logs/`, not
the shared `$TMPDIR`.

## C31. Review of the premise folds (feat/m1-legacy-removal at 831eceb43): fixes, before C30

The review's probe logs with every document and answer:
`/Users/gozala/.bb/thread-storage/thr_c4retia4dz/agg-logs/review-probe*.log`.
Not landable until 1–4 are fixed. Each fix has a test with the review's
input. Paths under `rust/dialog-notation/`.

Blocking (wrong answers on accepted input):
1. **A fold shared by two forms of one document is given to one only.**
   `src/check.rs:287` `lay_folds` (called `:255`, `:614`; also the
   `stored.retain` at `:256`; `check_forms` too). A select then a concept
   over the same fold: the concept answers `{:n 0}` for every subject; two
   selects: the second gets `laid 0`. Required: every form that reads a
   fold gets it, laid for a select and stored for a definition, in any
   order.
2. **The fold's generated name hashes the relation as written.**
   `src/phase/fold.rs:111`. Two replicas claiming `:board/score*` on
   different attributes derive the same `dialog.n.f.<hash>/count` from
   different rules; after a pull each changes what the other answers.
   Required: hash the resolved attribute (`claim.the`) with star, key and
   layer. Peer test: two replicas with different claims of one written
   name, pull both ways, every answer as before the pull.
3. **A missing fold rule answers the identity silently.**
   `src/phase/fold.rs:340-380` reads the fold as `(option …)` + coalesce,
   so "no rule" is indistinguishable from "no rows": after
   `(retract rule:<fold>)` every user answers 0 / empty. Required: a
   definition that reads a fold never answers from a missing fold rule.
   Preferred mechanism: an author cannot retract a rule the notation
   generated (refused at check, reserved); a stored definition whose fold
   rule is absent (a peer can remove it) is set aside and reported like any
   rule that cannot run, and re-storing repairs it; the fold rule goes when
   its last user goes if that is cheap, else say in NI it is left. If you
   choose another mechanism, say why. Test as a peer.
4. **A count joined with an integer-typed value answers nothing.**
   `(concept (?b :p/full {:n ?n}) (?b :board/limit ?n) (?b :board/score*
   (count ?n)))` with `:board/limit` integer is accepted and answers `[]`;
   with `natural` it answers. Find out whether integer-vs-natural
   inequality is general (a plain variable read at two numeric types). A
   fold's output obeys the same rule as any variable: if the engine cannot
   join the two types the check refuses it with the existing type-mismatch
   variant; never accepted-and-empty. Report what the general behaviour is.

Required, not blocking the others:
5. Support, do not refuse: two folds on one subject with no other binder
   (`bound_by`, `fold.rs:103`, must not count another fold or a formula as
   a binder); a fold inside `unless`; a fold in a premised `assert`
   (`premises_of`, `fold.rs:80`; `lay_folds` already has the `Step::Write`
   branch); a fold on a record's member (`(?b :board/best {:best (count
   ?n)})`, C22 item 1). Author variables named `?held` or `?none` must
   work (template capture at `fold.rs:155`, `:352-378`: generate names an
   author cannot write). The map-form `(deduce {:when #{…}})` path is
   refused `Undetermined` even without a fold: find out why and fix or
   report.
6. Answers must not depend on premise order. `(select (?b :board/score*
   (count ?n)) (?b :board/name ?m))` must answer b:1, b:2, b:3 as the
   swapped order does. A constant subject alone, `(select (b:2
   :board/score* (count ?n)))`, answers 0. A premise `distinct` binds the
   same value a head `distinct` does: a set, `#{1 3}`, empty `#{}` (this
   overturns the worker call "empty distinct binds `[]`"; the maintainer
   wrote `#{}`). Remove that row from NI's to-confirm list and state the
   rule.
7. Tests: each of variable layer (`Unsupported`), key variable read
   elsewhere, blank subject, constant term `(count 2)` (`Refused`) asserted
   with `matches!` and nothing staged; the subscription test empties a
   group by retraction and asserts another subject's row is untouched; a
   premise-fold concept on a peer and after reopen; a malformed generated
   rule from a peer is set aside. Update the stale refusal sentence ("a
   fold … is no value a premise can ask for").
8. Cost on documents with no fold: `src/phase/document.rs:484` clones the
   whole `Relations` on every check; `lift` clones before testing for a
   fold; `lay_folds` rebuilds step vectors and clones `folded` on every
   check; `Query::rules()` allocates per ask where a borrowed slice was
   passed. Make the no-fold path do none of this. Do not touch
   `perf/baseline/`.
9. C30 item 2 is decided: a premise reading a field another concept
   gathers in its head must work (C22). Build it.
10. Closure fix 240c1c231: add its own test; check a stored rule's
    identity does not depend on the representative's name.

Then continue with C30 items 1, 3, 4.

## C32. Second review of the view branch (feat/m1-view at bc34de962): fixes

No blocker; C28 confirmed fixed and the C29 port clean (997 passed). Fix
these. Paths under `rust/dialog-notation/`. Each with a test asserting the
variant with `matches!` and nothing kept, or the right answer.

1. **Inlining is a general substitution, not html's.** Today
   `syntax/markup` (`src/phase/expand/formula.rs:94-143`,
   `prelude.clj:135-141`, `src/phase/view.rs:204-215` `html_of`) drops the
   `(?h = M)` premise and inlines only under `:html`. Two defects:
   (a) another premise reading `?h` stops constraining:
   `(concept (?p :app/page {:html ?h}) (?p :app/title ?t) (?h = [:h1 ?t])
   (?p :app/cached ?h))` answers the page though the cached value differs
   (also via `(?h = ?g) (?p :app/cached ?g)`); (b) the prelude's concept
   rule hard-codes one display's key, against C25, and a second display's
   `{:tui ?h}` is not inlined. Required: a head field variable bound by
   `=` to a literal is substituted wherever the variable occurs (head,
   other premises, `unless`), for any field name, with no knowledge of
   markup; the answers are those of the document without the substitution.
   If substituting into some position cannot be done, refuse at check with
   a specific variant naming the variable; never accept and answer more.
   Keep `MarkupTwice` (rename if it is no longer about markup). Tests: the
   two inputs above answer nothing for the mismatching value; a `{:tui ?h}`
   concept is inlined the same way; the messages for `{:html ?h :more {:x
   ?h}}`, `(?g = ?h)` and `(unless (?p :app/cached ?h))` are right or the
   forms work.
2. **`view/html` requires markup.** `src/phase/view.rs:130` accepts any
   head variable: `(?h = "x")`, `(?h = ?t)`, or `?h` read from a fact are
   accepted and give a query that is no view. Required: refused by the
   macro at check with a specific variant when no premise binds the head
   variable to markup (a new variant is fine); bound by nothing or only
   inside `unless` gets the same variant, not `Shape(Undetermined)` with
   the "elect `(max ?h)`" advice.
3. **A step is identified by a flag, not the rule's name, for `command`
   too.** `src/phase/document.rs:290` (`step.rule == "command"`, used
   `:436-440`, `:458-460`): a document rule named `:command` gets its
   claim treated as a command, the same rule named `:frob` does not.
   Required: a document rule may not be named by a prelude rule's name
   (refused, `Builtin` or a sibling variant), `:all` included; and a claim
   an expansion writes with the command marker is a command whatever the
   rule is called.
4. **No `Error::Retired`.** `src/phase/view.rs:144`: a record or set head
   under `view/html` goes to the ordinary `Refused("… is no markup …")`
   branch, with the message still showing the direct form. Remove the
   `Retired` variant and its table rows if nothing else constructs it.
   Fix `design/views/differential-subscriptions.md:382` and NI line 7.
5. **`with_macro` refuses every word the notation itself gives meaning**:
   `claim`, `select`, `all`, `induce`, `syntax`, `expand`, `refusal`,
   `unless`, `=`, electors and aggregators, as well as the prelude rules'
   words (`src/phase/expand.rs:769-795`).
6. **A send's constant or variable is typed against the command's field at
   check** (pre-existing; `src/phase/view.rs:660-683` checks event-path
   reads only). `[:h1 {:onclick (:app/open! {:page ?t})} ?t]` with `:page
   entity` and `?t` text is accepted, draws, and the post is refused.
   Required: refused at check (`EventType` or the existing type-mismatch
   variant) for a constant and for a variable whose type the premises fix.
7. Restore the lost coverage of `tests/chat.rs` `named_as` with a
   hand-written concept whose head names the type-word member beside
   `:html`. Add the CHANGELOG lines for anything here that changes
   behaviour. The claim-mismatch hint for a view suggests `:cardinality
   :many`; a view's claim is one.
8. A rule about syntax whose template writes a `concept` holding handler
   markup is refused at the rule with the generic "an attribute's value is
   text…" (`primitive_commands`, `view.rs:527`, scans a map-spelled rule
   about syntax). Required: `primitive_commands` does not scan a rule
   about syntax; the use is refused with `Handler` as now.

## C33. State after the C31 worker (feat/m1-legacy-removal at 72dc45d94, pushed)

Done per its report: C31 items 1, 2, 4; item 3 partly; items 5, 6 partly.
Tests in `rust/dialog-notation/tests/premise_folds.rs`. 2445 + 1678
passed.

Remaining, in order:
1. C31 item 3, the visible half. Today a stored definition whose fold rule
   a peer removed answers nothing, silently (a guard premise on
   `dialog.rule/derives`). "Setting data aside is visible" (design
   principles): it must be reported where a query can read it
   (`dialog.rule/quarantined` / `dialog.rule/error` with a reason naming
   the missing fold rule) and in a select's left-out report. A stored-rule
   format change to record that one rule needs another is allowed
   (compatibility is owed only to v0.5.0); mark it `!` with the changelog
   compatibility bullet. Also test the guard on a stack with layers.
2. C31 item 6: a premise `distinct` binds what a head `distinct` binds.
   The review saw a head `distinct` print `#{1 3}` and a premise one print
   `[1 3]`: find how the head path yields a set and make the premise path
   the same; empty is `#{}`. Then remove the "empty distinct binds `[]`"
   row from NI's to-confirm list.
3. C31 item 5 leftovers: a fold inside `unless`; the map-form
   `(deduce {:when #{…}})` refused `Shape(Undetermined)` (lead:
   `phase/compile.rs::singular`); two folds on one subject with no other
   binder must answer every subject the folds' relation is declared over
   is NOT required: say in NI exactly which subjects such a read ranges
   over, and make the concept's claim typing `any` work as it does for a
   group.
4. C31 items 7, 8, 9, 10 (not started).
5. C30 items 1, 3, 4.
6. From the view branch review (to apply after that branch is merged
   here; do the merge of `origin/feat/m1-view` when you reach this item,
   resolving conflicts, both sides' tests kept): a command is identified
   as a claim placed in the channel layer (`:in :channel`), not by the
   shape "many with no star written by an expansion"
   (`Claim::marks_command`). Replace the heuristic.

Not verified by the previous worker, verify: items 1–6 under a
subscription; the wasm build of dialog-notation's tests
(`cargo check -p dialog-notation --tests --target wasm32-unknown-unknown`).

## STATE 2026-12-13 (C33 worker)

Branch `feat/m1-legacy-removal`, head `8bf75dd29`, pushed; tree clean.
Gates on that head: fmt clean; clippy `--all --all-targets --all-features -D warnings` ok;
notation+query+html `--all-features` 2447 passed / 0 failed; repository
`--features helpers,integration-tests` 1680 passed / 0 failed (logs `agg-logs/w2-*.log`).

Done and pushed:
- C33 item 1 (C31 item 3 visible half): `3a569c214`. `DeductiveRule::needing`/`needs`
  (also `InductiveRule`), `needs` key in the format-6 body and in identity (empty =
  byte-identical); repository `resolve_rules` skips a rule whose need no readable rule
  derives, `RuleError::Needs { relation }` in the left-out report and `dialog.rule/error`
  (not `dialog.rule/quarantined`, which stays cycles). Notation sets needs from fold-family
  attributes a body reads (`compile.rs::folds_read`); the guard premise is gone.
  Tests: `premise_folds.rs it_never_answers_from_a_missing_fold_rule_*` (branch, stack,
  standing select, repair), `dialog-query write::tests::it_keeps_what_a_rule_needs_derived_*`,
  `dialog-repository report_tests::*::it_reports_a_rule_set_aside_for_a_relation_no_rule_derives`.
- C33 item 2 (C31 item 6 set): `8bf75dd29`. `fold::head_sets` + `Relations::answer_set` +
  `Query::answer_sets`/`answer_folds` render a distinct place as `#{…}`/`#{}`. Test
  `premise_folds.rs it_binds_a_set_where_a_premise_folds_distinct_as_a_head_does`.
  Expectations changed in `election.rs` (tally, board/set) and `premise_folds.rs` (two, nm3).

In progress: nothing half-done.

Not started: C33 item 3 (fold in `unless`; map-form `deduce {:when}` `Shape(Undetermined)`,
lead `phase/compile.rs::singular`; NI wording for two folds with no binder; claim typing
`any`; check whether an `induce` can read a fold: the repository does NOT enforce `needs`
on inductive rules, and the notation sets none on them); item 4 (C31 items 7, 8, 9, 10);
item 5 (C30 items 1, 3, 4); item 6 (merge `origin/feat/m1-view`, command by `:in :channel`).

Know before continuing:
- Sets are rendered only where the analyzer read the definition; a peer that only claims
  answers `[1 3]`; premise comparisons still compare the list. NI calls row "C33 item 2".
- Not verified: wasm `cargo check -p dialog-notation --tests --target wasm32-unknown-unknown`;
  view/shape subscription for items 1-2 (standing select verified); a fold rule living only
  in a layer; perf gate.
- cargo/git in that worktree need the sandbox disabled; full notation suite takes ~25 min.

## C34. Command is a claim in the channel (maintainer, 2026-12-13). Replaces C33 item 6's wait.

Decided: `(command (:todo/create {:title text}) :app.todo/create)` expands to `(claim (:todo/create {:title text} :in :channel) :app.todo/create)`. No `:cardinality :many` in the expansion ("command can't be cardinality many or we are violating * suffix rule"). `command` stays a prelude macro (`src/phase/prelude.clj`, rules named `:command`).

Build, failing test first, after merging `origin/feat/m1-view`:
1. Change the three `:command` prelude rules to write the layer in the claim's head and drop `:cardinality :many`. A command given `:in :memory` keeps that layer.
2. Remove `Claim::marks_command` (shape heuristic). Where the view's handler check needs "is this sendable", ask whether the claim's layer is a channel.
3. Subjectless read and write (`Claim::command`, `invocation`) apply to ANY claim: a fact or premise with no subject derives one from the relation and the value. Not only channel claims.
4. Tests: two sends of one command with different payloads in one turn both reach an effect/induce reading them (two derived subjects); two identical sends are one; an explicit-subject send with two different payloads in one document: pin what happens (expected: the later supersedes, as any unstarred relation) and report it; every existing command test passes unchanged in spelling. If a test needed `:many` for a reason other than the above, STOP that item and report the case, do not re-add `:many`.
5. NI and CHANGELOG (`!` if the stored claim or derived entity changes; compatibility owed only to v0.5.0, which has no notation).
Do NOT build `effect`, `(assert …)`/`(retract …)` or stop trimming `!`: the effects topic is still Deciding.

## C35. Third review of the view branch (feat/m1-view at ef704fbc8, 2026-12-14): verdict "merge after listed fixes", no high finding

C32 items 1-5, 7, 8 fixed; item 6 partly. Fixes owed (failing test first; do them on the PR branch after the merge):
1. MEDIUM (accepted must run). A sent variable typed only through `=` or a formula is not checked against the command's payload: `(view/html (?p :app/page [:h1 {:onclick (:app/open! {:page ?n})} ?t]) (?p :app/title ?t) (?n = "x"))` with `:page entity` is accepted, draws, and the post is refused. `primitive_commands` passes no types (`src/phase/view.rs:546`); variables are typed from facts only (`resolve.rs:954`). Refuse at the check.
2. MEDIUM. `view` is still in `syntax::FORMS` (`src/syntax.rs:512`) while `notation_word` carves it out (`phase/expand.rs:751`); a document's macro named `view` probably hits `undeclarable` (`src/expand.rs:2745`). Remove it as `query` was; test that a macro named `view` runs.
3. MEDIUM. Stale special refusal with a removed spelling in its remedy: `src/view/markup.rs:218,271`, pinned by `tests/view.rs:1363`. Remove the special case; the form fails as any unknown one.
4. LOW, verify: `(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?t]) (?h = ?t))` is rewritten to the cyclic `(?t = [:h1 ?t])`; must be refused at the check.
5. LOW, verify: a bound list holding a spread and read by another premise gets `Unsupported` from `compile.rs:98` with a message about heads, not `Unsubstituted`.
6. LOW. `is_view` (`view/shape.rs:409`) is keyed on `"html"`: a second display's field holding a repeat is not kept as a shape. Belongs to "Macros as data" unless cheap.
7. LOW. `display_macro.rs:757` doc says "fires" but only draws; `:738` allows extra refusals and does not assert nothing is kept.
8. LOW. `design/views/differential-subscriptions.md:918` still says `Error::Retired`.
Not audited by the reviewer: the 82 test names that disappear and 75 that appear between the merge base and 2bb3d887f (the `query` removal commits shared with feat/m1-legacy-removal). Audit them one by one before the PR leaves draft.
