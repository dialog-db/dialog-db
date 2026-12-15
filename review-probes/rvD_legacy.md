# Track "legacy spellings": drive every non-agreed spelling in dialog-notation to zero

Read `/Users/gozala/.bb/thread-storage/thr_c4retia4dz/common-rules.md` and the repo's `.claude/rules/*.md` first.

The maintainer (2026-12-13): "No why are we resurrecting everything that we decided to move away from". The integration branch carries NO legacy forms. A removed spelling gets no special "retired" refusal: it fails as any unknown or malformed form does. Milestone 1 is not done until this inventory is at zero.

## How the code is wired (inventory read at cbd2390a5)
- Two pipelines, one driver. `Analyzer` holds the older `Expander` (`analyze.rs:85`), which loads `src/prelude.clj` (`expand.rs:1961`). `Expander::check` (`expand.rs:1994`) first runs each form through the AGREED phases (`phase::document::read`, `phase/document.rs:461`; "agreed" decided at `phase/document.rs:155`). Everything else FALLS THROUGH to the older walker (`expand.rs:2105-2156`). Every legacy form is accepted that way.
- The agreed `select` is lowered by `phase/ask.rs` into the older domain-read spelling and runs through `src/prelude.clj:23-26` `(select ?head)` → `(rule (report ?head) …)` → the report compiler in `compile.rs`.
- Labels are the INTERNAL representation too: the reader turns a one-record call into a labelled call (`form.rs:728-768`); `primitive.rs`, `compile.rs`, `syntax.rs` `Parameters.terms` are labels and wrappers. So `label:` is refused at the SURFACE; the internal form stays or is reworked.
- Older helpers the agreed phases still use (keep): `compile::rule_of`, `expand::closure::closed_definition`, `expand::optional_fields`/`optional_only`, `expand::is_shaped/SHAPES/DEEPEST/GROWTH/SPARE`, `pattern::REST`, `primitive::{Keyed,TYPES,CHANNEL,…}`.

## Legacy forms (L#), the agreed replacement, where accepted
L1 older concept head `(concept (cell ?c source: ?s) …)`, record-call `(todo {:of ?t …})`, reads `(name ?x label: …)` → `(concept (?c :cell {:source ?s}) (?c :xyz.cell/source ?s))`. `src/prelude.clj:33-42`, `expand.rs:2620` install, `check_concept` 2912, `form.rs:728`. ~270 heads/27 files, ~935 reads/37 files (notation.rs, canonical.rs, view.rs, fixtures table.clj, notebook.clj, keyed.rs, apply.rs). `declare.rs` and `definition.rs` serve only this. Writing THROUGH an older concept `(assert (todo ?t title: "x"))` / `(retract (todo todo:1))` goes with it: write the facts or a record claim.
L2 older command `(concept (todo/add title: ?t) (xyz.todo.add/title of: _ is: ?t in: :channel …))` → `(command (:todo/add {:title text}) :app.todo/add)`. `src/prelude.clj:48-57`, `expand.rs:2847`. 55 uses/7 files. The "no rule reads this command" warning (`prelude.clj:61-64`) must be kept for agreed commands (move it).
L3 older send `(todo/add title: "Buy milk")` → `(:todo/add! {:title "Buy milk"})`. `expand.rs:3489`. 252 hits/15 files.
L4 labelled attribute lines `(xyz.cell/source of: ?c is: ?s as: :text cardinality: :one)`, `in:`, `optional: true`, `is: (max ?s)`, `by: :position` → `(?c :xyz.cell/source ?s)` with the type and star from the claim, `:in ?l`, `(option ?x)`, `(max ?s)`, a `{position entity}` collection claim. `expand.rs:653/999/1065`. 562 calls/34 files.
L5 domain read `(xyz.todo ?t title: ?x state: ?s)` → facts. `syntax.rs:1055`. Internal form of select: refuse at the surface only.
L6 positional/labelled select `(select (cell/form ?c at: ?n))` → `(select (?c :cell/form {:at ?n}))`. `src/prelude.clj:23-26`. 326 uses/24 files. The same prelude rule carries the agreed select: needs the re-point (step 6).
L7 older rule about syntax `(rule (syntax T) (expand P) …)`, `(rule (warning …) (expand …))` → `(deduce {:when #{(expand P) …} :assert #{(syntax T)} :name :w})`. `expand.rs:2620-2900`; all of `src/prelude.clj`. 31 uses/6 files.
L8 older `rule` with a name or wrapper head: `(rule (list/count-open ?l (count ?t)) …)`, `(rule (assert (xyz.todo/state of: ?t is: :done)) …)`, `(rule (retract …))`, `(rule (report …))`, `(rule (all …))` → `concept`/`deduce` with a fact head; `assert`/`retract`/`assert*`/`retract*`/`induce {…}`. `expand.rs:3752/3645/3579/848/2237`; `syntax.rs:92-140` DERIVED naming. ~204 hits/22 files.
L9 `rule` with a FACT head in the agreed prelude ("the older word") `(rule (?t :todo/card {…}) …)`, `(rule (assert FACT) …)` → `(deduce (?t :todo/card {…}) …)` or `concept`; `(assert FACT …)`. `phase/prelude.clj:261-283`. 85 uses/11 files (election.rs 28, accepted.rs 13, shaped.rs 9, determined.rs 9, conformance.rs 9, lists.rs 5).
L10 claim head `(claim (entity :grocery/done boolean) …)` → `(claim (:grocery/done boolean) …)`. `phase/claim.rs:559-575`. 14 uses/4 files.
L11 labelled/prefix formulas `(== ?a is: ?b)`, `(== ?a ?b)`, `(= ?a ?b)`, `(< ?q : ?p)`, `(+ ?a : ?b is: ?c)`, `(text/concat … is: ?x)` → infix `(?a = ?b)`, `(?q < ?p)`, `({:of ?x :with 1} math/sum ?s)`. `expand/closure.rs:20`, `syntax.rs:1067`. ~170 uses/7 files.
L12 `(dialog/position ?b after: ?lo before: ?hi is: ?at)` → `({:member ?t :after ?lo :before ?hi} dialog/position ?at)`. `expand.rs:3511`. 8 uses.
L13 `(id ?t list: ?l text: ?x)` → `({:list ?l :text ?x} entity/from ?t)`. `expand.rs:3685`. 7 uses.
L14 top-level older write with premises running once (`once: true`) → agreed `(assert FACT premises…)` (an installed `induce`). `expand.rs:3773-3812`, `ONCE` 105. Part of ~547 older `(assert (…))` hits/30 files, 66 `(retract (…))`.
L15 `(retract rule:…)` (provisional, `expand.rs:2559`). No agreed spelling. KEEP until the maintainer agrees one (question raised).
L16 supplied formulas with labels `(syntax/read text: ?s at: ?n …)`. No agreed spelling designed. KEEP until agreed (question raised); recommended `({:text ?s} syntax/read {:at ?n :tree ?t …})`.
L17 declared undotted names / derived attributes (`syntax.rs:488/577/586`, `expand.rs:2744-2857`, `syntax::FORMS` older-only words `rule report once this when collect count-distinct sum avg`). Goes with L1/L2/L8.
L18 bespoke refusals of already-removed forms: `(view ?x template)` → `Error::Retired`, `assert!`/`retract!` (`FORMER_WORDS` `expand.rs:472`), `top` (585), `(when …)` (3788), `(collect ?x)` (381), `(... ROW)` (`view/shape/spread.rs:124`). Delete: they fail as unknown forms. KEEP `Error::EventKey` (`:on/click`): it is a decided check on markup keys.

## Coordinator calls (recorded in NI "coordinator call, to confirm"; do not ask, build)
- B1: `rule` with a fact head is older: removed; spec examples (NI §5 row 509, DS:135) corrected to `deduce`/`concept`.
- B2: the claim head is `(claim (:rel type) :attr)`; NI §2 line 175's `(claim (entity …))` corrected.
- B4: `(list ?s by: ?k)` in NI row 429 is a spec leftover; mark it not agreed.
- B6: equality and comparisons are infix only.
- L14: "write once from the current state" with premises is not kept; a top-level `(assert FACT)` without premises still writes once.
- A5: a select's answers are PRINTED in the agreed spelling (what an author could write back as a fact or record read), not the older domain-and-label spelling `(app.todo t:1 status: "later")`. Decide the exact printed form from NI and state it in NI; ~800 expected strings change mechanically. Do this LAST among the src steps, in its own commit.
- A1 (hand-written primitive `claim/one` facts): left as is; open with the maintainer.

## Order
1 L10. 2 L12, L13. 3 L11. 4 L9. 5 L18. 6 re-point the agreed `select` to lower directly (not through `src/prelude.clj` and the older report rule; ~300-500 lines in `phase/ask.rs`, `compile.rs`). 7 L6. 8 the core: L1-L5, L7, L8, L14, L17: delete `src/prelude.clj`; the older dispatch in `expand.rs` (~2,500-3,000 lines); `Signature` and declarable names in `syntax.rs`; `definition.rs` unless re-pointed at the agreed spelling (see track-concept.md C21 G2); `declare.rs` replaced by an agreed `Declaration`. 9 A5 printing.
TEST PORTING can run ahead of the src removal, since the agreed forms already work: port every test and fixture off L1-L14 to the agreed spelling, assertions kept, green against the current src. Fixtures wholly legacy: core.clj, todo.clj, done.clj, core-form.clj, core-form-keys.clj, notebook.clj, table.clj (notebook-views.clj / table-views.clj are their agreed counterparts: if a legacy fixture's tests are fully covered by the counterpart's tests, show that test by test before deleting; otherwise port).

## L19 (maintainer, 2026-12-13): a BARE FACT at top level is not a form
"We don't support that form. To just assert it needs `(assert (todo:1 :todo/title "milk"))`." The agreed prelude has a rule that turns a bare top-level fact into an assert (`phase/prelude.clj`, the rule named `:fact`: `(expand ?fact) (:fact ?fact)` → `(assert ?fact)`). Remove that rule; a bare fact at top level then fails as any form that is no known form does (make sure it FAILS at check and is not silently ignored; test it, nothing written). Port every test/fixture that writes a bare top-level fact to `(assert FACT)`, assertions kept. Porting workers: do this in the files you own as you go (writing `(assert …)` is green today). The src removal belongs to the src-removal steps (do it with step 1).

## FINDINGS from porting notation.rs (PORT-A, branch `feat/m1-port-a` at bf252188c): the AGREED pipeline lacks what the older one did. A worker fixes these in src; each fix ports the named test (still written in the legacy spelling in notation.rs) to the agreed spelling.
F1 `it_reads_the_entity_of_the_command_that_fired`: (a) the invocation entity of a send is not what `({…} entity/from ?t)` over its payload derives, so a rule cannot name it (old: `(:id xyz.todo.add …)`): give the agreed way to read/derive the invocation entity (the prelude's `:send` rule derives it from `{:relation … :payload …}`: test that exact derivation reads it, and document it in NI); (b) a send written with a subject, `(todo:9 :todo/add! {…})`, is ACCEPTED and fires with entity `todo:9`; the older pipeline refused (`Error::Unknown`). A send has no subject: refuse at check with a specific variant.
F2/F3 `it_counts_with_a_command_a_rule_reads`, `it_says_where_a_warning_and_a_refusal_are`: the warning "no rule reads this command" (older `src/prelude.clj:61-64`) does not exist for agreed commands. Move it (same warning, span on the command), tests ported.
F4 `it_pins_what_dialog_db_refuses_of_an_attribute_today`: `(claim (:t/name text) :Xyz.t/name)` is refused with the notation's generic text instead of the engine's reason ("domain must start with a lowercase letter"). Keep ONE source of truth: the notation's check asks dialog's own relation validation and reports its reason; test each case the old test pinned.
F5/F6 `it_refuses_the_writes_into_dialog_that_dialog_db_refuses`, `it_refuses_a_rule_that_writes_into_dialog_and_reads_from_it`: a claim over a reserved attribute (`:dialog.meta/x`, `dialog.anything/v`, `dialog.rulex/y`, `dialog.branch/other`) is accepted at check and then FAILS AT COMMIT ("Reserved attribute"), and a claim and write on `dialog.rule/x` commits with NO error at all. Both break "what is accepted runs" / the reserved namespace. Refuse at check, specific variant, exactly the set the engine refuses (ask the engine's own predicate; do not copy a list), a rule head writing there included; and find why `dialog.rule/x` is let through by the engine (if the engine's reserved check has a hole, that is a dialog-repository/dialog-query fix with a peer test: a peer writing `dialog.rule/x` must not break rule loading, cf. m1-brief M1 `ReservedRelation` from a synced rule).
F7 `it_refuses_a_case_the_listing_does_not_list`: a value outside an enumeration that got stored through a variable (`(:k/pass! {:subject x:1 :to :huge})` with `:to entity`... into `(claim (:k/lvl [:low :mid :high]) …)`) cannot be retracted: `(retract (x:1 :k/lvl :huge))` is refused "`:huge` is no [:low :mid :high]". Data never breaks a working system: a retract of a stored value is allowed whatever the claim's type says (the old pipeline allowed it); AND the write through the variable should have been refused or set aside at the point the off-type value was written: say which the spec implies and do it. Message check: backticks around the value as the test expects.
A2 note: `it_elects_a_claim_by_the_elector_in_a_concepts_head` ranks `min`/`max` by the ORDER OF A LISTED TYPE `[:suspended :active …]`; agreed `(min ?s)` ranks by scalar order. PORT-A marked it legacy-only, but ranking by a listed order is NI's A2 (specified, not built, `Error::Unbuilt`). It is not legacy: when A2 is built it is ported; until then it stays, re-marked `// waits for A2 (ranked order)`.
REVIEW NOTE: PORT-A left 43 tests marked legacy-only. Before any is deleted with the older pipeline, an independent reviewer classifies each (really legacy-only vs an agreed capability under an old name).

## PORT-B result (branch `feat/m1-port-b` at 37d1cafc0) and what follows
Ported/marked: relations, round_trip, phases, star, election, accepted, shaped, determined, conformance, lists, handlers, check_state, positional, view_shapes, written, model, core_form, lines, apply, engine_rules, view. NOT done: the fixtures (item c), because notation.rs and others load them.
F8 (finding, apply.rs, test kept in legacy spelling with a `Finding (PORT-B)` comment): `(assert (x:1 :n/v 1)) (retract (x:1 :n/v 1)) (assert (x:1 :n/v 1))` in ONE document with `(claim (:n/v integer) :xyz.n/v)` leaves nothing: `(select (x:1 :n/v ?v))` answers `[]`, where the legacy spelling answers the value. Forms of a document apply in the order written: the last assert must hold. Find the cause (premise-less assert/retract expanded to installed `induce`s that fire in one batch? writes deduped across a document?) and fix; test also retract-then-assert, assert-retract, and the same across two documents.
F9 = the A2 note again (lines.rs `it_elects_a_derived_attributes_cases_by_their_listing`: `(max ?s)` over `[:open :done]` answers by scalar order): waits for A2; re-mark `// waits for A2 (ranked order)`.

## FIXTURES job (next worker, in worktree m1-port-b after merging `origin/feat/m1-port-a`)
Port `fixtures/core.clj`, `todo.clj`, `done.clj`, `notebook.clj`, `table.clj` wholly to the agreed spelling (claims, commands, concepts with fact heads, `assert`/`retract`/`deduce`, sends `(:x! {…})`, infix formulas, `(assert FACT)` for data), and every test that loads them: in notation.rs (`it_runs_the_notebooks_commands`, `it_runs_the_notebook_alike_with_what_the_premises_say_left_out`, `it_gives_what_a_document_declares_as_data`, the table test), view.rs, positions.rs, premised.rs, rule_identities.rs (identities change: list old → new per fixture), `src/syntax.rs:1857` / `src/parse.rs:112` parse-print tests. Assertions kept; printed answers updated where only the relation naming changed, listed. `core-form.clj` / `core-form-keys.clj` with core_form.rs: restate as rules about syntax in the AGREED form `(deduce {:when #{(expand …)} :assert #{(syntax …)} :name …})` expanding onto agreed heads; what the agreed prelude already owns (`assert*`, `retract*`, `deduce*`, `induce {…}`) is tested against the prelude, not re-defined. A fixture port that FAILS in the agreed spelling is a finding (document, error), the legacy file then stays beside the ported one until fixed. No src changes.

## Maintainer rulings, 2026-12-13 (on the notation overview)
- L16 supplied formulas: move to the infix form, `({:text ?s} syntax/read {:at ?n :tree ?t …})` (same for `syntax/expand`, `syntax/analyze`). The labelled spelling is legacy. Port supplied.rs and uses.
- Primitive facts written by hand, `(_ claim/one {:the … :of … :is …})`, `claim/many`, `claim/max`, `claim/min`: ALLOWED ("I think of them as resolvers and yes we should allow them"). They are part of the notation; NI's open question A1/B5 is closed; call them resolvers in NI.
- `(all form…)`: NOT agreed ("I never agreed to it in fact rejected it yet somehow it's still there"). It goes. Coordinator's proposed replacement (to confirm): a rule about syntax concludes SEVERAL `(syntax T)` members in its `:assert` set, one per form, in the order written: `:assert #{(syntax (claim …)) (syntax (deduce {…}))}`. No new form. The agreed prelude's uses of `(all …)` (`concept` → claim + deduce; max-field/min-field → `deduce*` + `concept`) are restated so. `(all …)` then fails as an unknown form.
- L15 retracting a stored rule: being designed with the maintainer (rules held by name). Leave `(retract rule:…)` as is until decided.
- L19 bare top-level fact: not a form (above).
- CONFIRMED by the maintainer (2026-12-13): `(all …)` is replaced by a rule about syntax concluding several `(syntax T)` members in its `:assert` set, one form each, in written order. Record it in NI as "maintainer, 2026-12-13", not "to confirm".

## FIXTURES result (branch `feat/m1-port-b` at 699fdd038)
Ported to the agreed spelling: todo.clj, done.clj, table.clj, core.clj, notebook.clj and their tests (legacy copies `legacy-todo.clj`, `legacy-done.clj` kept for two legacy-only tests). NOT ported: core-form.clj, core-form-keys.clj (they need a rule about syntax concluding two forms: the `(all …)` replacement, being built on `feat/m1-port-a`; port them once it lands).
F10 (finding): the PRINTER does not print the agreed spelling as written: `(command (:todo/add! {:list entity :text text}) :xyz.todo/add)` prints `(command (:todo/add! list: entity text: text)   :xyz.todo/add)` (labels, the reader's internal one-record-call form leaking, `form.rs:728`), and two sends on lines of their own are joined with the blank line moved. Test: `src/parse.rs` `it_prints_the_prelude_and_the_to_do_documents_as_they_were_written` (now loading the legacy files, with a Finding comment). Fix: the printer prints every agreed form as an author writes it (records as `{…}`, never `label:`), round-tripping text → forms → text for the ported `todo.clj`/`done.clj` and every agreed fixture; then that test loads the ported fixtures. This is the same work as call A5 (answers printed in the agreed spelling): do them together.
Note for review: in notebook.clj the derived relations `:block/at*`, `:block/inserted-at*`, `:block/next*` were STARRED because the check refuses them unstarred ("?k can take several for one subject") and `(min ?k)` in a `deduce` head is "not supported yet … a deduction folds by `count`". Electors in a `deduce` head are owed by C22 (electors valid in any head); when that lands, restate these unstarred with `(min ?k)`.

## REVIEW of feat/m1-port-a at da2f86300: fixes (job FINDINGS-2)

Suites green (2561 + 1658 passed), but four claims do not hold. Fix all.
Each with a test using the review's input, asserting the variant with
`matches!` and nothing written. Paths under `rust/dialog-notation/`
unless given in full.

High:
R1. `Forged` bypass by a second claim over a command's attribute:
   `(claim (:todo/fake {:text text}) {:the :xyz.todo/add :cardinality :one
   :in :channel})` then `(assert (todo:9 :todo/fake {:text "forged"}))`
   fires the handler under `todo:9`; also from a rule head. `unforged`
   (`src/phase/compile.rs:274-292`) looks only at `Selector::Many`.
   Required: refused (`Forged`, or a second claim over a command's
   attribute is refused at the claim) for every cardinality.
R2. `Forged` bypass by a `deduce` concluding a command:
   `(deduce (?t :todo/add! {:list ?l :text "d"}) (?t :todo/list ?l))` is
   accepted and holds as long as its premise. Required: refused at check;
   a deduction does not conclude a command.
R3. A rule concluding several `(syntax …)` silently drops a member that is
   no core form (`(syntax (assert ?a)) (syntax (frobnicate ?a))` applies
   the assert and drops the other; same for `(syntax 42)`, `(syntax
   (select …))`). Required: refused exactly as the single-conclusion case;
   no message shows `dialog.n.several`.

Medium:
R4. `(all …)` must fail as `(frobnicate …)` does in every position, same
   variant, path and span: today `(select (all A B))`, `(select A (all
   B))`, `(rule (all …) …)` give the old "several heads"/"not a premise"
   refusals, and `(assert (all A B))` differs in path and span. The
   equality elsewhere comes from two special cases in the older dispatcher
   (`src/expand.rs:4073`, `:4105`): remove the special cases so `all` is
   simply unknown. The test compares variant, text, path and span in every
   position the review lists.
R5. F7 closed over equalities and formulas, and for `deduce`:
   `(assert (?t :k/lvl ?l) (?t :k/raw ?r) (?l = ?r))`, the `entity/from`
   output written into a listing, and `(deduce (?t :k/d ?l) (?t :k/raw
   ?l))` into a listed claim are accepted and store `:huge`. Required:
   `Unlisted` (or the type mismatch variant where the formula's output
   type is known not to be the listing). Replace the NI row that says such
   a variable "is not judged". Fix the "no text is a entity" message.
R6. `dialog_owned` (`src/phase/compile.rs:239`) skips `Kind::Deduce`: a
   deduction into `dialog.rule/invalid*` or `dialog.meta/x` forges the
   reports every reader sees. Required: `DialogOwned` for a deduce head.
   As a peer: a synced rule deducing into a reserved relation is set aside
   and reported, and readers of `dialog.rule/invalid` do not see its rows.
R7. `Branch::upgrade_rules`
   (`rust/dialog-repository/src/repository/branch/upgrade.rs:717`)
   retracts every fact under `dialog.rule/` of a stale rule entity through
   an application-scope transaction, and the narrowed gate
   (`rust/dialog-corpus/src/tree.rs:1865`) refuses retractions too. v0.5.0
   let applications write any `dialog.rule/*`, and a peer can. Required: a
   peer test (both providers) with a non-storage `dialog.rule/x` on a rule
   entity being upgraded: the upgrade succeeds. Fix by running the
   upgrade's retraction past the gate as machinery, and decide (worker
   call, recorded) whether an application may retract a non-storage
   `dialog.rule/*` fact it or a peer stored earlier; a replica must not be
   left holding data nothing can remove. Add to the CHANGELOG
   compatibility bullet that v0.5.0 admitted the whole prefix.
R8. An application can disable an installed rule with no report:
   `(retract (rule:<id> :rule/on* on:xyz.t/n))` is accepted, the rule
   stops firing, `dialog.rule/invalid` shows nothing. Investigate why an
   application may write the six storage attributes at all (who writes a
   rule's storage, in which scope). Required at least: a rule whose index
   rows disagree with its source is reported (`dialog.rule/invalid` with a
   reason), or the index is rebuilt from the source; say which and why.
   If the notation can write rule storage as machinery so applications
   are refused all of `dialog.rule/`, report the size instead of building
   it blind.
R9. F4 breadth: `(claim (:t/name text) :xyz..t/name)` accepted then fails
   with an older-pipeline message; `:xyz.t/9name`, `:xyz.t/name/more` get
   "read as an entity" text; inferred concept names (`:todo/Card`,
   `:Todo/card`), a collection domain, and a command's attribute get other
   variants or no span. Required: `InvalidRelation` with the engine's
   reason and a span for every way a relation's stored name is produced.
   Restore the read-side and write-side cases
   `it_pins_what_dialog_db_refuses_of_an_attribute_today` lost.
R10. The warning "no rule reads this command" must not fire falsely: a
   fresh analyzer over a branch that already holds the reading rule; a
   command read only by a view's handler path or served by a host
   provider; and it must stop counting a retracted rule. If it cannot be
   made exact, make it silent in the cases it cannot know.

Low:
R11. Wording: a rule concluding 32+ forms says `Endless`; 200 core forms
   says "1056 parts": say the real limit. `Forged` and `Unlisted` print
   primitive forms the author did not write: print the written form.
R12. Tests: `it_refuses_the_writes_into_dialog_that_dialog_db_refuses`
   uses `format!("{error:?}").contains(...)`: use `matches!` and assert
   nothing written; `buffered.rs` asserts nothing-written; a test writes a
   `do` with both a write and a deduction (`:do/both`,
   `:do/both-retracting` in the core-form fixtures are never exercised).
R13. `election.rs` `a_read_does_not_bind_its_own_layer`: restore the
   expectation `layer`; the code fix is 240c1c231 on
   `origin/feat/m1-legacy-removal` (merge that branch, do not re-implement).
R14. CHANGELOG entry for F8 (90a316421); the stricter check in a session
   layer (`DialogOwned` for `{:in :session}` though the engine admits it)
   made exact or recorded.

Coordinator note, not work: two identical sends in one document are one
send (one fact asserted twice in one round), two documents are two. That
matches the maintainer's "omitted entity derived from relation name +
value". Record it in NI as the rule, coordinator call, to confirm.

Then F10 (the printer prints agreed spelling).

### R8 amended by the maintainer (2026-12-14)

"Layers should be written under dialog. prefixed domain which should be
rejected even at compile time by everything hence rules should not be able
to move pointers." The rule is general: nothing an application or a rule
writes may name a `dialog.` relation. So R8 is decided, not an
investigation: the notation writes a rule's storage (the six
`dialog.rule/` attributes) as machinery, and an application is refused all
of `dialog.rule/` and the rest of `dialog.`, assertion and retraction, at
check and at the commit gate. The engine-side audit of `is_reserved`'s
exemptions is the layer worker's (m1-brief.md R-H1); you own the
notation's check (`dialog_owned`) and how the notation writes rule storage.
Coordinate through the shared predicate: do not fork it. R7 still holds
(an upgrade must be able to remove what an older release or a peer stored).

## STATE 2026-12-14 (FINDINGS-2 worker)

Branch `feat/m1-port-a`, worktree `.claude/worktrees/m1-port-a`, head b0a300b58 (pushed). Tree clean.

Done and pushed:
- R1, R2, R3: 08ea73de8. `resolve.rs` `commanded()` refuses a command attribute written through any claim (`Error::Forged`) or concluded by a deduce (new `Error::Concluded`); `expand.rs` `expanded_all` refuses a member of several forms that is no core form. Tests: notation.rs `it_refuses_a_command_written_through_another_claim_or_concluded`, phases.rs `a_rule_concluding_several_forms_refuses_one_that_is_no_core_form`. Changed: `it_asserts_and_retracts_on_a_command_a_rule_deduces` (deduce of `:todo/moved!` now `Concluded`, scenario ported to `:todo/moving*`).
- R4, R5, R6, R7 (+ R14 notes): b0a300b58.
  - R4: the prelude's `all` is renamed to `dialog.n.all` at load (`expand::ALL`); a written `(all …)` is `Error::Unknown` everywhere. Test phases.rs `all_is_refused_as_a_name_nothing_defines_is_in_every_position`. Changed expectations (Refused -> Unknown): analyze.rs `it_says_every_refusal…`, expand.rs `it_refuses_a_second_head_however_it_is_written`, `it_refuses_an_expansion_that_never_ends` (the all-echo case), `it_peels_keyword_pairs_one_a_step` (input rewritten without all), phases.rs `it_refuses_an_unless_that_expands_to_nothing`, notation.rs `it_refuses_to_assert_and_retract_from_one_rule`; compile.rs/primitive.rs several-head tests now use `ALL`.
  - R5: `resolve.rs` `unlisted()` closes over equalities and formula outputs and applies to deduce. Test notation.rs `it_refuses_an_unlisted_case_through_an_equality_a_formula_or_a_deduction`.
  - R6: `dialog_owned` checks deduce heads in every layer (exempting deduce into `dialog.n.`); repository `RuleError::Reserved` sets aside a peer's rule concluding a reserved attribute (`rules/error.rs` `reserved_conclusion`, exempts `dialog.n.`). Tests: notation.rs `it_refuses_a_rule_that_writes_into_dialog_and_reads_from_it` (deduce cases added), rule_type_name_tests.rs `it_sets_aside_a_peers_rule_concluding_a_reserved_attribute_on_{volatile,filesystem}_branch`. NOTE for the layer worker: the `dialog.n.` exemption is an addition beside `is_reserved`, not a fork of it; review it.
  - R7: `upgrade.rs` withdraws reserved `dialog.rule/` facts in a second commit under machinery scope (not atomic with the upgrade; recorded in NI as worker call); `withdraw.rs` skips reserved facts. Tests: `it_upgrades_a_rule_beside_a_peers_dialog_rule_x_on_{volatile,filesystem}_branch`.
  - R14: NI and CHANGELOG updated (session-layer DialogOwned as worker call; F8 bullet).
- Suites at b0a300b58: notation all green (one failure fixed after the run, rerun alone green), html+corpus+query 1562 passed 0 failed, repository (helpers,integration-tests) 1684 passed 0 failed, fmt and clippy clean.

Not started (in this order next): R13 (merge `origin/feat/m1-legacy-removal` at 72dc45d94, restore `layer` in election.rs `a_read_does_not_bind_its_own_layer`), R12 (notation.rs ~4664 assert `CommitError::Fact(ReservedRelation)` + revision unchanged; buffered.rs nothing-written; core_form test for `:do/both`, `:do/both-retracting` in both shapes), R8 (build: machinery lane for rule storage in `dialog_corpus::Changes` used by the rule `Statement` impls in dialog-query `rule/statement.rs`, fed to `Mint.machinery`; induction must still see staged rule facts (`induce.rs` ~825, `batch.rs` `machinery(&changes)`); then drop RULE_STORAGE from `is_reserved` with the layer worker; estimate 400-800 lines), R9, R10, R11, F10. Also: record in NI that two identical sends in one document are one send (coordinator call, to confirm).

### STATE update 2026-12-14 (FINDINGS-2 worker, stopped on the maintainer's request)

Head is still b0a300b58 (pushed), tree clean. R13 was in progress and is NOT committed: the merge of `origin/feat/m1-legacy-removal` (now at 8bf75dd29, not 72dc45d94) resolved and built (`cargo build -p dialog-notation -p dialog-repository --all-features --tests` clean), but the full suite run was killed at the 30-minute limit with the machine shared, so it was never seen green. Saved in `wip/`:
- `r13-merge-legacy-removal-8bf75dd29-full.patch`: `git diff HEAD` of the resolved merge (apply on b0a300b58; better: redo `git merge 8bf75dd29` and take the resolutions from `r13-resolved/`).
- `r13-resolved/`: the six resolved files. How each was resolved: expand.rs keeps port-a's `unread_sends` and drops `superseded_queries` and the `self.queries` read-where-rows-are check (query is removed on legacy-removal), keeping `Some(ALL)`; claim.rs keeps `kept_under` and legacy-removal's `answer_fold`/`answer_set`/`sets`/`folded`; syntax.rs `FORMS: [&str; 31]` (neither `all` nor `query`); rules/error.rs keeps both `RuleError::Reserved` and `RuleError::Needs` (variant, code, Display); CHANGELOG and NI keep both sides' entries (port-a's first).
- `r13-election-layer.patch` (includes legacy-removal's changes to election.rs): the R13 change itself is that the third case of `a_read_does_not_bind_its_own_layer`, `(?t :todo/route ?r :in ?layer) (?r = ?layer) …`, expects `"layer"` again (it was `"r"` with a comment, now removed). Changed expectation: before `r`, after `layer`, why: 240c1c231 names the layer as written.
Also note `git merge origin/feat/...` fails with "Needed a single revision" here; use `refs/remotes/origin/feat/m1-legacy-removal`.
Next after R13: R12, R8, R9, R10, R11, F10, as listed above (none started).
