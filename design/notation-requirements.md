# Notation: goals, requirements and milestones

What the notation effort is for, what must be true of the system when it
is done, and how each milestone is checked and shown. It exists so that
nobody (the maintainer, a coordinator after its context is compacted, a
new worker) re-derives or re-argues a decision. The spec it serves is
[`notation-integration.md`](notation-integration.md) (NI); where NI and
this file differ on what is required, this file is the record of the
decision and NI is to be fixed.

**Where decisions live.** This file is the index of every decision the
maintainer has made on the notation, layers, commands and effects,
cardinality, numbers and views. Each one is an R entry here, with his
words quoted, the date, the file and line or branch they were found in,
and a "State:" line. Where he revised a decision, the entry gives the
latest and keeps the earlier one, quoted, marked superseded. Journals,
handoff notes and topic files (`design/updates/` on `design/updates`,
`design/notation-handoff/`, `design/*/journal.md`) keep the discussion;
they are not where a decision is looked up. Anyone who records a
decision of his anywhere adds or amends its entry here in the same
push. A reading an agent takes on his behalf goes under "Taken by
agents, to confirm" (in "Open decisions"), never as an R entry.
Consolidated 2026-12-19 from those sources; line numbers are of the
file on the branch named, as read that day.

Written 2026-12-13 from the maintainer's own messages: the older
coordinating session (`human.md`, cited by line), and this session
(cited by the message's UTC time; times from 2026-12-13T08:00Z to
2026-12-14T08:00Z fall on 2026-12-13 in Pacific time). Where his
messages disagree, the later one is taken. A requirement whose words
were not found says so. "State" was checked against the branches on
2026-12-13 by reading code and finding tests by name; no test was run
for this file, so "built" means "the code and a test exist", not "it
passes".

Branches named below (heads on `origin` when this was written):
`feat/layered-todo-m1` at `a95944c17` (PR #1025, draft, base
`feat/notation-integration`), and the worker branches not yet merged
into it: `feat/m1-legacy-removal` `2bb3d887f` (plus an unpushed local
commit `91b4a2652`), `feat/m1-view` `bc63e60cd`, `feat/m1-port-a`
`90a316421`, `feat/m1-port-b` `699fdd038`, `feat/m1-keyed-read`
`765c1965f`.

## Goals

1. **Retire the YAML notation in tonk.** The maintainer's brief of
   2026-11-19 (`human.md` line 25): "A proof-of-concept PR of tonk
   (tonk-labs/tonk#1338, pinned far behind) that uses this notation and
   its compiler, so the YAML notation can be retired. If it is not
   lightning fast it will not fly." And of the libraries, 2026-12-01
   (`human.md` line 2372): "We should also port all other library/*.yaml
   stuff and they all should work in new notation."
2. **A milestone he can run.** 2026-12-12T02:47Z: "Specifically I would
   like a green PR with first milestone so I can test it. Ideally it
   also uses our view system for all of the UI stuff not some JS talking
   to backend and then applying changes somehow".
3. **Applications are data.** Rules, concepts, views and rules about
   syntax are stored and synced, so a library or a peer can extend the
   notation without a change to Rust (requirements 33 to 36).
4. **Written goals that survive a context loss.** 2026-12-14T01:02Z:
   "We need clear goals so I don't have to relitigate things each time
   context is compacted. Also maybe lets define a milestone for this
   deliverable so it can be assessed against and demoed."

## Requirements

Each is one statement of what is true of the system, its source, and
its state.

### Principles

**R1.** Whatever a check accepts runs afterwards: an input the system
cannot carry is refused at the check, the compile or the commit with a
specific error, never accepted there and failed at select, subscribe or
sync.
Source: 2026-12-12T16:42Z, "Separate note, accepting something at
compile time and then breaking at runtime is not an acceptable design".
Written as `.claude/rules/design-principles.md`.
State: partly built. Many refusals are pinned in
`rust/dialog-notation/tests/accepted.rs`. Known breaches on
`feat/layered-todo-m1`: a deduction citing two unordered layers, read
`:in ?l`, is accepted and fails when it runs (`election.rs`
`a_deduction_citing_two_unordered_layers_read_in_a_bound_layer_fails_when_it_runs`,
NI §5); on `feat/m1-keyed-read`, a stack overflow on select for a
negation cycle installed in a certain order (coordinator's review V1,
not re-checked here).

**R2.** Data a replica did not write (a peer's, an older or newer
release's, another session's) never stops it opening, reading,
committing or syncing; what it cannot use is set aside and reported
where a query can see it.
Source: 2026-12-12T16:58Z, "Another being that data should not break
working system e.g peer writing something should not corrupt, e.g we
quarantine rules for this reason". Written as
`.claude/rules/design-principles.md`.
State: partly built. Rule quarantine and per-match set-aside exist on
`feat/layered-todo-m1` (`rust/dialog-repository/src/stack/derived_errors_tests.rs`,
`rule_layers_tests.rs` `peer_scenario`). Open on the same branch: a
value a view's premise cannot use is dropped silently (`live.rs`
`it_meets_no_evaluation_error_from_data_a_views_premises_cannot_use`,
NI §5).

**R68.** Queries, subscriptions and transactions return a report beside
their result: what ran, what did not, and why. 0.6 may set aside what
it cannot use without reporting it; reports come in 0.7, or in 0.8 as a
fast follow. This is where R2's "reported" lands.
Source: BB thread `thr_efgcrzvpyg`, 2026-12-04T07:14Z, "especially if we make
queries and transactions return reports (not just result) so they could
call out when they encounter something they do not support"; 07:30Z,
"I am willing to accept 0.6 that simply ignores without reporting,
however I no longer think we could leave it out of 0.7 because we'll
really suffer then. Well actually I suppose it could be 0.8 fast follow
that does just that."; 2026-12-05T23:19Z, "I feel like my request that
queries and evaluations carry reports is kind of on that track meaning
we want to say what ran what didn't and why not". Closes open decision
8 in direction (where: in the report).
State: not built. Milestone 1 reports set-aside rules and `left_out`
reads; a query returns no report.

**R77.** A wart is fixed at its cause, not papered over, and what is
built is the agreed model, in the order it would be used.
Source: BB thread `thr_efgcrzvpyg`, 2026-12-06T17:34Z, of a keyword used as a
dictionary key being stored: "Seems like wart and we should address it
not paper over it"; 17:40Z, "Objective is to implement what we agreed on
as o coherent model in order you'd use not pretending we built it to
while running something else"; earlier, 2026-12-05T18:23Z, "keep a
critical eye on what may not work out or has flaws or warts so we avoid
discovering them after they've built". Recorded in
`design/stored-definitions/journal.md` on `design/stored-definitions`
(line 846).

**R74.** Nothing in dialog depends on conduct or on a wasm runtime.
Source: `design/macros.md` (line 29), his list of 2026-11-10 recorded
"as Irakli said it": "Nothing in dialog may depend on conduct or on a
wasm runtime." (`design/macros/claims.md` line 90 marks it "decides".)
State: in force; not checked by a test.

### Compatibility and process

**R3.** Compatibility is owed only to what v0.5.0 stored or synced;
nothing landed after it is migrated, and a stored-format change a
feature needs is made without asking.
Source: 2026-12-12T03:36Z, "We don’t care about supporting anything
landed since 0.5 as nothing has shipped yet"; 2026-12-13T20:24Z, "What
we store is changing from 0.5 and that happens either way so doing it
now is the right call, I don't care about compatibility between what
landed after 0.5 and whatever we'll release next".
Restated 2026-12-17 (`design/updates/journal.md` on `design/updates`,
line 1031): "I don't care about anything between 0.5 and next one we'll
release"; and of a v0.5.0 replica failing a read that crosses a set this
release writes (line 1056): "Accept v0.5.0 break". A v0.5.x patch that
sets aside what it cannot read is wanted later, not now (line 1058, "if
we can release 5.1 or something that can ignore things it can't read
from 0.6 that would be better, but we can do it later"; #1072).
First said 2026-12-01 (`design/macros/journal.md` line 2190): "next
update will be 0.6 and it will need to migrate rules. Any other
compatibility can be left out."
Which release breaks: superseded 2026-12-05 (BB thread
`thr_efgcrzvpyg`, 18:16Z), "0.7 is a breaking change we're working on so lets
think of it as single breaking change from 0.6 to 0.7"; the latest is
2026-12-16, OQ5 (R54), "Either way 0.6 is breaking change so I want 0.6
to do what's best not compromise and require another breaking change".
The one breaking release is 0.6.
State: not checked (a policy; see the CHANGELOG's compatibility bullets).

**R4.** All notation, layer and view work lands on
`feat/notation-integration` (PR #1022) and reaches `main` in one merge.
Source: 2026-12-12T00:13Z, "My suggestion to it was to have separate
branch like `feat/notation-integration` that could target main and all
other stacked PRs and new ones could target `feat/notation-integration`
and land there. We can then merge the whole thing in one step once ready
to main."
State: in force. PR #1025 targets `feat/notation-integration`.

**R75.** New code has no `unsafe`; work lands in slices, each as it
passes review.
Source: relayed, not his words: the M1 supervisor to the port-A thread
(BB thread `thr_hku9z8bfy5`, 2026-12-15T06:05Z), "New rule from the
maintainer: no unsafe in new code (#1031 adds unsafe_code lints to every
crate). He also ruled: land in slices as each passes review." #1031
(`chore(rules): no unsafe in the code base`) was closed unmerged, and
`.claude/rules/` has no `no-unsafe.md`. His own words not found; to
confirm.

**R5.** The integration branch carries no legacy form: the older
pipeline and every older spelling are removed, and a removed form fails
as any unknown form does, with no special refusal.
Source: 2026-12-12T00:13Z, "lets not carry legacy no one needs";
2026-12-13T20:36Z, "No why are we resurrecting everything that we
decided to move away from"; 2026-12-13T15:23Z (of `query`), "No need for
special handling. It should naturally fail just like reference to any
other form that isn’t builtin an no macro is defined."
State: not built. On every branch listed above the older prelude
`rust/dialog-notation/src/prelude.clj` and the older walker in
`src/expand.rs` are present, and the agreed prelude
`src/phase/prelude.clj` still has the `fact` rule (a bare fact becomes
an assert) and the `rule` rule. The inventory of what remains, L1 to
L19, is the coordinator's `track-legacy-spellings.md`.

### The notation

**R6.** The spec states the complete agreed notation in one section,
and nothing outside it is accepted.
Source: 2026-12-13T20:50Z, "Give me overview of everything we have in
syntax so we can  spec it and clearly capture that any other form is out
and artifact of failed direction to be removed". The overview the
coordinator gave in reply (2026-12-13T20:51Z), with his corrections in
R7 to R12, is the content.
State: not built. NI on `feat/layered-todo-m1` has no such section, and
its line 5 still says the compiler accepts `(query …)`.

**R7.** The top-level forms are `claim`, `command`, `assert` and
`retract` (with or without premises), `assert*` and `retract*`,
`deduce` and `deduce*`, `concept`, `view/html`, `select`, the core rules
`(deduce {:when … :assert …})` and `(induce {…})`, rules about syntax
written as core rules, and hand-written primitive facts (resolvers); a
bare fact at top level is not a form.
Source: the coordinator's overview (2026-12-13T20:51Z), corrected by
him: bare fact, 2026-12-13T21:12Z, "We don’t support that form. To just
assert it needs (assert (todo:1 :todo…."; primitive facts, 2026-12-13T21:23Z,
"I think of them as resolvers and yes we should allow them".
State: partly built. The agreed forms run on `feat/layered-todo-m1`; the
bare-fact rule is still in `src/phase/prelude.clj` there and on every
worker branch (see R5).

**R8.** `query` is not a form: it fails as any undefined form does, and
`concept` is the one definition of a derived relation. A document may
define its own query macro under a namespace, `(app/query …)`; a bare
`query` is a core word (R40), so a document cannot define it.
Source: 2026-12-13T15:45Z, "So maybe just drop query and we simply allow
aggregators we have in concepts"; 2026-12-13T15:23Z, "It also should be
possible to define query macro". The namespace is his decision on macro
words (R40): 2026-12-16, OQ6, "Non core macros require namespace", and
2026-12-19, D2, "Unnamespaced macros are reserved for the dialog core,
user space defines namespaced ones". Until then
this entry's example was a bare `query` macro.
State: `(query …)` failing as an unknown form is built
(`tests/query_word.rs`
`a_query_form_fails_as_any_undefined_form_does`, on
`feat/layered-todo-m1` at `d9745cad`). The macro half contradicts the
decision: `a_document_may_define_a_macro_named_query` in the same file
defines and runs a bare `query` macro. It must follow: define
`app/query` instead, and a test that a document's bare `query` macro is
refused at the check.

**R9.** Electors, `(max ?x)` and `(min ?x)`, and aggregators,
`(count ?x)` and `(distinct ?x)`, are two groups, and each works in a
head field and as a read's term in a body, a select's included.
Source: 2026-12-13T21:17Z, "We should separate them into two groups
electors min/max and aggregators like distinct/count those are’t just
head related stuff either and can be used in body just as well";
2026-12-13T15:17Z (of `min` in a concept field), "It should be allowed".
State: partly built. Head fields on `feat/layered-todo-m1` (NI §3,
`election.rs`). In a body: local commit `91b4a2652` on
`feat/m1-legacy-removal`, not pushed (`within.rs`
`it_asks_dialog_db_to_fold_a_read_named_by_distinct`,
`it_points_a_keyed_read_collecting_its_value_at_the_named_read`).

**R10.** A rule about syntax that stands for several forms concludes
several `(syntax T)` members, one form each, in the order written;
`(all …)` is not a form.
Source: 2026-12-13T21:23Z, "What is this for I never agreed to it in fact
rejected it yet somehow it’s still there. Any better options?"; his
approval of the replacement, 2026-12-13T21:31Z ("👍").
State: not built. `(all` is in `src/phase/prelude.clj` on every branch
listed.

**R11.** There is no implicit winner within a definition: a head field
of a single-valued relation that the body leaves with several values is
refused at check, and the message names remedies that are accepted and
run.
Source: 2026-12-12T23:35Z, "No there should be no implicit winner pick,
compiler should say use either something like (max ?s) or (distinct ?s)
(or ?x) so you conform to singular relation."
State: built on `feat/layered-todo-m1` (`determined.rs`
`it_refuses_a_root_showing_a_formula_over_an_undetermined_input`;
`election.rs` `the_remedies_an_undetermined_head_names_are_accepted_and_run`).

**R12.** A concept is read with some fields given and others asked,
`(select (?todo :todo/item {:status :todo :title ?t}))`; a head term no
premise binds is not a parameter.
Source: 2026-12-13T15:52Z, "Note I expect to be able to parametrize
concept queries btw as on something like"; asker-supplied parameters
went with `query` (R8).
State: not checked (the coordinator's brief C10 names tests to find).

**R41. Number typing follows Roc (DECIDED, 2026-12-16).** A number's type comes from its use; uses that agree
are accepted; uses that contradict, different declared number types and sized types included, are refused at the
check with the conversion to use; a literal takes the type its use needs; conversion is explicit; nothing fails at
run time (no row where Roc crashes); `/` gives a float from any number type for now. Source: "if type does not
contradicts we use usage to infer if it contradicts we raise it at compile time asking user to use conversion", and
"Your roc's analysis was right which is what I tried to articulate". Full text: `design/updates/journal.md`,
2026-12-16, "DECIDED: number typing follows Roc". Do not reopen without the maintainer.

Principle behind R41 (the maintainer, 2026-12-16): "if operation does conversion that will be lossy we want user
to make that decision intentionally". Judge number typing by it. Milestone 1.2: `/` refuses an operand whose type does
not fit its float exactly (`natural`, `integer`), with #1064's conversions. Decided: a lossless widening
(`natural8` into `natural`, `float32` into `float`) needs no conversion ("Allow lossless widening"); its scope,
every lossless widening, across kinds where exact (`natural8/16/32`, `integer8/16/32` into `float`), was confirmed
2026-12-16, OQ4 (`design/updates/target-notation.md` on `design/target-notation`, Part 4): "Lossless widening is
ok"; milestone 1
refuses it, milestone 1.2 builds it.

R41's history and the decisions under it, in order. Sources:
`design/notation-handoff/2026-12-14-cloud/legacy-number-ruling.md` (LNR)
and `design/updates/journal.md` on `design/updates` (UJ).

- Superseded, 2026-12-14 (LNR line 20): "We share one number band but if
  two type annotations disagree that should be a compile error", read
  with 2026-12-14/15 (LNR, "Answered by the maintainer"): "Yeah wider
  type can't flow int narrower one so your A", which let a natural flow
  into a float. Replaced by R41's rule 2 (different declared number
  types contradict) and, for a natural or integer read from data into a
  float, by 2026-12-16 (LNR, "Answered by the maintainer (2026-12-16)"):
  "X", refused as `Mistyped`. Then amended by "Allow lossless widening"
  (above).
- In force, 2026-12-14/15 (LNR): a literal takes its type from where it
  flows, "Sure but if it's constant flowing into float it's probably
  fine, unless it's out of bound. We want to use general inference to
  decide types". Built (R41 rule 3).
- In force, 2026-12-15 (LNR, "Division"): `/` gives a float, "it
  probably should be inferred as float even if it's / 2 no ?". Built.
- In force for milestone 1, 2026-12-16 (LNR line 148): a formula is
  accepted only when its operands and result are one declared number
  type, "Approve narrowing". And division under `unless` with a bound
  divisor and an unbound result refused for milestone 1: "A sound fine".
- Conversions, revised three times on 2026-12-16 (LNR): "Keep these
  names" (`<type>/from`); superseded by "I think maybe we should just do
  float/approximate and float/try-from"; superseded by "Actually I can't
  think of a case where I'd want to drop so try-from seems like a
  footgun. Maybe we should just adopt /truncate /round in general", with
  infinity brought into the type's band ("I consider Infinity to not be
  part of any number besides number: itself"); narrowed to "do
  <type>/round for now and maybe file a issue to make math/round and
  math/truncate capable of doing it". Latest state: `<type>/round` was
  then taken out of milestone 1 by the supervisor (2026-12-16 handoff,
  21:05, "`<type>/round` is out of milestone 1 (issue filed)"); the
  conversions are `math/floor`, `math/round`, `math/truncate` and #1064.
  Ambiguous, to confirm: whether `<type>/round` is still wanted.
- In force, 2026-12-17 (UJ line 1025; LNR, "G5 decided"): a result
  outside its head's number type produces nothing, no wrap, no clip:
  "Sounds good and maybe we document it in docs and in the future add
  version pf sum that clips and once we have reports we report". His
  first idea, clipping, is superseded by it. Later: #1069.
- In force, 2026-12-17 (LNR, "reads follow the guide"): a typed read is
  the guide's lens (a fraction floored, out of range absent): "read
  follow https://dialog.foundation/guide/facts.html#numbers and they
  should".
- In force, 2026-12-17 (UJ lines 1037 to 1040): an undeclared value type
  is a type hole, not `any`: "So we don't really have any type we have
  type hole I think is actual frame and in notation you don't actually
  say `any` you just don't specify type", and "number in both cases
  would need to be read as f32 and it should not matter if we read from
  constant or from storage". Milestone 1.1 (#1071), "Actually if we can
  do it as M1.1 and finish the what's left here that would be best" (UJ
  line 1060).
- In force, 2026-12-18
  (`design/notation-handoff/2026-12-18-cloud/natural-integer-scope.md`,
  "Decided"; `takeover.md` line 143): number types are sets of numbers
  and reads match by exact value; natural and integer mix in
  arithmetic, a float with a whole number does not without a
  conversion. His own words are not quoted in either file: the
  supervisor recorded that he "adopted this rule" and then refined it.
  Recorded as his, to confirm the wording. Milestone 1.1 (#1078,
  #1079).
- 2026-12-18 (LNR line 274): two rules that pass the check and fail at
  select are fixed in milestone 1, "Fix before M1" (#1074).

State: as each bullet says; R41's own state is in milestones 1, 1.1 and
1.2 below.

**R69.** Decimals: precision and rounding are part of the type. The
check refuses a contradiction at compile time; a read filters out what
does not fit; constructing an attribute that contradicts fails; and
where the rounding cannot be known statically the author must say it.
Source: BB thread `thr_whr58j8rax` (PR #1050), 2026-12-15T18:21Z, with
the guide's numbers section, "perhaps precision (rounding) expressed as
type would be coherent with the rest"; 19:43Z, "Should we have decimal:
similar to how we have integer: is it even possible ?"; 21:47Z, "I think
type checker should ensure alignment and of there's contradiction reject
rule compilation. Reads could just filter out. Constructing attributes
that contradict should also fail."; 23:13Z, "I think it should be
possible to specify rounding so something like 1/3 could be expressed";
23:28Z, "We basically want compiler / type checker refuse inconsistency
and force to address of rounding when it can not be known staticly";
2026-12-16T00:04Z, "ok can you start implementing it ?"; 06:45Z, "I
expect a pr that brings decimals and passes all existing and new test
that pin behavior".
With R41's `/`: until decimals land, `/` gives a float. Whether `/` of
decimals requires the rounding to be said, and where decimals sit in
R41's number types, was open decision 25; R78 settles it. What the agent designed and he
did not state is under "Taken by agents, to confirm".
A read through a decimal type rounds down: a read of 4.369 through
`decimal:2` gives 4.36. Only two numbers are filtered: infinity, and a
number past the place limit (below). Source:
2026-12-19, his answer typed in the coordinator's session, "round down",
to the choice between rounding down and filtering the value out. That
answer supersedes "Reads could just filter out" (2026-12-15) and closes
open decision 24. PR #1050 already implements it.
State: PR #1050 (`feat/decimal-arithmetic` into `main`, design under
`design/decimal-arithmetic*` on that branch) is open, not merged. It is
the dialog-query API (`decimal:` types); the notation has no decimal
spelling.
Rounding down is floor, toward negative infinity, as the guide's numbers
section states for the whole-number lenses ("A fraction is always rounded
down, so `-4.3` is observed as `-5`"). So `decimal:2` reads -4.369 as
-4.37. `float:` is the exception: it reads the nearest float. Pinned on
#1050's branch by `a_decimal_read_rounds_a_negative_value_down`, ad4b3e4d.
A number with more than `MAX_DECIMAL_PLACES` (271,291) places after the
point is omitted from every decimal and integer read, not rounded: the
row is set aside, the same number on every peer, and belongs in the
set-aside report once that exists (issue #1159). The
commit refuses an app's own write of such a number with the same named
limit, through a branch or a snapshot, and a rule holding one as a
constant does not compile. A fact a rule derives is not checked: a rule
copying a peer's such number would otherwise be refused at every later
commit, since the peer's fact stays in the induction lag, so the copy
lands and reads omit it (agent's call, to confirm). Decimal formulas and
decimal folds leave such an operand out. R78(7)'s refusal of a
number too large for a key is a separate size limit. Source: 2026-12-20, his
call on #1050, relayed by the coordinator, which reversed the agent's
"read a decimal of any length by its leading digits". Pinned on #1050's
branch by `it_rounds_up_to_the_place_limit_and_refuses_past_it`,
`a_decimal_past_the_place_limit_decodes_and_reads_as_omitted`,
`it_refuses_a_commit_that_would_write_a_decimal_past_the_place_limit`
and `place_limit_tests`.
The guide gets `decimal:` rows in its type table, in PR #1050 itself:
"Decimals are in the pr that has not merged yet and we should add them to
the guide also" (2026-12-19).

**R78.** Arithmetic of whole numbers and decimals is exact on the one
number band, and a result's precision is known or said. Concretely:
1. Every number is stored once, exactly, at any precision (the guide's
   numbers section). `natural:`, `integer:`, `float:`, `decimal:N` and the
   sized types are lenses on it, not kinds of stored number.
2. Whole numbers and decimals are computed exactly. What is read through
   `float:` is computed in `f64`, rounded at each step, and the guide says
   so. (As amended 2026-12-29. It said that arithmetic is exact and never
   in `f64`, for floats too.)
3. The checker derives a result's precision from its inputs' lenses, as
   SQL's `DECIMAL(M,D)` rules do: a sum needs one digit more than its
   widest input, and a product needs its inputs' digits added. Where it
   cannot derive the precision, the formula must state it, with its
   rounding, or the check refuses the formula. That is the case when an
   input is read through `number:`, when a result feeds back into its own
   rule's input, and when a result cannot be exact (`/`, `sqrt`, `exp`). A
   destination lens that fixes the precision states it.
4. A plain `decimal:` accepts a result that cannot be exact, kept to 34
   significant digits and rounded down, as the whole-number lenses and
   `decimal:N` round.
5. `exp`, `sqrt`, `pow` and the like are correctly rounded decimal
   functions, so every replica derives the same value.
6. `float:` stays, as the view of a number as its nearest 64-bit float.
   The sized float lenses `float:32` and `float:64` are dropped. A claim
   typed with one is refused at the check, with a specific error naming
   `float:` or `decimal:N`. A peer's stored rule that uses one is set aside
   and reported (R2). Stored facts are unaffected, since the band is exact.
   Plain `float:` ties are made exact first, so nothing #1085 accepts is
   refused again. Source: 2026-12-19, his words typed in the coordinator's
   session, "ok fine drop them". He answered milestone 1.1's estimate:
   keeping them correct costs about 3 to 5 days of open bugs (#1110, #1111,
   #1100) plus a sized-float matrix on every number change; dropping them
   costs about 4 to 6 days once.
7. A number whose encoding would spill out of a key, a huge number, is
   refused at write time with a specific error. A peer's stored number past
   that size is set aside and reported, not refused (R2).
Source: 2026-12-19, his words typed in the coordinator's session:
- "are floats even a thing in db's show we just replace them with decimals ?"
- On the replicas computing `pow`, `exp` and `sin` differently: "Well could
  we expose deterministic version of these instead".
- "I still think user choosing rounding is a better option, although I'm
  willing to consider `:decimal` with good default rounding".
- "Also aren't our floats already views over numbers ?"
- On recording exact arithmetic with floats kept as lenses: "yes, but make
  sure it aligns with" the guide's numbers section, "if it conflicts lets
  discuss". Two parts of the proposal conflicted, a cap on stored
  precision and a round-half-even default. Both were changed to the
  guide's: any precision, and rounding down as its whole-number lenses
  do.
- On numbers growing without a bound: "Is this a right trade ? Maybe we
  force picking precision to address this … we could still maybe error if
  that happens like if we reach key size limit or something".
- "I meant at write time and if number causes a spill which would be a
  huge number. Yes".
- 2026-12-29T06:43Z, on the proposal that floats round at each step, that
  the guide says so, and that `integer` and `decimal` are the exact ones
  (#1506): "I am ok with your suggestion".
This closes open decision 25, except how the stated precision and rounding
are spelled in a formula's record.
State: 2 is how it works (run on 2026-12-29 at 2d0faaef7: 0.1 + 0.2 is
`0.3` through `decimal:` and `0.30000000000000004` through `float:`). The
decimal formulas are built, and refuse a result whose places they cannot
tell (3). The rest was not checked again on that day.

**R70.** Narrowing a variable's type through what it is equal to, and
passing a caller's narrower type into a concept's plan, works for every
type, not only numbers.
Source: BB thread `thr_2ud6uexua4` (#1071), 2026-12-17T21:36Z, "Did you
made it number specific or generic across all types ?", then 21:49Z,
"yes please lets mage it general not number specific". It extends
R41's type hole and R42.
State: by the worker's report on that thread, the equality settling was
already generic and the concept-plan narrowing was made generic; not
re-checked here.

**R13.** Supplied formulas are written infix,
`({:text ?s} syntax/read {:at ?n :tree ?t})`; the labelled spelling is
legacy.
Source: 2026-12-13T21:23Z, "Yes", to that proposal.
State: not checked.

Amended 2026-12-16 (`design/updates/journal.md` on `design/updates`,
lines 917 to 977):
- Everything is a relation: "As of spelling general direction is that we
  everything becomes expressed as relation claims are relation from
  entity to value, concepts are relations from entity to derived records
  and formulas are relations from inputs to outputs".
- One spelling per formula, its relation form: "Yeah I'll drop all the
  cute spelling that were added as second path that was never min
  intention and in fact is a violation of my expectations". Another
  spelling is at most a prelude macro: "I think aliases could still work
  … And ideally those could actually be expressed and macros in prelude
  not something notation needs to support as special case".
- Constraints are not formulas and keep their spelling: "constraints
  like = <= >= aren't the same for me, those are constraints not
  formulas". So `(?a = ?b)`, `(?a <= ?b)` stay.
- The relation form takes its inputs as a named record, `({:of ?x :with
  ?y} math/sum ?z)`; a tuple or operator form is a prelude macro after
  milestone 1. 2026-12-16, OQ3 (`design/updates/target-notation.md` on
  `design/target-notation`, Part 4): "Yes it always meant to be a macro
  also `[?x ?y]` is single parameter or it meant to be". It settles his
  doubt of the same day, "I don't know what the spelling is I suppose",
  and "lets leave it all out of M1" stands. Superseded: 2026-12-06
  (BB thread `thr_efgcrzvpyg`, 09:16Z), of `({:value ?done} boolean/not
  ?flipped)`, "This is odd why not `?done boolean/not ?flipped", recorded
  as decided in `design/stored-definitions/journal.md` (line 786), "A
  formula with one input takes it bare".
- `!=` is not in the notation for now; write `(unless (?a = ?b))`.
  2026-12-16, PR #1066's thread: "We don't need `!=` lets leave it out
  from notation for now". Not built: the prelude's `:unequal` rules are
  on `feat/layered-todo-m1` (`src/phase/prelude.clj` lines 320 to 340).
- Reading syntax is `({:source ?s} syntax/read {:at ?n :syntax ?t})`,
  his spelling of 2026-12-16 in the same thread. It supersedes the cell
  `form` of 2026-12-06 (BB thread `thr_efgcrzvpyg`, 09:26Z, "sounds like it
  should not be called :tree but rather :form", then 09:27Z, "or
  alternatively :syntax"; `design/stored-definitions/journal.md` line
  792 recorded `form`). The relations over text and forms are named
  after Racket, 2026-12-06T09:30Z, "it should be syntax/read
  syntax/analyze etc.. following more of a racket naming"; the columns
  stay `start-column` and `end-column` (R66).
- Formula names, 2026-12-16, same thread: of `dialog/position`, "Maybe
  this should be called `position/derive` instead"; of `entity/from`,
  "Maybe this should be called entity/derive". Both are his "maybe";
  `target-notation.md` (line 160) records them as "Proposed … to
  confirm". Open (open decision 21). Not built: `entity/from` and
  `dialog/position` are today's names.
State: not built. The operator spellings (`(+ ?x ?y)`, `(?r = (+ ?x :
1))`, legacy L11) are still accepted on `feat/layered-todo-m1`; their
removal is milestone 1.2 (criteria 4a to 4c).

**R42.** The order of a rule's premises never changes its answers.
Source: 2026-12-17 (`design/updates/journal.md` line 1038), "Also order
of premises should not matter because order of execution does not match
order author used." Earlier, 2026-12-04 (`design/relations/journal.md`
on `design/relations-commands`, line 461), of two rules on one
assertion: "Yes it's datalog".
State: the two-premise join that lost a row in one order (H2) is fixed
on #1062, by the supervisor's record (`legacy-number-ruling.md`,
"undeclared value type"); not re-checked here.

**R40.** A keyword written on a form is a relation asserted on the form
itself: `(effect HEAD :name :app/flip …)` gives the effect's entity a
`:name` relation, and that is how a form is later found and retracted.
Relations without a namespace (`:name`, `:in`) are reserved for built-ins;
what an application or a library adds is namespaced. The same holds for
macro words: a word without a namespace (`concept`, `claim`, `effect`) is
core, and a library's is namespaced (`view/html`).
Source: 2026-12-14, "idea is that :foo and other keywords on forms meant
to be relations asserted on the form itself so effect entity will get
:name relation and non name-spaced relations are meant to be reserved for
builtin's only. It might be a good idea to do the same for macros, which
works out for things like view/html as not being part of the core."
(`design/updates/journal.md` on `design/updates`, lines 509 to 515.)
The macro half, decided 2026-12-16, OQ6
(`design/updates/target-notation.md` on `design/target-notation`, Part
4): "Non core macros require namespace"; and again 2026-12-19 (macros
D2, `design/notation-handoff/2026-12-19-macros/decisions.md` line 127,
relayed by the M1 supervisor session): "Unnamespaced macros are reserved
for the dialog core, user space defines namespaced ones". So every macro
a document or a peer defines is refused at the check unless its word is
namespaced; R8's example is `app/query`.
Earlier, 2026-12-04 (`design/relations/journal.md` on
`design/relations-commands`, line 271): "un-namespaced attributes are
reserved by runtime meaning user space can't define them."
State: not built. A rule's `:name` is stored nowhere today
(`phase/compile.rs`, per the updates topic); whether every trailing
keyword on every form is kept as a fact on the form's entity has not been
audited. A document's un-namespaced macro word is accepted on
`feat/layered-todo-m1` (`tests/query_word.rs`
`a_document_may_define_a_macro_named_query` defines `query`), which
contradicts D2; the refusal belongs to `Rules::read`
(`src/phase/expand.rs`).

### Same-name definitions

**R14.** Several definitions of one unstarred name are alternatives,
one elected whole by the ordinary election, and every read sees that
record (elect, then narrow); alternatives that must all be visible are
starred.
Source: 2026-12-13T18:32Z, "Your suggestion makes sense to me and is
coherent", to that proposal (coordinator's brief C17). This replaces
his earlier "disambiguate by signature" of 2026-12-01 and 2026-12-02.
Superseded, each in turn (all marked so; the 2026-12-13 decision stands):
2026-12-02 (`design/macros/journal.md` line 2245), "Well it should be
more like last write wins. Basically what we do for concepts in tonk."
and "same name could point to multiple different concepts with
different signatures and we should be able to disambiguate by
signature. New concept with the same exact signature supersedes the old
one."; 2026-12-04 (`design/relations/journal.md` on
`design/relations-commands`, line 529): several definitions of one
query are alternatives, each contributing its rows; his words (BB thread
`thr_efgcrzvpyg`, 2026-12-04T21:41Z), "I actually meant more like they are
disjuncts. I also think that may be a better option. If you want to have
intersection you can define third one that intersects"; 2026-12-05
(`design/stored-definitions/journal.md` on `design/stored-definitions`,
line 369): "both are kept and the read picks the winner, by the
reconciliation that settles two replicas writing at once"; his words
(17:28Z), "I expect former and I believe engine already works this way.
… I think we should pick one that read reconciliation would pick and
drop the other or we retain both and allow read to pick winner", which
the 2026-12-13 election agrees with. Also 2026-12-05 (20:40Z): "My
inclination is that if you have a concept with same name and
canonicalized head it retracts existing one and asserts new one
(pushback if it doesn't makes sense to you)", and of a rule, "If you
define rule with same head but different body that I don't think should
displace existing rule unless it has same name & it's the only name"
(see R67).
State: built on `feat/layered-todo-m1` for the election
(`election.rs`
`an_unstarred_concept_of_two_definitions_elects_one_whole_record`); the
elect-then-narrow pin
`an_unstarred_concept_discriminated_by_a_head_constant_elects_then_narrows`
is on `feat/m1-legacy-removal` only.

### Views

**R15.** A view is a macro that expands to a concept; its relation is
unstarred and of cardinality one, and a starred view is refused at check.
Source: 2026-12-13T21:47Z, "Concepts can choose many vs one with *
suffix and for views we basically said previously that it literally can
be a macro expanding to concept and rejecting * suffix so you can’t have
several views for same entity".
State: built on `feat/m1-view` (`Error::StarredView`, macro in
`src/phase/view.rs`); not on `feat/layered-todo-m1`.

**R16.** The view macro checks markup and handlers at check time
(element and attribute shape, event keys, event reads, handler shape,
payload types against the command's claim).
Source: 2026-12-13T21:55Z, "I think compile time checks and events is
very relevant and desirable so I’d say we keep view macro and let that
macro do that checking."
State: built on `feat/m1-view` as a Rust built-in macro; the
coordinator's review C28 lists gaps (a view reached through a document's
own rule loses the specific refusal). Not on `feat/layered-todo-m1`.

**R17.** The view form is spelled `view/html`; its head holds the markup
directly, `(view/html (?p :todo/page [:main …]) …)`, and the macro adds
the `:html` key its driver recognises.
Source: 2026-12-13T21:55Z, "Alternatively we could even define view/html
and view/tui and let them ensure markup is valid at computational time";
2026-12-14T00:29Z, "I'm not sure we still need {:htm [...] } there eems
like maybe it should be [...] directly and `view/html` itself adds
something it's driver can recognize".
State: partly built. `view/html` on `feat/m1-view`
(`tests/display_macro.rs`); the direct-markup head (brief C29) is not
built.

**R18.** Two displays of one thing use two relation names, for example
`:todo.html/card` and `:todo.tui/card`.
Source: his leaning, 2026-12-13T18:32Z, "Perhaps using different
relation names is an approach one should use instead and me trying to
fold them under same name is just a wrong approach serving no real
value, worth condemning and your reflection and recommendation."; he
asked again at 2026-12-13T21:39Z, "What did we decide on views ? Do we
use channels or just different names and is root key just a convention
?". The answer was already his, 2026-12-04
(`design/relations/journal.md` on `design/relations-commands`, lines 717
to 736): "I think B or C is the way to go", with the relation named
"something like `:todo/card-view`", and "The overload is dropped"; and
"We also need some way to pick between :html and :tui views so we could
have both defined but then use one that is relevant for us". So: no
overload; each display's relation has a name of its own. His leaning of
2026-12-13 agrees, and R15 (no starred view, so one view a subject a
name) rules out several displays under one name. Decided; the
coordinator's probe C20 agrees. This closes open decision 1.
State: not checked beyond the probe report.

**R19.** A display nothing mounts is not computed: a page drawing html
evaluates nothing of a tui view.
Source: 2026-12-13T18:32Z, "One important detail we need to address is
that having tui and html views should not cause unnecessary computation
when we’re say in browser and rendering in HTML we don’t want to be
computing tui views as they won’t be consumed".
State: built on `feat/m1-legacy-removal` (`election.rs`
`a_view_or_concept_nothing_subscribes_to_is_never_evaluated`).

**R20.** A handler is data in markup, written inline in the HTML
spelling, `:onclick (:todo/add! {…})`; turning it into the event a page
posts is the host's interpretation.
Source: `human.md` line 2586 (2026-12-02), "I think inline version reads
better to me although I would not go with :on/edit :on/change and
instead use whichever spelling hiccup uses."; 2026-12-13T21:45Z,
"interpretation of even handlers as posts is view interpretation by
something like dialog-html not something concept or view has to worry
about".
State: built on `feat/layered-todo-m1` (the layered todo's handlers).

**R71.** Markup that refers to an optional value with none omits its
outermost element, as a repeat of zero; a comment on a form is sugar for
`:description`; a command's payload may have an optional member.
Source: BB thread `thr_efgcrzvpyg`, 2026-12-04T02:20Z, "We would need to omit
whole element that mentions optional not just attribute"; 20:47Z,
"Outmost element referring to optional with none is omitted, it's like
repeat with cardinality 0.", and of comment or `:description`, "Either
comment is sugar for it"; 20:36Z, of an optional payload member, "Sure
why not". Recorded in `design/relations/journal.md` on
`design/relations-commands` (line 261).
State: not checked here.

**R21.** Views nest without a depth limit.
Source: 2026-12-12T09:44Z, "I assume no nesting limit in the views like
it could be many lists containing many items containing many items
etc..".
State: not checked.

**R43.** A display macro checks its own handlers, payloads against the
command's claim included; the core knows nothing of `view/html`.
Source: 2026-12-19, macros D4, relayed by the coordinator: "Point is
that view/html should be able to define it so it could enforce
invariants, core should not be even aware of view/html". This overrules
the option the macros session took the same day, to confirm (the core
checking every send's payload, `2026-12-19-macros/decisions.md`, D4);
criterion 4 of "Macros as data" stands as written. The session's
concern, recorded there: a display whose macro omits the check would
accept a payload that fails when posted (R1).
State: today the check is `view/html`'s Rust (`src/phase/view.rs`,
`commands`, `bound_types`), the stopgap of R35; a display defined as
data cannot do it yet (gap (c) of "Macros as data").

**R65.** A repetition in markup is a spread: `... {?key ROW}` spreads a
keyed map, in key order (`[:ul ... {?at [:li ?title]}]`, or `... {?tag
[:li ?tag]}`), and `... (distinct ROW)` spreads a set of rows. `...
#{ROW}` is not a spelling.
Source: 2026-12-16, PR #1066's thread (recorded in
`design/updates/target-notation.md` on `design/target-notation`, §9,
"Spread forms"), "If this meant to repeat ?tag I think spelling would be
`[:ul ... (distinct [:li ?tag])]` or maybe we come up with a different
spelling but #{[:li ?tag]} is not obvious alternatively it could be
spelled as ... {?tag [:il ?tag]}", then "I think `(distinct [:li ?tag])`
makes sense it just produces set of [:li ?tag]'s as far as I can tell.
Also {?tag [:li ?tag]} should just work with custom support I'd expect
because it produces a map which gets spread in order". This closes open
decision 13 (his leaning of 2026-12-13 was both `{?at ROW}` and
`#{ROW}`).
State: `... {?at ROW}` built; `... #{ROW}` is what milestone 1 builds
for a set (`src/view/shape/spread.rs`), so it contradicts this; `...
(distinct ROW)` is not built.

**R44.** A chat window, scrolled and loaded on demand, is described in
the data model, with scroll events piped in; no custom web component.
Source: 2026-12-19, relayed by the coordinator: "the whole point and
length discussion was that we would be able to represent sapling style
chat you can scroll and load on demand all in data model just piping
scroll events. So we need to do it". The prototype he proposed is "the
window in the query", 2026-11-26 (`design/macros/paged-views-spike.md`):
"backport that virtual window thing we discussed, basically doing what
sapling does for paged rendering but without custom web component and
instead with our views". Milestone 3 builds it.
State: not built on the integration branch. The spike is on
`spike/paged-views` (`2adbbc5a`, `tests/paged_query.rs`,
`tests/fixtures/paged-query.clj`), in the notation of
`feat/notation-poc`, which has since changed. How the window is keyed
(the M3 session's Q1, option E: a log keyed by the post counter, the
window as numbers in `session:`) is an agent's call, listed under
"Taken by agents, to confirm".

### Collections

**R22.** A list is a starred positional relation, an ordered bag where
a member may stand at several positions; a reorderable set is a starred
relation of members with the position an unstarred attribute of the
member, so a move is one write and concurrent moves are settled by the
ordinary election.
Source: 2026-12-13T15:42Z, "I think we need to treat ordered set
relation differently from ordered list where later is allowed to
duplicate and therefore requires no special handling of moves whereas
set maybe does." and "Alternatively we don’t add any special handling at
all and just allow user to model it differently e.g model as regular
cardinality many relation and tell them to store position as attribute
on the entity".
State: built on `feat/layered-todo-m1` (`positional.rs`
`it_stands_both_members_written_at_one_position`; `conformance.rs`
`it_moves_a_row_whose_position_attribute_changes_alone`;
`layered_todo.rs` `it_shows_a_todo_two_replicas_move_at_once_once`).

A positional list is declared as `(claim (:list/items* {position
entity}) :app.list.items)`: 2026-12-16, PR #1066's thread (recorded in
`design/updates/target-notation.md` on `design/target-notation`, line
38), "We also need (claim (:list/items* {position entity})
:app.list.items)". State: not checked.

An idea he raised, not a decision (open decision 23): 2026-12-19, "I feel
like maybe there is an opportunity in dealing with duplicates in a query
itself using same deterministic winner like elsewhere. Not in scope now
but just thinking out loud". The case: two concurrent moves in a
positional list, each a retract and an assert, can show one member
twice.

**R23.** A collection claim names the domain its entries are stored in,
since the key or position is the attribute's name; sharing a domain with
other attributes is allowed, and value types filter what does not fit.
Source: 2026-12-13T00:42Z, "Because position get encoded as name so
what gets stored is something like app.todo/N0 that’s if it was just
domain."; 2026-12-13T00:52Z, "reading arbitrary attributes as
dictionaries is actually an intended behavior. Also value types filter
out things that misalign".
State: built on `feat/layered-todo-m1` (`positional.rs`
`it_refuses_a_positional_relation_without_a_star`; NI §3).

**R24.** Rows have natural identity: nothing like React's `key` is
written, and a repeat takes no `key:` or `by:`.
Source: 2026-12-12T16:53Z, "I also always assumed that since all
relationship claim or concept are defined over entity we have natural
keys and would not need react like key."
State: not checked.

### Layers

**R25.** Reading an unknown `session:<name>` or `channel:<name>` reads an
empty layer; writing to one creates it and writes its layer record in
the same step; opening one from Rust creates it and writes the record;
`active:` and the selected layer do not exist; `memory:<name>` needs a
declaration.
Source: 2026-12-13T05:55Z, "Once more, reading from unknown session or
channel is reading form empty layer, writing to unknown session or
channel creates it and writes into also creating layer record with a
write. Opening channel or session from rust side also creates (if
doesn’t work exists already) writing layer record so subscription engine
can react." and "Only layer we didn’t decide to create on demand was
memory layers"; 2026-12-13T05:33Z, "We got rid of active:".
State: built on `feat/layered-todo-m1`
(`rust/dialog-repository/src/stack/existence_tests.rs`, one test per L0
row, for example `it_reads_an_unknown_session_layer_as_empty`,
`it_creates_and_records_a_session_layer_on_its_first_write`,
`it_names_no_active_layer`; NI "L0 is pinned by").

**R26.** Layers converge: the same writes, synced in any order, end in
the same tree and the same elected values on every replica.
Source: 2026-12-13T06:04Z, "I think layers should converge or we have
problem that declaration doesn’t solve."
State: built on `feat/layered-todo-m1`
(`stack/convergence_tests.rs`
`it_converges_a_durable_layer_in_every_sync_order`; the merge rule is a
worker call, to confirm, NI calls table).

**R27.** Rules run from the local session and memory layers, and from
nowhere else.
Source: 2026-12-13T06:04Z, "Also remember that we run rules from local
session and memory layers and not from elsewhere".
State: built on `feat/layered-todo-m1` (`stack/rule_layers_tests.rs`
`it_runs_a_deductive_rule_from_session_and_memory_layers_alone`,
`it_takes_a_rule_body_written_into_a_channel_as_data`).

**R28.** A relation without `*` has one winner a subject, across layers
by last and then the regular tie-break; another strategy is chosen
explicitly; a rule head's layer may be a variable the body binds.
Source: 2026-12-12T22:59Z, "If you are talking about relation without *
plan was that winner there will be decided across layers by last and
then tie break like regular facts are. You could obviously use `:in (max
?layer)` to choose different strategy"; 2026-12-13T05:17Z, "Variable is
fine it just needs to get bounded by the body".
State: built on `feat/layered-todo-m1` (NI §3 table;
`election.rs` `an_unstarred_claim_read_bare_elects_one_value_across_layers`);
`:in (max ?layer)` is refused `Error::Unbuilt`.
Its bare read across layers is milestone 1's behaviour, which milestone
1.2 replaces (R45, criterion 19): from then a bare read is `:in
:memory`, and the election across layers R28 describes is what `:in _`
does.
Amended 2026-12-19 (milestone 2, his words typed in the coordinator's
session): on "Base holds Coffee; hide Base and rename to Juice in Draft;
show Base again; which wins?", "Layer that is on the top in the view", then "I think you're over
obsessing on a variant that is going away, again omitted :in means
:memory so layer is always some no tall". So R28's "across layers by last" is
superseded by R45 and by this answer: what a view shows across layers is
the top shown layer's value, which the view chooses itself (`(max
?rank)` in the notebook); nothing is elected across layers by time or
by observation. Closes open decision 12.
To confirm (the M2 session's wording, `2026-12-19-m2/criteria.md` and
`decisions.md`, "Left over"): `:in _` orders by each layer's own
edition, then the tie-break. That is deterministic and converges, but
it is not "last" in time, since editions of different layers are
unrelated (NI L14).

**R45.** A fact with neither `:in` nor `!`, `(e :r ?v)`, is short for
`(e :r ?v :in :memory)`, on reads and on writes alike. A read across
layers says so: `:in _` elects across every layer, `:channel` included
(by R28), and `:in ?layer` binds each layer's value.
Source, the latest: 2026-12-16, PR #1066's thread (BB thread
`thr_8f49ywhma7`), recorded in `design/updates/target-notation.md` on
`design/target-notation` (lines 93 to 95, and OQ2 in the table of Part
4): "It almost feels like without :in it should just read from :memory
and if you want to read from across layers you write :in ?layer because
in majority of cases you want to read from specific layer not from
across all of them", then "Ok good so (e :r ?v) is shortcut for `(e :r
?v :in :memory)` then". He restated it to the coordinator on
2026-12-19.
Superseded, in order, each quoted:
- 2026-12-12T22:59Z (R28): an unstarred relation's winner "will be
  decided across layers by last and then tie break like regular facts
  are", which milestone 1 built as a bare read across every layer.
- 2026-12-14 (`design/updates/journal.md` on `design/updates`, lines 767
  to 770): "Read without :in and no ! defaults to memory (unless I'm
  mistaken) and read with ! would read from channel. Reading from any
  other layer would require explicit :in".
- 2026-12-15 (same file, lines 854 to 858): "we actually may have to do
  that unmarked read should read from all layers and unmarked write
  maybe writes into :memory by default".
- 2026-12-16, earlier in the same thread, OQ2, on whether an unmarked
  read leaves out `:channel`: "I'm not sure I would exclude channels
  because it would be inconsistent with explicit select from channel,
  because if unconstrained read does not include channel how does read
  from channel then even works." What survives of it: a read across
  layers (`:in _`, `:in ?layer`) includes `:channel`.
State: contradicted by milestone 1. On `feat/layered-todo-m1` a bare
read elects across every layer (`tests/election.rs`
`an_unstarred_claim_read_bare_elects_one_value_across_layers`;
`rust/dialog-repository/src/stack.rs`
`it_reads_every_layer_as_one_without_in`). A write naming no layer lands
in the primary `memory:` (`layer_names_tests.rs`
`it_lands_what_names_no_layer_in_the_primary`, NI L0). The
change is milestone 1.2's (criterion 19); milestone 1 ships the bare
read across layers.
Cardinality, 2026-12-19, his words typed in the coordinator's session:
"We should just make sure that relation cardinality correctly handles this because :in ?layer makes relation cardinality many now as opposed to one despite no * in the attribute name". A read `:in ?layer` with the layer variable free has
cardinality many, one row per layer, whatever the star; with the layer
bound or named, one. Criterion 20, milestone 1.2.

**R46.** `!` is short for the channel: `(assert (:todo/toggle! {…}))` is
`(assert (:todo/toggle {…}) :in :channel)`, a read with `!` reads
`:channel`, and a `!` fact takes no `:in`. Any other layer or channel is
named with `:in`, and on `assert` and `retract` the `:in` sits inside
the fact, `(assert (?todo :todo/status :done :in :session))`; a keyword
after a form's head is a relation on the form (R40).
Source for the placement: 2026-12-16, OQ1 (`design/updates/target-notation.md`
on `design/target-notation`, Part 4), "Inside". It supersedes the
placement in his 2026-12-15 examples below, `(assert (… ) :in
:session)`, whose meaning stands.
Source: 2026-12-14 (`design/updates/journal.md` on `design/updates`,
lines 755 to 760), "I think maybe ! implying just assertion to :channel
and on read from channel and removing ability to specify :in gets all
the benefits without any of the tradeoffs so it could just be a shot
form for querying and asserting into channel as opposed to memory";
2026-12-15 (lines 854 to 868), R45's quote and "we should allow
`(assert (?todo :todo/status :done) :in :session)` and should allow
`(assert (:todo/toggle {:todo ?todo}) :in channel:outbox)` what we should
not allow is `(assert (:todo/toggle! {:todo ?todo}) :in channel:outbox)`
because `(assert (:todo/toggle! {:todo ?todo}))` is shortcut for
`(assert (:todo/toggle {:todo ?todo}) :in :channel)`". Other channels:
2026-12-14 (lines 738 to 740), "Maybe it's ok to make ! mean send to
loopback, and you simply to `(assert (:mail/send {}) :in channel:outbox)`
when you want to send to other channels. You could even do the routing
through rules."
Supersedes, each marked so: 2026-12-07
(`design/stored-definitions/journal.md` on `design/stored-definitions`,
line 931, recorded without his words) a `!` mark on a relation set
aside; 2026-12-13 (`design/updates/journal.md` lines 296 to 299), "So I
guess ! just means assert relation and when claim is asserted builtin
effect persists it"; 2026-12-13 (line 387), "! will signal it's not
retained"; 2026-12-14 (line 447), "Does ! suffix even needed at this
point ? … maybe target layer was enough ?".
State: not built. On `feat/layered-todo-m1`, `!` is a character of a
claim's name: `Claim::inferred` trims it from the attribute and resolve
trims it to find the claim (`src/phase/claim.rs` lines 996 and 1242);
a command reaches the channel through its declaration's `:in :channel`.
Due with the realignment after milestone 1 (R48).

**R47.** A claim's declaration names no layer; where a fact goes is said
by its write (`:in`, `!`, or R45's default).
Source: 2026-12-15 (`design/updates/journal.md` on `design/updates`,
lines 870 to 873), "Concepts are defined as `(concept (?todo :todo/model
{ :title ?title :status ?status }) ...)` so we don't have where
:todo/model goes and claims no longer carry `:in` hence it all aligns no
?"; confirmed the same day (lines 886 to 888), "Yeah we use claims, just
assert them on a channel and most often on :channel via ! suffix".
Supersedes 2026-12-13 (lines 559 to 564), "Clever but inconsistent with
other claims where I think :in was in the head to convey an idea that
you can pass it if not set …", and the 2026-12-13 decision that a claim
in the channel ends its head with `:in :channel` (lines 597 to 601).
State: not built. Claims on `feat/layered-todo-m1` take a layer at the
end of the head (`(claim (:grocery/done boolean :in :memory) …)`), and
the prelude's `command` expands to a claim `:in :channel`
(`src/phase/prelude.clj` lines 37 to 66).

**R48.** `command` is dropped: what milestone 1 calls a command is a
claim, asserted on a channel, usually `:channel` through `!` (R46). The
realignment (R46, R47, this) comes after milestone 1, and before source
maps.
Source: 2026-12-15 (`design/updates/journal.md` on `design/updates`,
lines 886 to 888), "Yeah we use claims, just assert them on a channel
and most often on :channel via ! suffix". Order, 2026-12-16 (lines 903
to 906): "We can do sourcemap after", and "We also should do source maps
only after we realign with decisions we make like ! instead of commands
to avoid redo when we change notation stuff again."
History, superseded in turn: 2026-12-07
(`design/stored-definitions/journal.md` on `design/stored-definitions`,
line 888, recorded without his words) `command` a written form expanding
to a claim `:cardinality :many :in :control`; 2026-12-13
(`design/updates/journal.md` line 387), "Probably claim could absorb it
instead and ! will signal it's not retained"; 2026-12-13 (line 563),
"Maybe we even bring command as macro that expands to claim"; 2026-12-13
(lines 597 to 601), "I think command can't be cardinality many or we are
violating * suffix rule. Also seems like `(command (:todo/create {:title
text}) :app.todo/create)` Could expand to `(claim (:todo/create {:title
text} :in :channel) :app.todo/create)` I agree with your
recommendations"; 2026-12-14 (lines 626 to 627), reopened: "I'm
actually not sure about command vs claim seems like something does not
exactly fit there".
State: not built. Milestone 1 keeps `command` as a prelude macro; on
`feat/layered-todo-m1` it no longer writes `:cardinality :many`, and
`marks_command` is gone from `src/` (the 2026-12-13 decision, built).

**R49.** A send or a premise may leave out its subject: the subject is
derived from the attribute's identifier and the payload, for now, so two
equal sends are one invocation; the revision is not added yet.
Source: 2026-12-13 (`design/updates/journal.md` on `design/updates`,
lines 235 to 237), "say that you could omit entity" and "I like idea of
omitted entity implying derive from relation name + value as shortcut.";
2026-12-14 (lines 777 to 781), "I would start with attribute identifier
+ payload and consider adding revision in the future if it proves
problematic. Reality is revision itself could be carried by the payload
and often it probably should."; (line 733) "Overall I don't want to
fully randomaize invocations". The subjectless premise, 2026-12-15
(lines 882 to 884): "Yes that was decided because I thought writing (_
:todo/toggle {:todo ?todo}) is not much longer but less ambigius. I'm ok
with compromising this though."
Supersedes: milestone 1's contract that a rule receives a command with
an explicit subject (relayed 2026-12-14, lines 655 to 658), and
2026-12-07 (`design/stored-definitions/journal.md` line 916, recorded
without his words) a short form in a rule's `:when` refused.
State: built for sends on `feat/layered-todo-m1` (the prelude's `:send`
rules derive the invocation by `entity/from`, `src/phase/prelude.clj`
lines 280 to 310); a premise may read a command with no subject there
(`Claim::command`, not re-checked here).

**R50.** Who names where a write goes: an inductive rule may name a
channel; a handler sends only and names none; a concept (a deduction)
is in no layer.
Source: 2026-12-14 (`design/updates/journal.md` on `design/updates`,
lines 644 to 647), "Also I think inductive rules should be able to say
where command goes as in target channel, but I don't think UI should
have that capability in fact even concepts don't really get to say that
because deductions aren't on any particular layer right ?"; relayed the
same day as his (lines 653 to 655), "we need a way to send command to
different channels … it's not handlers job to decide where command
goes". Later the same day (lines 740 to 743), of a handler naming a
channel: "Seems like a bad idea, but maybe not … Other end of the
spectrum would be no just ! into loopback and effect there can decide".
The deduction half is settled by his latest words, 2026-12-14, relayed
verbatim by the M1 supervisor (BB thread `thr_hku9z8bfy5`, 15:59Z, and
`thr_c4retia4dz`, 16:38Z): "compiling concept that targets channel
should probably fail at compile time and have no effect at runtime,
because deductions aren't visible to external processes", and
"Inductive rules can write deductive rules can't". A deduction is in no
layer, and one that concludes a claim kept in a channel is refused at
the check. The handler half stands on "it's not handlers job to decide
where command goes" and "I don't think UI should have that capability";
his later "Seems like a bad idea, but maybe not" is kept as his
reservation.
Superseded: 2026-12-06 (`design/stored-definitions/journal.md` on
`design/stored-definitions`, line 724), his words (BB thread
`thr_efgcrzvpyg`, 08:43Z): "In deductive rules we write claims that are asserted
and those either have layer in which case that the one to use and when
they don't I think layer should be inferred based on what it was deduced
from. In the concept or a view we do not spell layer but again we should
probably infer it from what it is inferred from." NI §6 records "A
deduced fact is in no layer; it has sources" as agreed in direction on
2026-12-11.
State: an inductive rule writing into a named channel is built
(`tests/commands.rs`
`it_routes_a_received_command_into_a_named_channel_for_its_tick`). A
handler naming no layer: not checked. A deduction concluding a channel
claim refused at the check: `Error::Concluded` on port A, by the
supervisor's record; not re-checked here.

**R51.** No check refuses a mix of a layer and a channel: `:in ?layer`
is bound from data, and a refusal at run time would break R1.
Source: 2026-12-14 (`design/updates/journal.md` on `design/updates`,
lines 735 to 737), "Runtime errors is violation of the general policy …
how could you do such a thing … where layers are stored things looked up
at runtime".
State: not checked.

**R52.** A pull follows the `Download` it was asked for, for the primary
and every layer tree alike, and fails whole, moving nothing, if it
cannot; a push is closure-complete or fails; nothing is uploaded in
part.
Source: 2026-12-16 (`design/notation-handoff/2026-12-14-cloud/layer-fix-round-3.md`
lines 177 to 182), "Do we actually replicate roots of layers if they
aren't read ? I think reality is that `pull` takes enum that tells how
much to replicate / download and I think we should stick to it not
reinvent other things. So if pull fails with requested replication
nothing moves, if it succeeds the we do what push needs to do. I also
realize that partial uploads will catalyze  the issue so we should not
do it …".
Supersedes 2026-12-15 (same file, line 167), "Accept and record", which
accepted the supervisor's (ii) with B (pull sets the layer aside, push
publishes without the unheld tree); and earlier 2026-12-15 (line 155),
"I think pull should probably fail there until we are able to fetch
layers to be reconciled."
State: the file's application of it (the `unheld` exception goes, round
4's `PushError::Uncarried` comes back) is the supervisor's reading, to
confirm; not checked here.

**R73.** Layer policy is enforced at sync, not at write: a replica may
write into any layer locally, and what an upstream is not authorized to
see is flagged before sync carries it.
Source: BB thread `thr_2vm29iw874`, 2026-12-10T21:04Z, "every write to
layer is local and actual propagation happens through sync. That is to
say system can freely write data into the target layer yet get flagged
as policy violation to be reviewed before sync propagates."; BB thread
`thr_c4retia4dz`, 2026-12-12T02:29Z, "the way I was conceiving this
before was that at runtime you could write to any layer but all the
policy enforcement would take place during sync so if upstream is not
authorized to see that information that is where you'd see a banner".
The same evening (02:28Z): memory branches are local and propagate
through upstreams, which may not have access to the primary; "if layer
was a branch that also names a repository did than two kind of become
the same, it is embedded if repo did matches layer did and it is mounted
if they do not match", and "So basically mounts could be upstreams
directly"; and groups of principals with UCAN delegations to guide the
flow. Design: `design/cross-layer-confidentiality` (branch).
State: not built.

**R39.** Nothing an application or a rule writes may name a `dialog.`
relation: it is refused at the check, at rule install and at the commit.
Layers, their pointers and rule storage live under `dialog.` and are
written by the system only, so a rule cannot move a layer's pointer.
Source: 2026-12-14, "Layers should be written under dialog. prefixed
domain which should be rejected even at compile time by everything hence
rules should not be able to move pointers".
Applied 2026-12-16 (`design/notation-handoff/2026-12-16-cloud/README.md`
line 165): a document's write of `dialog.rule/source` is refused at the
check, "Refuse at check". Earlier: 2026-11-14 (`design/macros/journal.md`
line 1074, recorded without his words), "`dialog.` stays closed, a
description is ordinary metadata outside it"; 2026-12-03
(`design/stored-definitions/journal.md` on `design/stored-definitions`,
line 42), stored definitions under the `dialog.` prefix; his words (BB
thread `thr_efgcrzvpyg`, 2026-12-04T04:22Z), "Yes we should put things under
dialog. prefix because that is only one we have reserved".
Confirmed 2026-12-19, his words typed in the coordinator's session:
"Rejecting is a right call". He was answering whether a commit that carries
a copy of a query layer's changes (`branch.with(&rule).changes()`) should
install the rule they hold. It is refused as `ReservedRelation` and writes
nothing; a rule is installed as a statement (`assert(&rule)`).
State: built on `feat/m1.2` by #1099 (e1d0272fe). `is_reserved` is narrowed
to three declarations, and the engine's own writes are marked and committed
as machinery. The query-layer refusal is pinned by `pattern_rule_tests.rs`
on that branch. The full suite was green in CI on #1099's head. Before it,
`is_reserved` (`rust/dialog-corpus/src/tree.rs`) exempted
`dialog.branch/tree` and `dialog.branch/revision` and admitted other
`dialog.*` names, so a rule deriving a pointer failed a stack's commit and,
on a bare branch, left a stack that could not open. A peer can still sync
such data, so the read side tolerates it (R2).

### Attributes, cardinality and same names

**R53.** The shared notion under `claim`, `concept` and a sent fact is
the attribute: an identifier, its value's type and its cardinality,
saying nothing of a layer, a channel or an entity. `:app.todo/toggle` is
the identifier, not the attribute.
Source: 2026-12-14 (`design/updates/journal.md` on `design/updates`,
lines 678 to 680), "I think attribute is a more correct term, it's an
attribute without stating channel / layer or entity it comes from or
goes to"; (lines 689 to 691) "`app.todo/toggle` is attribute identifier
not an attribute itself. Although I'm still not sure if attribute
implies cardinality or not". Answered 2026-12-16, OQ9
(`design/updates/target-notation.md` on `design/target-notation`, Part
4), asked whether an attribute implies cardinality: "Yes".
State: `AttributeDescriptor` (`rust/dialog-query/src/attribute/descriptor.rs`)
carries `the`, a content type and a cardinality, by the target spec's
reading; stored attribute keys in `dialog-corpus` are the identifier
alone. Not checked here.

**R54.** The type is part of the attribute: two types under one
identifier are two attributes, not a conflict. Where a read is
ambiguous the check refuses it and lists the choices; the compiled form
inlines the choice, so forms added later change nothing; and since a
document may declare nothing itself, resolution reads the database. The
0.6 release takes this as a clean break.
Source: 2026-12-14 (`design/updates/journal.md` on `design/updates`,
lines 826 to 828), "if there is an ambiguity compiler rejects and list
out options to choose from and compiled version inlines unambiguously so
other forms added have no impact."; (lines 841 to 845) "Document may not
have own declaration so resolution from db and surfacing choice if there
are multiple is required.", and, of the type becoming part of the
attribute so the "unlike" set-aside goes, "I like that"; 2026-12-16,
OQ5 (`design/updates/target-notation.md` on `design/target-notation`,
Part 4): "I thought types were part in the cal already somewhere like
attribute definitions capture it as far as I recall. Either way 0.6 is
breaking change so I want 0.6 to do what's best not compromise and
require another breaking change." His earlier doubt (journal lines 786
to 788), "how to deal with two emerging after pull is not obvious to
me", is answered by it. Earlier, 2026-12-05
(`design/stored-definitions/journal.md` on `design/stored-definitions`,
line 330): to "inline everything means decompose down to typed fact
reads and writes, and remember which concept each read came from for
display", "Precisely this."
This closes open decision 4.
State: not built, and contradicted on `feat/layered-todo-m1`: resolution
is by fit (`Relations::fitting`, `src/phase/claim.rs` line 1271), and a
synced rule typing a relation unlike the one standing first is set
aside (`QuarantineReason::Unlike`,
`rust/dialog-query/src/session/dependencies.rs` lines 238 to 294). Due
after milestone 1 (the 2026-12-14 handoff, "Decided for AFTER milestone
1").

**R55.** A concept needs no claim of its own; its relation's type is
inferred from the claims its premises read.
Source: 2026-12-14 (`design/updates/journal.md` on `design/updates`,
lines 785 to 786), "I'm ok with not requiring it and inferring it
instead"; 2026-12-05 (`design/stored-definitions/journal.md` on
`design/stored-definitions`, line 100), "Types should be inferred at
compile time since we always decompose to claims and those are typed."
Superseded: 2026-12-06 (`design/stored-definitions/journal.md` on
`design/stored-definitions`, line 843, recorded as decided without his
words), "`concept` expands to a claim definition and a `deduce`
definition", replaced by the 2026-12-14 words above.
State: not checked.

**R56.** The star stays as it is: an unstarred name holds one value a
subject, elected; a starred name holds many. A command's relation is
no exception.
Source: 2026-12-13 (`design/updates/journal.md` on `design/updates`,
line 597), "I think command can't be cardinality many or we are
violating * suffix rule."; 2026-12-14 (lines 829 to 830), on a design
with no star: it "leaves write ambiguous whereas * suffix handled it for
us. So maybe what we have today is better ?". The second is a question;
the coordinator and the 2026-12-14 handoff read it as "the star stays",
with the election made visible in the docs. Ambiguous, to confirm.
What he raised and did not decide (open decision 18): "for claims
cardinality many is the right default where I think for concepts
cardinality one is" (lines 803 to 805), and that "people may not add *
suffix and not realize that election takes place" (lines 784 to 785).
Earlier, recorded without his words: 2026-12-04
(`design/relations/journal.md` on `design/relations-commands`, line 142),
`:cardinality` on a keyed collection is per key; 2026-12-10
(`design/layer-resolution/journal.md` on
`chore/integration-forbid-unsafe`, line 208), his proposal to drop
`:cardinality` from `claim` and state the pick where a relation is read,
which the star now carries.
State: built (R15, R22, R28).

### Effects

The direction of 2026-12-14 for actions and their effects, from the
updates topic (`design/updates/` on `design/updates`; its status there
is still Deciding). He agreed to it as a whole, 2026-12-14
(`design/updates/journal.md` line 449): "Yeah I think effect as a macro
seems visible now and arguably a better choice" (he meant viable), and
answered its open questions on 2026-12-16 (`design/updates/target-notation.md`
on `design/target-notation`, Part 4, OQ7, OQ8, OQ10). Only what he said
himself is an R entry; the rest is under "Taken by agents, to confirm".

**R57.** A cause is declared apart from its effects; effects attach
separately and are revoked one by one.
Source: 2026-12-13 (`design/updates/journal.md` on `design/updates`,
lines 43 to 45), "I'm not actually convinced that having no way to
define command without its effect is a good thing, the opposite is true
actually. I want to be able to decompose so you can define causes
separately from their effects."
State: not built: a cause is not stored (NI §5), and effects are
`induce` rules with no stored name.

**R58.** `effect` is a prelude macro over `induce`: one relation in its
head is its trigger, its premises are its body, and its writes are
`(assert FACT)` and `(retract FACT)`. Once it lands, the premised
top-level `assert` and `retract` are retired: a top-level `assert` or
`retract` writes once.
Source: 2026-12-14 (`design/updates/journal.md` on `design/updates`,
lines 444 to 450), "Maybe effect can then go back to having (assert (…))
and (retract (…))" and "Yeah I think effect as a macro seems visible now
and arguably a better choice"; 2026-12-16, OQ8
(`design/updates/target-notation.md` on `design/target-notation`, Part
4), "assert / retract meant to be prelude macros and I do think we could
retire them." Superseded wording, 2026-12-13 (journal lines 219 to 220):
"every claim has builtin effect because well that is what asserting
claim does".
State: not built (no `effect` in `src/phase/prelude.clj` on
`feat/layered-todo-m1`; premised `assert` is accepted there).

**R59.** Several effects on one relation all fire, a union.
Source: 2026-12-13 (`design/updates/journal.md` on `design/updates`,
lines 344 to 349), "could we have multiple effects on the same relation
act like union effectively? It does make sense, but it also breaks my
goal of retract effect (rule) by name. It does seem like allowing only
one would really be problematic especially in our setting where others
could define effects also and then one of them would cause other to get
cancelled".
State: today's `induce` rules on one relation all fire (built); `effect`
is not built.

**R60.** An effect has a head, for now: one relation as its trigger. A
circumstance of several conditions is named as a concept.
Source: 2026-12-13 (`design/updates/journal.md` on `design/updates`,
lines 390 to 391), "I'm ok requiring that you have to define concept to
describe a circumstance"; reopened 2026-12-14 (lines 444 to 446),
"perhaps no ?", then "giving a state a name isn't actually a bad idea";
settled for now 2026-12-14 (lines 507 to 508), "I think for now lets say
it does because that is how we can revoke them."
State: not built.

**R61.** An effect is found by its head signature, then narrowed by its
name, `:name` being a relation on the effect's entity (R40). Its trigger
is stored as the resolved attribute identifier, and revoking the
trigger's claim makes its effects dormant (stopped, reported, woken if
the claim is asserted again).
Source: 2026-12-14 (`design/updates/journal.md` on `design/updates`,
lines 505 to 508), "Well it was a gesture at however we store those, I
could not recall exactly how we store rules by my point was we would
want to find it by head signature and than narrow down by name
metadata"; 2026-12-16, OQ7 (`design/updates/target-notation.md` on
`design/target-notation`, Part 4), to the recommendation "resolved
attribute identifier + dormant": "As per rec". Earlier, 2026-12-04
(`design/relations/journal.md` on `design/relations-commands`, line 315,
recorded without his words): a rule is named with `:name`, an attribute
on its definition. This closes open decision 2 in direction: a stored
rule is found by what is asserted on it and retracted as a fact; the
written form of revoking an effect is still open (open decision 14).
State: not built: `:name` is stored nowhere, and `dialog.rule/on` lists
every premise's attribute, not the head (`dialog-query`
`rule/statement.rs`).

**R62.** Who reacts follows the relation: a `!` assertion is not
retained, so it does not replicate and other peers cannot react; an
effect on a retained relation runs wherever the fact arrives. Reacting
to a write another machine made is wanted.
Source: 2026-12-13 (`design/updates/journal.md` on `design/updates`,
lines 392 to 393), "I meant ! assertion is command so it isn't retained
hence does not replicate and therefor other peers can't react"; (lines
222 to 223) "it seems desirable to have an ability to allow other
machine to write a something that my machine reacts to"; (lines 233 to
235) "if you do `:todo/toggle!` it would happen locally because it lives
for a tick, but if you do `:todo/toggle` then it's up to you to capture
audience either in a field or by placing it in the layer where recipient
reacts"; 2026-12-14 (line 448), "if we say it stick for one turn it won't
have to replicate".
State: built in what it rests on: a channel's facts are never committed
or synced, and a pulled fact enters the next local commit's first round
(`induce.rs`, the watermark lag); not pinned by a test of an effect.

**R63.** A round's writes are persisted after it and read from the next
round; the existing bound on induction, `MAX_ROUNDS`, is the guard
against loops, with no cycle refused at the check. It stays a constant
for now and is to become a preference a user can set; it is an
exception to R1 he accepts.
Source: 2026-12-13 (`design/updates/journal.md` on `design/updates`,
lines 138 to 139), "all asserted facts get persisted afterwards and not
visible to rules in same round."; (lines 229 to 232) "our model is also
while holds, but we simply use channels so it holds for single run and
in other cases we retract so it again does not hold more than once" and
"We already have limit on induction to oscillating cases or runaway
loops"; (line 91) "Or like in dedalus it happens in next tick.";
2026-12-16, OQ10 (`design/updates/target-notation.md` on
`design/target-notation`, Part 4), "I actually would like that to be
preference not constant that user could tweak, but constant is ok for
now".
State: built (`induce.rs`, rounds and `MAX_ROUNDS`); the preference is
not built.

**R64.** An effect whose relation nobody asserts costs nothing.
Source: 2026-12-14 (`design/updates/journal.md` on `design/updates`,
lines 442 to 444, his message (a)), "if no one asserts that relation
effect will have nothing to do and will have no overhead".
State: built for `induce` rules: dispatch is indexed by trigger, and a
rule that watches no touched attribute is never loaded (`induce.rs`
module doc).

### Rendering and subscriptions

**R29.** Views are maintained incrementally: a change sends the edits of
what it changed, never a redraw of the page.
Source: 2026-12-12T05:07Z, "This isn’t acceptable, the whole point was
incremental view maintenance".
State: built on `feat/layered-todo-m1` (`HtmlMount` in
`rust/dialog-html/src/lib.rs`; `layered_todo.rs` checks each step's ops
touch only what it changed, NI "Trying the current notebook").

**R30.** There is one rendering path.
Source: 2026-12-12T08:23Z, "We should have one solid rendering path not
several".
State: built on `feat/layered-todo-m1`: `Step::View`, `Markup` and
`Live::watch_plan` are gone from `rust/` (checked by search); only
`HtmlMount` draws.

**R31.** Views are not special against subscriptions: a subscription
emits differentials whether it is a view or a plain structure.
Source: 2026-12-12T09:15Z, "Overall I want subscriptions to be emitting
differentials regardless if it's a view or plain structure" and "What I
would like to avoid is making views special and different from regular
subscriptions."
State: partly built. After expansion a view is a concept on
`feat/m1-view`; `Live::standing` keeps a select of a concept current
(coordinator's record, not re-checked).

**R72.** A subscription is identified by the hash of its query; a
snapshot may come at any point, may reset the generation, and carries a
lineage value; the applier keeps focus and selection across a move;
laziness is a condition the author writes over a `session:` fact; a
view always knows cardinality.
Source: `design/views/journal.md` (lines 50 to 97), 2026-11-30, the
maintainer's corrections "relayed" (not his words, except): "We should
always know cardinality."; on selection, "Specifically selection and is
something I'd like to retain". The same entries: an unwritten
cardinality is many, a pick of one value signals one; `(max ?t)` does
not change cardinality; HTML rendering in `dialog-html`, a
`dialog-tui` expected beside it. To confirm the relayed items.
State: `dialog-html` exists; the rest not re-checked.

**R32.** Everything on the page is drawn by the notebook's views; the
host page knows nothing of the application.
Source: 2026-12-12T02:47Z (Goal 2), "uses our view system for all of
the UI stuff not some JS talking to backend and then applying changes
somehow".
State: built on `feat/layered-todo-m1`:
`examples/layered_todo/index.html` holds only the generic transport,
`dialog-html`'s applier and a debugging field.

### Definitions and source maps

**R66.** A definition is stored in its compiled form, the form cheapest
to evaluate, with a source map from which what the author wrote can be
derived: the names as written and the entities they resolved to, the
order of parameters and premises as written, `start-column` and
`end-column`, and every macro expansion, so the pre-expanded form can
be printed back. A rename shows in the projected source. It is used on
search, when a rule is quarantined, and for LSP features. Milestone:
"Stored definitions with source maps".
Source, BB thread `thr_efgcrzvpyg`: 2026-12-04T11:28Z, "I thought there was an
agreement that we would not store source but rather store source
mapping info so that original source could be derived from the
definition"; 2026-12-05T16:48Z, "1. Store compiled form the most
efficient representation for evaluating. 2. We store source mapping info
that allow us to show original syntax user wrote so that we can show on
search or when we quarantine rules. It implies storing whatever all the
expansion mapping that takes place so it can be shown."; 16:57Z, "if I
say renamed concept / claim projected source should be reflecting new
name. We also want to allow LSP functionality like when you click form
it takes you to a definition etc.."; 17:06Z, "I think we need basically
unisons approach but we also need to store mapping so we can present
order of parameters and premises as they were written as opposed to
canonical form. … If I had to compromise I'd probably compromise on
closeness to written form" (`design/stored-definitions/journal.md` line
272); 2026-12-06T09:40Z, "I like calling it start-column end-column
instead of character" (same journal, line 792). 2026-12-14, relayed
verbatim by the M1 supervisor (BB thread `thr_hku9z8bfy5`, 16:21Z):
"command should just be macro expanding to a claim. And we should be
able to print back into pre-expanded form just like all macro expanded
forms through captures source mapping." Earlier: 2026-11-19 (R33,
`human.md` line 165). When: after the realignment (R48).
State: not built; draft PR #1056 and `wip/engine-fold` (see the
milestone).

**R67.** A definition is addressed by its hash and never changed: a new
one is defined and the name moved. A use whose definition is no longer
named shows as `<name>#<hash segment>` and opens by hash, then history,
then from the inlined form. Names hold definitions as references hold
objects in a garbage collector: a definition goes when its last name
does. Alternatives are by head.
Source: BB thread `thr_efgcrzvpyg`, 2026-12-05T19:13Z, "concept is hash
addressed form and source map captures that hash and what was a name at
that point. You can't change concept you can define new one and change a
name to point to new hash. … So rendering rule whose concept is no
longer named … still can display <original name>#<hash_segment>";
20:40Z, "Alternatives are by head and I stand by it.", and "I think what
I'm arriving at is it's like names are like references in gc and if all
named references are gone it's gets garbage collected." Recorded in
`design/stored-definitions/journal.md` (line 448). Earlier: `design/macros.md`,
2026-11-10, "Perhaps, like Unison, everything is hash addressed and a
name is a fact that associates a name with a hash." How a same-name
definition replaces or adds is R14, which this does not change.
State: `definition:<hash>` on `wip/engine-fold`, never merged.

### Macros as data

**R33.** Rules about syntax (macros) are data: stored in the database
and synced like other rules.
Source: 2026-12-14T01:02Z, "They should have being so please update
spec and requirements because I'm tired of saying this." It was the
requirement every earlier time he spoke of it:
- `design/macros.md`, his list of 2026-11-10 recorded "as Irakli said
  it": "Perhaps macros are expressed as rules." and "Perhaps those
  primitives then model the problem domain; concepts and rules are
  already stored in the database."
- `human.md` line 36 (his brief, 2026-11-19), "Definitions on the branch
  for concepts, macros and queries."
- `human.md` line 165 (2026-11-19), "Like concepts, rules, queries,
  macros should all be stored in db and references resolved an inlined
  with source mapping capturing name it had amd entity it pointed."
- `human.md` line 888 (2026-11-25), "I can't imagine reason for
  non-storable rules."
- `human.md` line 1394 (2026-11-30), "Every rule should be storable and
  syncable."
- `human.md` line 2519 (2026-12-02), "Aren't views just queries which
  should be stored in db just like rules and concepts are ?"
- 2026-12-14T00:29Z, "Can `html/view` be macro defined and stored in DB
  as opposed to some custom code ?"

State: not built. The coordinator's investigation found rules about
syntax held only in the analyzer's memory, not stored or synced; checked
here only that `Analyzer::with_macro` (`src/analyze.rs`, `feat/m1-view`)
registers a Rust macro in memory and that a document's own rules are
added by `Rules::define` (`src/phase/expand.rs`).

**R34.** A library or a peer can define its own forms, for example
`view/tui`, with no change to Rust.
Source: 2026-12-14T00:29Z, "It's is far better direction than a
bulit-in because other libraries won't be able to define them";
2026-12-13T21:55Z, "we could even define view/html and view/tui".
State: not built. A second display needs Rust today
(`tests/display_macro.rs` on `feat/m1-view` registers one through
`Analyzer::with_macro`).

**R35.** `view/html` is itself such a macro, defined as data, not custom
Rust.
Source: 2026-12-14T00:29Z, "Can `html/view` be macro defined and stored
in DB as opposed to some custom code ? What are the gaps and would it
possible to close them ?"
State: not built. `view/html` is a Rust built-in on `feat/m1-view`
(`src/phase/view.rs`). Coordinator's call: milestone 1 ships with it as
the stopgap, and the milestone "Macros as data" replaces it.

**R36.** Where a macro cannot express a check, the macro language is
extended (rewriting nested parts of a value; letting a macro ask for the
resolution of a term or a claim); a Rust built-in is a stopgap only.
Prior art he pointed to: "Type Systems as Macros" (the Turnstile paper),
not yet read by us.
Source: 2026-12-13T21:59Z, "if we can’t make macros do these checking we
either extend them so they can or we make those into built-in macros as
a shortcut allowing us to add such thing in the future";
2026-12-14T01:02Z, "I imagine there needs to fixed set of these or
perhaps we expand what macros can do. I think turnstyle paper did
something relevant here in terms of expressing type checker with macros
in lisp" and "Maybe we can express that allowing macros to do
resolution".
State: not built (gaps listed under the milestone below).

**R76.** Macro hygiene comes from content addressing: a name a macro
introduces is derived by hashing.
Source: 2026-12-16 (`design/updates/journal.md` on `design/updates`,
line 947): "Our macros should just leverage hashing everything is
content addressed so we could potentially derive things but if not maybe
we do need some inline form". The supervisor's reading of how (a hashed
name in a namespace no author writes, derived from the subexpression and
its scope) stays theirs, to confirm.
State: not built.

### Styles and components

**R37.** A stylesheet is data in the notation, in a hiccup-like form,
not CSS text.
Source: 2026-12-12T09:58Z, "Yeah I would much rather define stylesheets
as data than text, I imagine hiccup has some form for styles also."
Not needed for milestone 1 (2026-12-12T09:51Z, "Neither needed for 1st
milestone").
State: not built. The layered todo serves CSS text at `/notebook.css`.

**R38.** Custom web components come later, starting from Chris's design
in sapling (PDD019, PDD021).
Source: 2026-12-12T09:58Z, "We also would need custom web components,
but that does not need to happen now and Chris already cooked a well
thought out version of it in sappling".
State: not built (not due).

### Earlier decisions, 2026-11-10 to 2026-12-10

Decisions recorded before this file existed, on a notation that has
changed since (labels written `of:`, `( )` and `[ ]`, `when`, `query`).
Each row says whether a later R entry carries or replaces it. Where the
journal gives no words of his, the row says "recorded without his
words": it is the journal's account, not his quote. Sources:
`design/macros/journal.md` (MJ, on `docs/notation-requirements`),
`design/relations/journal.md` on `design/relations-commands` (RJ),
`design/stored-definitions/journal.md` on `design/stored-definitions`
(SJ), `design/layer-resolution/journal.md` on
`chore/integration-forbid-unsafe` (LJ). The macros journal's entries of
2026-11-11 to 2026-11-18 (forms as records, the syntax tree, `...`
patterns, comments as metadata, "the more specific rule wins") are not
listed one by one: they concern the expander's earlier surface, and
each is under that journal's "Decided" line of its date.

| Date | Decision, his words where recorded | Source | Now |
|---|---|---|---|
| 2026-11-16 | Order for `top`: "It lives on the type but top takes optional among: parameter that can specify it. That can come later" | MJ 1143 | replaced by the electors `(max ?x)`, `(min ?x)` (R9) |
| 2026-11-25 | `(distinct ?x)`, not `collect`: "We should also use distinct not collect, walkthrough even did that" | MJ 2027 | in force (R9) |
| 2026-11-25 | No wrapper forms for a type or a cardinality in a document: "I think we should remove it and potentially add formula per type or something like that. More forms add things to keep in mind/context." | MJ 2039 | in force in spirit (R13's one spelling) |
| 2026-11-26 | A write whose read left a rule out: "Write partial and report." | MJ 2081 | not checked |
| 2026-11-26 | `when`: "I think we either keep `when` or drop it not flip flop around." | MJ 2080 | replaced by `:when` in `deduce` and `induce` (2026-12-06, below) |
| 2026-11-26 | A bare name is the repository's, and a namespace is a layer: "repository subject is canonical name meaning names without qualifier ... So hierarchical references and root is the repo itself"; "maybe solution here is to bring namespace as a layer instead that way all assertions can only be done by whoever can write into that layer" | MJ 2063 | not carried into any R entry; status unknown, to confirm |
| 2026-11-26 | Paged rendering with the notation's own views: "backport that virtual window thing we discussed …" | `design/macros/paged-views-spike.md` | in force (R44) |
| 2026-11-30 | Descriptions from comments as rustdoc does: "Yes follow rust" | MJ 2178 | not checked |
| 2026-12-01 | Compatibility: "next update will be 0.6 and it will need to migrate rules. Any other compatibility can be left out." | MJ 2190 | in force (R3) |
| 2026-12-01 | "Constraints in heads should be allowed is so common in datalog we can't not support it and we should fix support for it."; "We need to support head constant discrimination in regular rules also" | MJ 2195 | carried by R14 (elect, then narrow) |
| 2026-12-02 | Two definitions of one name: "Well it should be more like last write wins. Basically what we do for concepts in tonk."; by signature | MJ 2245 | superseded by R14 |
| 2026-12-02 | A constant written in a body is lifted into the head: "query / rule where body has `(= ?display :tui)` or `(= :tui ?display)` should lift `:tui` into a head so different spelling does not affect identity or cause override" | MJ 2245 | not checked |
| 2026-12-04 | Stored definitions under `dialog.`; macros are stored; the silent winner stands; stored forms retractable: "Yes we should put things under dialog. prefix because that is only one we have reserved", "Macros should also be stored", "Yes that is expected behavior", "No we need to figure out retracting forms" (BB `thr_efgcrzvpyg` 04:22Z) | SJ 42 | R33, R39 |
| 2026-12-04 | Cross-branch and cross-space reads out of scope for the transition: "in practice we don't really do cross branch / repo views so I think we should be able to transition without this"; commands are nominal: "I think this move makes them more nominal which I think is a good thing" (BB `thr_efgcrzvpyg` 17:37Z) | RJ 113 | the second carried by R48 |
| 2026-12-04 | Reserved names: "un-namespaced attributes are reserved by runtime meaning user space can't define them." | RJ 271 | R40 |
| 2026-12-04 | `option` belongs to the read: "that matches my expectations also"; a head naming bare what a premise read with `option`: "we should fail and compiler should explain what to do." | RJ 421, 438 | not checked |
| 2026-12-04 | Rules have no order: "Yes it's datalog" | RJ 461 | R42 |
| 2026-12-04 | Views: no overload, a relation name of its own (R18); no parameter a reader must give: "In rules we require that no parameter is required to find matches, I think we do the same for queries / concepts but if we are not we could do that" | RJ 717 | R18, R12 |
| 2026-12-04 | One core form, the others macros over it; `claim` a base form: "I want us to define core form of the rule and then define macro that would expand into it … I think `claim` would need to be base form though", and "maybe it also worth considering that concept itself is just macro for a rule" (BB `thr_efgcrzvpyg` 2026-12-05T00:29Z, 00:42Z); "We need sets." | RJ 978, 1001 | sets built; the core forms are `deduce` and `induce` (below) |
| 2026-12-05 | A concept's type is inferred: "Types should be inferred at compile time since we always decompose to claims and those are typed." | SJ 100 | R55 |
| 2026-12-05 | A stored definition is decomposed to typed fact reads and writes: "Precisely this." | SJ 330 | R54 |
| 2026-12-06 | Two core forms, `deduce` and `induce`, with `:when`, `:unless`, `:assert` (and `:retract` for `induce`): "I think we finally arrived to an agreement"; one form for both "could be a pitfall because you can have a rule that is both" | SJ 627 | in force (R7) |
| 2026-12-06 | What 0.7's body format takes on: an `induce` with `:assert` and `:retract`, and writes of several entities, storable ("This is why we were going on defining primitive forms"); aggregation in a stored rule ("Is there good reason not to ? If not lets address aggregation"); one pattern for stored and deduced facts ("Seems like something we should address"); a negated optional read and a `deduce` negating its conclusion refused ("I think both are things we should probably refuse no ?"); `claim/one`, `claim/many`, `claim/max`, `claim/min` ("ok"); deduced is a field of the claim record ("If that meant to be a field on claim record that works for me yeah") (BB `thr_efgcrzvpyg` 08:43Z) | SJ 713 | 0.6 is the breaking release (R3); not checked item by item |
| 2026-12-06 | The layer of a deduction is the one its claim spells, else inferred from what it was deduced from: "when they don't I think layer should be inferred based on what it was deduced from" (BB `thr_efgcrzvpyg` 08:43Z) | SJ 724 | superseded by R50 (no layer; a concept targeting a channel refused, 2026-12-14) |
| 2026-12-06 | The go-ahead: a one-input formula bare (superseded, R13); a toggle as the example ("command should be toggle and rule should toggle"); relations named after Racket, `syntax/read` (R13); the cell `form` (superseded, R13); `start-column` and `end-column` (R66); no `:deduced` on a read unless asked ("Makes no sense why does it need to be deduced?", as the journal quotes); "please go ahead with an implementation" (BB `thr_efgcrzvpyg` 08:56Z to 09:54Z) | SJ 785 | as each item says |
| 2026-12-06 | A value spelled as one value is stored as one ("It is spelled as one value so it should be stored as such"); a claim is identified by name and signature ("I expected name + signature to be unique not just name e.g two with different types should be allowed"); every `:the` is `domain/name` with a `.` in the domain; `concept` expands to a claim and a `deduce` (superseded, R55); dialog does not say `tonk`; warts fixed at the cause (R77) (BB `thr_efgcrzvpyg` 17:34Z, 17:40Z; the `:the`, `concept` and `tonk` items recorded without his words) | SJ 835 | name and signature carried by R53, R54 |
| 2026-12-07 | `command` a written form; sends derive the invocation by `entity/from`; a `!` mark on a relation set aside; a writing rule with no name is stored but not active (recorded without his words) | SJ 888 | `command` and `!` superseded (R46, R48); the invocation carried by R49; the inactive unnamed rule not checked |
| 2026-12-10 | Layers have no declarations; a name's scheme says its kind; a layer exists by being named (recorded as resting on his opinions) | LJ 139 | R25 (memory layers still declared) |

## Not goals: rejected or out

| Out | Source |
|---|---|
| Carrying `(query …)` for older fixtures, or giving it a "retired" refusal | 2026-12-12T00:13Z, 2026-12-13T15:23Z (R5, R8) |
| `(all …)` | 2026-12-13T21:23Z (R10) |
| A bare fact as a top-level form | 2026-12-13T21:12Z (R7) |
| An implicit winner within a definition | 2026-12-12T23:35Z (R11) |
| A subscription that fails on data, "the first board with two scores makes its subscription fail" | 2026-12-12T23:20Z, "Not acceptable solution" |
| Whole-page redraw | 2026-12-12T05:07Z (R29) |
| A second rendering path | 2026-12-12T08:23Z (R30) |
| Views as a special kind beside subscriptions | 2026-12-12T09:15Z (R31) |
| Half-done work to be rewritten later | 2026-12-12T09:36Z, "I would rather do it now than half ass and rewrite again" |
| `active:` and a selected layer | 2026-12-13T05:33Z (R25) |
| Refusing a write to an unknown session or channel | 2026-12-13T05:55Z (R25) |
| Choosing a definition by signature or field set; narrow-then-elect | 2026-12-13T18:32Z agreement to C17 (R14) |
| `key:`/`by:` on a repeat | 2026-12-12T16:40Z, "I also need to see what key and by are or how they’re used as I don’t recall codesigning either"; 2026-12-12T16:53Z (R24) |
| A named event declaration `(event (on/…) …)` | 2026-12-12T05:06Z, "This doesn’t seem right we had sketches of :onclick (:/counter/inc {…" |
| Engine-side move handling or dedupe for lists | 2026-12-13T15:42Z (R22) |
| A write side on every concept | 2026-12-14T00:05Z, "I did not mean to imply that every concept has write either" |
| A display defined in Rust as the lasting design | 2026-12-14T00:29Z (R35) |
| CSS text stylesheets | 2026-12-12T09:58Z (R37) |
| Going deep into information flow control now | 2026-12-12T02:15Z, "how do we go about moving forward on the goals without getting into the IFC rabbit hole, yet not make decisions that would prevent us from preventing information leakage" |
| Compatibility code for formats that landed after v0.5.0 | 2026-12-12T03:36Z (R3) |
| A bare read across every layer (milestone 1's) | 2026-12-16 (R45) |
| `:in` on a `!` fact; `:in` after the head of an `assert` | 2026-12-15, 2026-12-16 OQ1 (R46) |
| A layer in a claim's declaration; `command` as a form | 2026-12-15 (R47, R48) |
| Refusing at run time a write whose `:in` names a channel or a layer | 2026-12-14 (R51) |
| Fully random invocation identities | 2026-12-14, "I don't want to fully randomaize invocations" (R49) |
| A second spelling of a formula through the check; `!=` | 2026-12-16 (R13) |
| `<type>/try-from` and `<type>/approximate`; clipping an out-of-range result by default | 2026-12-16, 2026-12-17 (R41) |
| One effect per relation | 2026-12-13 (R59) |
| A premised top-level `assert` or `retract` once `effect` lands | 2026-12-16 OQ8 (R58) |
| `... #{ROW}` as a spread | 2026-12-16 (R65) |
| An un-namespaced macro word defined outside the core | 2026-12-16 OQ6, 2026-12-19 D2 (R40) |
| The core knowing about `view/html` | 2026-12-19 D4 (R43) |
| A partial upload on push; a pull that moves part of what was asked | 2026-12-16 (R52) |
| A chat window that needs a custom web component | 2026-12-19 (R44) |

## Open decisions

Each awaits the maintainer; the recommendation on record is in brackets.
Numbers are kept so that earlier references still point at the right
item; a closed item names the R entry that closed it.

1. Closed: two displays use two relation names, R18 (his decision of
   2026-12-04).
2. Closed in direction: a stored rule is found by the relations asserted
   on it (`:name`) and retracted as a fact, R40 and R61. The written form
   of revoking one is item 14.
3. A fact of several relations, `(?l :layer/label ?n :layer/position ?at)`,
   as an authored form [keep: the reader splits it before any rule].
4. Closed: one identifier under two types is two attributes, and an
   ambiguous read is refused listing the choices, R54.
5. Every layer's value of an unstarred claim [a read-only star,
   `(?t :todo/status* ?s :in ?layer)`; he also floated requiring a
   starred relation, 2026-12-12T23:35Z]. R45's `:in ?layer`, which binds
   each layer's value, may answer it: to confirm.
6. A rule's write into an undeclared `memory:<name>`, and whether memory
   layers are created on demand, NI L0 "Open" [none; create-on-demand
   would dissolve the first].
7. A deduction citing two unordered layers, read `:in ?l` (breaks R1)
   [none on record: set aside per read, or answer in each layer cited].
8. Closed in direction: what a premise cannot use is reported in the
   report a query, subscription or transaction returns (R68); 0.6 may
   leave it unreported, 0.7 or 0.8 brings reports.
9. Typed text carried to another document when a site changes document
   [none; behaviour kept].
10. Whether a hand-written primitive `deduce` holding a handler is an
    authored spelling [none].
11. Whether claims are stored and synced, NI §5 [none on record; R33's
    sources bear on it; the target spec (`design/updates/target-notation.md`
    on `design/target-notation`, §1) reads R54 and R61 as needing claims
    stored on the branch, an agent's reading; the macros session reads
    it as settled by OQ5 and OQ9 (R53, R54), recorded in the target spec
    as change C5, 2026-12-19, `2026-12-19-macros/decisions.md` D4; his
    words do not say "stored", so it stays open until he confirms].
12. Closed 2026-12-19: milestone 2's policy is the top shown layer,
    "Layer that is on the top in the view", then "I think you're over
    obsessing on a variant that is going away, again omitted :in means
    :memory so layer is always some no tall" (R28, milestone 2). His earlier
    question the same day, "don't we already have tiebreak for concurrent
    edits is that not enough ?", is answered by it: within one layer the
    tie-break settles concurrent edits; across layers the top shown layer
    wins. Policy E (`2026-12-19-m2/policy.md`) is withdrawn.
13. Closed: the spread forms are `... {?key ROW}` and `... (distinct
    ROW)`; `... #{ROW}` is rejected, R65.
14. Effects and actions, `design/updates.md` on branch `design/updates`,
    status Deciding. Closed by him since: how a payload is declared
    (a claim, R48); one relation as trigger (R60); how an effect is found
    and its trigger stored, Q23 and Q26 (R61); dormancy on a revoked
    trigger, Q9 (R61); premised `assert` retired, Q1 (R58); a `!` with
    neither claim nor effect, Q22, superseded by R46. Still open: the
    written form of revoking one effect, Q7, with retraction by pattern
    [`(retract (s :a _))`]; the removal word, Q12 [`retract`; he proposed
    `void`, then "Ok I'm not fully convinced on changing language to
    voiding yet", `design/updates/journal.md` line 199]; whether a name
    holds a set of effects, Q8 ["adds"]; approach E's storage before F's
    surface [E, then F].
15. Every row of NI's calls table marked "to confirm".
16. Where the milestone "Macros as data" sits relative to 1.5 and 2.
    Decided in part (2026-12-13): after milestone 1, "Yeah lets get M1
    done first or it never gets done". Its order against 1.5 and 2 is
    undecided [1.5, then macros as data, then 2: macros D8, taken by
    the macros session, to confirm].
17. Closed: a formula's inputs are a named record; other forms are
    prelude macros, R13 (OQ3).
18. Whether claims default to many and concepts to one, his concern of
    2026-12-14 (R56) [keep the star as today]. His proposal the same day,
    as `design/updates/journal.md` (lines 702 to 712) records it: "(2)
    cardinality many needs no declaration, a `*` on the name in a
    premise or assertion proposes it; (3) a concept still declares its
    relation with an explicit `*` for many, else the check reports the
    misalignment"; the one verbatim phrase there, "If we just left layer
    out of claim definition things would become simpler". His full
    message is not in BB thread `thr_c4retia4dz`'s log; the journal's
    wording is the coordinator's. (Whether an attribute
    implies a cardinality is closed: it does, R53.)
19. Closed: a deduction is in no layer and one concluding a channel
    claim is refused at the check; a handler names no channel (R50, his
    2026-12-14 words, relayed in BB thread `thr_c4retia4dz`, 16:38Z).
20. Whether `<type>/round` is still wanted beside `math/round` (R41)
    [#1060: infer `math/round`'s output type instead].
21. The formula renames `position/derive` and `entity/derive` (R13),
    his "maybe" of 2026-12-16. (`syntax/read {:at :syntax}` is decided,
    R13.)
22. A bare name as the repository's, a namespace as a layer (2026-11-26,
    "Earlier decisions") [never carried forward].

23. Not a decision, an idea he raised 2026-12-19 (R22): deduplicate a
    query's rows by the same deterministic winner used elsewhere. "Not in
    scope now but just thinking out loud". Open points: R22 lets a
    positional list hold a member at several positions on purpose, so
    deduplication would be opted into, per read or per claim; and the
    losing entries stay stored.
24. Closed 2026-12-19 (R69): a read through a decimal type rounds down,
    "round down", as PR #1050 implements; it supersedes "Reads could just
    filter out" (2026-12-15).
25. Closed 2026-12-19 by R78, except one point: how a formula's record
    spells the precision and rounding it states.
26. Not a decision, an idea he raised 2026-12-19 and deferred: "perhaps
    type could choose whether to be blind to higher precision values or to
    do what we currently do. But it also seems like something that could be
    added in the future so I'd defer it until then". That is open 24's
    filter, offered per type as a choice beside rounding down.

### Superseded, settled by his latest words

Where his words disagree, the latest dated ones stand; the earlier stay
quoted in the entry named.

- A formula with one input: bare, 2026-12-06 → a named record,
  2026-12-16 (R13).
- Where a deduction lands: inferred from its sources, 2026-12-06 → no
  layer, and a concept targeting a channel refused, 2026-12-14 (R50).
- The breaking release: 0.7, 2026-12-05 → 0.6, 2026-12-16 (R3).
- The syntax cell: `form`, 2026-12-06 → `{:at ?n :syntax ?t}`,
  2026-12-16 (R13).
- Not a contradiction: `/` gives a float (R41) until decimals land
  (R69); what `/` of decimals requires is open decision 25.

### Taken by agents, to confirm

Readings and calls an agent made on his behalf. None is his decision
until he says so; each names who took it and where. Scan and overrule.

| Taken by, date | The call | Where |
|---|---|---|
| Coordinator, 2026-12-21 (to confirm) | #1120 folds #1175 in only in part: the `exact` flag becomes `across` and still drives a second way of comparing across number types, for reads of derived relations (`ConceptNarrowing::exact_value`). Under one model per idea, #1120 does not claim to close #1175, which stays open to remove the second mechanism. | #1120 review, #1145, #1175 |
| Coordinator, 2026-12-21 (to confirm) | #1120's new `float_view()` branch in `resolved_value`, which keeps written constants pinned under `float:32`/`float:64`, is accepted as temporary: #1211 (R78.6) deletes the sized floats and this branch with them. The CHANGELOG must not promise that sized-float behaviour is unchanged. | #1120 review, #1211 |
| Coordinator, 2026-12-21 | Mixed bounds from `=` ties. A variable tied to several types is a value of each, so its bound is their intersection (`Bound::All`). `misfit` keeps `Unsupported` for `All`, and a bound that is not a type is checked against each. Ties and direct reads give the same verdict in every order, and a test pins that. This supersedes the tie row below: the tie merge moved out of #1194 into #1202, because tie typing also feeds views, sends and arithmetic. | #1202 (follow-ups) |
| Coordinator, 2026-12-21 | A cardinality clash between claims in one document (uncardinal) follows the same set rule as Supplants and Overlaps: every clashing claim is refused, naming the others sorted, through the one `conflict()` helper. | #1187 |
| Coordinator, 2026-12-21 | (Superseded: moved to #1202, see above.) A type learned through `=` ties merges with the variable's other bounds in the same round, as direct reads do, instead of the first tie winning. Before this, `Mistyped`, and even which variant was raised, could change with premise order. One verdict changes: a head fold of a variable tied to a natural and to an integer, into a `natural` claim, used to depend on tie order and now has one verdict in every order. It must equal the verdict for the same variable read directly as natural and as integer, and a test pins that the two agree. | #1194 |
| Coordinator, 2026-12-21 | C5-2a, typed recursion. A recursive cycle's types count every rule that concludes into its relation, so a text rule beside an integer cycle on the same relation is refused at the commit (`RuleError::TypedRecursion`), even if the cycle does not read it. This is a limit enforced where the author can act, because the fixpoint join binds rows without checking type. It is not the intended meaning: #1200 lifts it with type-checked joins, and a test pins the current refusal in every order and spelling. The rule set aside and the types named are chosen by least canonical identity and least type, so order is irrelevant. | C5-2a (M3) |
| M3's C5-2a worker, 2026-12-21, to confirm (widens the M3 session's refused-shape row) | In C5-2a, a relation on a cycle of rules may take one type. The types counted are those of **every rule concluding into a member of the cycle**, not only the rules that read the cycle. Evidence: the fixpoint's join binds rows without checking type, so with an integer cycle I1, I2, R on x/v and a rule T `x/v:text ← x/s` beside it, an untyped read would put T's text rows in the x/v member table, and R would join them as integers. So T is refused at the commit, or set aside if a peer's, even though it reads nothing on the cycle. Rules of another type that conclude or read relations off the cycle are accepted. The rule set aside is the least canonical identity, never arrival. The named types are the two least by `Type`'s order. The local refusal is new at the commit (`CommitError::InvalidRule { reason: RuleError::TypedRecursion }`): `RuleError::Unlike` was only a quarantine reason on this base, and notation's `Error::Unlike` is unchanged. C5-2b lifts all of this. | C5-2a PR |
| Coordinator, 2026-12-21 | #1186 lands as #1199, a pure perf change that keeps every identity and spelling byte for byte. Making SEARCH_LIMIT independent of written order changes refusals, so it moves to its own PR right after #1199 and before #1190, with the canonical.rs doc fix: a refusal past the limit is the same for every written order and renaming. | #1199, next PR |
| Coordinator, 2026-12-21 | Now that #1184 has merged, feat/macros is closed as a target. #1179 is retargeted to feat/notation-integration, and later macros work bases on integration, so there is one line of development rather than two. | #1179, macros session |
| Coordinator, 2026-12-21 | Conflicting claims within one document: every claim in the conflicting set is refused, and each names the others, sorted by written form (option A). This applies to both `Supplants` and `Overlaps`, through one shared helper. Before this, which claim was refused, which it named, and how many were refused all depended on declaration order. Not chosen: (B) a canonical one by written form, and (C) accepting it as positional. | #1187 (on top of the #1180 fix) |
| Coordinator, 2026-12-21 | A head fold's laid relation is named by the rule's canonical identity (canonical.rs), not by a hash of the select as written and not by a local sort (a second model). Premise order and variable names must not change its identifier. Follow-ups session, after #1194. Repeats (#1192) match on rule identity alone; the extra step key was dropped. | #1197, #1192 |
| Coordinator, 2026-12-21 | Plans are cached by rule identity alone. Today the plan key also hashes the names of head fields and of write variables (`spelling()`), so rules that differ only in names miss the cache and pay the cost again. Plans are to be compiled over canonical labels, with the caller's `Authored` names applied only where results are read out. This is a separate PR after #1185, by the same session. A subscription's identity likewise leaves out the stored name map (#1185 must-fix). | #1185 review, #1198 |
| Coordinator, 2026-12-21 | Repeated rule copies and their `;` descriptions. A description is absent or a text, and absent is below any text. An undescribed copy and a described one merge to the described one in either order. Two different descriptions on one rule are refused at the check, with a specific error naming both forms, ordered by written form. Before this, the first copy's description won, so written order changed the result. | #1196 (follow-ups, stacked on #1192) |
| Coordinator, 2026-12-21 | A number constant in a `decimal:N` field is read in that field's places, as a variable there is (a `decimal:2` 4.36 finds a stored 4.369). This is not an exception to rule 1 (a constant's written type does not leak): the places are the claim's, not the constant's. Reading it exactly would make a constant and a variable bound to the same value elsewhere answer differently, so placement would change behaviour. A test pins that the constant and the variable give the same answers in both premise orders. | #1120 |
| Coordinator, 2026-12-21 | #1195 (wiring concepts to A2 on the shared piece from #1127, and deleting the Unbuilt refusal in the same PR) goes to the macros session, right after #1127 and before #1167. The session that builds the shared piece finishes the transition. | #1195, handover |
| M3 session, accepted by the coordinator, 2026-12-21 | C5-2 is a transition in two steps. C5-2a refuses recursion across types, which is complete on its own (it refuses what it cannot run yet and leaves no old path), and C5-2b lifts that refusal. While C5-2b is pending, C5-2 counts as an open transition, so C5-2b is scheduled before any new transition opens. | M3 session |
| M1.2 session, accepted by the coordinator, 2026-12-21 | #1185 failed the "one model" rule: written names were held in four places. The rework keeps `Authored` plus the canonical labels as the one in-memory model, and the stored `dialog.source/names` fact as the one persisted form, behind one encode and one decode. It drops `AnalyzedRule.written` and the laid-rule side table. #1185 stays not-ready until then, with a fresh review and the full suites. | M1.2 session, #1185 |
| Macros session, accepted by the coordinator, 2026-12-21 (to confirm) | A2 is not built for concepts either, so there is no election to reuse yet. #1127 builds A2's rule once, as one shared piece in `dialog-query`: the variant list, a candidate's rank and highest-first comparison. Macros use it at expansion; concept A2 wires in the same piece later (an issue is filed). Macros differ from A1 in one way, which the PR states: an expansion has no standing, so a tie is refused rather than decided by "last". | macros session, #1127 |
| M1.1, accepted by the coordinator, 2026-12-21 (to confirm) | For coherence, #1175 (the planner's `exact` flag) folds into #1120, since #1120 makes comparison by value the default. Done only if every test and the perf sweep stay the same; otherwise the case comes to the coordinator. | M1.1, #1120 |
| Maintainer, 2026-12-21, **decided**, and the coordinator's application | "we should be aiming for coherence and avoid introducing decoherence" (after https://maevyn.codes/decoherence). As applied in the coordinator's handover, section "Coherence": one model for each idea (macros elect as concepts do, under one canonical identity); finish a transition, deleting the old path in the same PR, before opening the next; this file is the one source of decisions, with superseded calls marked in place; perf work rests on no hidden assumptions, and tests pin any it makes; no invented calls under pressure. | all sessions |
| Coordinator, 2026-12-21, on the maintainer's "Query planner reorders … premises based on what's bound … that is precisely why order can't be depended upon" | #1190: the planner orders premises greedily by cost under the variables already bound (`planner.rs` `Planner::plan`). Written order leaks in at one place only: a tie of equal cost and equal enabled filters "goes to the premise listed first". Fix: give the planner the canonical premises, break ties by their canonical encoding, and look a bounded number of steps ahead on a remaining tie, so the plan is a function of the rule's identity and never worse than the best written order. | decimals session, #1190 |
| Macros session, accepted by the coordinator, 2026-12-21 (to confirm) | The unstarred election for rules about syntax, mirroring §3 A2. (1) Spelling: the sentinel is a second member of the conclusion, `(syntax T ([:general :specific] :specific))`, and its value is a constant or a variable the `:when` binds. Every clause of a word names the same variant list (another list is refused, like `Unlike`), and a mix of ranked and unranked clauses is refused. (2) An expansion has no standing, so A1's "last" has nothing to read: candidates tied at the top rank are refused at the check, naming both clauses and the remedies, a sentinel or the star. A tie that arises only from a peer's data is broken by canonical identity and reported. (3) Until definitions are stored (#1189), a later accepted document still replaces a word's definition across documents; within one document a word's clauses are candidates. #1189 moves to co-existence. (4) Cost: clauses that may overlap must all be expanded to elect and to find ties. That costs more than first match only where clauses really overlap; clauses a constant rules out cost nothing, and the prelude is arranged to pay nothing. Numbers go to the maintainer if any rise. | macros session: #1179, #1127, #1189 |
| Maintainer, 2026-12-21, **decided** | Macros keep every matching expansion (option U): "U sounds good to me". And: "We also have variant enums that elect by rank which is generally preferred over unless". This supersedes the same day's most-specific-wins and strict-disjointness calls, and the one-definition-per-word refusal. | maintainer, this session |
| Coordinator, 2026-12-21, applying it (**corrected the same day**) | Macros mirror concepts' alternative definitions (`design/notation-integration.md` §3, A1 and A2). Every clause that matches a form, across every definition of the word in force, gives a candidate, and candidates with equal canonical spelling collapse into one. A starred word keeps every candidate. An unstarred word elects one whole candidate, first by the variant rank of a ranked sentinel (A2, `([:draft :published] ?state)`: the declared variant list gives the order; A2 is not built yet), then by the ordinary election, last and then the regular tie-break (A1, built). Withdrawn: a `:rank N` clause attribute and "no rank is refused", which the coordinator made up and which no design says. How a sentinel's variant attaches to a candidate of a rule about syntax is for the macros session to propose, citing §3, before it is built. | macros session: #1179, #1127, #1189 |
| Maintainer, 2026-12-21, **decided** | **Superseded** by his option U (maintainer, 2026-12-21, row "Macros keep every matching expansion"). Was: Macro clauses: "Alternatively more specific one could match before less specific". | maintainer, this session |
| Coordinator, 2026-12-21, applying it | **Superseded** by option U (maintainer, 2026-12-21, row "Macros keep every matching expansion"); specificity ordering is on the Ghosts list. Was: The most specific clause applies, as in Julia's multiple dispatch, Haskell's overlapping instances and Rust specialization. A is more specific than B when A's pattern is an instance of B's and A's premises include B's, checked modulo renaming on the canonical spelling. When a word is defined, each pair of its clauses must be provably disjoint or ordered by specificity. A pair that may overlap with neither more specific is refused at the check as an ambiguity, and a peer's copy is set aside. At a form, the clauses are tried most specific first (a topological order with ties broken by canonical spelling), and the first match wins; there is no overlap search. Fuel is the same in every written order and no more than today's best order. This replaces the strict-disjointness call made earlier the same day: `unless` guards stay legal but are no longer required, and `concept` against bound/max-field/min-field is settled by specificity. | macros session, #1127 |
| Maintainer, 2026-12-21, **decided** | "order should not matter nor it should inflate costs ... make sure no order change in document or rule or concept could have impact on identifiers or behavior that's completely unacceptable for distributed system we're designing for" | maintainer, this session |
| Coordinator, 2026-12-21, applying it | (1) **Superseded** by option U (maintainer, 2026-12-21, row "Macros keep every matching expansion"); (2) and (3) stand. Was: A macro definition's clauses must be provably disjoint when the word is defined. A definition with a pair that can't be proven disjoint is refused at the check, and a peer's copy is set aside. At most one clause then matches a form, so there is no overlap search when forms are expanded. A form reaches its clause through an index on the head word and the literal that tells the clauses apart. Its fuel is no more than today's best written order, and the same in every order. This replaces the dynamic overlap check called earlier the same day. (2) A permutation test harness in the CI suites runs over every document in the corpus. It shuffles forms, premises, fields, set members and clauses, and renames variables. It asserts the same identities, stored bytes, diagnostics (as a set), fuel, answers and verdicts. A failure is a defect routed to the owner of that code. (3) The one known corner where order independence costs more is canonical labelling of rules with very many symmetries, a problem with no known fast general solution. It stays a refusal past a bound, the same for every spelling (#1186), so real rules are not charged more. | macros session (#1127); follow-ups session (harness); decimals session (#1186) |
| Coordinator, 2026-12-21 | #1186 keeps the exact orbits the search uses today, now kept in a union-find and in cliques, and its tests cross-check them against the old way, so identities do not move. There is no separate cap on how large a rule's body may be: the work grows with the square of its size and no faster. The last-resort leaf limit (SEARCH_LIMIT) counts the leaves the search visits, and that count depends on the written order, so it may refuse one spelling of a rule and accept another. It is moved to a count that every spelling gives alike, in #1186, with a test over shuffled orders and renamed variables. A rule it newly refuses is refused at the check and set aside when hydrated. | decimals session, #1186 |
| Coordinator, 2026-12-21 | **Superseded** by option U (maintainer, 2026-12-21, row "Macros keep every matching expansion"): definitions in force are candidates, and `Error::Definitions` for them is on the Ghosts list. Was: Clauses of one word that carry different `:name`s are refused with `Error::Definitions`, each listed and none kept, and tested in both written orders. | macros session, #1179 |
| Coordinator, 2026-12-21 | **Superseded** by option U (maintainer, 2026-12-21, row "Macros keep every matching expansion"), except that #1179 deletes the flat first-match list, which stands. Was: How the set of clauses is checked, and who does what. #1179 deletes the flat first-match list, and a form's head word goes to its one definition. #1127 makes a definition's clauses a set. When a word is defined, it records which pairs of its clauses are provably disjoint: a literal or keyword differs at one position, the shapes or arities differ, or an `unless` guard is exactly the other clause's pattern. When a form matches one clause, it is then tried only against the clauses not proven disjoint from it, and any overlap is refused. The prelude must come out fully disjoint, so it pays nothing extra. Fuel counts what is actually tried, which does not depend on written order. Storing and syncing rules about syntax (R33 to R36), with canonical identity, is a separate issue the macros session owns, after #1167. | macros session |
| Coordinator, 2026-12-21, correcting the withdrawn clause-order call after the maintainer's "This should no longer be a thing in new notation" | **Partly superseded** by option U (maintainer, 2026-12-21, row "Macros keep every matching expansion"): one definition per word, refusing two definitions in force, and refusing a form two clauses match no longer hold (matching clauses are candidates, elected by A2 then A1). Still standing: written order selects nothing, rules about syntax take canonical identity, and the flat first-match list is deleted. Was: Written order selects nothing in the new notation. Rules about syntax are rules stored and synced as data (R33 to R36), so they take the canonical identity every rule has. A form's word resolves to exactly one definition: words are namespaced, there is one definition per word, and two definitions in force are refused (R40, C7 item 3, #1179). The clauses of that definition are a set, like the rules of one concept. A form that two clauses match is refused at the check, with its own error that names both clauses. A fallback is written as a guard (`unless`) on the general clause, never as "specific first". The prelude is held to the same rule: its clauses for one word are made disjoint, and a test shuffles them and expects the same expansions. The legacy flat list where the first matching rule wins is deleted, not kept beside the new one. | macros session: #1184, #1179, #1127 |
| Coordinator, 2026-12-21, **withdrawn the same day** | (Withdrawn: "clause order is part of a word's meaning". The maintainer: "This should no longer be a thing in new notation". See the row above.) | |
| Coordinator, 2026-12-21 (maintainer's requirement, **decided**) | A rule's identity is a hash of its canonical spelling, independent of the names and the order its author wrote, as Unison names a definition (`rust/dialog-query/src/rule/canonical.rs`). The notation keeps that and must not degrade it. What follows from it: what a rule does (answers, refusals, cost verdicts) is a function of its identity; written names and order may only shape messages and source maps, which sit beside the rule and never in its identity. | maintainer, this session |
| Coordinator, 2026-12-21 (to confirm) | **Superseded** by option U (maintainer, 2026-12-21, row "Macros keep every matching expansion"). Was: A document's own rules about syntax are kept by name and tried in written order (`phase/expand.rs`, `Rules::define_all`), so of two that match one form, the one written first wins. Call: a form that two of a document's rules about syntax match is refused at the check, with its own error, never settled by written order. The prelude's order stays, since it is fixed and not written by an author. | macros session (with #1127) |
| Coordinator, 2026-12-21 (to confirm) | A rule about syntax a document defines has no content identity today: it is held by its name for the document's check and never stored. Call: that is enough while such rules are not stored or synced; once they are, they take an identity from the same canonical spelling as any rule, never from their name. | later, before stored macros |
| Coordinator, 2026-12-21 | `canonical.rs`'s module doc says a rule past the search bound is spelled deterministically per spelling; the code refuses it alike for every spelling (`labelling`, the too-symmetric error). Fix the doc line. Check that the `SEARCH_LIMIT` guard cannot refuse one spelling of a rule and accept another. | follow-ups session |
| Coordinator, 2026-12-21, applying the maintainer's premise-order requirement | (1) In a rule about syntax, whether a set pattern matches within the fuel bound, and how much fuel it takes, depends on the order its members are written in (from #1108, whose CHANGELOG advises putting specific members first). This is a defect: #1127 (order members by selectivity when the macro is defined) becomes a must-do before #1167, with a permutation test asserting the same verdict and fuel. The CHANGELOG advice is withdrawn in #1127's PR. (2) **Withdrawn** the same day ("This should no longer be a thing in new notation"), then superseded by option U; first match is on the Ghosts list. Was: To confirm: a word's clauses still apply in written order, first match wins (D1 option C), like `macro_rules!` arms or `syntax-rules`. These are alternatives the author orders on purpose and the planner never reorders, so they aren't treated as premise order. (3) Which forms a whole-document fuel refusal names depends on form order; the verdict doesn't. Naming them canonically is noted as a #1108 follow-up, not urgent. (4) #1151's `lift_head` names the first blocking premise in written order. Fixed in a small PR that checks in passes and names blockers in a fixed order. (5) #1176's bound must come from the planner's order: identical rows in either written order are required, and a cost difference is fixed if small, otherwise filed. | #1108, #1127, #1179, #1151, #1176 |
| Maintainer, 2026-12-21 (decided, not to confirm), typed in the coordinator's session | "Premise order should not matter is a critical requirement, planner is free to change order as it's already pleased so nothing could depend on it". A rule, select, concept or query answers the same whatever order its premises are written in, since the planner reorders them freely. Any behaviour that depends on premise order is a defect, never a trade-off. Tests of joins and typed reads assert both orders. This confirms the #1120 call above (constants exact; a variable takes its type's view when bound, in every order). | all notation work, #1120 |
| Coordinator, 2026-12-21 | #1120's fork: (1) a constant written in a read is compared by exact value at every match site and never goes through a type's view, whatever type its field took from the literal (R78, and the 2026-12-20 call). (2) A variable bound by a typed read takes that type's view, rounding down, when it is bound, in every premise order, so joins answer the same whichever premise binds first. Option C was rejected: an integer view that reads nothing for 2.5 is the filter the maintainer turned down on 2026-12-19 ("round down", R69). Option A alone was rejected because a join's answer would depend on premise order. B alone was rejected because a literal-typed field would round again, reopening #1145. Nothing is filtered, so there is no set-aside. The 2026-12-21 divergence for a peer's 4.3 under `integer` stands. Every join in the tests is asserted in both premise orders. | #1120, #1145, #1071, R69, R78 |
| Follow-ups session, 2026-12-21 | #1187, option 3: a claim is refused if its value overlaps (refines or is refined by) a claim of the same name under another attribute. Claims with disjoint values (natural vs text) stay accepted, and a typed read picks between them as R54 intends. Why: with overlapping values such as `{:x natural}` and `{:x any}`, even the typed read is refused, so R54's "type its value" advice can't be followed and the name can no longer be read or written by new forms. That breaks "what is accepted runs". It is breaking for documents that declare overlapping claims; nothing stored changes, and compiled selects and stored rules keep answering. It is its own PR after #1180. | #1187, R54 |
| Coordinator, 2026-12-21 | #1181 failed in CI on `it_converges_across_separate_stores_that_go_offline`, seed 3004 (an offline commit needed a block it never made local). That seed passed 15 of 15 runs locally on #1181's tree, the full range 3 of 3, and the integration branch alone passes too. Since the outcome doesn't follow from the seed alone, it was filed as the flake #1188, and #1181's failed jobs were re-run once (not until they pass). #1188 is repository sync work outside the notation; it's left for the maintainer to assign, unless it recurs on another PR, in which case the coordinator assigns it. | #1181, #1188 |
| Follow-ups session, 2026-12-21 | #1180 review follow-ups: (1) A retracted concept's inferred claim stays, so its name stays locked. The refusal is kept, because facts written through the name since the retract sit under the concept's attribute and would be cut off. The message says that, and the retract flow is pinned. (2) A claim of a different value over a concept's name is still accepted and makes the concept's select ambiguous. That predates this change (claims of two values live side by side by design), so it is filed as #1187 for a decision, and the CHANGELOG says "same value". (3) The message prints normalised claim forms, consistent with `Uncardinal`. No existing test re-pointed a claim, so nothing was flipped. | #1180, #1187 |
| Coordinator, 2026-12-21 | #1186: rule canonicalisation in dialog-query is about n^5.5 in alike premises (n=160 concept reads take 163 s; `canonical::orbit` rebuilds orbits per candidate). It came in with #974 and is also on main. Given to the decimals session, severity first: if a peer's stored rule is re-canonicalised on hydrate, install or sync, that path is bounded first (trust the stored identity, or cap the work and quarantine with a reason), under "data never breaks a working system". Then the algorithm is fixed with rule identities kept byte-identical. The fix lands on feat/notation-integration like all notation work, so main only gets it with #1022. Whether main needs it sooner is the maintainer's call. The separate ×2 compile in `check::checked` (`foresee`) is folded into #1167. | #1186, #974, #1167 |
| Follow-ups session and coordinator, 2026-12-21 | #1180 is widened from concepts to every claim. A claim that would re-point a short name and value to a different attribute is refused with `Error::Supplants`, whether the claim it replaces was inferred by a concept, declared earlier (in this document or an earlier one), or held by a macro. Re-declaring the same attribute is still accepted. Why: a plain re-pointing claim (`:xyz.k/n` then `:abc.k/n`) silently stops `(c:1 :k/n 5)` from answering, just like the concept case, and "what is accepted runs" covers both. Accepted because a refusal can be lifted later without breaking anything. To confirm with the maintainer: whether re-pointing a short name should become an explicit, supported operation (for example, migrating to a new attribute) rather than being refused. No peer path exists (claims live only in a session's analyzer); a peer-fact test pins this. | #1180 |
| Macros session, 2026-12-21 | The feat/macros → integration merge (wip/macros-into-integration):
(1) All of dialog-remote-fs takes integration's version (#1164 replaces #1104), and #1104's CHANGELOG entry is dropped. That is the only Unreleased entry not kept from both sides.
(2) #1108's per-form accounting lives in `phase::expand` around m1.2's `State::check`, with no port needed. The twin rerun is gone, since nothing raises `Twice` after #1097.
(3) Guarantee (b) holds by construction; (a) and (c) held on 80 random seeds; the bug guard still bites.
(4) Tests and CHANGELOG bullets that only covered the older spelling are dropped. The other tests are ported to the agreed spelling.
(5) Review 14's divergence test is dropped: the case can't be reproduced in the agreed spelling (600 random documents). The non-claim stays documented on FORM_WORK.
(6) Two older-spelling timings (18.9 s, 14.2 s) are dropped, not re-measured.
Finding to confirm: a select with many concept-read premises checks superlinearly (80 premises 5.6 s; 500 over 9 min). It is being checked on plain integration and, if real, gets its own issue. | macros merge PR, #1108, #1104, #1164 |
| Coordinator, 2026-12-21 | Source maps, round 3: the map holds only the head layer variable that `RuleError::Placed` prints, the one printable name. The coverage list found every other quarantine reason prints no variable; `IllTyped` is left out because it's compiler text with no rule to map. The stored half stays (option A over B): the format, the read path and tolerance of a corrupt map are kept, even though a locally committed rule on this release almost never writes a map (commit refuses a head layer variable). Why: #1056, the maintainer's design, keeps the map beside the rule; it's built and tested; and it costs about 0% here. Numbers against 5090318bf: rule-install without a printable variable +0.02%, every other row within +0.13%. Rules that do carry a map cost +9.3% (~148K instructions per rule), stated in the PR. | source maps PR, #1056 |
| Follow-ups session, 2026-12-21 | #1182 (#1177 fix) is breaking (`fix(notation)!:`). A concept written first whose record doesn't fit the claim a later macro use holds (`{:y ?x}` over `(:k/a {:x natural})`) was accepted on the base, through a second claim the concept inferred for itself. Now both orders refuse it with the existing "no claim of `:k/a` with its record" error, and nothing is written. Rules stored from an earlier accepted check keep deriving; only re-checking that document is refused. Two macro uses that declare one name, with a concept between them, silently replace the earlier claim. That is the same defect as #1180 and is fixed there, by refusing a claim that would replace another. | #1182, #1177, #1180 |
| M1.2 session and coordinator, 2026-12-21 | Source maps carry only the names that a report about a stored rule can print: today RuleError::Placed's layer variable, plus quarantine reasons and every other place that shows a stored body with names, each covered or recorded as left out. This narrows #1056's "every reference and variable". A rule with nothing to name writes no map fact. Why: after laid maps moved to an in-memory side table (rule-overlay back to +0.60%; other rows within +0.19%), rule-install was still +14.48%. Almost all of that cost is the tree write of the extra fact, which no smaller encoding avoids. The encoding stays keyed and extensible. If rules that do carry a map still cost well over 1% per rule, that's reported to the maintainer as the price of the feature. Proposed perf scenario (not added): notation-install. | source maps PR (wip/m1.2-source-maps), #1056 |
| Coordinator on the M3 session's proposal, 2026-12-21, after C5-2 review 3 | C5-2 is split. Three reviews found problems of one kind: the precise typed analysis (node = relation plus read type) reaches the analysis, the fixpoint and incremental retraction. **C5-2a** lands first: rules are looked up by identifier and type, and the analysis is conservative. A program that reads one relation under two types inside a recursive component is refused at the check, with a specific error naming the relation and both types. A peer-synced rule in that shape is quarantined and reported, as `Unlike` was. Member tables keep raw rows, so the fixpoint is unchanged. A non-recursive program may read one relation under two types. **C5-2b** follows: the precise typed analysis, which lifts the refusal. It starts from wip/m1.2-c5-2 (f66a51246 and the review-3 work in progress) and must pin review 3's two findings: retraction comparing converted with raw values, and cycles through keyed-collection entries. | C5-2a PR, C5-2b |
| M3 session, 2026-12-21, to confirm, on C5-2a's refusal | "Two types" means more than one explicit type among the relation's rule heads and its reads inside the component. Untyped heads and reads are not counted. Integer and float count as two: they meet for reads, but a shared member table would hold unconverted rows (review 2's blocker), so the conservative cut refuses them in recursion too. The analysis graph keeps one node per relation, and the walk resolves every type's rules for it, so no cycle is missed. A cycle the union graph finds across two types is the refused shape, not an invented cycle. | C5-2a PR |
| Follow-ups session and coordinator, 2026-12-21 | #1177 is fixed by running `infer` in two passes: first declare every claim a deriving tree's expansion holds, then infer the concepts. The declared claim wins in either order, nothing stored changes, and it isn't breaking, since only a document that was refused becomes accepted. #1180 is separate: a later document's macro use silently replaces an earlier document's inferred concept claim, and that concept's select then answers []. The call is to refuse the later document at the check, like `Unlike`, with an error that names the concept. A peer-synced equivalent is set aside and reported on the read side, never a silent swap. | #1177, #1180 |
| Coordinator, 2026-12-21 | C7 item 3 (#1179) passed focused review 6 (the three-level fix matches `Core::read` on all 28 probe rows). It stays a draft on feat/macros and does not land there first: landing it would move feat/macros under the feat/macros → integration merge in progress. After that merge, it merges the integration branch in, deletes the older-spelling code (keeping skipped rules about syntax fed into `spoiled`), gets one more review, and retargets to feat/notation-integration. The older-spelling gaps stay recorded, not fixed. | #1179, #1167 |
| Coordinator, 2026-12-21 | #1177 (a concept written before the macro that holds its claim is refused as "fits more than one definition", while the reverse order is accepted) is a defect under "what is accepted runs": acceptance must not depend on declaration order. The follow-ups session fixes it on feat/notation-integration with a test for both orders. | #1177 |
| M3 session, 2026-12-21, to confirm | feat/m3 (02d28b153) is merged, not rebased, into feat/notation-integration after #1172. The only conflict was CHANGELOG.md, resolved by keeping both sides: the integration branch's entries first, milestone 3's two older entries (#1116 and the windowed keyed list) after, with no dated section touched. The merge type-checks; CI runs the suite. C5-2 merges feat/notation-integration next and targets it, as do C5-3 to C5-5. #1169 is filed for the run-time cycle fallback, which sets aside a rule by a different choice than the analysis makes. | #1176, #1169 |
| M1.1 session, 2026-12-21 | #1120 rework (#1145, option 1): a number read compares by value (`same_number`), not through the constant's or bound value's type, everywhere it was read through that lens. That covers unify_leaf, only.rs, fixpoint `agree`, the selection bind, the corpus point scan (`is(4)` is the exact range of 4), the cardinality-one no-op (asserting 4 over a stored 4.3 now writes) and induce. `Value::reads_as` is removed, which breaks the corpus API. Why: one rule identity answers one way whichever spelling (1 or 1.0) a branch read first. Out of scope, as follow-ups: comparison bounds still read through the bound's type (`<= 3` admits 3.5), and the planner's `exact` flag cleanup. `any` beside a plain `float` read stays refused as Unsupported (noted on #1100). Accepted divergence: a peer's 4.3 stored under an `integer` claim misses a constant read `4` but shows as 4 to a variable read. This affects only mistyped peer data, against #1145's cross-branch collision. The branch builds on #1168's head and will merge the integration branch once the carry lands. | #1120, #1145, #1100 |
| Macros session, 2026-12-21 | C4 dormancy review 3 passed with no must-fixes. A dormancy record can't go stale: records are keyed by head revision plus tree, and only an exact scan or a carry from the link's own base and its own revokes writes one. When the 8-head window evicts the parent, nothing is recorded and the next effect rescans. Probed by eviction, 14-link chains, a diverged pull, amends and resets on both providers. Cost is about 1.3K instructions per commit (~0.009%), bounded; declaring commits stay flat with many revocations (4.0 ms at 20k). The coordinator judges this negligible under the maintainer's perf stance, provided no existing Perf row regresses. The proposed effect-dispatch perf scenario is in the PR body, for the maintainer. | 8cfe94174, C4 dormancy PR into feat/notation-integration |
| Coordinator, 2026-12-21 | After #1172 landed: #1168, already armed against feat/m1.2, lands there and is carried into feat/notation-integration by one clean merge PR. #1166 was retargeted to the integration branch by its session; it keeps its checks on head b0ea43801 (the bases differ only by a CHANGELOG entry and #1166 merges cleanly) and lands as a merge commit, not a squash, so main's history stays an ancestor of the integration branch and #1022's final squash diffs cleanly. Every other open PR (#1151 first) is retargeted to feat/notation-integration and merges the integration branch in before it is marked ready. | #1151, #1166, #1168, #1172 |
| M1.2 session, accepted by the coordinator, 2026-12-21, amending the source maps storage call | The first build cost rule-install +27.5% and rule-overlay +5.9% (two extra facts per rule as a separate `source:` entity; laid rules writing maps into the overlay). Amended: the map is one fact, `dialog.source/names`, on the subject entity itself (`rule:<h>`; several maps are several values, the smallest valid one is shown; the attribute stays subject-neutral for macros); a laid rule keeps its map in memory; no fact is written when the map adds nothing (all names equal their stored names, or a Rust-built rule); retracting the rule retracts its maps. A hand-written `dialog.source/*` fact is refused (ReservedRelation); a corrupt peer map is reported under `dialog.source/invalid`. Older replicas: sync has no reserved-attribute check and rule discovery reads only `dialog.rule/*`, so maps are additive. | source maps PR |
| maintainer, 2026-12-21 | All notation work consolidates into feat/notation-integration and lands on main at the end as one squash merge (#1022); no piecemeal merges into main. #1172 folds feat/m1.2 into it (tree = feat/m1.2; #1104 replaced by #1164's gated hold); feat/macros and feat/m3 follow by merge. Perf: what matters is that the notation does not degrade main beyond a negligible amount; a cost that is inherent and unrecoverable after a real attempt is accepted and listed for later general perf work (first case: #1050's decimal cost on rule-overlay/ranked/pinned in #1166, re-recording those three rows approved by the maintainer on 2026-12-21 after a recovery pass left +0.9%, +1.1% and +0.4% against the base's own sweep). | #1172, #1022 |
| coordinator, 2026-12-21, on #1167 (raised to high) and unrule of an absent rule | A concept checked but never applied counted as installed, so a later document selecting it was accepted and answered empty (also via `Host::open(install=false)`): an "accepted, then fails silently" defect. Fix on feat/m1.2, before #1127: a check keeps what it would define in `Checked`, `Analyzer::applied` commits it after a successful apply, every host calls it, and a host that reopens without applying marks in force only what it confirms the branch holds. Tested: a select of an unapplied concept is refused at the check or answers rows, never accepted-and-empty. `(retract rule:<entity>)` for a rule the branch doesn't hold is a no-op reporting it took nothing (as #1140), and writes nothing. | #1167 |
| macros session, accepted by the coordinator, 2026-12-21, on C4 dormancy review 2 | The dormancy cache is a superset filter: carried over every commit, added to on revoke, never removed on declare, and confirmed by the exact per-identifier probe before an effect is called dormant; only pull, merge and open rescan, once, linear in what is held. So a peer's many revocations don't grow each declaring commit's cost. Mirror of the replay rule: a fact pulled while awake but not yet induced when a local revoke commits never fires (documented and pinned). A trigger spelled non-canonically must not sleep unreported. | C4 dormancy PR |
| M3 session, accepted by the coordinator, 2026-12-21, on C5-2 review | A typed member table converts rows under the member's type at fixpoint projection (an integer occurrence never reads Float(2.5); answers don't change when a program becomes recursive). RuleRegistry matches the session for a typed root no body reads. Diagnostics print the relation name, not `on:x/v@5`. Attribute premises still read the relation untyped, so a program stratified across two types but written with attribute premises is reported as a cycle (real as evaluation stands); the CHANGELOG claim is narrowed and the answer pinned, and a typed `is` term as a typed read moves to C5-5. The run-time cycle fallback's order-dependent choice predates C5-2; issue to make it deterministic. Byte costs on subscribe-* and concept-optional are recovered, or brought to the maintainer. | C5-2 PR |
| Macros session, accepted by the coordinator, 2026-12-20, on C7 item 3 (one definition per word) | `Error::Definitions` part **superseded** by option U (maintainer, 2026-12-21, row "Macros keep every matching expansion") (definitions in force are candidates); `Error::Unnamespaced` stands. Was: New `Error::Unnamespaced` (a bare macro word in a document's syntax rule) and `Error::Definitions` (two or more definitions in force, each listed); `Reserved` stays for `dialog.` names, `Twice` for two forms of one document, `Builtin` for built-ins like `view/html`. A document redefining a prelude word gets Unnamespaced (D2); a namespaced collision is D1 (none exist; pinned via `Rules::of`). A definition is all the clauses one document writes for a word; the same clauses resubmitted (compared by printed text) are the definition in force. In memory the refusal lands on the new definition; for a peer's stored definitions (item 4) it moves to uses. The older spelling and host-registered words (`Analyzer::with_macro`) are exempt from D2 but count for D1. A refused document (any refused clause refuses its word whole) defines nothing. An accepted check is the analyzer's commit point (there is no apply hook), and a later accepted document's definition of a word replaces the earlier one whole, as concepts do, so an author can edit and re-check; `Definitions` is for two definitions in force at once. The replacement holds whichever spelling either document uses (both spellings in one document stay refused); no table blocks a word for the analyzer's lifetime. Any bad or skipped clause spoils its whole word, and a spoiled redefinition leaves the earlier definition in force. From review 4 on, defects only in the older spelling are recorded, not fixed: that pipeline is deleted when feat/macros merges into feat/notation-integration and never reaches main. That an accepted but never applied document still defines (for concepts and macros alike) is a follow-up issue. | wip/macros-one-definition |
| Decimals session, accepted by the coordinator, 2026-12-20, on merging main into feat/m1.2 (#1166) | `number:` includes decimals on feat/m1.2 too, following #1050. Keying by the written name proved not small (the type is a bit set once parsed, and reading old three-type sets as `number:` would widen explicit sets too), so: a field or attribute declared `number:` is stored by name, keeps its identity and now reads decimals; a typed variable or `type` constraint is stored as a set, so the same rule written now gets a new identity, and a resubmitted one runs beside the old one until retracted (`upgrade_rules` does not merge them; Compatibility bullet). The notation prints a decimal as the float that is the same number, and as `…` (refused by printed) when none is, since the target notation has no decimal type. Semantic conflicts fixed in the merge: stored `decimal: >= 0` bounds, `<= inf`, `sized_view` leaving out `decimal:N`, the place-limit check on layered writes, decimal constants keyed as numbers. | #1166 |
| M1.2 session, accepted by the coordinator, 2026-12-20, on source maps storage (#1056) | A source map is not part of a rule's identity (two authors of one canonical rule keep one `rule:` entity). It is its own entity `source:<hash of (subject, map)>` with `dialog.source/of` (a `rule:` today, a stored macro later) and `dialog.source/names` (stored name → written name); spans are left out of v1 (no document text is stored to point into). Derived in dialog-query from `Authored` at encode time, written in the rule's install commit, retracted with the rule, and read only on refusal paths; with several maps the smallest `source:` entity is shown. No map prints the stored name as today; an undecodable map is ignored for display and reported, never fatal. Additive: nothing rewritten, both directions readable (to be verified on an older release's arrival path; if it refuses unknown dialog.* attributes the design changes). Zero cost on dispatch; commit rows that install rules measured, recovered past 1%. | feat/m1.2 |
| M1.2 and macros sessions, accepted by the coordinator, 2026-12-20, on source maps (#1056, #1055) vs C7 | Boundary. M1.2 owns: the stored definition with its source map beside it, the map format, reading the map back in refusals (`RuleError::Placed`, `dialog.rule/error`, printed bodies), and #1055's fold-helper hash check. The map is built from what the expander produces (the resolve phase's written names, `Written`'s spans). Macros owns patterns, bindings, `Expansion`, `locate`, the built-in macro interface, and any hook in `phase/expand.rs` or `analyze.rs` (on feat/macros; M1.2 stays out of those two files). A binding that needs its own span goes to macros. The map format is independent of rule vs macro, so C7 item 4 (stored macros as source bytes, D5) reuses it. | feat/m1.2, feat/macros |
| M1.2 session, accepted by the coordinator, 2026-12-20, on R17 | R17 (port `view/html` record heads) is done: no `(view/html (?x :a/b {:html …}))` record head remains in code, examples, CHANGELOG or NI; the record-head refusal and `Error::Unmarked` are pinned in display_macro.rs. The ~115 `{:html […]}` heads left on `deduce`/`concept` are the separate accepted form of NI row 612 (a rule drawn like a view, holding no handler) and stay, so the tests keep covering it. | feat/m1.2 at 1c670fa49 |
| M1.1 session, accepted by the coordinator, 2026-12-20, on merging feat/m1.1 into feat/m1.2 | The merge found that feat/m1.2's select wrote a number tie into the read (`(?x = 3)` matched 3.5) and skipped #1114's check for a tie its read can't hold: fixed in the merge (`closed_select` keeps a number tie exact when a read reads the class; a class tied only into comparisons still takes the constant). The remaining select/deduce disagreement is the engine matching 3.5 through the integer lens (#1145). First recorded as (a), the engine fix as its own commit in the merge PR; changed to (b) the same day: `Value::reads_as` is the intended numeric lens, used for query constants, the only.rs election winner, selection, fixpoint, canonical forms and cardinality-one no-op checks, so changing it is the full #1120 rework, with its own CHANGELOG entry and perf check of the rule and query scenarios; and the select half already failed on feat/m1.2 (`closed` substitutes the 3), so it is not a regression of the merge. The merge keeps deduce == {x:1} exact and drops the select == deduce half, with the test doc naming #1145 and #1120 and the PR body saying so. Corrected after #1168's review: the select's 3.5 came from the closure not counting the select's own head read, not from the lens; with the head counted, select == deduce is restored verbatim in #1168. #1120's engine rework is still needed where a number is written into a read (a concept closed with Keep::Nothing, a stored rule's constant, a written pattern `(?p :a/f 3)`), and its first test uses one of those. On `unless` (first decided as refusing everywhere, reversed the same night after #1168's re-review): the merge does not narrow what feat/m1.1's deduce accepted. A number tied to a variable read under `unless` by a read that cannot hold it is accepted in the tied deduce and select and answers the right rows (`(?p :a/i ?x) (unless (?p :a/n ?x)) (?x = -3)` matches x:3: "integers that aren't naturals" is a plausible intent, and refusing a satisfiable body buys no safety). closed_select does not count reads that occur only under `unless`. The literal spelling and the concept keep their existing refusals (they predate the merge); #1171 decides consistency for all spellings, leaning toward accepting the literal too. #1120 then retargets feat/m1.2. In #1120, exact means `same_number` after the read's claim type has viewed the stored value (not the constant's type), and the cardinality-one no-op check follows the same rule (asserting 4 over a stored 4.3 writes), with a test and a CHANGELOG line, so matching and no-op detection never disagree. The conflict resolutions get an independent review before the merge. | wip/m1.2-merge-m1.1 |
| decimals session, accepted by the coordinator, 2026-12-20, on #1050 (merged into main as 206fee02b) | `MAX_DECIMAL_PLACES` = 271,291 is one named constant; a local commit's own write past it is refused (InvalidValue, through a branch and a snapshot), and `decimal:`, `decimal:N` and `integer:` reads omit such a number on every peer (float, number and untyped reads see it). Facts a rule derives are not refused, since refusing a peer's number in the induction lag would block every later local commit, so that copy lands and reads omit it. Decimal formulas and decimal sum/avg leave out an over-limit operand, matching the read that omits it; a formula past the work limit gives no row, not an error. Arithmetic itself has no place limit. Composite members aren't checked at commit, since nothing reads them through a decimal type. Set-aside report: #1159. | #1050 |
| macros session, accepted by the coordinator, 2026-12-20, on C4 dormancy | Dormant means revoked, never "no declaration" (D2 writes none at install). `Transaction::revoke` withdraws a declaration and writes `dialog.attribute/revoked` on the attribute's entity; a claim with no stored declaration can be revoked. Per identifier (not per type, since `dialog.rule/trigger` stores only the identifier and adding the type would move every effect identity): declared, revoked (dormant) or neither (live); a declaration wins when both stand, so replicas agree after a concurrent revoke and reassert (add-wins, as in an observed-remove set); `declare` withdraws a revocation, `undeclare` withdraws both. Computed at dispatch from the facts, with staged writes laid over the branch, never stored as a marker; reported by `dialog.rule/dormant`, answered like quarantine, and not listed as `dialog.rule/error`. No replay on wake, narrowed after review 1: a fact an induction has already seen while the effect was dormant never fires; a pulled fact not yet induced when the effect wakes fires at the next induction, since each replica induces at its own commits (Postgres `DISABLE TRIGGER` matches only for what is already processed, having no lag). `declare` and `undeclare` withdraw every revocation of the identifier, and a revocation on another entity is reported. The path with no revocations must cost nothing: a per-head "any revocation?" bit in the rule cache skips the probe. For the maintainer when the notation spelling lands: "revoke" already means deleting an effect (#1140), so a one-operand `dialog.n.revoke` meaning suspend would overload the word. No identity moves. An app writing `dialog.attribute/revoked` gets ReservedRelation; revoking a `dialog.` attribute gets DeclarationError::Reserved; an effect installed with a revoked trigger is accepted dormant and reported. A peer's malformed revocation revokes nothing and is set aside with a reason. An older release ignores revocations and keeps firing (R2). The notation spelling, `(retract (claim (…) :id))` expanding to #1140's `dialog.n.revoke`, waits for C5-4 so that an applied notation `claim` declares, since a revoke no document could undo would be accepted and then never run. | wip/m1.2-c4-dormancy |
| follow-ups session and coordinator, 2026-12-20 (he is back and forth), on #1151 | A select's `(max ?v)` or `(min ?v)` head folds the select's rows only over plain premises: single-relation reads with no layer and no optional value, formulas applied by name, and equalities of variables or of a variable to a ground value. Any other premise with a fold head is refused at the check, naming the premise and the plain form; it does not silently keep the old reading (coordinator: no silent fallback, and widening later is compatible). `_` as the head subject is refused, where the old reading elected across every subject. Only max and min fold; sum and count in a select head stay refused. Fold claims must not grow with every distinct select text: a head fold's claim is declared for its own document only and forgotten when the next begins (chosen over keying by shape, since lifting constants into parameters would change what the laid rule groups by). Its cost is the laid rule's compile and evaluation (about 6 ms for 50 folds over 200 facts, where base answered nothing); there is no like-for-like base cost to recover. Read folds in premises still keep a claim per distinct relation, which predates #1151 (follow-up). | #1151 |
| maintainer, 2026-12-20, on #1050 (decided, not to confirm) | A decimal or integer read omits a number too long to have passed the local commit (the same named limit the commit refuses at), rather than rounding it by its leading digits: the row is set aside, the same number everywhere, and belongs in the set-aside report once that exists (issue to follow). R69's "infinity is the only number a decimal read filters" gains this second case. The guide's wording, that a decimal read rounds down "just as an app reading whole numbers does", is accepted. The merge strategy is left to the coordinator: #1050 lands on main once re-reviewed and green, then main is merged into feat/m1.2 early so the dialog-corpus number conflicts are settled now rather than at the end. | #1050 |
| M1.2 session, accepted by the coordinator, 2026-12-20 (he is away), on #1155's review | (1) A fold (`count`, `distinct`) lifted from a direct unmarked read lifts with `:in :memory`, like every other unmarked direct read, so it no longer elects across layers. (2) A placed shape (view or concept call) read with a variable layer (`:in ?l`) is refused at the check, since it would answer one arbitrary layer; a constant layer stays supported. This narrows C1 part 4's "layered reads of placed shapes are supported" to constant layers. (3) Declaring a claim whose name ends in `!` is refused at the check: the agreed notation puts no `!` on a declared name, and it would now write memory and sync as a command. Resubmitting a pre-#1155 induce rule adds a second rule beside the old one and both fire; the CHANGELOG says how to find and retract the old ones (retract before resubmitting). | #1155 |
| M3's C5-2 worker, accepted by the coordinator, 2026-12-20 (he is away), on C5-2 | A typed read finds a rule when the rule's head type is the same type, when both are numbers (one band; an integer read sees a float rule's values by floor, as it sees a stored float), or when their value shapes meet; a read or head with no type matches every one, as before. Rules are filtered at lookup; the `derives` index, rule identities and stored keys don't change (D6). The dependency analysis was first left per relation; review found that wrong (a recursive fixpoint drops the other type's rules, a real negative cycle can be missed, and a false one can set aside a peer's good rules), so an attribute concept's analysis node becomes the relation plus the type it is read under, each node holding exactly the rules that read evaluates; an untyped read keeps today's `on:` node, so untyped programs are unchanged (M3, after review; one node per relation holding all types was rejected because it still invents cycles). `Unlike` is removed from the engine (never in a release, and its reports are computed rather than stored, so no replica holds one). An untyped cardinality-one read still elects one value across types until C5-3. Perf: every scenario lands within base's range; rule-point's +184 bytes comes from the enum layout once the variants went, and was not hidden with a dead variant. | wip/m1.2-c5-2 |
| M1.2 session, accepted by the coordinator, 2026-12-20 (he is away), on C1 part 4 | (1) A read naming one layer evaluates within it even a body whose every member names its own layer: each member keeps its layer, and the deduction lies in the layer read. Without this, an unmarked read (now memory) of such a definition answers nothing; the bound-layer UnorderedLayers case now answers rather than failing. (2) A recursive relation read with a constant layer reads its fixpoint as a bare read, ignoring the layer, rather than failing at run time; this is the same gap as #1148. (3) Induce rules whose unmarked premises now mean `:in :memory` get new identities (12 of 53 fixture rules). A stored old rule keeps its old meaning and identity, so authors retract it before resubmitting. Stored rules are never reinterpreted. | #1155, R45 |
| M1.1 session, accepted by the coordinator, 2026-12-20 (he is away), on #1114's review 10 | A variable read as one number type and tied by `=` to a constant that type can't hold, such as `(?p :a/i ?x) (?x = 3.5)`, is refused at the check in every form. On the base it was accepted and concluded a wrong integer 3. This is a new refusal in m1.1, but it replaces a wrong answer rather than a working one. It is check-time only, so stored rules still load. | #1114 |
| macros session, accepted by the coordinator, 2026-12-20 (he is away), on C4 PR B | A premised top-level assert or retract is refused at the check (`Error::PremisedWrite`, before expansion, macro-produced writes included); `assert*`/`retract*` with premises are retired too; a premised write with a `label: value` term gets PremisedWrite. Old-form rules from peers still load and fire. In app fixtures and tests, a named premised write became an `effect` (9 identities moved: grocery flip; haiku-todo add, mark-done and retitle; five in chat), and an unnamed one became the exact core `induce` it expanded to, so its identity holds rather than taking an invented name. Docs and guide examples show the named `effect` instead, since that is what users copy. | #1154, R58, OQ8 |
| follow-ups session, accepted by the coordinator, 2026-12-20 (he is away), on #1130 | Refining the earlier "refuse assert, allow retract" call: a write of the attribute a concept or view derives into is refused at the check (`Error::Derived`, naming the relations it reads). This includes a retract through the claim. A primitive retract stays allowed, as the way to clean up an older stored fact (R2). A channel send of that relation is let through, since the host re-checks a handler's send each time it fires and refusing would break handlers accepted before the concept existed. An inductive rule kept before the concept was defined keeps firing. | #1130, #1097 finding 4 |
| M3 session, ruled on by the coordinator, 2026-12-20 (he is away), on C5-1 | (1) D2 amended: declarations are not written at rule install (that cost rule-install +67% in bytes). Only `Transaction::declare` and the C5-4 upgrade write them, so C5-2 must not rely on them before C5-4. (2) `Ranking` counts numbers of different types that compare equal as listed, matching the reference hash (R78). (3) The ~30-byte-per-commit cost on commit-rows (0.001%, inside the gate's slack) is not accepted: under the no-regressions rule it is recovered before merging, by folding the pointer into an existing rare allocation or into the asset batch if that is atomic with rules, never by moving declarations outside the transaction. Done: one `Option<Box<Rare>>` holds the layer shares and declarations, so the staged state is 16 bytes smaller than base and commit-rows is about 7 KB below base. | #1150, C5 plan D2 |
| M1.1 session, accepted by the coordinator, 2026-12-20 (he is away), on #1114's review 8 | A `deduce` is closed over its `=` equalities as a rule and a concept are, so all three forms type and conclude a tie alike (a tied float-read concludes 3 in each, not 3.0 in one). This lands in m1.1 even though it brings deduce one refusal (a number tied across two number types) that rules already have: #1114 itself introduced the divergence, and leaving it would make two spellings disagree. Deduce refusals now name the closed premise (message regression, #1147). A newly compiled deduce with `=` may get a new identity: a stored one keeps its body, so retract it before resubmitting. Narrowed after review 9: a deduce is closed over variable-to-variable ties only. A tie to a number stays an exact `=` premise and is not substituted into the read, because substituting made the deduce read a stored 3.5 as 3 (#1145). Rule and concept keep their current closure, so their identities stay put, until #1120's m1.2 rework makes constant reads exact. The primitive `(deduce {:when … :assert …})` spelling is not closed (#1152). | #1114, #1145, #1147, #1152 |
| coordinator, 2026-12-20 (he is away), on #1138's fixes | (1) #1138 took the fallback for recursion: a member reading a relation derived on a cycle isn't rewritten, so a recursive concept read `:in` a layer answers as it did before #1138 and never fails at select (issue #1148). (2) A failed rewrite is a visible `EvaluationError::UnlayeredRule`, never a silent old answer. (3) A body whose every positive member names its own layer, read `:in ?layer` with ?layer free, keeps its current behaviour for v0.6: it isn't rewritten, and its optional and unless members test every layer. This is pinned and documented, not refused, since refusing it would break a working read. The consistent semantics, ?layer ranging over every layer with each evaluated within it, goes to an issue. | #1138, #1148 |
| coordinator, 2026-12-20 (he is away), on a finding from #1130 | A concept's relation answers only what the concept derives. A stored fact on that relation's attribute, from a peer or from before writes were refused, is set aside for the concept's read and reported through the set-aside path. It never hides or replaces a derived row (data never breaks a working system). Retract can still remove such a fact, for cleanup (R2). Read-side change, taken after the select-head fold. | #1130 follow-up, R2 |
| coordinator, 2026-12-20 (he is away), on #1120's review 4 and #1145 | A numeric constant in a read is compared by exact value at every match site (pattern, election winner, fixpoint, selection), so `(?p :a/f 1)` and `(?p :a/f 1.0)` are one rule with one behaviour, as their shared identity already says (R78). Stored rules then answer exactly after the upgrade, with nothing to retract and resubmit; this replaces that migration note in the #1120 row. A stored rule stops matching a stored 1.5 for a written 1, which is the bug fix. Lands on feat/m1.2, since the C3 split sends behaviour changes there, after #1114 merges into m1.1 and m1.1 into m1.2. Rejected: identity that tells number types apart (a storage migration for no gain), and caches keyed on body bytes (equality stays wrong). | #1120, #1145, R78 |
| macros session, accepted by the coordinator, 2026-12-20 (he is away), on C4 PR A | (1) A name is stored only on an effect, meaning an `induce` with `:on`. An `induce` with `:name` and no `:on` compiles as before, so existing rule identities hold. (2) `:name` on a `deduce` stays accepted, but `:on` there is refused (`Untriggerable`). (3) `:on` matches a `:when` premise's relation as written or as resolved, and the resolved attribute is stored. A short name resolving two ways is refused. (4) A malformed `effect` is refused by prelude refusal rules. (5) Revoking nothing is not an error. (6) A revoke's trigger resolves through the claims, so `!` works. (7) A peer's stray name fact is reported as `Did::Strayed` and not acted on (R2). (8) The revoke word `dialog.n.revoke` is named through `dialog_query::notation`, like every `dialog.n.*` name (reversed from "internal to dialog-notation" when `laid_families` failed). Amended after review: `:name` without `:on` gets a warning at the check, not a refusal, because a revoke can't reach that rule. A revoke reports what it took, even if nothing. A document that both revokes an effect and retracts the same rule by entity is refused at the check, rather than failing at apply with NotARule. | #1140, Q7, Q8 |
| macros session, accepted by the coordinator, 2026-12-20 (he is away), on #1108 | For a document of many heavy forms, check_forms may be more lenient than check: with 5 good and 20 slow forms, check refuses all 25 and check_forms keeps the 5. Restated after review 14 as three guarantees, since which forms check refuses in an already-refused document depends on draw order: (a) if check accepts the whole document, check_forms accepts every form; (b) check_forms's total fuel is at least check's; (c) when check refuses no form for fuel, and neither check nor check_forms refuses a form as Twice, check_forms refuses every form check refuses (narrowed again after review 17: the expander's retry loop can leave a stale twin entry whose Twice was replaced by Ambiguous, #1157, pre-existing); if review 18 finds another lift not caused by fuel, (c) becomes only "fuel never makes check_forms lose a refusal check makes for another reason", and other rerun discrepancies go to #1157's line of work, since #1108 is about bounding fuel; when check refuses forms for fuel or as twin definitions, refusals that follow from them (for example a select whose concept's defining form ran dry, or a rule reading as an attribute what a refused twin declares a concept) may be lifted form by form (corrected after review 15; narrowed after review 16 for twins, whose rerun predates #1108, rather than changing check_forms). Fuel refusals are told apart by their message text, which today comes only from the two `spent` functions; a unit test pins that a fuel refusal says "fuel" and a step-bound Endless doesn't, so a rewording fails a test. A structured kind on Endless was rejected for now because it changes the public error API. check is the document-level gate; check_forms judges each form and sets aside the bad ones. Its walk cache lives only within one check_forms call and is keyed on the rule definitions in force, not just their names. If the refusal chain's remaining cost (8.3 s against a 3.2 s control) isn't cheap to fix, it goes to an issue rather than holding #1108. | #1108 |
| coordinator, 2026-12-20 (he is away), on C1 part 4 | Refined the same day to (A'), so that #1138 and R45 both hold. An unmarked read evaluated directly (select, an induce, assert or effect premise, a page's top-level read) means exactly `:in :memory`, for every relation, stored or deduced. An unmarked member inside a definition's body (concept, view, deduce) means the layer the definition is read in, so it is filled by the within-layer evaluation; a placed-shape call applies the call's layer to the callee's layerless members; a member naming a layer keeps it at every depth. So an unmarked select of a concept is evaluated within memory, and a view whose body facts live only in the session is not seen by an unmarked read: write `:in :session` or `:in _` there. Layered reads of placed shapes (views, shaped rules) are supported, not refused. Rejected: deduced rows in every layer plus memory's stored facts (two meanings for one read), and unmarked reads still electing (R45 not done). Prior art: SPARQL default graph versus GRAPH. Lands after #1138; 136 tests in 41 files port. | R45, C1 part 4 |
| coordinator, 2026-12-20 (he is away), on #1138's review | A recursive concept read `:in` a layer is evaluated within that layer, cycle included, as the engine-wide call says. If that doesn't fit #1138, a recursive concept keeps exactly its pre-#1138 behaviour: accepted, same answers, documented in the CHANGELOG, with an issue filed. It is never accepted at the check and then failing at select (what is accepted runs). A failed rewrite is never a silent fall back to the old answer. | #1138 |
| M1.1 session (#1114) and #1131, accepted by the coordinator, 2026-12-20 | (1) Two facts that may both be missing, across number types, are refused for a new rule at the check, at any nesting of `option` (typed from the reads, not a pattern scan); a peer's stored rule of that shape keeps answering through the lens as before (no regression), and setting it aside and reporting it goes with the C3 refusals on feat/m1.2 (an issue). (2) Retraction by pattern, `(retract (s :a _))`, retracts every matching fact; a variable, `:in _` and `_` inside a collection entry stay refused for now, since allowing them later is additive; also refused at the check: a `_` nested in a value (it failed at apply once a matching fact was stored), a concept or derived relation, an induce mixing a pattern retraction with an assert, and a `_` entity with more than one field (#1137 filed: retracting a relation another rule deduces into is a silent no-op, predating the PR) | #1114, #1131 |
| M1.1 session (#1120), accepted by the coordinator, 2026-12-20 | A whole number written in a read of a `float` claim is resolved as that float, so `(?p :a/f 1)` no longer matches a stored 1.5 (it matched through the whole-number lens, which rounds down); one rule for written numbers, `=` and keyword ties and the closure; premises are not rewritten. Follows R41(4) (a literal takes the type its use needs) and R78 (a read reads through its claim's type). A rule stored by an earlier release keeps its identity and its whole-number lens (rule identity hashes `1` and `1.0` alike), so to change it, retract and resubmit | #1120 |
| coordinator, 2026-12-20 (he is away), on #1108's fuel version | Macro matching is bounded by fuel (one meter at every matcher and template-filling step, comparisons and copies costing bytes, the prelude exempt, a grant per walk and per part); the grant is not raised to ease badly ordered set patterns (about 20 uses of one against 61 members per document), because that would raise an attacker's time per use by the same factor; instead, as a follow-up, a set pattern's members are ordered at definition so members holding constants are tried first (as a query planner picks the most selective join first), making the author's order irrelevant; only members that cannot overlap (their patterns do not unify) and share no variable unbound at that point are reordered (the macros session's correction: `[:id ?x]` and `[:ref ?x]` bind ?x differently by order), since those commute, so no expansion changes; overlapping members keep the author's order, and making set matches order-independent with ambiguous patterns refused is left to him as a later, breaking option. `check_forms` gives each form a guaranteed base (WORK/8) plus one shared overflow pool (the document's work) that any form may draw on once its base is spent: a lone form gets what `check` grants it, so one text gets one verdict through either entry point; forms within their base cannot be starved by bad ones; an attack costs about 2.2 ms per bad form plus about 0.2 s once (giving every form a lone document's whole budget instead cost 74 ms per bad form, about 27 minutes for a 1 MB shared notebook). Prior art: Kubernetes requests vs limits, cgroup CPU guarantees with burst | #1108, #1127 |
| macros session (C4), accepted by the coordinator, 2026-12-20 | An effect's `name` and `trigger` are fields of its `induce` body, so they are part of its content address (absent, omitted: existing rules keep their identity; one body under two names is two rules); stored as `dialog.rule/name` and `dialog.rule/trigger` in RULE_STORAGE, derived from the body (a peer cannot rename a rule, which would make it another rule; a stray `dialog.rule/name` fact a peer writes is held until a commit settles that entity, so revoking reads the name from the decoded body, never the index fact) and an application's direct write is refused as reserved; a trigger the rule's `when` does not read is refused (#1125); an older release sets such a rule aside as `dialog.rule/invalid` (R2, R3) | `wip/m1.2-c4` |
| coordinator, 2026-12-20 (he is away), on #1108 | If counting macro-matching work at its call sites keeps leaking (seven reviews found a new hole each), it is replaced by fuel: one deterministic step counter decremented in the matcher's and the expander's loops, template filling included (#1123), with copies costing their bytes, under the same document-wide budget. Prior art: wasmtime fuel, EVM gas, Lua's instruction-count hook. The macros session moves to C4 meanwhile | #1108, #1123 |
| coordinator, 2026-12-19 (he is away), on M1.2's follow-up to the concept-layer call | Evaluating a concept within a layer is engine-wide: any deduced relation read naming or binding a layer is evaluated within that layer, so a deduction whose premises lie in different layers answers in none of them for such a read; reads naming no layer keep "a deduction lies in the topmost layer it cites" (a supervising session's call, notation-integration §6, never his). This also ends the run-time `UnorderedLayers` failure of a `:in ?l` read (notation-integration §5). An `unless` member is tested within the same layer; a member naming its own layer keeps it; a body member `:in _` is treated as unmarked until storage can tell them apart (an issue to file). Rejected: concepts only (the engine cannot tell a concept from a `deduce`, and the two would read layers differently); a stack seen at L (a concept `:in :session` would answer what the relation read does not). Prior art: SPARQL `GRAPH ?g { … }` and `FILTER NOT EXISTS` inside it Implemented in #1138. Known gap, issue #1139: a body member written `:in _` is stored as a blank, like an unmarked one, so within an outer layer it is filled by that layer instead of electing across every layer. Kept as pinned for v0.6, since telling them apart changes what a rule body stores (rule identity, older releases); the encoding and migration are left for the maintainer. | M1.2 session, `wip/m1.2-concept-layer` |
| macros session (#1108), accepted by the coordinator, 2026-12-19 | Macro matching has one budget per document: work is counted only inside a set pattern's match (one unit per part reached, plus copies, comparisons and leftovers), map key comparisons everywhere, a grant of 8,192 per walk of a form, no refunds. A legitimate set pattern that backtracks about 30k per use, used hundreds of times, is refused once the document's budget is spent; writing its named member first avoids the backtracking. The constant bounds a legitimate use and an attacker's alike, since equal backtracking cannot be told apart; raising it scales an attacker's time per use by the same factor (prior art: regex engines' backtracking limits, e.g. .NET's match timeout and PCRE's match limit) | #1108, CHANGELOG |
| coordinator, 2026-12-19 (he is away), on #1097's three questions | (1) A one-input formula takes its input bare, `(?done boolean/not ?undone)`, as the target spec writes it; that is not a second spelling so long as each formula has exactly one accepted input shape (C2 forbids two shapes of one formula, not a bare shape for a one-input formula). (2) A document that asserts a concept's relation is refused at the check (`Error::Derived`), naming the concept and the relations it reads; a retract of it is allowed, since it only removes stored facts and is the one way to clean up a fact an older release stored under that name (R2): a concept is derived, like an IDB relation in Datalog or a non-updatable SQL view; writing through can be added later without breaking anything, but refusing later would break documents. (3) `(max ?v)` in a select's head is a fold over the select's rows, as in a concept's head and as SQL's `SELECT max(v)`. | #1097 body |
| M1.2 session (C1, #1117), 2026-12-19 | `!` is shorthand for `:in :channel` on any claim declared in no layer, and `:in` beside `!` is refused (`Error::Sent`); a starred channel relation is spelled `:x/y*!` (star before the bang), and the other order is refused naming it (`Misnamed`); a concept named `:x/y!` beside a plain claim `:x/y` is accepted in either document order, as before; `command` keeps working until #1097's test ports land, then goes | #1117 |
| coordinator, 2026-12-19 (he is away and asked for calls from design and prior art, to go over on return) | Target-notation open items, each taken as recommended. (1) Q7, revoking an effect: `(retract (effect :app.todo/toggle :name :app/flip))`, `:name _` revokes every effect on that trigger; the same shape as written, through retraction by pattern, no new word (prior art: SQL `DROP TRIGGER name ON table`, found by table and name). (2) Q8: a `:name` holds a set of effects and revoking it revokes all, as several effects on one relation already act as a union (prior art: DOM listeners grouped under one event type). (3) Q12: `void` withdrawn, retraction by pattern covers it. (4) R18: two displays of one thing use two relation names. (5) A premise reads a child view directly, `(?p :todo/list ?list)`, once C5 lets the check know the relation is a view; the `{:html ?list}` form keeps working until then. (6) Q27: a claim's attribute identifier stays required in v0.6, since C5's identity and DB resolution rest on it; inferring it later is additive, taking inference away later would break (prior art: Datomic's required `:db/ident`). Also the target author's readings B2 (no `entity` placeholder in a claim head) and retraction by pattern `(retract (s :a _))`. | messages of 2026-12-19 to him; target-notation.md Part 4 |
| coordinator, 2026-12-19 | A concept read `:in` a layer evaluates the concept within that layer (option 1): `:in ?layer` answers a row a layer and `:in :memory` answers memory's value even when the session holds one, as a relation read does (R45). Today a concept's stored rule elects one value across layers before the read's `:in` filters it, so `:in :memory` answers nothing while a session value exists (M1.2 session, `concept/query.rs` deduced_layer). Rejected: a hidden per-layer twin rule (stored concepts and peers' have none), inlining the body at the read (unsound for earlier documents and peers). A body member that names its own layer keeps it; the outer `:in` fills only members that name none (prior art: SPARQL `GRAPH ?g { … }` evaluates a whole group within each named graph and binds `?g`, and an inner `GRAPH` wins). The stopgap refusal of a concept read `:in` anything is used only if the engine change is slow and it breaks no demo test. | M1.2 session; this row |
| M3 session (C5 plan), 2026-12-19, accepted by the coordinator | D1 no key-byte change; D2 claims stored as machinery `dialog.attribute/*` facts on the attribute's reference, written on rule install and by `declare`, a peer's malformed claim set aside; D3 rules found by identifier and type, `Unlike` removed; D4 a cardinality-one cell is (entity, identifier, type), every number type one type since they share one band (R78(1)), two number types under one identifier refused at the check, so a text write no longer supersedes a boolean of the same identifier (prior art: RDF, where `"1"^^xsd:int` and `"1"^^xsd:string` are different values); D5 one identifier and type has one cardinality; D6 rule identities unchanged | `design/notation-handoff/2026-12-19-c5/plan.md` |
| coordinator, 2026-12-19 | Where number typing (C3) lands: feat/m1.1 only adds (exact `float:` ties, #1064 conversions in the engine, exact-arithmetic groundwork); feat/m1.2 takes everything that removes or refuses (the float32/float64 drop, the `/` refusal) and all notation C3, after #1097, so an accepted float32 claim never meets an engine without float32 | M1.1 session |
| macros session, 2026-12-19 | D1: first A (one stored macro definition per word, elected), then, the same day, C: a word with two or more definitions in force is refused at the check with each listed, and the compiled form is stored inlined (C5); taken from his name-resolution words of 2026-12-14 (R54), so ambiguous between "a layer overrides a macro silently" and "ambiguity is refused"; D4's backstop: a fired payload is also checked against the claim at the commit, for a host that skips the analyzer (plan 6b, waits on C5); D3: a macro resolves through check clauses after declaration, inferred types as obligations; D5: a macro stored as its source bytes under `dialog.syntax/*`, expanded in Rust; D6: a peer's macro that cannot be read is set aside, one that loops refuses each use (he asked what D6 means, 2026-12-19); D7: `view/svg` under the same `:html` key, namespace by ancestry, a Rust safety floor; D8: 1.5, then macros as data, then 2. (D2 and D4 he decided: R40, R43.) | `design/notation-handoff/2026-12-19-macros/decisions.md` |
| M3 session, 2026-12-19 | Q0: the run-time key bound is milestone 3's first PR; Q1: option E (revised from B the same day), a chat log keyed by the post counter as a fixed-width number, the window as numbers in `session:` that a rule turns into two key bounds, scroll commands move it, B the fallback; Q2: a thread is a channel rooted at a message, in a second pane; Q3: view-written spacers, a window that grows to 150 rows before it slides | `design/notation-handoff/2026-12-19-m3/questions.md` |
| decimals worker, 2026-12-15 to 16 | `decimal:` is any finite number and `decimal:n` sets the number of places; the type gives the precision and the operation gives the rounding; rounding modes floor, nearest and truncate, nearest rounding ties away from zero; exactness inference, a+b at the larger scale, a×b at the sum of scales (R69) | BB thread `thr_whr58j8rax`; PR #1050, `design/decimal-arithmetic*` on `feat/decimal-arithmetic` |
| milestone 2 track, 2026-12-19 | Policy E, every eligible candidate observed, E as the engine's "last", `:in (last ?layer)` and `:seen ?seen`, session candidates by version: withdrawn after his answer (R28, top shown layer); left: `:in _` orders by each layer's edition, then the tie-break (R28, to confirm) | `design/notation-handoff/2026-12-19-m2/policy.md`, `decisions.md` |
| coordinator (updates topic), 2026-12-13 to 14 | Approach E's storage first; a name holds a set of effects (Q8, "adds"); removal is `(retract FACT)`, `void` withdrawn (Q12); a concept reading an instant is just a concept (Q15); `:in channel:<name>` addresses an outside consumer (Q19); `effect/on` as the trigger's relation (Q26, now R61's "resolved attribute"); a declared subject checked against sends left open (Q2) | `design/updates/questions.md`, `journal.md` on `design/updates` |
| coordinator, 2026-12-14 | The election made visible through a starred read of the candidates; an attribute does not imply cardinality (overruled by his OQ9, R53); refuse two types of one identifier in one document (replaced by his R54) | `design/updates/journal.md` lines 790 to 799, 693 to 697 |
| supervisor (M1), 2026-12-15 | An unmarked write goes to `:memory` "as today" (now his, R45); a claim names no layer and `command` is dropped (now his, R47, R48); realignment right after milestone 1, before tonk switches | `design/updates/journal.md` lines 859 to 895 |
| supervisor (M1), 2026-12-16 | Order after milestone 1: realign the notation, then stored definitions with source maps, then #1055, then macros as data; operator expressions go, comparisons stay (comparisons now his, R13); a hashed name for macro hygiene (the principle now his, R76; the reading of how stays theirs); `unless` over several premises as a helper rule | `design/updates/journal.md` lines 913 to 961 |
| supervisor (M1), 2026-12-16 | `/` of a type exact in a float (natural8/16/32, integer8/16/32, float32) accepted; a decimal literal into a float type is reading, not conversion; no `integer/approximate` | `design/updates/journal.md` lines 1008 to 1014; `legacy-number-ruling.md` |
| supervisor (M1), 2026-12-16 | The application of "pull follows `Download`" (R52): the `unheld` exception goes, `PushError::Uncarried` comes back | `design/notation-handoff/2026-12-14-cloud/layer-fix-round-3.md` |
| supervisor (M1), 2026-12-17 | A variable's type is the intersection of its uses; every read goes through it (R41, type hole) | `design/updates/journal.md` lines 1042 to 1048 |
| target-notation author, 2026-12-16 | A claim's head has no `entity` placeholder (coordinator call B2); prefix and labelled comparisons removed (B6); a claim's attribute identifier may be inferred when omitted (Q27, open) | `design/updates/target-notation.md` on `design/target-notation` |
| coordinator, 2026-12-13 | R18 before his 2026-12-04 words were found; the milestone "Macros as data" (f) reading that a display's vocabulary is its macro's data | this file, R18 and milestone "Macros as data" |
| workers and coordinator, 2026-12-11 to 13 | 28 worker calls and 7 coordinator calls marked "to confirm" | NI §6, the calls table (item 15) |

## Milestones

Each milestone below says what is handed over, what is in and out of it,
the criteria that decide whether it is met, and a demo. A criterion is a
command or a search with the result it must give, run on the head that
is being handed over. "State" is what was true on the date given, with
the branch; it is never taken from a worker's report.

A milestone is **met** when, on one commit:

1. every criterion's check gives the stated result, run by someone who
   did not write the change;
2. every check of the pull request is green on that commit;
3. the demo runs as written, each step showing what it says;
4. the maintainer has run the demo and said so.

Order, decided where marked: milestone 1; then milestone 1.1
(2026-12-17); then "Macros as data"
(decided 2026-12-13: after milestone 1); milestones 1.5, 2 and 3 as NI
orders them. Within the work after milestone 1, the notation's
realignment (R45 to R48) comes before definitions stored with source
maps (his, 2026-12-16, R48), and those come before "Macros as data"
(see "Milestone: Stored definitions with source maps"). Where "Macros as data" sits against 1.5 and 2 is open
decision 16.

### Milestone 1: the layered todo notebook

What he asked for: "a green PR with first milestone so I can test it"
that "uses our view system for all of the UI stuff"
(2026-12-12T02:47Z), and "lets not call it done until those are closed"
of its gaps (2026-12-12T09:17Z).

**Deliverable.** Pull request #1025 (`feat/layered-todo-m1` into
`feat/notation-integration`), green and ready for review, holding:

- a todo notebook written as one notation document
  (`rust/dialog-notation/tests/fixtures/layered-todo.clj`) and served by
  a host that knows nothing about todos or layers
  (`rust/dialog-notation/examples/layered_todo/`);
- durable layers a person creates while it runs, a sidebar listing them,
  and a todo list in which each field of a todo is taken from the
  highest visible layer that says it;
- every part of the page drawn from the document's views by
  `dialog-html`, incrementally;
- the notation as agreed (R5 to R17), with every older spelling and the
  older pipeline that read them removed.

**In.** Create a layer; show and hide a layer; choose the layer edits go
to; add, rename, tick and remove a todo; reorder layers with Up and Down;
reopen with everything kept; two replicas converging after reordering at
once. The built-in `view/html` macro (the stopgap until "Macros as
data"). `command` as the prelude macro over a claim in the channel
(decided 2026-12-13).

**Out.** `effect`, `(assert …)` and `(retract …)` inside it, and the
change to `!` (effects topic, status Deciding). Macros as stored data.
`view/svg`. Milestone 2 (the top shown layer; election by observation is withdrawn). Merging #1022 to
`main`.

**Acceptance criteria.** Paths are under `rust/dialog-notation/` unless
they name another crate. State as of 2026-12-13.

| # | Criterion | Check, and the result that passes | State |
|---|---|---|---|
| 1 | Every check of #1025 is green on the final head, and the pull request is not a draft | `gh pr checks 1025` lists no failure and nothing pending; `gh pr view 1025 --json isDraft,headRefOid` | not met: draft. `a95944c17` passed 14 of 14 but lacks criteria 2, 4, 12 |
| 2 | The final head contains every worker branch | `git merge-base --is-ancestor origin/<b> origin/feat/layered-todo-m1` exits 0 for `feat/m1-legacy-removal`, `feat/m1-view`, port A (`wip/m1-port-a-cloud`, which holds port B) and keyed read (`wip/m1-safe-nesting`) | none merged |
| 3 | NI's interaction table (below) runs through the rendered controls on both providers, the reopen row included, each step's ops touching only what it changed | `cargo test -p dialog-notation --test layered_todo` passes, including `it_runs_the_interaction_table_on_a_volatile_stack` and `it_runs_the_interaction_table_and_reopens_on_a_filesystem_stack` | tests exist on the pull request's branch and passed in CI at `a95944c17` |
| 4a | The older pipeline is gone | `src/prelude.clj` and `src/expand.rs` do not exist; `grep -n ':name *:fact\|:name *:rule\|(all ' src/phase/prelude.clj` prints nothing | **moved to milestone 1.2 (2026-12-16)**; was: not met: both files present (64 and 6400 lines) |
| 4b | No older spelling is accepted: each of rows L1 to L19 of the inventory (`design/notation-handoff/track-legacy-spellings.md`) is refused at the check, as an unknown form or by the ordinary rule it breaks, never by a refusal written for it | a test file with one case a row, each asserting the variant with `matches!` (to be written, `tests/not_accepted.rs`); `grep -rn 'Retired\|FORMER_WORDS' src` prints nothing | **moved to milestone 1.2 (2026-12-16)**; was: not met: test not written; the search prints 7 lines on `a95944c17` |
| 4c | No test or fixture is written in an older spelling | the inventory's searches for L1 to L14 over `tests/` and `examples/` print nothing | **moved to milestone 1.2 (2026-12-16)**; was: not met |
| 5 | `query` is no word of the notation: `(query …)` fails exactly as `(frobnicate …)` does, and a document's macro named `app/query` runs (R8; a bare `query` macro is refused once D2 is built, R40) | `cargo test -p dialog-notation --test query_word` | on `feat/m1-legacy-removal`, not merged |
| 6 | Electors and aggregators work in a head and in a premise, in `select`, `concept`, `deduce` and a view; a premise's `distinct` answers a set (R9) | `cargo test -p dialog-notation --test within --test election --test premise_folds` | on `feat/m1-legacy-removal` at `8bf75dd29`; C33 items 3 to 5 remain; not re-reviewed |
| 7 | `view/html` is the view form: markup directly in its head, markup and handlers checked at the check; a plain `view` fails as an unknown word; a `select` of a view is written as of any concept (R15 to R17) | `cargo test -p dialog-notation --test display_macro --test handlers --test bound_field` | on `feat/m1-view` at `ef704fbc8`; second review's fixes not re-reviewed; not merged |
| 8 | A command is a claim in the channel: `(command (:r T) :attr)` expands to `(claim (:r T :in :channel) :attr)` with no `:cardinality :many`; nothing tells a command by its shape | `grep -rn 'marks_command' src` prints nothing; `grep -n 'cardinality :many' src/phase/prelude.clj` prints nothing; `cargo test -p dialog-notation --test commands --test send` | **moved to milestone 1.2 (2026-12-16)**; was: not built (job C34) |
| 9 | NI has a section "The notation, complete" listing every accepted form and saying nothing else is accepted (R6); NI line 5 corrected | read NI; every form the section lists appears in `tests/accepted.rs`, and no form `accepted.rs` exercises is missing from it | **moved to milestone 1.2 (2026-12-16)**; was: not written |
| 10 | Layers exist as L0 says, replicas converge, and rules run only from the session and memory layers (R25 to R27) | `cargo test -p dialog-repository --features helpers,integration-tests stack::` passes (`existence_tests`, `convergence_tests`, `rule_layers_tests`) | built; the review's S-H1 (a merge among four replicas drops a write) is not fixed on the pushed head |
| 11 | Two replicas that reorder or create layers at once show one order, each layer once | `layered_todo.rs`: `it_converges_when_two_replicas_reorder_at_once`, `it_shows_layers_two_replicas_create_at_once_in_one_order` | pass in CI at `a95944c17` |
| 12 | One rendering path, and the page is views only (R29 to R32) | `grep -rn 'Step::View\|html/render\|watch_plan' rust/*/src rust/*/examples` prints nothing (checked 2026-12-13 on `a95944c17`: nothing); `examples/layered_todo/` holds no todo or layer name outside the fixture it loads (`grep -n 'todo/\|layer/' examples/layered_todo/*.rs` prints only the document path and `:page/begun!`) | met at `a95944c17`; to re-run on the merged head |
| 13 | What is accepted runs (R1): no review finding of that kind is open. Named cases: a 200-deep acyclic chain of keyed reads answers (no nesting limit); a deduction citing two unordered layers; session writes in a snapshot | the pinning tests named in `m1-brief.md` sections Q, R, S and `track-keyed-read.md` W1 pass; the 200-deep chain is a test that answers, with no depth constant left in the keyed-read path | not met: fixes in progress |
| 14 | A peer's data never breaks the replica (R2): a peer's mistyped definition, unlike record member, missing fold rule, and garbage in a layer pointer are each set aside and reported, the replica opens and unrelated reads answer as before, on both providers | the peer tests named in `m1-brief.md` R and S and `premise_folds.rs` `it_never_answers_from_a_missing_fold_rule_*` pass | partly: fold rule done on its branch; R and S in progress |
| 15 | Nothing an application or rule writes names a `dialog.` relation (R39) | a test that a document's `assert`, a rule's conclusion and a command's rule each writing `dialog.layer/…` or `dialog.rule/…` are refused at the check with the specific variant, nothing written (named in `m1-brief.md`, "R-H1 amended") | **moved to milestone 1.2 (2026-12-16)**: in milestone 1, `dialog.branch/*` stays refused, as on the integration branch since 4a7bb5bea; was: not built |
| 16 | The combined head was reviewed by someone who wrote none of it, against this file and NI, and every finding of high or medium weight is fixed or listed under "Awaiting the maintainer" in the handoff | the review's findings and their commits, linked from the pull request's body | not done |
| 17 | The repository's gates | `cargo fmt --all --check`; `cargo clippy --all --all-targets --all-features -- -D warnings`; the Perf and Replication gates green with no file under `perf/baseline/` or `soak/baseline/` changed (`git diff --stat origin/feat/notation-integration... -- perf/baseline soak/baseline` prints nothing) | green at `a95944c17` |
| 18 | The changelog says what changed for an embedder, under `## Unreleased`, with a "Compatibility and migration" bullet for each stored change | read `CHANGELOG.md` against the diff's `!` commits | partly |
| 19 | A fact with neither `:in` nor `!` means `:in :memory`, read and written (R45): a bare read of a claim held in `memory:` and in `memory:draft` answers only the primary's value; `:in _` elects across every layer, `:channel` included; `:in ?layer` binds each layer's value; a bare write lands in `memory:` | `cargo test -p dialog-notation --test unmarked_layer` passes (to be written: `it_reads_a_bare_fact_from_memory_alone`, `it_elects_across_every_layer_with_in_wildcard`, `it_binds_each_layers_value_with_in_variable`, `it_writes_a_bare_fact_into_memory`); `election.rs` `an_unstarred_claim_read_bare_elects_one_value_across_layers` and `rust/dialog-repository/src/stack.rs` `it_reads_every_layer_as_one_without_in` read with `:in _` | **milestone 1.2 (added 2026-12-19)**; not built: milestone 1 elects a bare read across every layer |
| 20 | A read `:in ?layer` with the layer variable free has cardinality many, one row per layer, whatever the star; with the layer bound or named, it has cardinality one (R45, his words of 2026-12-19). Cardinality inference covers both in concept fields, in select and view repeats, and in folds | tests to be written by the milestone 1.2 session, beside `unmarked_layer` | **milestone 1.2 (added 2026-12-19)**; not built |

**Milestone 1.1.** The next slice after milestone 1, built on it. The
maintainer, 2026-12-17, on the type check: "Actually if we can do it as
M1.1 and finish the what's left here that would be best". On 2026-12-18
he added the number rule's follow-ups to it. In the order to take them:

1. #1071: an undeclared value type is a type hole that usage narrows,
   not a type of its own.
2. #1077: a value read through a fact-level `(option …)` keeps its type
   (size S, can land alone).
3. #1078: number types meet as sets of numbers in joins and ties.
   natural and integer meet at natural; float meets either at the whole
   floats. Comparison above 2^53 becomes exact, and #1076's refusal of
   number pairs is lifted.
4. #1079: natural and integer mix in arithmetic. A float with a whole
   number stays refused unless converted.
5. #1082: a relation and the collection entry under its name answer
   the same at every read. Today they are one only in a rule's body.
6. #1083: a Rust multi-field concept sees derived collection entries.
7. #1084: a collection with an entry on a cycle is analysed per entry,
   so no rule on a cycle the program lacks is set aside.

5 to 7 are the keyed-read limits #1063 recorded (its reviews' SF3, SF4,
caveat (a) and probe P7). They touch the files #1063 changed, so take
them after milestone 1 closes.

The rule for 3 and 4 and its reasons:
`design/notation-handoff/2026-12-18-cloud/natural-integer-scope.md`,
"Decided".

**Milestone 1.2.** The maintainer, 2026-12-16, after hearing how far
milestone 1 was: "Lets move everything not on critical path into m1.2 or
something". The critical path is what the demo and its acceptance need:
layers (merged), the view (merged), legacy removal with `query` and the
electors (criteria 5 and 6), keyed read, port A, the two principles
(criteria 13 and 14), and the close (criteria 1, 2, 3, 10 to 12, 16 to
18). Moved to milestone 1.2, in the order to take them:

1. Number typing exact across number types. Milestone 1 keeps the
   rulings already given (`legacy-number-ruling.md`): what a check
   accepts runs, and a combination the slice does not make exact (an
   arithmetic formula or a join whose operands may be of different
   number types, under `unless` or beside it) is refused at the check
   with a specific error, not accepted and answered wrongly. Narrowed
   further and approved by the maintainer on 2026-12-16 ("Approve
   narrowing"): in milestone 1 a formula, by name or infix, is accepted
   only when every operand and its result are read as one declared number
   type (natural, integer, float or float32) or are constants that fit
   it. Every other mix, `any` included, is refused at the check, and the
   reviewer probes that expect rows for such a mix expect the refusal.
   Joins and ties across number types, and natural with integer in
   arithmetic, moved to milestone 1.1 (#1078, #1079, 2026-12-18). Left
   here: lossless widening, and `/` with #1064's conversions.
2. Criteria 4a to 4c: the older pipeline removed, no older spelling
   accepted, no test or fixture in one. Operator spellings of formulas
   (`(+ ?x ?y)`, `(?r = (+ ?x : 1))`) and `!=` go with them: one
   spelling per formula, the relation form (R13). (Port B, `feat/m1-port-b` at
   699fdd038, the fixtures and tests rewritten in the agreed spelling, is
   not moved: port A's branch already merged it, so it lands with port A
   and is reviewed in the combined review, criterion 16.)
3. Criterion 15 beyond `dialog.branch/*`: the six other `dialog.`
   prefixes refused at the check, at install and at the commit, with
   #1055 (a fold's helper relation) and #1057 (`main`'s carve-out).
4. Criterion 9: NI's "The notation, complete", written once the code
   settles.
5. Criterion 8: dropped rather than moved if the realignment (`!`
   instead of `command`, `design/updates/journal.md`) comes first, since
   it removes `command`.
6. Criterion 19: an unmarked fact means `:in :memory` (R45). It changes
   what a bare read answers wherever a fixture's facts sit in more than
   one layer, so those reads gain `:in _` or `:in ?layer` in the same
   change.
7. Criterion 20: `:in ?layer` with a free layer variable reads many,
   one row per layer, whatever the star; cardinality inference follows
   it in concept fields, select and view repeats, and folds.

**The interaction table** (NI, "Milestone 1"; criterion 3 runs it, demo
step 2 follows it):

| Step | Do | See |
|---|---|---|
| a | Start with Base holding T = "Milk", open. Create Draft above Base and select it. | The sidebar shows both. Draft alone has no title for T. |
| b | Rename T to "Oat milk"; add U = "Bread". | T once, title from Draft, status from Base. U appears. Base alone still reads "Milk" and has no U. |
| c | Create Review above Draft, select it, rename T to "Tea". | Title and source become "Tea" from Review. U still shown from Draft. |
| d | Hide Review; hide Draft; show Review with Draft hidden. | T reads "Oat milk", then "Milk", then "Tea". U goes with Draft. Hidden layers stay in the sidebar. Showing Draft restores U; "Tea" stays on top. |
| e | With all three shown, select Base and rename T to "Coffee". | Base alone reads "Coffee". The list still says "Tea". Hiding Review and Draft shows "Coffee". Selecting changed no title. |
| f | Stop, start again, show the layers. | The three layers, their contents and identities are back, with no document sent again. |

**Demo.** What the maintainer runs to accept it.

1. `TODO_FRESH=1 cargo run -p dialog-notation --example layered_todo`;
   open <http://127.0.0.1:8796/>. Expect: a sidebar with Base, an empty
   todo list, a form under each.
2. Follow steps a to e of the table. Expect what each row says.
3. Move a layer with Up and Down; tick a todo; remove a todo. Expect:
   the row moves, the list re-elects where the order matters; the tick
   and the removal land in the selected layer only.
4. Stop the server and run step 1 without `TODO_FRESH`. Expect step f.
5. With the browser's network panel open, rename a todo. Expect: the
   response carries the ops for that title only (a `Set`), and the input
   keeps its focus and caret.
6. In the page's "Send notation" field send `(query (?t :todo/title ?x))`
   and then `(frobnicate 1)`. Expect: the same refusal for both.
7. `cargo test -p dialog-notation --test layered_todo`. Expect: all pass.

### Milestone 1.5: reorder layers by dragging

His purpose, 2026-12-13T01:11Z: "Yeah main reason for drags is to make
sure we actually can handle complicated events and temporary state (in
session) to make sure UI system can manage such use case. If we find
that it can not and adding support is huge effort we may pivot and
expose such things with web components, but we should at least try".

**Deliverable.** In the same notebook, a layer (and a todo) is moved by
dragging its row, with no script in the page beyond `dialog-html`'s
applier: the drag's temporary state is facts in `session:`, the page
draws the dragged row and the slot under the pointer from them, and the
drop sends one command.

**In.** Native drag events with a mouse. **Out.** Touch and pointer
events, a custom drag image, a drag kept per tab (NI's gap rows 2 and 6
say why). The fallback to a web component is taken only on the three
triggers NI lists, and by the maintainer's decision.

**Acceptance criteria.**

| # | Criterion | Check | State (2026-12-13) |
|---|---|---|---|
| 1 | A drop is one command and one commit; the page gets one `Place` for the row, no `Remove` or `Create`; the row keeps focus | `layered_todo.rs` `it_moves_a_layer_dropped_on_another_in_one_place`, `it_moves_a_todo_dropped_on_another_in_one_place` | pass in CI at `a95944c17` |
| 2 | Two replicas dragging one layer to different slots at once converge, the layer shown once | `it_converges_when_two_replicas_drag_one_layer_at_once`, `it_shows_a_layer_moved_to_two_places_at_once_once_at_the_elected_position` | pass |
| 3 | A drop where the row stands, and a cancel, write nothing durable and clear the marks | `it_moves_nothing_for_a_drop_where_the_layer_stands_or_a_cancel` | pass |
| 4 | A reload in the middle of a drag leaves no temporary fact and no drag styling | `it_clears_a_drag_when_a_page_is_sent_its_stream_from_begin` | pass |
| 5 | In a real browser the drag survives the page's own styling updates and ends in one move | `cargo test -p dialog-html --test drag` (`it_drags_a_layer_across_rows_keeping_the_mark_and_moves_it_once`) | pass; run in the web test job |
| 6 | The page follows the pointer: the time from a posted `dragenter` to its ops applied, measured over a drag across ten rows on the filesystem provider, is reported, and the maintainer accepts the number or names the limit | a measurement recorded in NI's gap row 5 | not measured |
| 7 | The host has no code about dragging | `grep -n 'drag' rust/dialog-notation/examples/layered_todo/*.rs` prints doc comments only | met at `a95944c17` (two comment lines) |

**Demo.** Run the notebook; drag Review below Base and see the list
re-elect; drag a row and press Escape, nothing moves; start a drag,
reload the page, no row is marked; open the notebook in two replicas,
drag the same layer in each, sync, both show one order.

### Milestone: Stored definitions with source maps

Source maps were set aside for milestone 1 only. They are not optional
(R66, R67).
His design, 2026-11-19 (`human.md` line 165): "Like concepts, rules,
queries, macros should all be stored in db and references resolved an
inlined with source mapping capturing name it had amd entity it
pointed." Recorded the same day in `design/macros/journal.md`
("2026-11-19, Designing: resolved and inlined, corrected"): "What
reaches the branch for a definition is its compiled form, inlined, and
a source map beside it. Nothing stored follows a name." It restates his
2026-11-12 direction there ("a macro resolves every name when it is
defined … It also holds what the name was, so source maps work", the
journal's words, not his).

When, his words, 2026-12-16 (`design/updates/journal.md` on
`design/updates`, lines 897 to 911, and
`design/notation-handoff/2026-12-14-cloud/ports.md`, F3): "We can do
sourcemap after", and "We also should do source maps only after we
realign with decisions we make like ! instead of commands to avoid redo
when we change notation stuff again." So it comes after milestone 1.2's
realignment (R45 to R48) and before "Macros as data", whose diagnostics
depend on it. #1055 goes with it, his words the same day: "Yes, but make
sure we write it up" (the journal's entry puts the helper relation "to
the same definitions work"). The order within the work after milestone
1 (realign, then this, then #1055 and macros as data) is the M1
supervisor's reading of those words, listed under "Taken by agents, to
confirm".

**Deliverable.** A definition (concept, rule, query, macro) reaches the
branch as its compiled form, every reference resolved and inlined,
with a source map beside it. The map records, for each reference and
variable, the name it was written as, the entity it resolved to, and
where in the source it was. Every refusal or report that prints a
stored body reads the map back, so a person sees what they wrote:
`RuleError::Placed`, the `dialog.rule/error` report of a peer's rule
set aside, and the rest. With it, #1055: a stored rule that concludes a
fold's helper relation (`dialog.n.f.<h>`) is accepted only if it is the
fold that hashes to `<h>`, or the helper goes away (#1055's options).

**Based on.**
- Draft PR #1056, `feat/source-maps` (`951be69c`), "name a refused
  rule's variables as written, from a source map kept beside it". It
  turns the four F3 probes (`review_port_a_2_tests.rs`, both providers)
  back to expect `?layer`, not the stored `?~1` that milestone 1
  accepted (F3, 2026-12-16). They fail on that branch until the work is
  done.
- `wip/engine-fold` (`ff0f92b2`, 2026-11-19, never merged):
  `rust/dialog-notation/src/definition.rs` keeps definitions under
  `definition:<hash>` of the canonical form, a `Source` (the form as
  written, each `Reference` with its written name, the repository it was
  resolved in and the entity it resolved to, the revision) under
  `source:`, and bindings under `binding:`. Its tests
  (`tests/definitions.rs`) include
  `it_writes_a_definition_its_source_map_and_its_binding`,
  `it_writes_the_canonical_form_whatever_the_spelling`,
  `it_sees_a_definition_a_pull_brought` and
  `it_refuses_a_name_bound_to_nothing_and_writes_nothing`. It predates
  the realignment and the 0.6 attribute decisions (R53, R54), so it is
  a reference to port, not a branch to merge.
- #1055 (the helper relation a peer can forge).

**Open.** What a rule built in Rust, with no written names, has its
refusals name (#1056 asks); whether a source map is synced with its
definition or kept per replica (R2 bears on it: a peer's map that does
not decode must not stop the definition). Neither is decided.

**Acceptance criteria.** Each is a test to be written unless a state is
given.

| # | Criterion | Check | State (2026-12-19) |
|---|---|---|---|
| 1 | A refusal of a stored rule names its variables as written (`?layer`, not `?~1`) and the location in the source where it was written | #1056's four F3 probes on both providers, plus a test asserting the span | failing on `feat/source-maps` by design |
| 2 | An inlined reference keeps the name it had and the entity it pointed to; a fresh analyzer and a second replica after sync read both back | a test on the stored map, both providers (the shape of `wip/engine-fold`'s `it_writes_a_definition_its_source_map_and_its_binding`) | not on the integration branch |
| 3 | A definition written in two spellings is one entity; each keeps its own map | as `it_writes_the_canonical_form_whatever_the_spelling` | not on the integration branch |
| 4 | A peer's rule set aside (`dialog.rule/quarantined`, `dialog.rule/invalid`) is reported with the names and location as written | a peer test (R2) | none |
| 5 | A peer's source map that does not decode leaves the definition working and is reported set aside | a peer test (R2) | none |
| 6 | #1055: a stored rule concluding `dialog.n.f.<h>` that is not the fold hashing to `<h>` is refused at a local commit with a specific variant, and a peer's is set aside and reported (or the helper relation is gone) | the variant matched with `matches!`, nothing written; a peer test | none |
| 7 | For "Macros as data": a diagnostic raised in a macro's expansion points back to the macro call as written (the file, line and form), not to the expanded form | a test on a macro-expanded refusal; "Macros as data" criteria 5 and 7 rely on it | none |
| 8 | The demo runs as written | the maintainer | not run |

**Demo.**

1. Commit a rule that reads a variable layer, `?layer`, in a form the
   commit refuses (the F3 probes' laid-query and mixed-commit cases).
   Expect: the refusal names `?layer` and the line and column where it
   was written.
2. Sync the rule to a second replica and ask why it was set aside.
   Expect: the same names and location.
3. Send a document using a macro that refuses one of its parts. Expect:
   the refusal points at the macro call in the document.

### Milestone: Macros as data

The deliverable he asked to be defined (2026-12-14T01:02Z): rules about
syntax stored and synced, and `view/html` a macro defined as data
(R33 to R36). Decided by him (2026-12-13, "Yeah lets get M1 done first
or it never gets done"): milestone 1 ships with today's built-in
`view/html` as the stopgap, this milestone replaces it, and none of it
starts before milestone 1 is met.

**Deliverable.** A library can add a display to dialog by writing a
document, with no Rust: its macro is stored and synced like any rule,
checks its own vocabulary at the check, and is drawn by the unmodified
`dialog-html` driver. Proven by `view/html` rewritten that way and a
second display, `view/svg`, that exists only as a document.

**Delivers.**

- (a) Rules about syntax are stored and synced like other rules, loaded
  in a deterministic order (the same on every replica), and a peer's
  malformed or looping macro is set aside and reported without breaking
  the replica.
- (b) A macro can rewrite nested parts of a value, not only a whole
  top-level form.
- (c) A macro can ask for resolution (the declared claim or type of a
  term), so payload checks are written in the macro.
- (d) A macro's refusal carries a code its author chooses.
- (e) `view/html` is defined entirely by such macros, with no
  display-specific Rust, and passes the existing view tests.
- (f) A second display, `view/svg`, defined only in a document, drawn by
  the same `dialog-html` driver, with its own element and attribute sets
  and its own checks. The maintainer's choice of test deliverable
  (2026-12-14): "I think defining one for svg that uses same underline
  dialog-html might be a good test deliverable as element and attribute
  sets are different". What follows from it, coordinator's reading: a
  display's vocabulary (which elements, which attributes) is data its
  macro holds, not a list in Rust; `dialog-html` draws what either display
  produces, SVG elements in the SVG namespace, and keeps a safety floor
  of its own (no script, no event-handler attributes) whatever a macro
  allows.
  Amended 2026-12-19, his words typed in the coordinator's session. He
  asked, "Does that mean you can have svg elements inside html ? But that
  is not uncommon use case is it not ?". He was offered A, SVG only through
  `view/svg` composed into an HTML view, and B, `view/html` accepting
  `[:svg …]` and checking everything inside it by `view/svg`'s rules, the
  way the HTML parser switches namespace at `<svg>`. He answered, "I'm ok
  with B". So inline `[:svg …]` in a `view/html` template is accepted once
  `view/svg` and its safety floor exist (plan items 7 and 10), with
  `view/html` delegating the subtree's checks to `view/svg`. Until then
  `svg` stays refused under `view/html`, and an `:xmlns` on a non-root
  element is refused (#1112).

**Out.** Styles as data and web components (R37, R38). A display that
needs a driver other than `dialog-html`.

**Gaps today** (coordinator's investigation; sizes are estimates from
reading `src/phase/expand.rs`'s module documentation, not measured):

| Gap | Serves | Size (estimate) |
|---|---|---|
| Rules about syntax live only in the analyzer's memory; not stored or synced | a | large: a stored form, loading from the branch, quarantine |
| Redefining by name replaces the earlier rule, and the first applicable rule wins by order | a | small once the order is decided; it must not depend on arrival order |
| Set matching can backtrack without bound | a | small to medium: a bound with a reported set-aside |
| A rule applies only to a whole top-level form, never a nested part (module doc item 4) | b | medium |
| No formulas over a keyword's name (needed to lower `:onclick`) | b | small |
| Expansion cannot see declared claims | c | medium to large |
| A rule's refusal is always the generic `Refused` | d | small |
| `dialog-html` refuses `svg` and `math` in a fixed table (`policy.rs`); `applier.js` creates elements with no namespace | f | medium |

**To decide before work starts.** The order in which stored macros
apply (D1); how resolution is asked from a macro (D3; the maintainer
pointed at "Type Systems as Macros" as prior art); the rest of
`design/notation-handoff/2026-12-19-macros/decisions.md`, each taken by
the macros session to confirm ("Taken by agents, to confirm"). Decided:
un-namespaced macro words are the core's only (R40, D2), and a display
macro checks its own handlers' payloads, the core knowing nothing of
`view/html` (R43, D4), so criterion 4 stands as written.

**Acceptance criteria.** Each is a test to be written; none exists.

| # | Criterion | Check |
|---|---|---|
| 1 | A rule about syntax written in one document is read back from the branch by a new analyzer that never saw the document, and from a second replica after sync | a peer test on both providers |
| 2 | Two replicas holding the same macros, received in opposite orders, expand a document to the same forms | a test comparing the expanded forms |
| 3 | A peer's macro that does not parse, or that expands forever, is set aside and reported where a query can read it; the replica opens, other macros and every unrelated read answer as before | a peer test (R2), both providers |
| 4 | A macro rewrites a handler key inside markup; a macro refuses a payload whose type does not fit the command's declared claim, by asking for that claim | two tests |
| 5 | A macro's refusal is matched by its author's code | `matches!` on the code |
| 6 | `view/html` has no Rust of its own | `grep -rn 'impl Macro for' rust/dialog-notation/src` names no display; milestone 1's `display_macro`, `handlers`, `bound_field` and `layered_todo` tests pass with their documents unchanged |
| 7 | A document-defined `view/svg`: `[:circle {:cx 5 :cy 5 :r 4}]` accepted under `view/svg` and refused under `view/html`; `[:div …]` the reverse; an attribute outside an element's set refused; each refusal carries the macro's code | a test whose diff holds no display-specific Rust |
| 8 | The page shows the SVG drawn in the SVG namespace, updated incrementally, with a handler on an SVG element posting a command | a browser test asserting `namespaceURI` and the ops |
| 9 | The demo below runs as written | the maintainer |

**Demo.**

1. Start replica A and replica B, both the unmodified host built from
   the same commit.
2. On A, send a document that defines `view/svg` (its elements, their
   attributes, its checks) and a view using it, for example a bar per
   todo layer.
3. Sync A to B.
4. On B, check a document using `view/svg` correctly: it is accepted,
   and the page shows the drawing; change a fact and the drawing updates
   in place.
5. On B, check a document that puts `[:div …]` under `view/svg`, and one
   that puts `[:circle …]` under `view/html`: each is refused at check,
   with the code its macro chose, located at the part.
6. On B, list what is set aside: nothing. Then sync from A a malformed
   macro; B still opens, step 4 still draws, and the malformed macro is
   listed as set aside with its reason.

### Milestone 2: across shown layers, the top shown layer wins

Defined in NI ("Milestone 2"), and redefined by his answer of 2026-12-19
(R28): on "Base holds Coffee; hide Base and rename to Juice in Draft;
show Base again; which wins?", "Layer that is on the top in the view", then "I think you're over
obsessing on a variant that is going away, again omitted :in means
:memory so layer is always some no tall". Criteria from the M2 session's
`design/notation-handoff/2026-12-19-m2/criteria.md` (da94b6c), checked
against those words. The earlier deliverable, "the title shown is the
one written last by a person who could see the others", is withdrawn
with policy E.

**Deliverable.** The same notebook. Each field of a todo shows the
value of the top shown layer that has one. An edit lands only in the
layer edits go to. Nothing is elected across layers by time or by
observation; a read without `:in` reads `:memory` (R45).

**Acceptance criteria.**

| # | Criterion | Check | State, `feat/layered-todo-m1` at `d9745ca` |
|---|---|---|---|
| 1 | Review shows "Tea". With Review shown, edit Base to "Coffee": the list still says "Tea" from Review; Base alone reads "Coffee" | row e of milestone 1's interaction table | met: `layered_todo.rs` `it_runs_the_interaction_table_on_a_volatile_stack`, `it_runs_the_interaction_table_and_reopens_on_a_filesystem_stack` |
| 2 | Hide Base, edit Review to "Juice", show Base: the list says "Juice", the top shown layer's; Base still reads "Coffee" | the same script with this row | not pinned: no test writes into the top layer while a lower one is hidden and then shows it |
| 3 | 1 and 2 give the same list on a second replica that receives the writes in the reverse order, and after a cold reopen, on both providers | a two-replica test | partly: `it_converges_todos_two_replicas_change_at_once_on_a_filesystem_stack` covers concurrent edits; reverse delivery of these two rows is not pinned |
| 4 | Within one layer, two replicas' concurrent edits of one title show one value on both | a two-replica test | met by the same convergence test, and `dialog-repository` `stack/convergence_tests.rs` |

The old criteria "an edit with both in view resolves them" and "a stale
page or concurrent edit is never counted as observed" are dropped:
nothing is observed. The host still refuses an event from a page that
is behind (`it_refuses_an_event_from_a_page_that_is_behind`).

**What is left: tests only.** Criterion 2's row in the interaction
table, plus a two-replica test with reverse-order delivery and a cold
reopen on both providers (criterion 3), in
`rust/dialog-notation/tests/layered_todo.rs`. No engine, notation or
storage change, and no CHANGELOG entry. They ride on `feat/m1.2` and
need no integration branch of their own.

**Demo.** Steps 1 and 2 in the running notebook; then the same on a
second replica synced in the other order.

### Milestone 3: Sapling-style chat

What is agreed about the window is listed, each line with his quote, in
`design/window-bounds/sketch.md` ("What is agreed", written by the
coordinator 2026-12-02 from his messages, awaiting his confirmation):
the window (scroll position, cursor, size) is state in `session:` that
drives a query; a window reads a fraction of the list, never the whole;
the engine narrows a scan by a bound an earlier premise binds; a scroll
event moves the window from the notation; the live driver subscribes
through the stack; a list is a keyed collection; no custom web component
draws it, and a limit is sound in a query because a query is terminal;
the acceptance is `chat.clj`; an event is bound inline with `:assert`
and `:onscroll`-style keys; the window's data is separate from its
view; not wanted: a live query per segment, a row number or offset,
pixels in the session.

Defined in NI ("Milestone 3"). His earlier words, `human.md` line 2369
(2026-12-01): "We should also define something like chat.clj should
basically recreate saplings chat demo with threads and paging and
scrolling".
Restated 2026-12-19 (R44): "the whole point and length discussion was
that we would be able to represent sapling style chat you can scroll and
load on demand all in data model just piping scroll events. So we need
to do it". Start from the prototype he proposed on 2026-11-26, the
window in the query (`design/macros/paged-views-spike.md`, branch
`spike/paged-views`).

**Deliverable.** A chat notebook: channels, an ordered log of 10,000
messages read through a 50-message window that follows scrolling, a
form that posts, all of it as views, concepts and rules, with no
chat-specific script in the page.

**Not ready to build.** Open in NI: the spelling for moving N keys from
an anchor in either direction; threads' data model and window; spacer
estimates against grow-before-slide.

**Acceptance criteria** (NI's table; each to be a test):

| # | Criterion | Check |
|---|---|---|
| 1 | Open and post: a channel opens from a rendered handler; a post writes a durable message; fixtures inserted out of key order are shown in key order; an empty channel renders and its first post appears live | a test through the rendered controls |
| 2 | Scroll either way: a session-only change of the window updates the view; a 50-message window draws its entries and bounded overscan only; adjacent windows agree on shared keys; nothing is deleted from the log | a test |
| 3 | The viewport is stable: with messages of varying height, loading older rows above a visible message leaves it where it was | a browser test recording the anchor's displacement |
| 4 | Live and isolated: an edit inside the window updates its line; a new tail message does not move a reader in history; two pages scroll independently; switching channels leaks no line | tests |
| 5 | The read is bounded: for a 50-key window in logs of 512 and 10,000 messages, storage rows scanned, recomputations and nodes drawn are the same order of size; a full-log scan sliced afterwards fails the criterion | counts recorded by a test and compared |

**Demo.** Open the 10,000-message channel, read the tail, scroll to the
top and back, switch channel, post; then show the visible-entries
concept answering by `select` without the page.

## How to keep this file

- Update it in the same change as any decision: a new requirement, a
  changed one, a milestone criterion met.
- A requirement changes only by the maintainer's message, quoted with
  its date and where it was found. A coordinator's or worker's call goes
  under "Taken by agents, to confirm" (and NI's calls table), never as an
  R entry, until he confirms it.
- When he revises a decision, amend its entry: the latest first, the
  earlier quoted and marked superseded. Close the open decision it
  answers and name the entry.
- "State" names a branch and a test, and says whether the test was run.
  Never mark a requirement built from a worker's report.
- Read this file first after any loss of context, before proposing
  direction. Then read `design/notation-handoff.md`: the state of each
  branch and the remaining work, item by item.
