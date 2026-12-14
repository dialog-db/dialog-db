# Notation: goals, requirements and milestones

What the notation effort is for, what must be true of the system when it
is done, and how each milestone is checked and shown. It exists so that
nobody (the maintainer, a coordinator after its context is compacted, a
new worker) re-derives or re-argues a decision. The spec it serves is
[`notation-integration.md`](notation-integration.md) (NI); where NI and
this file differ on what is required, this file is the record of the
decision and NI is to be fixed.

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

### Compatibility and process

**R3.** Compatibility is owed only to what v0.5.0 stored or synced;
nothing landed after it is migrated, and a stored-format change a
feature needs is made without asking.
Source: 2026-12-12T03:36Z, "We don’t care about supporting anything
landed since 0.5 as nothing has shipped yet"; 2026-12-13T20:24Z, "What
we store is changing from 0.5 and that happens either way so doing it
now is the right call, I don't care about compatibility between what
landed after 0.5 and whatever we'll release next".
State: not checked (a policy; see the CHANGELOG's compatibility bullets).

**R4.** All notation, layer and view work lands on
`feat/notation-integration` (PR #1022) and reaches `main` in one merge.
Source: 2026-12-12T00:13Z, "My suggestion to it was to have separate
branch like `feat/notation-integration` that could target main and all
other stacked PRs and new ones could target `feat/notation-integration`
and land there. We can then merge the whole thing in one step once ready
to main."
State: in force. PR #1025 targets `feat/notation-integration`.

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

**R8.** `query` is not a form: it fails as any undefined form does, its
name is free for a macro, and `concept` is the one definition of a
derived relation.
Source: 2026-12-13T15:45Z, "So maybe just drop query and we simply allow
aggregators we have in concepts"; 2026-12-13T15:23Z, "It also should be
possible to define query macro".
State: built on `feat/m1-legacy-removal` (`tests/query_word.rs`,
`a_query_form_fails_as_any_undefined_form_does`,
`a_document_may_define_a_macro_named_query`); not on
`feat/layered-todo-m1`, where `src/expand/query.rs` is still present.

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

**R13.** Supplied formulas are written infix,
`({:text ?s} syntax/read {:at ?n :tree ?t})`; the labelled spelling is
legacy.
Source: 2026-12-13T21:23Z, "Yes", to that proposal.
State: not checked.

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
works out for things like view/html as not being part of the core." His
words for the macro half are "might be a good idea": recorded as the
requirement, to confirm for macros.
State: not checked. A rule's `:name` is stored nowhere today
(`phase/compile.rs`, per the updates topic); whether every trailing
keyword on every form is kept as a fact on the form's entity has not been
audited, nor whether an un-namespaced document macro word is refused.

### Same-name definitions

**R14.** Several definitions of one unstarred name are alternatives,
one elected whole by the ordinary election, and every read sees that
record (elect, then narrow); alternatives that must all be visible are
starred.
Source: 2026-12-13T18:32Z, "Your suggestion makes sense to me and is
coherent", to that proposal (coordinator's brief C17). This replaces
his earlier "disambiguate by signature" of 2026-12-01 and 2026-12-02.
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
?". Recorded as the coordinator's recommendation, backed by the probe
C20 (one name cannot carry two displays by root key). To confirm.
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

**R21.** Views nest without a depth limit.
Source: 2026-12-12T09:44Z, "I assume no nesting limit in the views like
it could be many lists containing many items containing many items
etc..".
State: not checked.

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

**R39.** Nothing an application or a rule writes may name a `dialog.`
relation: it is refused at the check, at rule install and at the commit.
Layers, their pointers and rule storage live under `dialog.` and are
written by the system only, so a rule cannot move a layer's pointer.
Source: 2026-12-14, "Layers should be written under dialog. prefixed
domain which should be rejected even at compile time by everything hence
rules should not be able to move pointers".
State: not built. `is_reserved` (`rust/dialog-corpus/src/tree.rs`) exempts
`dialog.branch/tree` and `dialog.branch/revision` and admits other
`dialog.*` names; a review showed a rule deriving a pointer fails a stack's
commit and, on a bare branch, leaves a stack that cannot open. A peer can
still sync such data, so the read side tolerates it (R2).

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

**R32.** Everything on the page is drawn by the notebook's views; the
host page knows nothing of the application.
Source: 2026-12-12T02:47Z (Goal 2), "uses our view system for all of
the UI stuff not some JS talking to backend and then applying changes
somehow".
State: built on `feat/layered-todo-m1`:
`examples/layered_todo/index.html` holds only the generic transport,
`dialog-html`'s applier and a debugging field.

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

## Open decisions

Each awaits the maintainer; the recommendation on record is in brackets.

1. Two displays: two relation names, a channel layer per display, or a
   root key by convention [two names, R18].
2. Retracting a stored rule from a document [a rule's name is a binding,
   retracted as a fact; `(retract rule:…)` stays until decided].
3. A fact of several relations, `(?l :layer/label ?n :layer/position ?at)`,
   as an authored form [keep: the reader splits it before any rule].
4. One name defined two ways (claim and concept, two types) after a
   merge, NI A4 [co-exist as sources].
5. Every layer's value of an unstarred claim [a read-only star,
   `(?t :todo/status* ?s :in ?layer)`; he also floated requiring a
   starred relation, 2026-12-12T23:35Z].
6. A rule's write into an undeclared `memory:<name>`, and whether memory
   layers are created on demand, NI L0 "Open" [none; create-on-demand
   would dissolve the first].
7. A deduction citing two unordered layers, read `:in ?l` (breaks R1)
   [none on record: set aside per read, or answer in each layer cited].
8. Where a value a premise cannot use is reported (breaks R2) [none on
   record: beside `left_out`, in the subscription, or as a query].
9. Typed text carried to another document when a site changes document
   [none; behaviour kept].
10. Whether a hand-written primitive `deduce` holding a handler is an
    authored spelling [none].
11. Whether claims are stored and synced, NI §5 [none on record; R33's
    sources bear on it].
12. Milestone 2's conflict policy, NI L14 [none; to specify before a
    storage design].
13. The spread forms `[:ul ... {?at ROW}]` and `[:ul ... #{ROW}]` as the
    final spelling of repetition [his leaning, marked to confirm].
14. Effects and actions, `design/updates.md` on branch `design/updates`,
    status Deciding, undecided: approach E first and F's surface
    [E, then F]; how a payload is declared once `command` goes, Q18 [he
    answered 2026-12-14T01:02Z, "Probably claim could absorb it instead
    and ! will signal it's not retained" and "I think it needs a claim,
    it may not need a layer though in the claim definition"]; how a
    removal is spelled, Q12 [the wrapper `(s :r! (WORD v))`, word open];
    whether a `!` with neither claim nor effect is refused, Q22 [refuse];
    revoking one effect, Q7 [by name]; revoking a cause, Q9 [dormant].
    Q21 is answered (2026-12-14T01:02Z, "I'm ok requiring that you have
    to define concept to describe a circumstance") though the branch
    still lists it open.
15. Every row of NI's calls table marked "to confirm".
16. Where the milestone "Macros as data" sits relative to 1.5 and 2.
    Decided in part (2026-12-13): after milestone 1, "Yeah lets get M1
    done first or it never gets done". Its order against 1.5 and 2 is
    undecided.

## Milestones

### Milestone 1: the layered todo notebook

What he asked for: "a green PR with first milestone so I can test it"
that "uses our view system for all of the UI stuff"
(2026-12-12T02:47Z), and "lets not call it done until those are closed"
of its gaps (2026-12-12T09:17Z).

**Delivers.** NI's milestone 1: runtime-created durable layers, a
sidebar, a todo list elected per field from the highest visible layer,
edits routed to the selected layer, hide and show, reorder, reopen; all
of it as the notebook's views, drawn incrementally by `dialog-html`;
the notation as agreed (R5 to R17) and nothing else.

**Acceptance criteria.**

| # | Criterion | How it is checked | State |
|---|---|---|---|
| 1 | PR #1025 is green on its final head, every check | `gh pr checks 1025` | not yet: draft. `a95944c17` passed all 14 checks (2026-12-13) but holds the durable-layer merge data loss (handoff, S-H1) and none of the worker branches |
| 2 | The worker branches are merged into it: `feat/m1-legacy-removal`, `feat/m1-port-a`, `feat/m1-port-b`, `feat/m1-view`, `feat/m1-keyed-read` (with its stack overflow fixed) | `git merge-base --is-ancestor` for each | none merged |
| 3 | The NI interaction table runs through the rendered controls, volatile and filesystem, with the reopen row | `cargo test -p dialog-notation --test layered_todo` (`it_runs_the_interaction_table_on_a_volatile_stack`, `it_runs_the_interaction_table_and_reopens_on_a_filesystem_stack`) | tests present, not run here |
| 4 | Legacy-spelling inventory at zero: rows L1 to L19 of the inventory have no hit; `src/prelude.clj` and the older walker deleted; the `fact` and `rule` rules and `(all …)` gone from `src/phase/prelude.clj` | the inventory's searches, copied into NI | not zero (R5) |
| 5 | `(query …)` fails as `(frobnicate …)` does; a macro named `query` runs | `tests/query_word.rs` | on `feat/m1-legacy-removal` only, not merged |
| 6 | Electors and aggregators work in heads and bodies, select included (R9) | `within.rs`, `election.rs` | on `feat/m1-legacy-removal` at `8bf75dd29`, pushed; review fixes C33 items 3 to 5 remain; not re-reviewed |
| 7 | `view/html` is the view form, its head holding markup directly, checking markup and handlers at check time; plain `view` fails as unknown (R15 to R17) | `tests/display_macro.rs`, `tests/handlers.rs` | on `feat/m1-view` at `ef704fbc8` with the direct head; two review rounds fixed, the fixes not re-reviewed; not merged |
| 8 | NI holds "the notation, complete" and says nothing else is accepted (R6); NI line 5 corrected | reading NI | not built |
| 9 | Layers follow L0, converge, and run rules only from session and memory layers (R25 to R27) | `existence_tests.rs`, `convergence_tests.rs`, `rule_layers_tests.rs` | built |
| 10 | Two replicas reordering or dragging at once converge, each member shown once | `layered_todo.rs` `it_converges_when_two_replicas_reorder_at_once`, `it_converges_when_two_replicas_drag_one_layer_at_once` | tests present |
| 11 | One rendering path, incremental (R29, R30); the page is views only (R32) | search for `Step::View`, `Markup`; `index.html` | built |
| 12 | No known breach of R1 or R2 among accepted inputs (NI §5 rows "two unordered layers" and "data a view's premise cannot use"; the keyed-read stack overflow) | the named tests turned into passing pins of the decided behaviour | open: fixes in progress on `feat/layered-todo-m1` (handoff, sections R and S) and `feat/m1-keyed-read` (W1) |

**Demo.**

1. `cargo run -p dialog-notation --example layered_todo`; open
   <http://127.0.0.1:8796/> (`TODO_FRESH=1` to start clean).
2. Follow NI's interaction table: create Draft above Base, select it,
   rename "Milk" to "Oat milk", add "Bread"; create Review, rename to
   "Tea"; hide and show layers in the table's order; select Base and
   rename to "Coffee". Each step shows what the table says.
3. Reorder a layer with Up and Down, then by dragging; tick a todo done;
   remove one.
4. Stop the server and run step 1 again without `TODO_FRESH`: the three
   layers and their contents are back.
5. In the browser's network panel, each interaction answers with ops
   touching only what changed; nothing redraws the page.
6. `cargo test -p dialog-notation --test layered_todo` runs the same
   script headless on both providers.

### Milestone 1.5: reorder layers by dragging

Defined in NI ("Milestone 1.5"), specification only. His purpose,
2026-12-13T01:11Z: "Yeah main reason for drags is to make sure we
actually can handle complicated events and temporary state (in session)
to make sure UI system can manage such use case. If we find that it can
not and adding support is huge effort we may pivot and expose such
things with web components, but we should at least try". Acceptance
criteria and the gap table are in NI; several rows are built on
`feat/layered-todo-m1`.

### Milestone: Macros as data

The deliverable he asked to be defined (2026-12-14T01:02Z): rules about
syntax stored and synced, and `view/html` a macro defined as data
(R33 to R36). Decided by him (2026-12-13, "Yeah lets get M1 done first
or it never gets done"): milestone 1 ships with today's built-in
`view/html` as the stopgap, this milestone replaces it, and none of it
starts before milestone 1 is done.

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
  produces, SVG elements in the SVG namespace. Not checked yet: whether
  `dialog-html` creates namespaced elements today, and where its policy
  lists HTML tags and attributes.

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

**Acceptance criteria.**

1. A rule about syntax written in one document is read back from the
   branch by a new analyzer that never saw the document, and from a
   second replica after sync. Test as a peer, both providers.
2. Two replicas holding the same macros, received in opposite orders,
   expand a document to the same forms.
3. A peer's macro that does not parse, or that expands forever, is set
   aside and reported where a query can read it; the replica opens,
   other macros and every unrelated read answer as before. Test as a
   peer (R2).
4. A test where a macro rewrites a handler key inside markup, and one
   where a macro refuses a payload whose type does not fit the command's
   declared claim, by asking for that claim.
5. A macro's refusal is matched by its author's code with `matches!`.
6. `view/html` has no Rust of its own (no `impl Macro` for it; search),
   and the view tests of milestone 1 pass unchanged.
7. A document-defined `view/svg` passes a test with no display-specific
   Rust in the diff: `[:circle {:cx 5 :cy 5 :r 4}]` is accepted under
   `view/svg` and refused under `view/html`; `[:div …]` is accepted under
   `view/html` and refused under `view/svg`; an attribute outside an
   element's set is refused; each refusal carries the code the macro's
   author chose. The page shows the SVG drawn (a browser test asserts the
   element's namespace), updated incrementally like any view, with a
   handler on an SVG element posting a command.
8. Demo below runs as written.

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

### Milestone 2: edits across visible layers succeed by observation

Defined in NI ("Milestone 2"). His words for its content not found in
the sources read; this session refers to it only by name
(2026-12-13T01:01Z, "If you do maybe get started with milestone 2.").
Its conflict policy is open decision 12. Not yet defined further.

### Milestone 3: Sapling-style chat

Defined in NI ("Milestone 3"). His earlier words, `human.md` line 2369
(2026-12-01): "We should also define something like chat.clj should
basically recreate saplings chat demo with threads and paging and
scrolling". Not yet defined further.

## How to keep this file

- Update it in the same change as any decision: a new requirement, a
  changed one, a milestone criterion met.
- A requirement changes only by the maintainer's message, quoted with
  its date. A coordinator's or worker's call goes in NI's calls table,
  not here, unless he confirms it.
- "State" names a branch and a test, and says whether the test was run.
  Never mark a requirement built from a worker's report.
- Read this file first after any loss of context, before proposing
  direction. Then read `design/notation-handoff.md`: the state of each
  branch and the remaining work, item by item.
