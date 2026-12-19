# Macros as data: decisions

Track brief: `design/notation-handoff/2026-12-19-tracks/macros-design.md`.
Read on 2026-12-19 against `origin/feat/layered-todo-m1` at `d9745cad`
(#1063 merged). Nothing here was run; "today" means the code read at that
head.

Each section gives the options, what each costs and breaks, a
recommendation, and the one question for the maintainer. A recommendation
is not a decision: the answer goes under **Answer**, quoted and dated.

On 2026-12-19 the questions were not asked. Each recommendation below is taken, to confirm, and none is the maintainer's decision yet.

The questions go to the maintainer in this order, the one that blocks the
most first: D1, D2, D3, D4, D5, D6, D7, D8.

## What the expander does today (the facts the options rest on)

- `Rules` (`src/phase/expand.rs`) is one vector: the prelude's rules,
  then a document's. At each step the first rule whose pattern applies
  wins (`Rules::step`, `for rule in &self.rules … break`). The order is
  the order the rules were pushed.
- A document's rule must apply a word (`Rules::read`). A rule defined
  again under its `:name` replaces every earlier rule of that name
  (`forget`). Two rules of one word under different names are both kept,
  and the one pushed first wins.
- A built-in macro (`view/html`, `Macro` in `expand/builtin.rs`) is tried
  before the rules. Its `check` is asked after the document's claims are
  declared, with `Relations`. Expansion itself is given no claims, because
  claims come out of expanding (`concept` declares one).
- Rules about syntax live only in the analyzer's memory. Engine rules are
  stored as `dialog.rule/*` facts, the body as canonical bytes under the
  hash of its descriptor (`dialog-repository/src/rules.rs`). A rule about
  syntax compiles to no engine descriptor, so it has no stored form.
- Set patterns are matched with no bound on backtracking
  (`src/pattern.rs`). `Bound` limits what a form grows to, not the time a
  match takes.

## D1. How stored macros are ordered (blocks the storage pull request)

Delivers (a); criterion 2. The order must be the same on every replica,
never the order of arrival.

Today the order is push order. Once macros arrive by sync, push order is
arrival order, which breaks criterion 2 for any word two definitions
cover.

**Options.**

- **A. No order across macros: one definition per word, elected.** A
  macro is one definition for one word: its clauses (today's rules of
  that word) in the order written, stored as one value. The first clause
  that applies wins, as in the prelude's `command` today. Two definitions
  of one word are alternatives of an unstarred name, and the ordinary
  election picks one (R14, R26): the higher visible layer, then the
  ordinary tie-break. No two definitions are ever both tried, so there
  is no order between them to get wrong.
  - Costs: small in the expander (look up by word instead of scanning
    the vector). The stored form keys a definition by its word.
  - Breaks: a document that writes clauses of one word under two names,
    meaning both to apply, must write them as one definition. The
    `:name` of a clause stops mattering (it is the word).
- **B. A total order over rules, by content hash.** Every rule of every
  macro in one list, sorted by the hash of its stored bytes; first match
  wins.
  - Costs: small.
  - Breaks: the order is deterministic but arbitrary. An author's own
    clause order inside a macro is lost unless the clauses are one value
    anyway, which is A. A library's later fix can lose to its older
    definition because the hash sorts lower.
- **C. Ambiguity refused.** Every definition is tried; if two apply and
  disagree, the form is refused at the check (the design topic's model,
  `design/macros/kernel.md`, "No answer and two different answers are
  both refused").
  - Costs: medium: every definition is tried at every step.
  - Breaks R2 in spirit: a peer that syncs a second `view/svg` makes
    every local document using `view/svg` refused at its next check,
    though nothing local changed.

**Recommendation (first written): A.** Since replaced: see the principle below and the answer. It removes the question instead of answering it.
It uses the election and layers that already exist for every other
definition, so a user's layer can override a library's macro the way it
overrides a library's concept. B gets determinism by losing what the
author wrote. C lets a peer turn a working document into a refused one.

**Question.** Shall a stored macro be one definition per word, its
clauses in written order, with several definitions of one word elected
like any unstarred definition, so that no order between macros exists?

**A principle on record that bears on D1, found after the recommendation was written.** For name resolution from the database, the maintainer decided (2026-12-14, [`target-notation.md`](https://github.com/dialog-db/dialog-db/blob/design/target-notation/design/updates/target-notation.md), line 259): "if there is an ambiguity compiler rejects and list out options to choose from and compiled version inlines unambiguously so other forms added have no impact."

That is option C applied to names. It also removes C's cost as stated above. If what a document compiled to is stored inlined, a peer's second `view/svg` cannot change or break it. It can only make the next check of a document that uses the word ask its author to choose. A against C is therefore the maintainer's call between two stances:
- **A:** a layer overrides a macro silently.
- **C:** ambiguity is refused and listed, consistent with how names resolve.

C needs the compiled output stored, which C5 provides. Until confirmed, A stays the one taken.

**Answer.** Not answered. Option C taken by the macros session on 2026-12-19, to confirm, on the M1 supervisor session's instruction. It replaces A, which was taken earlier the same day. Reason: the maintainer's name-resolution decision of 2026-12-14 (`design/updates/target-notation.md`, line 259) already covers this case. Ambiguity is refused with the choices listed, and the compiled output inlines its choice, so a later form has no effect. A would add a second rule for macros that contradicts it. As taken:
- each definition holds one word's clauses in written order (A's unit, kept);
- a word with one definition in force expands by it;
- a word with two or more definitions in force refuses the form at the check, listing each definition, and the author chooses;
- what a document compiled to is stored inlined (C5), so a definition that arrives later changes nothing already compiled.

If the maintainer wants A, it changes back.

## D2. Whether un-namespaced macro words are built-ins only (R40's second half)

R40 (2026-12-14): "It might be a good idea to do the same for macros,
which works out for things like view/html as not being part of the core."
This conflicts with R8 (2026-12-13T15:23Z): "It also should be possible to
define query macro", pinned by `a_document_may_define_a_macro_named_query`
(`tests/query_word.rs`). `query` has no namespace.

**Options.**

- **A. Refuse an un-namespaced word in every macro a document or a peer
  defines.** Core words stay core, and a library's words carry its
  namespace. R8's test becomes `(app/query …)`. The requirements file
  takes the later message where two disagree (R40 is later), but R40
  says "might", so it needs your word.
  - Costs: small (one refusal in `Rules::read`, with its variant).
  - Breaks: R8's literal wording; any tonk library macro with a bare
    word.
- **B. Allow a bare word that is not core (today).** Core words, the
  prelude's words and built-ins are refused; anything else is allowed.
  - Breaks: the namespace stops protecting anything once macros sync. A
    peer's bare `toggle` takes the word for every replica that receives
    it, and a later core word of that name collides with stored data.
- **C. Bare words only in a document's own macros, never stored.**
  - Breaks R33: every rule is storable.

**Recommendation: A.** Once macros sync, a bare word is a shared global
name that any peer can claim. That is the case R40 reserves for the core.
C contradicts R33, and B leaves future core words colliding with peers'
data.

Also answered on 2026-12-16 as OQ6 on draft PR #1066: "Non core macros require namespace".

**Question.** Shall every macro a document or a peer defines be refused
at the check unless its word is namespaced (`app/query`, `view/svg`), with
R8's `query` example becoming namespaced?

**Answer.** Decided by the maintainer, 2026-12-19: "Unnamespaced macros are reserved for the dialog core, user space defines namespaced ones". The quote was relayed to this session by the M1 supervisor session; it was not read here first-hand. Option A.

What follows:
- R8's example becomes namespaced, `(app/query …)`, and so does its test, `a_document_may_define_a_macro_named_query` in `tests/query_word.rs`. A bare `(query …)` still fails as any undefined form does.
- `notation-requirements.md` is not edited here (`common.md`). Its owner updates R8's example and R40's "to confirm for macros".

## D3. How a macro asks for resolution (delivers (c))

### What "Type Systems as Macros" does

Read from the paper (Chang, Knauth, Greenman, POPL 2017), not from
memory:

- **Types ride on the expanded syntax.** A macro attaches a type to its
  output as a syntax property under the key `'type` (`add-τ`, §3.2, fig.
  4). To learn a subterm's type, a macro expands that subterm itself
  with `local-expand` and reads the property back (`compute-τ`). "In
  other words, expanding an expression also type checks it" (§3.2).
- **Expansion is depth-first on purpose.** The ordinary expansion is
  breadth-first, "incompatible with type checking, … which proceeds in a
  depth-first manner", hence `local-expand` (§3.2).
- **The type environment is the macro environment.** A bound variable
  becomes a local macro that expands to a fresh identifier carrying its
  type (`let-macro`, §3.3, fig. 6). Turnstile users never thread Γ by
  hand (§4.2).
- **Rules are bidirectional.** `⇒` synthesizes a type and `⇐` checks
  against an expected one. The default `⇐` is "synthesize, then compare
  with the type check relation" (§4.2). Error messages are written by the
  rule (`#:fail-unless`, fig. 7) and are reported "with surface language
  terms" (§4.1).
- **A language extends another** with `(extends stlc #:except #%datum +)`
  and redefines what it excepts (§4.3, fig. 14). Shared hooks such as the
  type check relation are overridable parameters (§5.2).
- **More than types.** Any number of properties propagate; fig. 17 adds
  an effect set beside the type (§5.5).

### What fits dialog and what does not

Turnstile works because each form's macro is also its type rule, so a
subterm's type is known when the subterm has been expanded. Dialog types
differently:

- A variable's type comes from inference over a whole rule body after
  expansion. Number typing infers from use (R41), and `bound_types` in
  `phase/view.rs` reads the premises.
- Claims are declared document-wide before checking ("claims first, so a
  form may come before what it uses", `phase/document.rs`).

So at a macro's step a term's type is not yet known, and the claim it
would ask about may be one that another form's expansion has not yet
declared. Two things carry over directly:

- The `⇐` default: a check is "the type, once known, compared with the
  expected one". A check does not have to run at the moment of
  expansion.
- Refusals written by the rule, located at the surface part.

### Options

- **A. Check rules, asked after the claims are declared and the types
  inferred (the `Macro::check` seam, as data).** A macro has expansion
  clauses, which see no claims, as today. It also has check clauses,
  asked of each form it expanded once claims are declared, with
  premises that read declarations: `(claim :todo/create ?fields)` reads
  the declared fields and types.
  - For a term whose type is inferred, an expansion clause leaves an
    obligation in what it writes, for example `(fits ?x :number)` with
    the macro's code. The analyzer discharges it after type inference
    and refuses with that code (Turnstile's `⇐` default, run at the
    point where dialog knows types).
  - Costs: medium. The seam and the two phases exist today. New: check
    clauses as data, a premise over `Relations`, and the obligation form
    the type check discharges.
  - Breaks: nothing of milestone 1. The obligation part depends on
    milestone 1.1's type check (#1071, #1077 to #1079).
- **B. Turnstile's interleaving.** An expansion step may ask the type of
  a subterm, which expands and infers it there and then.
  - Costs: large. Type inference would run per subterm, mid-expansion,
    before the document's claims are all declared. It would also rework
    the type check milestone 1.1 is changing.
  - Breaks: claims declared later in the document are not visible, so
    forms would depend on their order. That is what "claims first" was
    written to prevent.
- **C. Rust built-ins for checks that need resolution** (R36's
  stopgap).
  - Breaks R35 for `view/html` and R34 for any library display that needs
    a typed check.

**Recommendation: A.** It is Turnstile's idea (checks written in the
rule, reported at the surface term, `⇐` as "infer, then compare") placed
where dialog knows types, instead of moving type inference into
expansion. It matches the design topic's line, "A macro sees
declarations, never inferred types" (`design/macros.md`), and adds
obligations for the inferred case.

**Question.** Shall a macro resolve through check clauses asked after the
claims are declared (reading declared claims), with any check on an
inferred type written as an obligation that the type check discharges
with the macro's code, rather than asking types during expansion as
Turnstile does?

**Answer.** Not answered. Option A (check clauses after declaration, obligations for inferred types) taken by the macros session on 2026-12-19, to confirm: the maintainer stopped questions being asked, and the M1 supervisor session told this session to take each recommendation. The other options above stay open until the maintainer confirms or changes it.

## D4. Whether a handler's payload check belongs to the display or to the core

Criterion 4 asks that "a macro refuses a payload whose type does not fit
the command's declared claim, by asking for that claim". Today the check
is in `view/html`'s Rust (`commands`, `bound_types`, `phase/view.rs`).

If the check moves into each display's macro, it becomes optional: a
library display whose macro forgets it accepts a handler whose payload
fails when the page posts it. That breaks R1 ("what is accepted runs"),
and the display did nothing unusual to cause it. Whether a posted payload
fits its command does not depend on the display: a send in `view/svg`
fails exactly as one in `view/html`.

**Options.**

- **A. The core checks every send's payload against its claim, whatever
  display wrote it.** The display macro only lowers its handler syntax
  to the core's send. The macro's own resolution covers what is the
  display's: for example `view/svg` refusing `[:circle {:cx ?title}]`
  when `?title` is text.
  - Costs: small to medium. Move `commands` and `bound_types` out of
    `view.rs` into the generic check of a send held in a value. Item 4
    of `expand.rs`'s module doc already lowers such sends generically.
  - Changes: criterion 4's second example becomes the display-specific
    one above.
- **B. Each display's macro checks payloads through resolution
  (criterion 4 as written).**
  - Breaks R1 for any display that omits the check.

**Recommendation: A.** A check that every display needs for R1 to hold is
not a display's choice. Criterion 4 still proves resolution, with a check
that really belongs to the display.

**Question.** Shall the check that a handler's payload fits its command
be the core's for every display, with criterion 4's resolution example
changed to a display's own check (an SVG attribute that takes a number)?

**Answer.** Decided by the maintainer, 2026-12-19: "Point is that view/html should be able to define it so it could enforce invariants, core should not be even aware of view/html". The quote was relayed to this session by the M1 supervisor session. Option B, against the recommendation: the payload check is the display macro's, written with resolution (D3), and criterion 4 stands as written. The core knows nothing of `view/html`.

What covers R1 for a display that omits the check: a fired payload is checked once more when it is posted. Read at `d9745cad`, not run:
- `dialog_html::Command::send` (`rust/dialog-html/src/event.rs`) turns a fired event into a send. Its documentation says "A host sends it through its analyzer, which checks it against the command's claim, as it checks a send a person types". The layered todo host does so (`examples/layered_todo/host.rs`, `checked`). A payload that does not fit is refused there, before anything is staged.
- This backstop is the host's check, not the commit's. A host that stages a posted command without the analyzer has none, and I found nothing at the commit that checks a value against a notation claim.
- No test pins it for a fired payload. The `Mistyped` tests (`tests/numbers.rs`) cover sends whose terms premises bind, at the check. No test posts a fired datum of the wrong type, such as text read into a `natural` field, and asserts the variant with nothing written. Plan pull request 6 adds one.
- Whether the backstop must also hold at the commit, for a host that skips the analyzer: **yes, taken by the macros session 2026-12-19, to confirm** (on the M1 supervisor session's instruction). Reason: `design-principles.md` says "A local writer is refused at the commit". This does not contradict D4. The check is against the notation's claim, which is core; `view/html` keeps its own invariants, and the core still knows nothing of it.
- **It depends on change C5 of [`target-notation.md`](https://github.com/dialog-db/dialog-db/blob/design/target-notation/design/updates/target-notation.md) (draft PR #1066), which is decided.** The commit needs the claim a posted command must fit. Claims stored on the branch and resolved from the database were decided by the maintainer on 2026-12-16 (OQ5: "Either way 0.6 is breaking change so I want 0.6 to do what's best not compromise and require another breaking change"; OQ9, cardinality is part of the attribute). That file records it as C5. So 6b needs no decision of its own: it waits on C5 being built. Open decision 11 of `notation-requirements.md` is settled by it.

## D5. What a stored macro is (the stored form, delivers (a))

**Options.**

- **A. Its source, stored as a rule's body is.** One fact set a
  definition under `dialog.syntax/*`, written by the system only (R39):
  - the word, as an unstarred relation keyed by the word, which is what
    D1's election reads;
  - the canonical bytes of the written definition, under their hash.

  The analyzer reads the definitions in force before a check and expands
  with them in Rust, as today.
  - Costs: large, as the gaps table says: storage, install at commit,
    loading into the analyzer, set-aside.
- **B. Macros run by the query engine.** Syntax is stored as facts and
  expansion is a query, the design topic's "the compiler is a rule"
  (`design/macros/journal.md`, H1).
  - Costs: very large. Expansion would be a query per step, and "as fast
    as the system is today" (claims table, 2026-11-11) has not been
    measured.
  - Breaks: nothing in principle, but the milestone would wait on it.

**Recommendation: A.** Macros are already written as rules. A stores
them and syncs them like rules, which is what R33 asks. B is the larger
direction, which A does not prevent: the stored bytes are the same
either way.

**Question.** Shall a macro be stored as its written definition (bytes
under their hash, indexed by its word, under `dialog.syntax/`) and
expanded by the Rust expander, rather than as syntax facts the query
engine expands?

**Answer.** Not answered. Option A (stored as source bytes under `dialog.syntax/*`, expanded in Rust) taken by the macros session on 2026-12-19, to confirm: the maintainer stopped questions being asked, and the M1 supervisor session told this session to take each recommendation. The other options above stay open until the maintainer confirms or changes it.

## D6. What "set aside" means for a peer's looping macro (criterion 3)

A macro that does not parse, or that is no rule about syntax, can be
found when it is read, and set aside then. A macro that "expands forever"
loops only on some inputs, so no check at load time can find it.
Recording it as quarantined the first time it loops would depend on which
forms a replica happened to expand, and two replicas would disagree.

**Options.**

- **A. Set aside at load only what cannot be read. A looping macro
  refuses each use at the check.** The refusal is `Endless`, naming the
  peer's definition. Nothing else is affected: a document that does not
  use the word, every read, and every sync. Criterion 3 is reworded to
  match.
  - Costs: small. The bound and `Endless` exist.
- **B. Quarantine on first loop.** Recorded where a query reads it.
  - Breaks: replicas disagree on what is quarantined, depending on what
    each one expanded.

**Recommendation: A.** It meets R2: the replica opens, reads, commits and
syncs. It is also deterministic. What is set aside is listed by the same
query as quarantined rules.

**Question.** Shall a peer's macro be set aside only when it cannot be
read, with one that loops refused at each use naming it, and criterion 3
reworded so?

**Answer.** Not answered. Option A taken by the macros session on 2026-12-19, to confirm, on the M1 supervisor session's instruction while the maintainer was away. Narrowed by the Cinch lessons (`plan.md`): check clauses conclude refusals only and always end, so D6 concerns rewriting clauses alone. A rewriting loop is refused at each use, `Endless`, naming the definition. What cannot be read is set aside at load. Criterion 3 is to be reworded to match.

## D7. How `view/svg` reaches `dialog-html`, and what stays in its floor (delivers (f))

`dialog-html` refuses `svg` and `math` in a fixed table (`policy.rs`), and
`applier.js` creates every element with `createElement`, which gives no
SVG namespace. Two findings that the milestone text does not say:

- **The floor is more than "no script, no event-handler attributes".**
  SVG's animation elements can set another element's attribute, `[:svg
  [:a [:set {:attributeName "href" :to ?url}]]]`. `policy.rs` names this
  as the reason SVG is refused today. A floor that admits SVG must refuse
  those, whatever a display's macro allows.
- **The vocabulary check runs at check time from a host-supplied
  `Policies`, keyed by display (`UI`) and by the `:html` field**
  (`view/policy.rs`, `view/shape.rs` `templated`). Moving the vocabulary
  into the macro splits this in two: the display's element and attribute
  sets become the macro's (data), and the floor stays in `dialog-html`'s
  Rust.

**Options.**

- **A. `view/svg` expands to a view whose markup is rooted at `[:svg
  …]`, under the same `:html` key the driver reads.** The driver gives an
  element the SVG namespace when it is inside `svg`, as an HTML parser
  does, and sends a namespace on the wire.
  - Costs: medium (wire version, `createElementNS`, the floor extended to
    SVG).
- **B. A second key and a second relation for each display** (open
  decision 1's "two names").
  - Costs: a second shape path in `templated`, and the driver would need
    to learn the key.

**Recommendation: A.** It needs no change in how a page finds a view, and
open decision 1 can stay as it is. The floor is the part to get right,
and it is the same work under either option.

**Question.** Shall `view/svg` draw under the same `:html` key with an
`[:svg …]` root, the driver choosing the namespace by ancestry, and
`dialog-html`'s Rust floor refusing SVG animation of attributes, script
and handler attributes whatever a display's macro allows?

**Answer.** Not answered. Option A (same `:html` key, `[:svg …]` root, namespace by ancestry; Rust floor) taken by the macros session on 2026-12-19, to confirm: the maintainer stopped questions being asked, and the M1 supervisor session told this session to take each recommendation. The other options above stay open until the maintainer confirms or changes it.

## D8. Where this milestone sits against milestones 1.5 and 2 (open decision 16)

Decided: after milestone 1 (2026-12-13). Facts for the rest:

- Milestone 1.5's table records criteria 1 to 5 and 7 passing in CI at
  `a95944c17` (2026-12-13). Only criterion 6, a latency measurement you
  must accept, is open. I have not re-run those tests at `d9745cad`.
- Milestone 1.5 adds drag handlers to `view/html`, which this milestone
  rewrites as data. Landing 1.5 first gives the rewrite more tests to
  pass unchanged (criterion 6). It does not add Rust to port beyond the
  event kinds.
- Milestone 2 is "not ready to build": it waits on open decision 12 (the
  conflict policy) and a storage design.

**Options.**

- **A. Close 1.5 first, then this milestone, then 2.**
- **B. This milestone first, then 1.5, then 2.**
- **C. 2 before this milestone.**

**Recommendation: A.** 1.5 looks like a measurement away from met, if its
tests still pass, and its tests then guard the port. 2 cannot start
before decision 12, while this milestone can start the day milestone 1 is
met.

**Question.** Shall the order be milestone 1.5 closed first (its latency
measured and accepted), then "Macros as data", then milestone 2?

**Answer.** Not answered. Option A (close 1.5 first, then this milestone, then 2) taken by the macros session on 2026-12-19, to confirm: the maintainer stopped questions being asked, and the M1 supervisor session told this session to take each recommendation. The other options above stay open until the maintainer confirms or changes it.

## D9. How a refusal's code is written (delivers (d))

Taken by the macros session on 2026-12-19, to confirm, while building plan pull request 1 (#1105), on the M1 supervisor session's standing instruction to take the recommendation and keep going.

**Options.**

- **A. A trailing keyword item:** `(refusal ?part "why" :svg/unknown-element)`.
- **B. A labelled term:** `(refusal ?part "why" code: :svg/unknown-element)`. This brings back a labelled spelling, which R13 retired for formulas.
- **C. A map:** `(refusal ?part {:why "…" :code :svg/x})`. This changes the existing two-item form.

**Taken: A.** It adds one optional item and changes nothing a document writes today.

- The code must be a namespaced keyword, as D2 decided for macro words. One that is not is refused where the rule is read, so nothing accepted fails later.
- It is carried as `Error::Coded(code, message)`, the code written without its leading colon.

## D10. Where an element's namespace comes from (amends D7's reasoning)

Taken by the macros session on 2026-12-19, to confirm, while building plan pull request 8 (#1112).

**Found while building it.** D7 took "the driver chooses the namespace by ancestry". But a row drawn inside an `[:svg …]`, the bars of a chart from another view spread into it, has its template read on its own. Ancestry within one template cannot know that row is SVG's. The applier cannot use the page's ancestry either: `Create` makes a detached node before `Place` puts it anywhere.

**Options.**

- **A. Ancestry within a template, plus a root's `:xmlns`.** `[:svg …]` starts SVG's namespace. A template's root may name its namespace with `:xmlns`, which `view/svg`'s macro adds to every root it expands. The namespace crosses the wire on each element.
- **B. The display's.** Every element of a `view/svg` view is SVG's, carried from the macro through the view's record. This needs the record or the claim to carry the display, which is open decision 1, and a display with mixed content (HTML inside SVG's `foreignObject`, which the floor refuses anyway) cannot be said.
- **C. The page's ancestry at `Place`.** The applier would have to make elements again when placed, losing what a person did in them.

**Taken: A.** It is how XML says namespaces, it needs no decision on open decision 1, and a macro states it in data. Only HTML's and SVG's namespaces are accepted.
