# Facets: one decision, 2026-12-01

> **Superseded, 2026-12-01 (night). Kept as the record.** Every option
> below is superseded: A, B and C, B as built (`2bf5be0`, reverted), and
> the session-fact candidate with guarded clauses. What holds now:
>
> - **A view is an ordinary rule or query** (the principle at the top
>   of [plan](plan.md)). A query is the union of its definitions, each
>   matched by its whole head, and a view takes an ask's constants as
>   any query does (`feat/notation-poc`, merged at `d7f215e`).
> - **The renderer's choice is an ordinary head term, `display:`.**
>   There is one name, a definition per display told apart by a constant
>   in the head, `(query (todo/row ?t is: ?row display: :tui) …)`. A
>   renderer asks with its own constant, and a view that does not care
>   threads `display: ?d` to the views it collects. A view is laid out
>   from the one definition whose head answers its call; an ask that
>   leaves `display:` open is refused naming it (`3f44370`,
>   `rust/dialog-notation/tests/display.rs`).
> - **`view` is to become an ordinary formula** that requires
>   `display:`, so a definition that carries none fails by the general
>   rule for a formula's required terms ([audit](audit.md)).
> - **A collection's key is an ordinary labelled head field.** The entry
>   form `{?k ?b}` goes, and a variable in a line's attribute name makes
>   that field the key. A head constant tells the rows of a
>   concept-headed rule apart, since the variant is the key.
> - **The renderer's accept and refuse policy** comes back keyed by the
>   value of `display:` when it is real on `view`.
>
> **Open, from below:**
> - threading `display: ?d` is refused where the parent is defined
>   today;
> - a replica checks synced definitions under its own policies;
> - a build with no `ui` policy, given a `display: :ui` definition,
>   either skips it or refuses the document.

The maintainer, 2026-12-01, relayed:

1. "I imagined than no static set of elements and attributes would be
   predefined but rather rendererr will decide how to interpret them"
2. "I expected that html views and tui views would use different facets
   kind of how in tonk we have `ui` for html and I imagined `tui` for
   console based views. That is to say two would probably have different
   set of components and events"

So a view is written per facet, `ui` for HTML and `tui` for a terminal,
each its own markup with its own components and events. It is not one
text read by every renderer.

## The question

How does the notation say which facet a view is for, and how does a row
that names a view (`list/item … view: "todo/row"`) resolve to the view
of the renderer's facet?

## What exists

Read at `41dbea0` on `feat/tree-edits-by-path`.

- **How a view is written.** A view is a query whose body has one
  `(view ?x template)`: `(query (todo/row ?t is: ?row) … (view ?row
  [:li ?title]))`. Two places enforce this, both in
  `rust/dialog-notation/src/expand/query.rs`, near the `Some("view")`
  arm:
  - a second `view` in one query is refused ("a query's answer is
    markup once");
  - a `view` with labelled terms is refused.
- **How a view is named.** It is named by its query's name. A name is
  defined once per document: a second definition is
  `Error::Duplicate`, "defined twice in one document".
- **How one view uses another.** A view uses another by collecting it,
  `(todo/item _ list: ?l is: (distinct ?items))`. The plan substitutes
  that query's template in place (`view/plan.rs`).
- **How a view is named by a value.** This exists only in the paged
  spike. `list/item` carries the view's name as text, and the test
  plays the renderer, asking `(select ({view} {subject} is: ?row))`.
  The spike note says the renderer doing this itself is not built
  (`design/macros/paged-views-spike.md`, finding 5).
- **No facet anywhere.** The notation has no notion of one. The tonk
  port names its HTML views by convention, `notebook/ui`
  (`tests/fixtures/notebook-views.clj`).
- **Tonk.** Tonk keeps views in a concept's views dictionary, keyed by
  facet. This is as relayed; not read here.

## Approaches

**A. Facet in the name, by convention.** Write `todo/row` for HTML and
`todo/row-tui` (or `todo.tui/row`) for a terminal. A row names the view
without its facet, and the renderer appends its own before asking.

- What it costs:
  - nothing in the notation;
  - the checker cannot tell a facet's view is missing; the renderer
    finds out when it asks;
  - the convention fights the naming of layers (gaps row 58: `/`
    already joins words, and a layer qualifies a name);
  - each facet's view repeats the query's conditions, or calls a shared
    query for them.

**B. A facet term on `view`, several per query.** For example:

```clj
(query (todo/row ?t is: ?row)
  (todo ?t title: ?title)
  (view ?row [:li ?title] facet: :ui)
  (view ?row [:line ?title] facet: :tui))
```

The conditions are written once and the markup once per facet. A plan
is made for one facet, `Plan::of(tree, facet)`. Collecting a query
substitutes the same facet's template. A name in a row resolves as
today, and the renderer asks with its facet.

- What it costs:
  - `view` takes a term, and a query holds one view per facet (both are
    refused today, so nothing written changes meaning);
  - `select` and `Live::watch` take a facet;
  - the analyzer keeps a template per facet;
  - an unwritten facet defaults, say to `:ui`.
- What it gains: the checker can refuse a view tree that collects a
  query with no template for that facet, at check time.
- What it does not answer: where the facet's names get meaning.

**C. Views as data keyed by facet, as tonk does.** Write a views map on
the concept, `(views todo ui: todo/row tui: todo/row-tui)`, kept as
facts. A row names the concept or its view role, not a query. The
renderer's facet is a fact in `session:`, written by the renderer like
the window. A rule joins `views` on it, so the row arrives already
naming the facet's query.

- What it costs:
  - a new form, and facts for it;
  - a join per row;
  - the facet becomes session state the renderer must write before it
    subscribes;
  - views become replicated data, so the same view can differ across
    branches.
- What it gains:
  - it matches tonk, which makes porting tonk's views direct;
  - it follows the decisions already taken that state is data in
    `session:` (laziness, windows).

## Matrix

| | A: name convention | B: facet term on `view` | C: views map as facts |
|---|---|---|---|
| Notation change | none | analyzer, plan, select | new form, rule, session fact |
| Missing facet found | at render | at check | at render (an empty join) |
| Conditions written | once per facet | once | once per facet's query |
| Matches tonk | loosely | no | yes |
| Named by a value (paged rows) | renderer appends facet | renderer asks with facet | rule resolves before the row arrives |

## Recommendation, for the maintainer to decide

B, with C's resolution added later if views must be data:
- B keeps one query per meaning and refuses a missing facet early.
- The paged spike's "named by a value" works under B unchanged, since
  the renderer supplies its facet when it asks.

Under every option, the mount layer and `Places` are unaffected: they
describe the facet's template that is mounted.

## Open

- **The facet's name space.** Is `:ui`/`:tui` a closed pair, or as open
  as tags are?
- **The default.** What is the facet of a view written without one?
- **Fallback.** May a `tui` renderer fall back to `ui`?

## Decided, 2026-12-01 (late)

The maintainer, relayed:

- "I imagined views as queries and you could have many named ones
  consequently you could have ones named tui or something like that
  which is not exactly tonk shaped but close. Point is you discover what
  views exist for which concept allowing us to list them etc.. I am ok
  with option B to unblock tui although I don't actually know what
  option B is here."
- On the safety rules: "I would imagine renderrer chooses what to accept
  and what to reject".

So:

- **Option B goes ahead, to unblock `tui`:**
  - a `facet:` term on `view`, with one view per facet in a query;
  - `Plan::of(tree, facet)`, and `select` and `watch` take a facet;
  - collecting a query takes the same facet's template;
  - a view tree that collects a query with no template for that facet
    is refused at check time.
- **Facet names are open.** `ui` and `tui` are two of them; the
  notation keeps no list.
- **No fallback** from one facet to another.
- **A view written with no `facet:`.** The rule is proposed here, for
  the maintainer to confirm: it is the facet `ui`. Every view written
  so far, the tonk port's included, is HTML, and tonk's own default
  facet is `ui`. So nothing written changes meaning. The other
  candidate is to refuse a `view` with no facet, which makes every
  view written so far fail.
- **The safety rules leave the notation.** Each renderer decides what
  it accepts. This is how it is built, so that no template is ever read
  unchecked:
  - The notation, behind `markup`, holds a small policy trait with no
    HTML in it. The template reader consults the policy of the
    template's facet wherever a template is read: check and plan. An
    author is still refused while writing, and a reading replica still
    refuses an unsafe synced view before it mounts.
  - The `ui` policy is exactly today's rules (`ELEMENTS`, `RESERVED`,
    `SCRIPTED`, `safe`, `URLS`, `SCHEMES`, `srcset`). It moves beside
    the HTML applier, with its five tests.
  - A facet with no policy supplied accepts any name. The exception is
    `ui`: reading a `ui` template with no policy supplied is a typed
    error, not acceptance.
  - The shape checks (`settable`, the `:on/` syntax) stay in the
    notation.

## What B does not answer: listing a concept's views

The maintainer's point is discovery: which views exist, for which
concept, with which facets, so they can be listed. B says where a facet
is written. It does not make the answer queryable.

**How it is answered.** A query over the stored definitions, of the
shape `(view-of ?query concept: ?c facet: ?f)`. Its rows are each query
that has a view, the concept it answers over, and each facet it has a
template for. A renderer, or a tool, lists the views of `todo` under
`tui` by asking it.

**What it needs from definitions as facts, on the notation side:**

1. **Definitions are facts on the branch.** Decided in
   `design/macros/design-boundary.md` (step 4, "Definitions written as
   facts"), and not built: the analyzer holds definitions in memory,
   and the driver writes none (gaps row 58,
   `design/macros/design-pipeline.md`). The plan it cites,
   `definitions-plan.md`, is not in this repository.
2. **A query's views are stored as data, not only as its text:** for
   each `(view ?x template facet: f)`, the facet, kept beside the
   query's definition. Without it, listing means re-analyzing every
   stored query.
3. **The concept a view answers over.** Today a query names no concept.
   Its entity is read through its conditions:
   `(todo ?t title: ?title)` reads `?t` as a `todo`. Listing "views of
   `todo`" needs that concept recorded at definition time. Two ways:
   - inferred: the concept of the first condition that reads the head's
     entity;
   - written by the author.

   The inferred concept is ambiguous for a query whose entity is read
   through two concepts, and for a query of no entity
   (`notebook/directory`). Which way is open.

**Missing today:** all three. Until (1) exists, a listing can only be
answered by an analyzer over the documents it was given, which does not
follow the branch (`design-pipeline.md`, "What a real
`notation/analyze` needs"). B is built so that it adds (2)'s data to the
analyzed definition: the facets of a query's views are known after
analysis, ready to be written once definitions are facts.

## Corrected, then on hold, 2026-12-01 (night)

The maintainer saw B's example, two `view` lines in one query:

> "Ok I imagined b I guess but also that those would be defined as
> separate queries not as one. That specific rule seems to me would
> return nothing because ?row can't unify there at all"

He is right on the semantics. Two `(view ?row …)` lines that bind one
`?row` to two values are a conjunction that cannot hold. Reading them
as alternatives, picked by facet, would make `view` the only place in
the notation where lines of a body are alternatives. The "several views
per query" part of B is withdrawn. The revision relayed:

- A view stays a query with exactly one `(view ?x template)`, and a
  second `view` in a query stays refused.
- Facets are separate named queries, each with its own conditions.
  Shared conditions go in a query or a concept both read.

Then the whole facet-term design was put on hold:

> "I'm not sure I love your facet example either"

A candidate being considered:
- the renderer's facet is an ordinary fact in `session:`;
- a view name may have several clauses, each guarded by a premise on
  that fact;
- so alternatives are a disjunction of clauses, not a tag on `view`.

The commit that built B and the policy move, `2bf5be0`, was pushed
before the correction and the hold reached this session. It is
reverted by the commit after it. The code stays in history, and
reverting the revert brings it back if a part of it is wanted.

**The policy move is held with it.** The `ui` template reader still
refuses against the fixed lists in `view/markup.rs`.

**Under any facet design, a row that names its view must resolve to a
view.** That resolution is kept behind one function (the work on (c)),
so a facet rule can slot in there.
