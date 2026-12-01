# Facets: one decision, 2026-12-01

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
