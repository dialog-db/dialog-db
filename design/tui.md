# A view renders in a terminal from the same edits the DOM gets

**Phase: Building.** The renderer-neutral applier, cell layout and painter
are built in `rust/dialog-tui`. The view-plan adapter, input and process
boundary remain open.

## Description

The maintainer, 2026-11-30: "I imagined we'd have dialog-tui or something
like that", beside `dialog-html`. On 2026-12-01 he marked it future work,
not scheduled by the views plan, and asked for this branch with the setup
and the design so it can be built alongside.

A view is written in the notation as markup and queries. The engine keeps
it current and a mount layer turns its changes into edits that name no
renderer. A terminal renderer is one more consumer of those edits.

## What it plugs into, decided

Each line is decided in [views](views.md) or its
[plan](views/plan.md); this topic does not reopen them.

1. **Markup.** A view's markup is Hiccup, `[:tag {attributes} children]`.
   A place repeats because its query has cardinality many, not through a
   loop form. `(max ?t)` and `(min ?t)` say the place holds one row.
2. **Per-level changes.** The engine emits, per level of a repeat,
   `Asserted`, `Retracted` and `Changed`. A row is identified by its key,
   the fields it is grouped by; the scalars it shows are its holes. Rows
   are ordered by key.
3. **The mount layer.** `dialog_notation::view::mount` turns level
   changes into `Edit::{Insert, Set, Move, Remove}`. An edit
   carries the values of holes, not rendered markup. A retraction and an
   assertion of one key in what one poll delivers is a `Move`, across
   parents too.
4. **Appliers.** One per target consumes edits: `TextLog` for tests,
   `dialog-html` for the DOM. A terminal applier is a third. It needs
   neither HTML nor the DOM, and the mount layer does not change for it.
5. **Freshness.** A subscription is identified by the hash of its query
   and counts its broadcasts from 0. A consumer that misses one asks for
   a snapshot. A snapshot of a chain may arrive at any time; the mount
   diffs it against what it holds of that chain.
6. **Chains.** Sibling repeats under one parent are separate
   subscriptions, each a `Chain` named by its query hash, which says
   which chain it hangs under and how many leading keys they share. What
   one poll delivers on all of them is a `Frame`, applied together or not
   at all, so a row that moves between sibling repeats stays a `Move`.
7. **Events.** The renderer writes an event on the `view:` channel, and a
   rule maps it to a command on the `control:` channel. The renderer
   never writes application state itself.
8. **Renderer state.** Scroll position, focus and what is hidden are
   facts in the `session:` layer, in memory and never synced. A notation
   line says `in: :session`.
9. **Paging.** A list joins the shared `list/item` interface with one
   rule. The renderer keeps a `window` fact (list, from, to) in
   `session:` and moves it to scroll
   ([the spike](macros/paged-views-spike.md)).
10. **Laziness.** The author marks a subview, a session fact says whether
    it is visible, and its subscription is cancelled when nothing
    subscribes.

## Terminal decisions

- **A facet per renderer, and no fixed vocabulary.** The maintainer,
  2026-12-01, in two messages. First: "I imagined than no static set of
  elements and attributes would be predefined but rather rendererr will
  decide how to interpret them". Then: "I expected that html views and tui
  views would use different facets kind of how in tonk we have `ui` for html
  and I imagined `tui` for console based views. That is to say two would
  probably have different set of components and events". So a concept's view
  is written per facet: `ui` for HTML, `tui` for a terminal. A terminal view
  is its own text with its own components and its own events, not the HTML
  view read differently. Within a facet the tags and attributes are open
  data: the notation and the mount layer carry them and check them against
  no list, and that facet's renderer gives them their meaning. An earlier
  draft of this line said one view is written once and read by every
  renderer; that was a misreading of the first message and is withdrawn.
  `dialog-tui::semantic` today gives HTML-named elements (`ol`, `li`, `p`,
  headings, tables, inputs) a terminal reading; under this decision those
  are the `tui` facet's own components, free to keep those names or not.
- **Layout.** An elm-ui-shaped algebra (`row`, `column`, `el`, text and
  paragraph; `shrink`, `fill` and fixed lengths; padding and spacing but no
  margin) lowers to Taffy at one CSS pixel per terminal cell. Text is measured
  by grapheme display width and paragraphs wrap before their height is
  committed.
- **Drawing.** Ratatui supplies the cell buffer, colours and modifiers, not the
  widget vocabulary. The painter owns boxes, clipping, wide glyphs and a
  semantic colour capability ladder. It can serialize without SGR for
  snapshots.
- **A move.** `TerminalMount` keeps a retained key-path tree and gives a row a
  renderer-local `NodeId` on insertion. A move rehomes the row and its subtree
  without changing those identities. One edit batch applies transactionally.

The layout and painter carry forward the earlier Tonk proof of concept.
Dialog notation supplies the template and mount edits.

## What is open

- **How a facet is written and chosen.** How the notation names the facet a
  view belongs to, and how a renderer asks for its facet's view of a row
  that names its view (`list/item`'s `view: "todo/row"`). Not designed.
- **The `tui` facet's components and events.** Which components exist, what
  each takes, and which events a terminal sends on `view:`. Not designed.
- **A component the renderer does not know.** `dialog-tui` shows its
  children today. Not put to the maintainer.
- **Input.** How keys and the mouse become `view:` events, and what holds
  focus and the text cursor. The DOM applier's acceptance is "move an
  input without losing its value or selection"; a terminal's equivalent
  is not stated.
- **Where it runs.** In the process that holds the stack, or in another
  process reading the `view:` channel.
- **The plan adapter.** Edits intentionally carry holes, not static markup.
  The view plan must give both `dialog-html` and `dialog-tui` the association
  from each mount chain/place to the template path where its rows stand.
  `dialog-tui::semantic::HiccupView` takes that mapping from the host today.
  The current `HtmlMount` still consumes the older `TreeEdit` stream.

## First slice

A read-only applier keeps a retained tree from `Edit`s, gives checked Hiccup
a terminal layout, and draws into a Ratatui buffer. The headless test feeds a
snapshot and batch through the notation mount to draw two to-do windows,
checking order and identity for the row that remains visible.

Driving `rust/dialog-notation/tests/fixtures/paged-query.clj` live also needs the
plan adapter and the composition that opens the named view for each list row.
Scrolling should update the `window` fact in `session:` and render the next
edit frame.

## What moves under it

- The mount layer's input changed on 2026-12-01 (chains and frames) and may
  change again. Write against
  `view::mount`'s types and nothing behind them.
- What produces level changes is being swapped, from an adapter over the
  notation's view maintainer to one nested fold per chain
  ([plan](views/plan.md), step 4). An applier sees neither.
- No dependency cycles: `dialog-tui` depends on `dialog-notation`, never
  the reverse.
