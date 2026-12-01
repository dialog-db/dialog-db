# A view renders in a terminal from the same edits the DOM gets

**Phase: Building.** `rust/dialog-tui` applies live view edits, paints
terminal cells and routes terminal input. The host process boundary and
branch-wide discovery remain open.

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

- **A display per renderer, with renderer-defined markup.** The maintainer,
  2026-12-01, in two messages. First: "I imagined than no static set of
  elements and attributes would be predefined but rather rendererr will
  decide how to interpret them". Then: "I expected that html views and tui
  views would use different facets kind of how in tonk we have `ui` for html
  and I imagined `tui` for console based views. That is to say two would
  probably have different set of components and events". Views are ordinary
  queries. A query name can have a definition for each display, selected by a
  head term such as `display: :tui`. The terminal asks with that term and a
  collecting query passes its display to the child query. The engine joins
  the rows. Tags and attributes are open within a display and the renderer's
  policy decides which names it accepts.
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
- **The plan adapter.** `dialog_notation::view::places::Places::of(&plan)`
  maps each chain and level to its markup and slot. `TerminalMount` with
  `HiccupView` and `dialog_html::HtmlMount` both use it with the same
  `mount::Edit` stream.

The layout and painter carry forward the earlier Tonk proof of concept.
Dialog notation supplies the template and mount edits.

## What is open

- **Branch-wide view discovery.** A host can discover from the notation
  documents it has loaded. Listing every view of a concept on a branch
  depends on definitions being stored as facts. An association for views
  that directly read several concepts is still open.
- **A component the renderer does not know.** `dialog-tui` shows its
  children today. Not put to the maintainer.
- **Text editing.** The host can receive printable keys. A text control
  with its own draft, cursor and selection is still open.
- **Where it runs.** In the process that holds the stack, or in another
  process reading the `view:` channel.

## Terminal components and events

For the read-only slice, `column` stacks, `row` and `line` lay items
out horizontally, `paragraph` wraps, and `box` borders and clips its
children. `list` and `numbered-list` add markers to child rows. Unknown
tags show their children in a column. The terminal policy accepts tag and
attribute names. The painter skips any grapheme containing a control
character before writing a cell, including ESC, BEL, and C1 controls from
live holes. Paragraph newlines affect layout.

`TerminalMount::input_frame` lays out the same view for drawing and hit
testing. `InputState` keeps focus by row ID and template element path.
Tab and Shift-Tab traverse visible controls. Enter, Space and a primary
click can emit `activate`. Arrow keys, Page Up, Page Down and the wheel
can emit `scroll` with `.direction` and `.lines`. An unhandled key can
emit `key` with `.key` and, for a printable character, `.text`. Only
authored `:on/activate`, `:on/scroll` and `:on/key` bindings emit events.
A host can translate Crossterm events with the `native-input` feature.

`ViewEvent::changes` encodes the event on `view:`. Its binding name and
kind are `view.terminal/binding` and `view.terminal/kind`. Projected
fields are under `view.terminal.arg`. The host sends them through the
channel and dispatches the stack. The application supplies the rule from
the event to its `control:` command. The live test exercises that boundary
for click and wheel actions.

## Select a terminal view

`discovery::Catalog::read` scans the host's loaded notation documents.
It lists queries with terminal or variable-display markup and associates
a query with a concept when exactly one declared concept directly reads
its subject. `choose` returns the single matching query name or the names
the host can offer as a choice. `plan` checks the chosen query with
`display: :tui` and the host's supplied entity and parameters.

## First slice

A read-only applier keeps a retained tree from edits and draws into a
Ratatui buffer. The headless live test uses the notation's paged-query
fixture with a to-do query for `display: :tui`. It writes the `window` fact
in `session:` and draws updates from `Watched::frame()`, checking order
and identity for the row that remains visible.

## What moves under it

- The mount layer's input changed on 2026-12-01 (chains and frames) and may
  change again. Write against
  `view::mount`'s types and nothing behind them.
- `Watched::frame()` gets changes from per-level engine subscriptions
  ([plan](views/plan.md), step 4).
- The list fixture will use the list as the entity and the order key as an
  ordinary labelled head field once the keyed collection change lands.
- No dependency cycles: `dialog-tui` depends on `dialog-notation`, never
  the reverse.
