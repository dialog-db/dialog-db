# A view renders in a terminal from the same edits the DOM gets

**Phase: Describing.** Nothing is built and no problem is stated yet.
What a terminal renderer plugs into is decided, in
[views](views.md); what is specific to a terminal is open. The crate
`rust/dialog-tui` is an empty place for the work.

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

## What is open

None of these has been discussed. Each is a question for the maintainer
before it is a decision.

- **What markup means in a terminal.** One view text read by every
  renderer, with a terminal reading of `:ol`, `:li`, `:p`, `:input`; or a
  view written per renderer with its own tags. This decides whether the
  notebook view written for the browser is the text a terminal shows.
- **Layout.** How boxes, wrapping, widths and scrolling regions are
  computed.
- **Drawing.** Which library draws, if any.
- **Input.** How keys and the mouse become `view:` events, and what holds
  focus and the text cursor. The DOM applier's acceptance is "move an
  input without losing its value or selection"; a terminal's equivalent
  is not stated.
- **A move.** A terminal has no node to move. The applier presumably
  keeps a retained tree and redraws regions.
- **Where it runs.** In the process that holds the stack, or in another
  process reading the `view:` channel.

## A first slice, proposed and not decided

A read-only applier: take `Edit`s into a retained tree of lines, draw the
paged to-do list of `rust/dialog-notation/tests/fixtures/paged-query.clj`,
and scroll by rewriting the `window` fact. No input and no layout engine.
It would show that a second real renderer needs no change to the mount
layer.

## What moves under it

- The mount layer's input changed on 2026-12-01 (chains and frames) and may
  change again. Write against
  `view::mount`'s types and nothing behind them.
- What produces level changes is being swapped, from an adapter over the
  notation's view maintainer to one nested fold per chain
  ([plan](views/plan.md), step 4). An applier sees neither.
- No dependency cycles: `dialog-tui` depends on `dialog-notation`, never
  the reverse.
