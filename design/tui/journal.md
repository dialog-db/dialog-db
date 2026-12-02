# Journal: a view renders in a terminal

## 2026-12-02 — native terminal and local editing

- The optional Crossterm event loop refreshes a mounted view through an
  async host callback and draws into the alternate screen.
- Terminal text controls keep local drafts and build typed commands on
  submit, using the notation's command conversion shared with `dialog-html`.
- The catalog can take a notation snapshot as syntax trees. Branch-wide
  discovery needs the notation's read of definitions and names from facts.

## 2026-12-01 — live terminal paging

- The terminal consumes notation's shared `Places` and mount edits.
  The headless test asks for `display: :tui` and updates the window in
  the session layer while the view is watched.
- `dialog-tui` supplies its display policy and keeps terminal control
  characters out of cells. The terminal component names and proposed input
  events are recorded in the topic.

## 2026-11-30 — renderer core

- Tried one checked Hiccup tree read by both renderers. Added the
  repository-free `dialog-notation/markup` feature for renderer crates.
- Ported the earlier Tonk proof's durable pieces only: its elm-ui-shaped Taffy
  layout contract, grapheme/cell measurement, Ratatui painter and semantic
  colour ladder.
- Built `TerminalMount`: an atomic applier of `mount::Edit` batches with stable
  row and descendant identities across moves, plus a `View` seam for the
  notation plan.
- Added a terminal reading of semantic Hiccup. A host supplies repeat
  positions to `HiccupView`. The headless test draws two windows from a
  notation mount snapshot and batch.
- The live fixture still needs a shared plan-to-chain association and
  composition of the named row views.

## 2026-12-01

- The topic opens in **Describing**. The maintainer asked for a branch
  with the setup and the design, to build it alongside the views work.
- Written down: what a terminal renderer plugs into (decided in the views
  topic) and what is open (everything specific to a terminal).
- `rust/dialog-tui` is added as an empty crate that depends on
  `dialog-notation` without its `repository` feature, which is all the
  mount layer needs.
- Next: the maintainer's answer on what markup means in a terminal. The
  other open questions depend on it.
- 2026-12-01, later: the maintainer said HTML and terminal views are
  different facets (`ui`, `tui`) with different components and events. The
  line that said one view is read by every renderer was a misreading by the
  coordinator and is withdrawn. Open now: how a facet is written and chosen,
  and what the `tui` facet's components and events are.
