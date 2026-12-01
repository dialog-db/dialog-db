# Direction: views

**Decision (made 2026-11-30, the proposed column):** what the engine
emits for a subscribed view, and where the tree a renderer needs is
held. **For:** the [problem](../views.md#problem).

The status quo is the main branch plus #909: `Watched` view patches, and
#909's engine-side tree projection.

| criterion \ approach | #909 / path IDs: the engine projects edges into a tree and emits edits by path | Proposed: a template plus a nested fold in the engine, and a mount layer that turns record deltas into key-path edits | Dominion-style bytecode: the producer diffs two rendered trees and emits cursor operations | Raw fact differential: ship the query's row deltas and render in the client |
|---|---|---|---|---|
| repeats decided by cardinality (tonk's rule) | 🟡 the lowering decides repeats by collected queries, not by cardinality; the rule would have to be added there | the plan is built once from the template and the fields' cardinalities; the fold's lists and keyed maps are those repeats | the rendered tree carries the repeats; the rule lives in whatever renders it | 🟡 every client re-implements the rule |
| order a function of the data | sort key per edge, ties by path | keys per repetition, in key or template order | 🟡 order is whatever the two rendered trees hold | 🟡 left to each client |
| one entity under two parents (c) | 🟢 two paths | 🟢 two key paths | two subtrees in the rendered tree | rows carry both parents; the client nests them |
| move keeps the node (d) | 🟡 a `from` hint, with rules about prefix renaming and an entity at more than one path | a key leaving one path and arriving at another in one batch; a key that stays elsewhere is a plain remove (decided) | 🟢 cursor move of the same node, if the diff pairs it | 🔴 no node identity; the client invents it |
| independent of the renderer (DOM, text, TUI) | edits are data; `HtmlEdits` is tied to the view patches | edits are data; one applier per target | 🟡 cursor operations assume an ordered node tree like the DOM | rows are data, and the rendering is all in the client |
| reuses the engine's maintenance, no second engine | 🔴 `TreeProjection` is a second incremental engine over edges | the nested fold is the engine's own; the mount layer diffs records but does not maintain the query | 🔴 renders and diffs whole trees per change | 🟢 the engine's deltas as they are |
| cost of one small change in a large subject | 🟢 one edge in, one edit out (0.83 ms median on 512 cards) | 🟡 today the fold re-asserts the whole subject record (3.40 ms median on 512 cards); decided: the fold reports per-level changes, which is engine work (plan step 1) | 🔴 re-render and diff the subject | 🟢 one row |
| memory per subscription | 🟡 dormant edges for unpublished roots: 3011 edges for 11 published nodes, pinned | the fold's state plus, in the mount layer, ordered keys only; ? fold state for unpinned roots not measured | two rendered trees | 🟢 the client's copy only |
| work already on a branch | `c2a744b` (to be dropped) | `feat/nested-fold`; the receiver and appliers from `c2a744b` adapt | none | the query subscriptions on main |

The proposed column is not all green. Its open cells are its cost per
change, which rests on an open hypothesis, and its move rule when an
entity sits at two paths.

## Proposed approach

1. **Engine.** A view is a template plus a nested fold. A subscription
   yields each subject's folded record (scalars, lists, keyed maps) on
   the first poll, then the records that changed. The engine holds no
   tree.
2. **Mount layer** (the notation's view module, renderer-neutral). It
   holds the template's plan and, per repetition, the ordered keys only.
   It turns record deltas into edits addressed by key path: set hole,
   insert row, remove row, move row. A row that leaves one parent and
   enters another with the same key in one batch is a move. The result
   is deterministic from the data.
3. **Appliers.** A DOM applier that reuses nodes on a move (dominion's
   stash), a text-log applier for tests, and a TUI applier later.

## What of `feat/tree-edits-by-path` survives

- **Survives:**
  - reseed on a failed batch (`Reset`, a fresh evaluation);
  - `Result` in place of `expect` and indexing;
  - `ConditionalSend`/`ConditionalSync` (the `Projector` trait goes with
    the projection);
  - `matches!` in error tests;
  - the receiver code moved out of dialog-repository (`edits.rs`,
    `edits/wire.rs`), adapted to key-path edits;
  - the tests' scenarios (shared entity, failed batch, a move in one
    commit), restated against the new output.
- **Dropped:**
  - the engine projection (`TreeProjection`, `TreeSubscription`,
    `select/tree.rs`'s lowering);
  - path IDs and the `from` hint;
  - `HtmlEdits` over view patches.

## Answered by the maintainer, 2026-11-30

1. Nested repeats: per-level changes are required ("That seems
   necessary"). Whether one nested fold expresses them is still an open
   hypothesis; plan step 1 tests it.
2. Order: by key. An unkeyed repeat orders by its value's identity key.
3. A move over two commits is rebuilt.
4. A key that stays at another place is a plain remove where it left.
5. Cost: superseded by 1.

## Still open

- Where event bindings (`Posted`) live: in the edits, or in the plan
  the applier holds.
- Whether `insertBefore` drops focus in the browsers we target.
  Plan step 7 settles it.

## Laziness: state-driven, written by the author (not scheduled)

The maintainer, 2026-11-30, relayed, first on the need: "Tonk used
tonk-display to build out complex UIs and it loaded things layer by
layer. Here we're moving to design where instead we can render the
whole tree all at once, which I think may be a better default but we
lose laziness which is worth allowing in some scenarios ... we had a
branch where tonk-displays that were not visible would get their
subscriptions suspended until they became visible".

Then on the answer: the boundary is "something explicit that the
author writes"; "If no subscribers are left should probably be
cancelled"; and "visibility change could dispatch command which in turn
could update the view marking subview hidden or something like that to
stop updating it".

1. **Inline is the default.** One subscription and one nested fold give
   the whole tree.
2. **A lazy part is a condition the author writes.** The author's view
   reads a fact in the stack's `session:` layer, such as "this section
   is visible", as the condition of the lazy part. While the fact is
   absent, the part has no rows, so the engine maintains nothing under
   it.
   - **The plan:** step 3's rule admits this. A layer's condition only
     filters its rows.
   - **The driver:** this does not work through `Live` today. `Live`
     holds a `Branch` and `Live::watch` subscribes over it
     (`rust/dialog-notation/src/live.rs`). A read of the primary does
     not see the stack's `session:` layer (`tests/layers.rs`). The
     driver has to subscribe through a `Stack`, which is the boundary
     step S3.
   - **The test that pins it:**
     `it_shows_a_section_only_while_its_session_fact_holds`, driven
     over a stack.
3. **Visibility is an event.** When a part becomes visible or hidden,
   the applier dispatches a command, the same way a click does. The
   command writes or retracts the `session:` fact, and the view follows.
   There is one upstream channel, events to commands, and no separate
   visibility channel. Where event bindings live in the edits is still
   the open question in [Still open](#still-open).
4. **No subscribers left, no subscription.** A subscription whose last
   consumer leaves is cancelled.
5. **Windowing** is the same form over positions: the window's bounds
   are facts a command moves. It is in the first version (see
   [Windowed views](#windowed-views-first-version)).
6. **Not in the first design:** a hole whose value is a reference to
   another view, with a child subscription the mount layer opens or
   suspends. It is added only if a case arises that a condition cannot
   express.

## Open: a view as facts in a `view:` channel

The maintainer, 2026-11-30, relayed: "Makes me wonder if UI should be
separate channel like `view:` instead of `control:` that way renderer
is just separate effect handler that reads from `view:` channel and
renders it on the screen and all UI events are then sent to the same
channel perhaps? ... reminds me of bloom".

The engine worker is running a spike, `research/view-as-facts`. The
choice is **open until the spike reports**. Until then, step 4 of the
[plan](plan.md) is held.

| criterion \ approach | Current: a nested fold's per-level changes, turned into key-path edits by a mount layer | View as facts: rules derive flat node facts into a `view:` layer, and the renderer subscribes to that layer |
|---|---|---|
| what the lowering makes | one nested fold per view, one level per nested repeat; the mount layer holds the plan and the ordered keys | one deductive rule per template element and per repetition, each concluding node facts |
| node identity | the key path, kept by the mount layer | a node entity derived deterministically from the data (the view, the element, the row's keys), as a fact |
| sibling order | the mount layer orders keys | order is a fact of the node, derived from the key or an order attribute |
| holes | hole values in `Asserted`/`Changed` changes | facts of the node: its text, each attribute |
| events | an upstream channel, events to commands (still open where bindings live) | facts the applier writes into the channel, which rules turn into commands |
| what the renderer reads | edits from the mount layer | an ordinary subscription's row deltas over the `view:` layer |
| what the engine needs | per-level changes from a nested fold (step 1) and generations (step 2) | a channel layer and an ordinary subscription over it; whether generations are still needed is ? for the spike |
| cost of a small change | one per-level change, one edit | ? for the spike: the node facts a commit re-derives |

**Survives either way:**
- step 3's repeat rule, which decides which element repeats and keys
  it, and so which rule or fold level there is;
- step 6a, `dialog-html` (and a `dialog-tui` later) as appliers;
- step 7's browser test of an `input` keeping its value and selection
  across a move.

**Does not survive as written, if facts win:** steps 1, 2, 4 and 5,
whose engine and mount-layer shapes assume per-level changes and edits.

### Who writes events: decided, option (a)

The maintainer, 2026-11-30, relayed: "External process can't
technically write to other channels which is why I suggested what I
did, but we have some room to reimagine this e.g. perhaps renderer
reads from `view:` channel and writes to `control:` channel."

- **(a) The renderer writes only `view:`.** It writes each event as a
  fact into `view:`, the one channel it may write. A rule turns an
  event fact into a command in `control:`. The template's event binding
  lowers to that rule. This answers where event bindings live: in rules,
  not in the edits. A renderer can then only report events about nodes
  it was given, and rules decide what those events do. The coordinating
  session leans this way.
- **(b) The renderer writes `control:` directly.** The rule is relaxed,
  so a renderer reads `view:` and writes commands into `control:`. **Not
  taken.**

**Decided (2026-11-30), option (a).** The maintainer, relayed: "event
arriving on `view:` channel and then mapped to command on `control:`
channel via rule seems like an idiomatic approach." This holds however
the view-as-facts spike goes for the output side. Events come in as
transient facts on `view:`, and a rule lowered from the template's
binding dispatches the command.

**The Bloom reading that led there** (the coordinating session's
analysis, not the maintainer's words):
- nodes share no state;
- a channel's arrivals stand for one tick, and the receiver's own rules
  interpret them;
- a binding is a join of the event with the view's bindings.

**What exists today**, read in `rust/dialog-repository`:
- **Who may write a channel:** nothing in `Channel` or `Stack`
  restricts it. Any holder of a `Stack` gets a channel by name
  (`Stack::channel`, `stack.rs`) and sends rows into it
  (`Channel::send`, `channel.rs`). No check of who sends is there. The
  restriction the maintainer names was not found in this crate; where
  it is enforced (a host, a peer boundary) is ? to settle.
- **How a command lands in `control:`:** `Stack::invoke` sends the
  command into the loopback `control:` and runs a dispatch
  (`stack/invoke.rs`). What a dispatch writes into `control:` lands on
  its outside end, where the stack's providers read their commands
  (`channel.rs`, module docs).
- **Whether a rule can dispatch a command from a fact in another
  channel:** a rule's head can name a channel, and what it writes lands
  on that channel's outside end. A channel's inbound rows are read
  inside a dispatch (`channel.rs`).
  `it_lands_what_a_dispatch_wrote_into_a_channel_on_its_outside_end`
  (`stack.rs`) pins one direction: a rule reads a command in `control:`
  and concludes a row into another channel. The direction (a) needs, a
  rule reading an inbound row of `view:` and concluding a command into
  `control:`, follows from the same two parts, but no test pins it.
  That test is the first thing (a) needs.

The direction (a) needs is pinned by
`it_dispatches_a_command_from_an_event_on_the_view_channel`, in
`rust/dialog-repository/src/stack.rs`.

## Windowed views (first version)

The maintainer, 2026-12-01, relayed and dictated: "we should also have
[subscription] window things that we discussed before, so we can do
the page of the data". The coordinating session reads this as a
windowed subscription: a view shows one page of a long list, and the
window moves, for example on scroll.

### 1. How an author writes it

A windowed repeat is a range comparison on the repeat's order key, its
bounds read from a fact in the stack's `session:` layer:

```
(query (chat/page ?c is: ?page)
  (chat/window ?c from: ?lo to: ?hi)              ; session: facts
  (message ?m channel: ?c at: ?at body: ?body)
  (>= ?at ?lo) (< ?at ?hi)
  (view ?page [:ol [:li ?body]]))
```

- A scroll arrives on `view:` as an event. A rule maps it to a command
  on `control:` (decided above), and the command moves the
  `chat/window` facts.
- The repeat is decided by step 3's rule: `message` is read as many.
- ? Whether the notation's comparison forms lower inside a view
  query's layer as they do in a rule is not checked here. No view test
  holds one.

### 2. What the view emits when the window moves by one row

One row leaves and one enters: one remove and one insert, with
nothing for the rows that stay. Today's maintainer diffs the rows that
left and arrived (`view/tree.rs`, `Maintainer::apply`), and a row that
stays neither arrives nor leaves. The test that pins it is
`it_moves_a_window_by_one_row_as_one_remove_and_one_insert`, with
49 rows that stay unpatched.

### 3. What it needs from the engine

A range on the order key must narrow the scan. Read on
`origin/feat/ranged-concept-scan` (its changelog, `segment_tests.rs`,
`concept/query.rs` `bounds`, `attribute/query/all.rs`
`pushes_interval`, `constraint/compare.rs`):

- **Constant bounds narrow; bounds that are variables do not.**
  - Only a comparison with a constant on one side proves an interval
    (`compare.rs`: the `(None, Some(bound))` and `(Some(bound), None)`
    arms; two variables give no interval).
  - So a window whose bounds are read from a fact, as in (1), reads the
    whole list today. This is the window this design needs.
  - The engine's `window-joined` scenario is that form. On `main`'s
    baseline it reads 240,410 rows per move at 30,000 rows
    (`perf/baseline/window-joined.json`), against 60,000 for
    `window-constant`, which is before the ranged-scan branch.
  - This is the engine work the windowed view needs.
- **Which kinds narrow with a constant:**
  - a required field with no pick or `last`, of a single comparable
    type: natural, integer, text, symbol, entity, bytes (`pushes_interval`,
    `single_comparable_type`);
  - not a float, a kind that rounds (`float:32`, `natural:16`), a field
    under `max`/`min`/`top`, an optional field, a collection, or a
    field a rule derives.
  - The coordinating session says an `integer:` field compared with a
    literal does not narrow. The code admits a signed integer, and
    `it_reads_each_band_of_a_tree_that_is_not_migrated` shows a natural
    literal read against an `integer:` field. ? Whether it narrows needs
    a `counting()` test.
- **Text keys:**
  - a text field narrows under a constant bound
    (`it_scans_with_pushed_string_bounds`, at the attribute query);
  - ? at the concept level, no test pins a text order key.
- **The notebook's fractional positions are not a value field:**
  - The notebook keys blocks as a collection,
    `xyz.tonk.notebook/?k … by: :position`, so the position is part of
    the attribute, and a collection is excluded from the range.
  - `block/position` is a field a rule derives, also excluded.
  - ? A window over notebook positions narrows by neither path today.
    Whether an attribute-range scan over a collection's key can take
    the bound is unknown.

### 4. Acceptance

The measure is the rows read per window move, counted by the
subscription (`Subscription::counting`, then `rows_read`), at 512 rows
and at 10,000 rows. A move must read in the order of the window and
the rows that changed, not the list. The numbers are ? until steps W1
and W2 run.

