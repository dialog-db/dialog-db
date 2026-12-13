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

### Known gap: a row's identity is its key

The mount layer knows a row by its `RowKey` alone, and orders siblings
by the same key. A row whose key changes is another row: a `Remove` of
the old one and a `Create` and `Place` of the new. A `Move` happens only
when the same key leaves one parent and arrives under another in one
frame. So a reorder is a `Place` of the same node only where what moves
is the key's parent, never where the order itself changes.

The layered todo notebook showed it (`tests/layered_todo.rs`). Its
sidebar listed layers under the key of `:sidebar/at`, a rank written as
text. Raising a layer traded two layers' keys, so the mount saw the
same two keys with other contents: 15 `Set`s on the two rows, no
`Place`. Nothing was drawn again and nothing outside the two rows was
touched, but the DOM nodes stayed where they were and took the other
layer's text, so focus or a selection inside a moved row stayed with
the position, not with the layer. Since 2026-12-13 the gap is closed:
a row is known by its identity and ordered apart from it, and the
sidebar lists layers on a positional relation, `:sidebar/layer*`, so
lowering a layer is one `move` of its row
(`conformance.rs`, `it_moves_one_row_when_a_layer_is_lowered`).

For a reorder to be a `Place` of the same node, the mount would need:

1. **Identity apart from order.** A repeat names what a row is (the
   layer entity) and what it is ordered by (the rank) separately, so a
   `RowKey` is the identity and a second value, carried with each row in
   the frame, is the sort.
2. **The fold to carry the sort value.** The engine's fold keys rows by
   identity and reports each row's sort value beside it, so a change of
   the sort value is a change to the row, not a new row.
3. **Mount ordering by that value.** The mount keeps, per parent, the
   rows ordered by sort value then identity, and turns a changed sort
   value into `Edit::Move` within the same parent, which `HtmlMount`
   already applies as a `Place` of the same node.
4. **A spelling for it.** Since written as a spread of rows,
   `... {?k X}` ordered by the key of the entry that introduces the row
   or `... #{X}` by identity (`differential-subscriptions.md`, §3.11);
   the retired `(... X)` listed rows by the first keyed read's key or the
   first read's entity.

None of this is built.

### Debt: two rendering paths

An analyzer `Analyzer::with_view_plans` keeps a selected agreed view as a plan:
`Live::watch`, the mount layer and `HtmlMount` give the ops of what
changed. Without it, and for every other read of a view's relation, the
view's rules compute its markup as a value, which `dialog_html::markup`
draws whole. Both paths read the same `view` form.

A handler that reads its event (`.target.value`) or says what the page
does with it (`{:assert … :prevent-default true}`) has a meaning only
on the plan path. On the value path it is left out of the markup, so
such an element binds nothing there. This is documented on
`Analyzer::with_view_plans` and in the changelog, and is not diagnosed.

The tests that read a view's markup as a value are `tests/views.rs`,
`tests/lists.rs`, `tests/chat.rs`, `tests/commands.rs` and
`tests/pages.rs` (through `:html/render`). For the plan to be the only
path:

1. The plan path must cover what those views use: more than one repeat
   per view, a head saying more than `{:html ?h}`, and a call that only
   filters.
2. `with_view_plans` becomes the default, and a select of a view always
   compiles to a plan.
3. Those tests read a view through a plan, the mount layer and a string
   host (`StringHost`), not as a value.
4. The value-path lowering of handlers (the invocation's `entity/from`
   derivation in `phase/expand.rs`, and `kept_by_a_plan`) goes, and so
   does `dialog_html::markup`.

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
the page of the data".

**The design is the spike of 2026-11-26**,
[`design/macros/paged-views-spike.md`](../macros/paged-views-spike.md),
made with the maintainer, and its "window in the query" shape:
- a rule per list puts members into `list/item` (list, key, view);
- a `window` (list, from, to) is a fact the renderer keeps in the
  stack's `session:` layer, concluded by no rule;
- `list/row` and `list/page` are written once and page whichever list a
  window names;
- a member carries the name of the view that draws it;
- bounds cannot be the query's own parameters;
- an offset by count cannot work;
- a cursor-and-limit form needs an index ordered by (list, key) and a
  reverse walk.

Its tests (`rust/dialog-notation/tests/paged_query.rs`, fixtures
`paged-query.clj` and `paged-query-lists.clj`) are carried onto this
branch as they were, and all five pass here.

**What has changed since the spike:**
- `in:` names any layer, `:session` included (decided 2026-11-26). The
  note's "a line may say `in: :control` and no other layer" is out of
  date.
- A scroll is an event on `view:` that a rule maps to a command on
  `control:` (decided above). The handler is an event and a rule, not
  Rust code writing `.at(session_layer())`.
- The live driver over a stack is boundary step S3. Until it exists,
  `Live::watch` cannot see a window in `session:`, as the note found.
- Step 3's repeat rule decides repeats by cardinality.
- Moves keep their node, and edits are addressed by key; step 4 is held
  for the view-as-facts spike.

**What remains:**
1. **Engine: narrow the scan (W1, with the sapling worker).** Facts
   found in the code (`origin/feat/ranged-concept-scan`):
   - A comparison proves a scan range only when one side is a constant
     (`constraint/compare.rs`). A window's bounds are variables read
     from a fact, so they narrow nothing today. The spike measured
     about 8 µs per row of the whole list per move. On `main`'s
     baseline at 30,000 rows, `window-joined` reads 240,410 rows per
     move.
   - With a constant, only a required field with no pick or `last`, of
     a single comparable type that does not round, takes the range. A
     collection and a field a rule derives are excluded. The notebook's
     positions are both: a collection keyed `by: :position`, and the
     derived `block/position`.
   - The spike's `list/item` key is a field a rule derives, so it is
     excluded too. Its keys of every list are interleaved in the value
     index, so a window needs an order by (list, key).
2. **Acceptance.** Rows read per window move, by
   `Subscription::counting` and `rows_read`, at 512 and 10,000 rows:
   in the order of the window, not the list.
