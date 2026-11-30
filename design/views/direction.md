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

## Laziness: how the design admits it (not scheduled)

The maintainer, 2026-11-30, relayed: "Tonk used tonk-display to build
out complex UIs and it loaded things layer by layer. Here we're moving
to design where instead we can render the whole tree all at once, which
I think may be a better default but we lose laziness which is worth
allowing in some scenarios. Maybe laziness is enabled differently e.g.
using different nested view depending on state ... we had a branch
where tonk-displays that were not visible would get their subscriptions
suspended until they became visible".

1. **Inline is the default.** One subscription and one nested fold give
   the whole tree. Nothing below concerns this case.
2. **A view embedded by reference.** A hole's value is a reference, the
   (view, subject) pair, instead of content. The mount layer opens a
   child subscription for it, or leaves it unopened, or suspends it.
   - **Edit vocabulary:** an edit already carries an opaque value per
     node (`TreeEdit::Insert`/`Set` in `rust/dialog-notation/src/edits.rs`;
     `HtmlNode` is the HTML payload). A reference needs one more value
     kind, such as `HtmlNode::View { query, subject }`, and an applier
     that recognises it. Nothing else changes in the edits.
   - **Engine, under the decided generation model:** a consumer that
     joins gets the snapshot with its generation, and a subscription's
     identity is the hash of its query. A resumed child therefore
     rejoins the same subscription and catches up from the snapshot.
     Suspending is the consumer stopping to listen. This rests on step
     2, which is not built: no subscription today is named by its query
     or hands out a generation.
3. **State-driven.** A repeat reads a fact in the stack's `session:`
   layer, such as `expanded` or the selected tab, and yields rows only
   while that fact holds.
   - **The plan:** step 3's rule admits it. A condition of a layer only
     filters its rows, and a field read under cardinality one does not
     repeat.
   - **The driver:** this does not work through `Live` today. `Live`
     holds a `Branch` and `Live::watch` subscribes over it
     (`rust/dialog-notation/src/live.rs`). A read of the primary does
     not see the stack's `session:` layer, which `tests/layers.rs`
     shows. A driver over `Stack::subscription` is needed.
   - **The test that would pin it:**
     `it_shows_a_section_only_while_its_session_fact_holds`, driven
     over a stack.
4. **Windowing.** A long list's rows are limited to a window of
   positions. The engine measures two forms of this in
   `rust/dialog-perf/src/scenario/window.rs`: bounds written as
   constants of each segment's rule, and bounds read from a window
   entity's facts that a command moves. The second is the state-driven
   form of (3) applied to positions.
5. **What the design lacks.** The applier needs a channel up to the
   mount layer to say a boundary became visible or hidden. Event
   bindings need the same upstream channel, and where they live is
   already an open question (below).

### Open questions on laziness

1. Is a lazy boundary something the author writes in the template, or
   something the mount layer decides?
2. If the author writes it, is it a reference hole (2), a session fact
   (3), or both, and is (2) more than (3) with the subscription split
   at the boundary?
3. What is suspended: the child subscription, or only its delivery, and
   who decides when a suspended subscription is dropped?
4. Does the applier-to-mount channel carry visibility and events
   together, and through the same frames as the edits?

