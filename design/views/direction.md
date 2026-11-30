# Direction: views

**Decision:** what the engine emits for a subscribed view, and where the
tree a renderer needs is held. **For:** the [problem](../views.md#problem).

The status quo is the main branch plus #909: `Watched` view patches, and
#909's engine-side tree projection.

| criterion \ approach | #909 / path IDs: the engine projects edges into a tree and emits edits by path | Proposed: a template plus a nested fold in the engine, and a mount layer that turns record deltas into key-path edits | Dominion-style bytecode: the producer diffs two rendered trees and emits cursor operations | Raw fact differential: ship the query's row deltas and render in the client |
|---|---|---|---|---|
| repeats decided by cardinality (tonk's rule) | 🟡 the lowering decides repeats by collected queries, not by cardinality; the rule would have to be added there | the plan is built once from the template and the fields' cardinalities; the fold's lists and keyed maps are those repeats | the rendered tree carries the repeats; the rule lives in whatever renders it | 🟡 every client re-implements the rule |
| order a function of the data | sort key per edge, ties by path | keys per repetition, in key or template order | 🟡 order is whatever the two rendered trees hold | 🟡 left to each client |
| one entity under two parents (c) | 🟢 two paths | 🟢 two key paths | two subtrees in the rendered tree | rows carry both parents; the client nests them |
| move keeps the node (d) | 🟡 a `from` hint, with rules about prefix renaming and an entity at more than one path | a key leaving one path and arriving at another in one batch; ? what happens when the key is also elsewhere (open question 4) | 🟢 cursor move of the same node, if the diff pairs it | 🔴 no node identity; the client invents it |
| independent of the renderer (DOM, text, TUI) | edits are data; `HtmlEdits` is tied to the view patches | edits are data; one applier per target | 🟡 cursor operations assume an ordered node tree like the DOM | rows are data, and the rendering is all in the client |
| reuses the engine's maintenance, no second engine | 🔴 `TreeProjection` is a second incremental engine over edges | the nested fold is the engine's own; the mount layer diffs records but does not maintain the query | 🔴 renders and diffs whole trees per change | 🟢 the engine's deltas as they are |
| cost of one small change in a large subject | 🟢 one edge in, one edit out (0.83 ms median on 512 cards) | 🟡 the fold re-asserts the whole subject record (3.40 ms median on 512 cards), then the mount layer diffs it: ? open hypothesis in claims | 🔴 re-render and diff the subject | 🟢 one row |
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

## Open questions the code does not settle

1. A many-cardinality field nested under another (authors per card per
   notebook): does one nested fold express it, keyed at each level?
   This is an open hypothesis in claims.
2. Order: by key, or by a template-declared sort field? Is a key's order
   its value's order, and for an entity, what is its value's order?
3. Two-commit moves (d): may an applier keep a removed node until the
   next poll to reuse it, and for how long?
4. A key that leaves one path while staying at another (c, then a
   move): is that a move?
5. Cost: is diffing the changed subject's whole record acceptable, or
   must the fold report changes below the record? Only a measurement
   settles this, which makes it a research topic.
6. Where do event bindings (`Posted`) live: in the edits, or in the
   plan the applier holds?
