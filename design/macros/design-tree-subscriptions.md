# Subscribe to tree edits

Superseded by [the views topic](../views.md), decided by the maintainer
on 2026-11-30.

#909 projected standing queries into a tree inside the engine and
emitted edits by node ID. That projection, its path IDs and its move
hint were reverted. The direction now is:
- the engine reports a nested fold's changes per level;
- a renderer-neutral mount layer in the notation turns them into edits
  addressed by key path;
- appliers apply them per target.

The steps are in [the plan](../views/plan.md).

What stays from #909 is the receiving end, in `dialog-notation`:
- `edits::EditedTree`, a retained tree that edits apply to, where a
  move carries a node's subtree;
- `edits::wire`, the session codec of ordered binary frames with a
  bounded dictionary;
- `view::html::HtmlMount` and `BrowserHost`, which place a moved node
  without recreating it.
