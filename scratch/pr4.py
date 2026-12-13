s = open("scratch/pr-current.md").read()

def rep(old, new):
    global s
    assert old in s, old[:60]
    s = s.replace(old, new, 1)

rep("""- An analyzer `with_view_plans()` compiles the select of `:todo/page` to a plan.
- `Live::watch` keeps the plan, the mount layer turns each frame into key-path edits, and `HtmlMount` applies them to a `WireHost`.""",
"""- A view whose markup repeats is sugar for a rule whose head holds the markup, kept as a shape (`design/views/differential-subscriptions.md`). The select of `:todo/page` compiles to `Step::Subscribed`.
- `Subscription::leveled` keeps the shape, the mount layer turns each frame into key-path edits, `Places::shaped` says where each part stands, and `HtmlMount` applies them to a `WireHost`.""")

rep("""**The bridge** (37b71d9d1, 5b244c1a4) lowers an agreed `view` to a plan:

- a repeat `(... X)` becomes a collected rows query;
- a read of another view becomes a call placed where its markup stands;
- handlers are bound with `:prevent-default` and `:stop-propagation`;
- a missing or extra field, a path outside the closed set, and a string under `:onclick` are each refused where the view is defined.""",
"""**Values as shapes, views as sugar** (stages 1-4 of `design/views/differential-subscriptions.md` §6; the earlier view-specific bridge is deleted):

- A rule whose value holds repeats, nested and side by side, compiles to `Step::Shaped`: each repeat a level of the leveled subscriptions, rows told apart by `key:` and ordered by `by:`. Nothing of it is stored; staging it says `Did::Shaped`.
- A select of its value is the fold of a new subscription's first frame (`Step::Subscribed`), checked against the subscription in `tests/conformance.rs`.
- A row's order is apart from its identity: a change of order alone is an `Edit::Move` of the same row.
- A `view` whose markup repeats, or places a shaped view's markup, is rewritten to a rule with the markup in its head (`phase/view.rs`, the prelude's `syntax/view`). A view that places another is a call: the callee's markup and premises are put in where it stands.
- Handlers are bound with `:prevent-default` and `:stop-propagation`; a missing or extra field, a path outside the closed set, a string under `:onclick`, and a command the document does not declare are each refused where the view is defined.
- `with_view_plans`, `phase/ask/view.rs` and the `:dialog.view/rows` fold are deleted.""")

rep("""| lower / raise a layer | 0 | 15 | 0 | 0 |""",
"""| lower / raise a layer | 0 | 5 | 2 | 0 |""")

rep("""- lowering or raising stays inside the two swapped sidebar rows and the rows whose elected value changed, and is all `Set`s.

**Known gap: a reorder is not a `Place`.** The mount knows a row by its `RowKey`, which is also its order. The sidebar's rows are keyed by the `:sidebar/at` rank key, so raising a layer changes the contents under two keys: 15 `Set`s, and no node moves. For a reorder to be a `Place` of the same node, identity and order have to be separated: in the repeat's spelling, in the fold, and in the mount, which would then emit a `Move` within one parent. This is written up in `design/views/direction.md`, "Known gap: a row's identity is its key". Not built.

**Debt: two rendering paths.** `with_view_plans` is opt-in, so a view read as a value still goes through its rules and `dialog_html::markup`. On that path a handler that reads its event, or gives options, binds nothing, and nothing says so. This is documented on `Analyzer::with_view_plans`, in the CHANGELOG and in `direction.md`, "Debt: two rendering paths". That section also lists the tests that read markup as a value (`views.rs`, `lists.rs`, `chat.rs`, `commands.rs`, `pages.rs`) and what it would take to make the plan the only path.""",
"""- lowering or raising stays inside the two swapped sidebar rows and the rows whose elected value changed: the sidebar repeats `key: ?layer by: ?rank`, so a trade of ranks places the same row again, and each layer keeps its row's nodes.

**Still beside the general path (stage 5):** `Step::View`, `Plan`, `dialog_html::markup::Markup`, `:html/render` and `Watched::poll`'s `Maintainer`. A view with no repeat is still a value and may be drawn whole by `Markup`. Stage 5 deletes these before the integration branch merges to `main`.""")

rep("""- The bridge's own tests: `tests/view_plans.rs` and `dialog-html/tests/plans.rs`.""",
"""- Shapes and views: `tests/conformance.rs` (value against a fresh subscription and against the select, incremental page against a fresh page), `tests/view_shapes.rs`, `tests/lists.rs`, `tests/views.rs` and `dialog-html/tests/pages.rs`.""")

rep("""- **Reorder as `Place`**, and the **two rendering paths**: both above.""",
"""- **Stage 5**, above. `Live::watch` is not extended to shapes; `Subscription::leveled` is the API that keeps one. The edit-notation printer is not built.""")
rep("""- **C1:** a derived keyed collection reads back empty in another rule's body. So `:sidebar/at` is stored, with `r1000`-style keys.""",
"""- **C1:** a derived keyed collection reads back empty in another rule's body. The sidebar no longer needs one: `:sidebar/at` is gone, and its rows are ordered by `by: ?rank`.""")
rep("""- **The repository accepts a declaration it later refuses to open.** A rule can write `dialog.layer/type :branch` for `memory:../x`. The live stack leaves that layer unbuilt, but the next open is strict and fails, so the notebook no longer opens. `layer/memory` keeps this notebook safe; the repository itself does not refuse such a commit.
""", "")
open("scratch/pr-new.md", "w").write(s)
print("ok")
