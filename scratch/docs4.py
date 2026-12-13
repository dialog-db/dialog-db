def edit(p, old, new):
    s = open(p).read()
    assert old in s, (p, old)
    with open(p, "w") as f:
        f.write(s.replace(old, new, 1))

edit("rust/dialog-notation/tests/phases.rs",
"""/// the notation writes itself: a relation it derives, `dialog.n.c.…`,
/// or the rows a repeating view folds, `:dialog.view/rows`. Each is
/// refused as `Reserved`,""",
"""/// the notation writes itself, a relation it derives, `dialog.n.c.…`,
/// by a claim or by a command. Each is refused as `Reserved`,""")

edit("design/views/differential-subscriptions.md",
"""4. **`view` is sugar.** Views expand to rules with tree heads, composed by
   calls. The todo page, the grocery and chat views, and the haiku list
   move to the general path. `with_view_plans` and `phase/ask/view.rs` are
   deleted.""",
"""4. **`view` is sugar.** Views expand to rules with tree heads, composed by
   calls. The todo page, the grocery and chat views, and the haiku list
   move to the general path. `with_view_plans` and `phase/ask/view.rs` are
   deleted. Built: a view whose markup repeats, or places a shaped view's,
   is rewritten to a rule whose head holds the markup (`phase/view.rs`,
   the prelude's `syntax/view`), kept as a shape; `Places::shaped` draws
   it. The grocery and chat views repeat nothing and stay values.""")

edit("design/views/differential-subscriptions.md",
"""| The bridge lowering, `phase/ask/view.rs`, with `view_parts`, `view_queries` and the declared view table in `Relations` | `tests/view_plans.rs` → `tests/conformance.rs` |
| `Analyzer::with_view_plans` | The host, `tests/layered_todo.rs`, `tests/conformance.rs` and `tests/view_plans.rs` use the plain analyzer |""",
"""| The bridge lowering, `phase/ask/view.rs`, with `view_parts`, `view_queries` and the declared view table in `Relations` (deleted in stage 4) | `tests/view_plans.rs` → `tests/conformance.rs` and `tests/view_shapes.rs` |
| `Analyzer::with_view_plans` (deleted in stage 4) | The host, `tests/layered_todo.rs`, `tests/conformance.rs` and `tests/view_shapes.rs` use the plain analyzer |""")
print("ok")
