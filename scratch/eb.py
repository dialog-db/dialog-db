from pathlib import Path
p = Path("design/views/event-bindings.md")
s = p.read_text()
old = "### 1. Where the mapping is written: inline, in the handler (decided)\n"
new = "### 1. Where the mapping is written: inline, in the handler (decided, built)\n"
assert old in s; s = s.replace(old, new)
old = """The named declaration this section used to describe is stopped; see
[Alternatives](#alternatives).
"""
new = """**Built** on the plan path: an analyzer
`with_view_plans` lowers an agreed `view` to a plan, and the template's
handlers become its bindings (`src/phase/ask/view.rs`,
`src/view/markup.rs`). `Command::text` in `dialog-html` writes the
command a `Fired` builds as the send a person would type, and the
keeper checks it as any send. Pinned by `tests/view_plans.rs` (a path
out of the set, a missing or extra field, a string under `:onclick`,
each refused) and `dialog-html/tests/plans.rs`, and driven end to end by
`tests/layered_todo.rs`. On the value path, where a view's rules compute
its markup as a value, a handler that reads its event or gives options
is left out and binds nothing (`design/views/direction.md`, "Debt: two
rendering paths").

The named declaration this section used to describe is stopped; see
[Alternatives](#alternatives).
"""
assert old in s; s = s.replace(old, new)
p.write_text(s)
