from pathlib import Path

p = Path("design/notation-integration.md")
s = p.read_text()
start = s.index("Everything on the page is the [notebook]")
end = s.index("### Milestone 1 — top visible layer wins")
s = (
    s[:start]
    + """Everything on the page is the [notebook](../rust/dialog-notation/tests/fixtures/layered-todo.clj)'s views, drawn by `dialog-html`. The layer sidebar has a visibility checkbox, an “Edit here” button that is pressed on the edit destination, and Up and Down buttons on each layer, and below them a form that creates the layer `memory:<name>` of the name typed. The todo list has a form that adds a todo to the edit destination, and on each row a done checkbox, the title, which is renamed by typing over it, and the title's source. Each handler reads what it needs off its event inline (`design/views/event-bindings.md`, §1): `.target.value`, `.currentTarget.elements.title.value`, `.timeStamp`. Reordering is by Up and Down; drag and drop needs a custom element's `.detail`. The page's command field, under “Send notation”, is a debugging aid and nothing on the page needs it.

The host is generic: `examples/layered_todo/host.rs` keeps the view the document selects standing on a stack, as `design/views/direction.md` decided: the engine folds its rows (`Live::watch`), the mount layer turns each frame into edits by key path, and `HtmlMount` applies them to `dialog-html`'s wire host. A change is the ops of what it changed, against the nodes already on the page: a `Set`, a `Create` of a new row, a `Place`, a `Remove`. A page holds the ops it applied and asks for those after them; a new page, or one of an earlier stream, is sent the stream from its `Begin`. The page applies the ops with `dialog-html`'s applier (`dialog_html::wire::APPLIER`), so what a person is typing into keeps its focus and caret. An event the page sends back is turned into its command by the keeper, from the row's values and what the page read. Created layers are `memory:<name>` named layers, declared with `dialog.layer/type`; label and rank are facts in the primary, visibility and the edit destination facts in `session:`, so a restart opens with every layer shown and Base selected. `cargo test -p dialog-notation --test layered_todo` runs the interaction table below through the same host and a replica of the page, on the volatile and the filesystem provider, the reopen row included, and checks each step's ops touch only what it changed.

"""
    + s[end:]
)
p.write_text(s)
