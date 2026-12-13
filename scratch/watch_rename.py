import re
files = [
    "rust/dialog-notation/tests/send.rs",
    "rust/dialog-notation/tests/layers.rs",
    "rust/dialog-notation/tests/paged_query.rs",
    "rust/dialog-notation/tests/levels.rs",
    "rust/dialog-notation/tests/live.rs",
    "rust/dialog-notation/tests/view.rs",
    "rust/dialog-notation/tests/layers/end_to_end.rs",
    "rust/dialog-html/tests/html.rs",
]
for path in files:
    with open(path) as f:
        text = f.read()
    n = text.count(".watch(")
    text = text.replace(".watch(", ".watch_plan(")
    with open(path, "w") as f:
        f.write(text)
    print(path, n)
leveled = [
    "rust/dialog-notation/tests/lists.rs",
    "rust/dialog-notation/tests/conformance.rs",
    "rust/dialog-notation/examples/layered_todo/host.rs",
    "rust/dialog-html/tests/pages.rs",
]
for path in leveled:
    with open(path) as f:
        text = f.read()
    new, n = re.subn(r"subscription\.leveled\((&Live::over\([^)]*\)(?:\.clone\(\))?\))\)", r"\1.watch(&subscription)", text)
    new = new.replace("&Live::over(stack).watch(", "Live::over(stack).watch(").replace("&Live::over(stack.clone()).watch(", "Live::over(stack.clone()).watch(")
    with open(path, "w") as f:
        f.write(new)
    print(path, n)
