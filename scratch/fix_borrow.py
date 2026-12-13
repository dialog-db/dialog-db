for path in [
    "rust/dialog-notation/examples/layered_todo/host.rs",
    "rust/dialog-notation/tests/conformance.rs",
]:
    with open(path) as f:
        text = f.read()
    text = text.replace(".watch(&subscription)?", ".watch(subscription)?")
    with open(path, "w") as f:
        f.write(text)
print("ok")
