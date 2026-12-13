import sys
which, state = sys.argv[1], sys.argv[2]
if which == "own":
    path = "rust/dialog-notation/src/phase/compile.rs"
    on = "    crate::view::shape::recursive(relation, &premises)?;\n"
    off = "    // crate::view::shape::recursive(relation, &premises)?;\n"
else:
    path = "rust/dialog-notation/src/check.rs"
    on = "            .is_some_and(|kept| kept != &***shaped)"
    off = "            .is_some_and(|kept| kept != &***shaped && false)"
with open(path) as f:
    text = f.read()
src, dst = (on, off) if state == "off" else (off, on)
assert src in text
text = text.replace(src, dst)
with open(path, "w") as f:
    f.write(text)
print(which, state)
