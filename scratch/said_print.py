import sys
path = "rust/dialog-notation/tests/conformance.rs"
with open(path) as f:
    text = f.read()
a = '        assert_eq!(written, said, "{step}: the edits are {edits:?}");\n'
b = '        eprintln!("SAID {step}: {written:#?}");\n        let _ = said;\n'
if sys.argv[1] == "print":
    assert a in text
    text = text.replace(a, b)
else:
    assert b in text
    text = text.replace(b, a)
with open(path, "w") as f:
    f.write(text)
print("ok")
