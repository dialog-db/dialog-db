path = "rust/dialog-notation/src/view/shape.rs"
with open(path) as f:
    text = f.read()
start = text.index("pub(crate) fn reads<'a>")
end = text.index("/// Whether `value` is what `pattern` asks")
block = text[start:end]
block = block.replace("named(", "relation_in(").replace("fn relation_in<'a>", "fn relation_in<'a>")
text = text[:start] + block + text[end:]
with open(path, "w") as f:
    f.write(text)
print(block.count("relation_in("))
