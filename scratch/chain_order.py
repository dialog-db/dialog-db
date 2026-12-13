import os
import re

here = os.path.dirname(os.path.abspath(__file__))
root = os.path.join(here, "..", "rust", "dialog-notation")

for rel in ["tests/places.rs", "tests/mount.rs", "src/view/places.rs"]:
    path = os.path.join(root, rel)
    lines = open(path).read().split("\n")
    out = []
    inside = False
    for line in lines:
        out.append(line)
        if re.search(r"\bChain \{\s*$", line):
            inside = True
        elif inside and re.match(r"^\s*shared:", line):
            indent = re.match(r"^(\s*)", line).group(1)
            out.append(f"{indent}order: Vec::new(),")
            inside = False
    open(path, "w").write("\n".join(out))
    print(rel, sum(1 for line in out if "order: Vec::new()," in line))

path = os.path.join(root, "src/view/mount.rs")
s = open(path).read()
old = """    /// How many of its leading levels are `parent`'s.
    pub shared: usize,
}"""
new = """    /// How many of its leading levels are `parent`'s.
    pub shared: usize,
    /// For each of its levels from the root, the holes its rows are
    /// ordered by before their key: empty where they stand in the order
    /// of their keys alone. A row whose order changes moves, and stays
    /// the row it was.
    pub order: Vec<Vec<String>>,
}"""
assert old in s
s = s.replace(old, new, 1)
open(path, "w").write(s)
print("mount ok")
