path = "rust/dialog-notation/tests/lists.rs"
with open(path) as f:
    lines = f.read().split("\n")
for i in range(800, len(lines)):
    lines[i] = lines[i].replace("LISTED", "BOARD_LISTS")
with open(path, "w") as f:
    f.write("\n".join(lines))
print("ok")
