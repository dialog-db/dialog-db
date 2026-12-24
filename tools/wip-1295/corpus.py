"""Write every notation document of the repository's tests, one file each,
into the directory given: `python3 tools/wip-1295/corpus.py <directory>`,
run at the repository's root."""
import glob
import os
import re
import sys

out = sys.argv[1]
os.makedirs(out, exist_ok=True)
count = 0
for kind in ("tests", "src", "examples"):
    for path in sorted(glob.glob(f"rust/*/{kind}/**/*.clj", recursive=True)):
        with open(path) as source:
            text = source.read()
        with open(os.path.join(out, "file." + path.replace("/", "_")), "w") as to:
            to.write(text)
        count += 1
const = re.compile(
    r'const (\w+): &(?:\'static )?str = (?:r#"(.*?)"#|"((?:[^"\\]|\\.)*)")', re.S
)
for path in sorted(glob.glob("rust/*/tests/**/*.rs", recursive=True)):
    with open(path) as source:
        text = source.read()
    for found in const.finditer(text):
        document = found.group(2)
        if document is None:
            document = found.group(3).replace('\\"', '"').replace("\\n", "\n")
        if "(" in document:
            name = "const." + os.path.basename(path) + "." + found.group(1)
            with open(os.path.join(out, name), "w") as to:
                to.write(document)
            count += 1
print(count)
