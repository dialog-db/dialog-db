"""Census of where entities are minted in production Rust code.

Production code: every .rs under rust/ except files under tests/, benches/,
examples/, files named *test*.rs, helpers modules, and the rest of a file
from its first `#[cfg(test)]` line that is followed by a `mod` line (the
inline test module, which by convention closes the file).
"""
import os, re, sys, collections, json
root = sys.argv[1]
def production(path):
    p = path.replace("\\", "/")
    if re.search(r"/(tests?|benches|examples)/", p): return False
    base = os.path.basename(p)
    if "test" in base or base in ("helpers.rs",) or "/helpers/" in p: return False
    return True
def body(text):
    lines = text.split("\n")
    for i, l in enumerate(lines):
        if l.strip() == "#[cfg(test)]" and i + 1 < len(lines) and re.match(r"\s*(pub(\(crate\))?\s+)?mod\s+\w+", lines[i+1]):
            return "\n".join(lines[:i])
    return text
patterns = {
    "Entity::new() (random did:key)": r"Entity::new\(\)",
    "Uri::unique() (random did:key)": r"Uri::unique\(\)",
    "Entity::from_blob (asset:)": r"Entity::from_blob\(",
    "Entity::from_legacy_blob (blob:)": r"Entity::from_legacy_blob\(",
    "Entity::from_node (node:)": r"Entity::from_node\(",
    "hashed_uri(prefix, hash)": r"hashed_uri\(",
    "did:key literal": r"\"did:key:",
    "blake3: literal": r"\"blake3:",
    "revision: literal": r"\"revision:",
}
fmt = re.compile(r'format!\(\s*"([a-z][a-z0-9+.-]*):')
parse = re.compile(r'"([a-z][a-z0-9+.-]*):[^"]*"\s*\.\s*parse')
counts = collections.Counter(); sites = collections.defaultdict(list)
schemes = collections.Counter(); scheme_sites = collections.defaultdict(list)
files = 0
for dirpath, _, names in os.walk(root):
    if "/target" in dirpath: continue
    for n in names:
        if not n.endswith(".rs"): continue
        path = os.path.join(dirpath, n)
        if not production(path): continue
        files += 1
        text = body(open(path, encoding="utf-8", errors="replace").read())
        for i, line in enumerate(text.split("\n"), 1):
            s = line.strip()
            if s.startswith("//"): continue
            for label, pat in patterns.items():
                for _ in re.finditer(pat, line):
                    counts[label] += 1; sites[label].append(f"{os.path.relpath(path, root)}:{i}")
            for m in fmt.finditer(line):
                schemes[m.group(1)] += 1; scheme_sites[m.group(1)].append(f"{os.path.relpath(path, root)}:{i}")
            for m in parse.finditer(line):
                schemes[m.group(1)] += 1; scheme_sites[m.group(1)].append(f"{os.path.relpath(path, root)}:{i}")
print(f"production files scanned: {files}")
for label in patterns:
    print(f"{counts[label]:5d}  {label}")
    for s in sites[label][:12]: print(f"         {s}")
print("\nscheme prefixes in format!(...) or \"...\".parse() in production code:")
for k, v in schemes.most_common():
    print(f"{v:5d}  {k}:   e.g. {', '.join(scheme_sites[k][:4])}")
