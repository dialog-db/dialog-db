#!/usr/bin/env python3
"""Put the sitting's results file together.

    compose.py <work-dir> <dest.md>

Joins `out/intro.md`, `out/head.md`, the body report.py wrote
(`out/body.md`) and `out/tail.md`, filling the tail's placeholders: the
native `text-value-only` rows (`runs/native/*.json`), the catalog table
(catalog.py over `runs/sweep`) and the Mermaid chart of the scenarios
that moved past 1%.
"""
import glob
import json
import os
import re
import subprocess
import sys

work, dest = sys.argv[1], sys.argv[2]
out = os.path.join(work, "out")
here = os.path.dirname(os.path.abspath(__file__))


def read(name):
    return open(os.path.join(out, name)).read()


native = {}
for path in glob.glob(os.path.join(work, "runs/native/*.json")):
    m = re.search(r"n(\d+)-k(\d+)-(main|split)\.json$", path)
    try:
        counters = json.load(open(path))["counters"]
    except (ValueError, KeyError):
        continue
    native[(int(m[1]), int(m[2]), m[3])] = (counters["text-value-only.blocks"], counters["text-value-only.bytes"])
rows = []
for n, k in sorted({(n, k) for n, k, _ in native}):
    a, b = native.get((n, k, "main")), native.get((n, k, "split"))
    if a and b:
        rows.append(f"| {n:,} | {k} | {a[0]:,} / {b[0]:,} | {a[1] / 1e6:,.1f} / {b[1] / 1e6:,.1f} MB |")

catalog = subprocess.run(
    [sys.executable, os.path.join(here, "catalog.py"), os.path.join(work, "runs/sweep")],
    capture_output=True, text=True, check=True,
).stdout.strip()
moved = []
for line in catalog.splitlines()[2:]:
    cells = [c.strip() for c in line.strip("|").split("|")]
    if cells[4].startswith("**"):
        moved.append((cells[0], float(cells[4].strip("*%"))))

tail = read("tail.md")
tail = tail.replace("NATIVE_ROWS", "\n".join(rows))
tail = tail.replace("CATALOG", catalog, 1)
tail = tail.replace("CATALOG_X", "[" + ", ".join(f'"{name}"' for name, _ in moved) + "]")
tail = tail.replace("CATALOG_Y", "[" + ", ".join(f"{v:.1f}" for _, v in moved) + "]")

with open(dest, "w") as f:
    f.write(read("intro.md").rstrip() + "\n\n")
    f.write(read("head.md").rstrip() + "\n\n")
    f.write(read("body.md").rstrip() + "\n\n")
    f.write(tail.rstrip() + "\n")
print(f"wrote {dest}")
