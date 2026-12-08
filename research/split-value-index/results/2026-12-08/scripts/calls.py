#!/usr/bin/env python3
"""Calls into functions whose name contains a pattern, from a callgrind
file, summed over callers: `calls.py <file> <pattern>...`."""
import re, sys
path, patterns = sys.argv[1], sys.argv[2:]
names = {}; target = None; totals = {p: 0 for p in patterns}
def resolve(spec):
    m = re.match(r"\((\d+)\)(?: (.*))?", spec.strip())
    if not m: return spec.strip()
    if m[2]: names[m[1]] = m[2]
    return names.get(m[1], "")
for line in open(path):
    if line.startswith("fn="): resolve(line[3:])
    elif line.startswith("cfn="): target = resolve(line[4:])
    elif line.startswith("calls=") and target:
        n = int(line[6:].split()[0])
        for p in patterns:
            if p in target: totals[p] += n
for p in patterns: print(totals[p], p)
