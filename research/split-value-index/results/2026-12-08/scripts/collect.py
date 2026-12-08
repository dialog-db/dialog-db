#!/usr/bin/env python3
"""Gather the overlap-read callgrind runs into one JSON table.

    collect.py <runs/read> <out.json>

Per (N, K, variant, kind): blocks and bytes read cold (checked equal in
every round), rows against expected, and per measure (cold, warm; outside
the allocator and total) every round's count, the median and the spread
((max - min) / median).
"""
import glob
import json
import os
import re
import statistics
import sys

src, dest = sys.argv[1], sys.argv[2]
rows = {}
pattern = re.compile(r"overlap-read-n(\d+)-k(\d+)-(main|split)-r(\d+)\.tsv$")
for tsv in sorted(glob.glob(os.path.join(src, "*.tsv"))):
    m = pattern.search(tsv)
    if not m:
        continue
    n, k, variant, rnd = int(m[1]), int(m[2]), m[3], int(m[4])
    report = json.load(open(tsv[:-4] + ".json"))
    counters, outcome = report["counters"], report["outcome"]
    for line in open(tsv):
        label, total, alloc, outside = line.rstrip("\n").split("\t")
        if "." not in label:
            continue
        kind, phase = label.rsplit(".", 1)
        if phase == "setup":
            continue
        key = (n, k, variant, kind)
        row = rows.setdefault(key, {"rounds": {}, "blocks": set(), "bytes": set(), "rows": set()})
        row["rounds"].setdefault(rnd, {})[phase] = (int(total), int(outside))
        row["blocks"].add(counters.get(f"{kind}.blocks"))
        row["bytes"].add(counters.get(f"{kind}.bytes"))
        row["rows"].add((outcome.get(f"{kind}.rows"), outcome.get(f"{kind}.expected")))
        est = counters.get(f"estimate.{kind}")
        if est is not None:
            row["estimate"] = est

out = []
for (n, k, variant, kind), row in sorted(rows.items()):
    entry = {"n": n, "k": k, "variant": variant, "kind": kind, "runs": len(row["rounds"])}
    for name in ("blocks", "bytes", "rows"):
        values = row[name]
        entry[name] = sorted(values)[0] if len(values) == 1 else sorted(values, key=str)
        entry[f"{name}_repeat"] = len(values) == 1
    if "estimate" in row:
        entry["estimate"] = row["estimate"]
    for phase in ("cold", "warm"):
        for index, measure in ((0, "total"), (1, "outside")):
            values = [r[phase][index] for r in row["rounds"].values() if phase in r]
            if not values:
                continue
            med = statistics.median(values)
            entry[f"{phase}.{measure}"] = med
            entry[f"{phase}.{measure}.values"] = values
            entry[f"{phase}.{measure}.spread"] = (max(values) - min(values)) / med if med else 0
    out.append(entry)
json.dump(out, open(dest, "w"), indent=1)
print(len(out), "rows")
