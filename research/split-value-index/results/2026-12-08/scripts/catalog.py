#!/usr/bin/env python3
"""The catalog's sweeps of the sitting as one Markdown table.

    catalog.py <sweep-dir>

Reads `<sweep-dir>/{main,split}-r<N>/*.json` (`perf sweep` output) and
prints, per scenario: rounds, the median of instructions outside the
allocator under each setting, the change, the spread of each setting
over its rounds ((max - min) / median), and the counters (archive,
allocations, outcome) that differ between main and split in the first
round. Whether a counter repeated over the rounds is checked and said.
"""
import glob
import json
import os
import statistics
import sys

src = sys.argv[1]
runs = {}
for path in sorted(glob.glob(os.path.join(src, "*-r*/*.json"))):
    setting = os.path.basename(os.path.dirname(path)).split("-r")[0]
    data = json.load(open(path))
    runs.setdefault(data["scenario"], {}).setdefault(setting, []).append(data)


def counters(d):
    out = {k: v for k, v in d["counters"].items() if k.startswith("archive.")}
    out.update({f"outcome {k}": v for k, v in d["outcome"].items()})
    return out


def allocations(d):
    return {k: v for k, v in d["allocations"].items()}


def spread(xs):
    m = statistics.median(xs)
    return (max(xs) - min(xs)) / m if m else 0.0


print("| scenario | rounds main/split | instructions main (M) | split (M) | Δ | spread main / split | counters that differ (main → split) | counters repeat |")
print("|---|---|---|---|---|---|---|---|")
for name in sorted(runs):
    m, s = runs[name].get("main", []), runs[name].get("split", [])
    if not m or not s:
        continue
    im = [d["instructions_outside_allocator"] for d in m]
    isp = [d["instructions_outside_allocator"] for d in s]
    a, b = statistics.median(im), statistics.median(isp)
    cm, cs = counters(m[0]), counters(s[0])
    repeat = all(counters(d) == cm for d in m) and all(counters(d) == cs for d in s)
    moved = []
    for k in sorted(set(cm) | set(cs)):
        x, y = cm.get(k), cs.get(k)
        if x != y:
            pct = f" ({(y - x) / x * 100:+.1f}%)" if x else ""
            moved.append(f"{k} {x:,} → {y:,}{pct}")
    am, asp = allocations(m[0]), allocations(s[0])
    for k in sorted(am):
        x, y = am[k], asp.get(k, 0)
        if x and abs(y - x) / x >= 0.01:
            moved.append(f"{k} {(y - x) / x * 100:+.1f}%")
    delta = (b - a) / a * 100
    mark = "**" if abs(delta) > 1 else ""
    print(
        f"| {name} | {len(m)}/{len(s)} | {a / 1e6:,.1f} | {b / 1e6:,.1f} | {mark}{delta:+.1f}%{mark} "
        f"| {spread(im) * 100:.2f}% / {spread(isp) * 100:.2f}% | {'; '.join(moved) or '–'} | {'yes' if repeat else 'no'} |"
    )
