"""Fit instructions against run length and edits, per path and region.

Reads the points.tsv grid.sh writes (path, region, run, edits, seed,
instructions, merges, re-cuts, taken, root) and, for each path and region,
fits instructions = a + b*L + c*n + d*n*L by least squares, L the run's
entries and n the edits. Prints the coefficients, R^2, and the share of
the fitted instructions the n*L term carries at the grid's largest point.
Also checks that every path made the same root at each point.

Usage: python3 fit.py points.tsv [seed]
"""

import collections
import sys

import numpy as np

rows = []
for line in open(sys.argv[1]):
    path, region, run, edits, seed, ir, merges, recuts, taken, root = line.rstrip("\n").split("\t")
    # A run stopped before it finished leaves a line without its counts.
    if not (ir and merges and root) or int(ir) == 0:
        continue
    rows.append(dict(path=path, region=region, L=int(run), n=int(edits), seed=int(seed),
                     ir=int(ir), merges=int(merges), recuts=int(recuts), taken=int(taken), root=root))
seed = int(sys.argv[2]) if len(sys.argv) > 2 else 1
rows = [r for r in rows if r["seed"] == seed]

roots = collections.defaultdict(set)
for r in rows:
    roots[(r["region"], r["L"], r["n"])].add(r["root"])
disagree = [k for k, v in roots.items() if len(v) > 1]
print(f"points: {len(rows)}; points where the paths' roots differ: {len(disagree)} {disagree[:5]}")

print("| path | region | a (M) | b per entry of L | c per edit (K) | d per edit x entry | R^2 | n*L share at max |")
print("|---|---|---|---|---|---|---|---|")
groups = collections.defaultdict(list)
for r in rows:
    groups[(r["path"], r["region"])].append(r)
for (path, region), points in sorted(groups.items()):
    L = np.array([p["L"] for p in points], float)
    n = np.array([p["n"] for p in points], float)
    y = np.array([p["ir"] for p in points], float)
    X = np.column_stack([np.ones_like(L), L, n, n * L])
    coef, *_ = np.linalg.lstsq(X, y, rcond=None)
    fitted = X @ coef
    r2 = 1 - ((y - fitted) ** 2).sum() / ((y - y.mean()) ** 2).sum()
    at = np.argmax(L * 1e6 + n)
    share = coef[3] * n[at] * L[at] / fitted[at]
    a, b, c, d = coef
    print(f"| {path} | {region} | {a/1e6:.2f} | {b:.0f} | {c/1e3:.1f} | {d:.1f} | {r2:.4f} | {share:.2f} |")
