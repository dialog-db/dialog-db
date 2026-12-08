"""Tables of the forced-run census (census.sh's census.tsv files).

For region `all` of each scenario, size and salt: frames, runs, the share
of frames that are runs, entries, entries in runs and their share, and the
longest run. Then, pooled over every row given, the totals against the
independent-coin model (e^-3 of frames, 4 e^-3 of entries), with the
binomial standard error of the frame share. Trees two scenarios share
(the same counts under the same salt) are pooled once.

Usage: python3 census_table.py census.tsv [census.tsv ...]
"""

import math
import sys

rows = []
for path in sys.argv[1:]:
    for line in open(path):
        f = line.rstrip("\n").split("\t")
        if f[3] != "all":
            continue
        rows.append(dict(scenario=f[0], size=int(f[1]), salt=f[2], frames=int(f[4]),
                         runs=int(f[5]), entries=int(f[6]), run_entries=int(f[7]),
                         longest=int(f[8])))
rows.sort(key=lambda r: (r["scenario"], r["size"], r["salt"]))
print("| scenario | size | salt | frames | runs | runs / frames | entries | in runs | share | longest run |")
print("|---|---|---|---|---|---|---|---|---|---|")
for r in rows:
    print(f"| {r['scenario']} | {r['size']} | {r['salt']} | {r['frames']} | {r['runs']} | "
          f"{r['runs'] / r['frames']:.3f} | {r['entries']} | {r['run_entries']} | "
          f"{r['run_entries'] / r['entries']:.3f} | {r['longest']} |")
# Scenarios that seed the same data leave the same tree: pool each tree once.
distinct = {(r["salt"], r["frames"], r["runs"], r["entries"], r["run_entries"], r["longest"]): r
            for r in rows}.values()
rows = list(distinct)
frames = sum(r["frames"] for r in rows)
runs = sum(r["runs"] for r in rows)
entries = sum(r["entries"] for r in rows)
in_runs = sum(r["run_entries"] for r in rows)
p = runs / frames
print()
print(f"pooled over {len(rows)} distinct trees: {runs} runs in {frames} frames = {p:.4f} "
      f"(standard error {math.sqrt(p * (1 - p) / frames):.4f}; model {math.exp(-3):.4f}); "
      f"{in_runs} of {entries} entries = {in_runs / entries:.4f} (model {4 * math.exp(-3):.4f})")
