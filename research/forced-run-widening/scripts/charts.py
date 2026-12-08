"""SVG charts for the topic, with no plotting dependency.

1. cost-L<L>.svg: instructions against edits n into one run of L entries,
   one line per build and path, log-log.
2. census-share.svg: the share of entries in force-split runs against the
   tree's entries, one point per tree, with the model's 4e^-3.

Usage: python3 charts.py <out dir> <census.tsv,...> <label=points.tsv> ...
"""

import math
import sys

OUT = sys.argv[1]
CENSUS = sys.argv[2].split(",")
GRIDS = [arg.split("=", 1) for arg in sys.argv[3:]]
W, H, M = 640, 400, 60
COLORS = ["#1f77b4", "#d62728", "#2ca02c", "#ff7f0e", "#9467bd", "#8c564b"]


def svg(title, xlabel, ylabel, series, xlog, ylog, xr, yr, hline=None, points=False):
    def sx(x):
        lo, hi = (math.log10(v) for v in xr) if xlog else xr
        v = math.log10(x) if xlog else x
        return M + (v - lo) / (hi - lo) * (W - 2 * M)

    def sy(y):
        lo, hi = (math.log10(v) for v in yr) if ylog else yr
        v = math.log10(y) if ylog else y
        return H - M - (v - lo) / (hi - lo) * (H - 2 * M)

    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" font-family="sans-serif" font-size="11">',
           f'<rect width="{W}" height="{H}" fill="white"/>',
           f'<text x="{W/2}" y="20" text-anchor="middle" font-size="13">{title}</text>',
           f'<line x1="{M}" y1="{H-M}" x2="{W-M}" y2="{H-M}" stroke="black"/>',
           f'<line x1="{M}" y1="{M}" x2="{M}" y2="{H-M}" stroke="black"/>',
           f'<text x="{W/2}" y="{H-15}" text-anchor="middle">{xlabel}</text>',
           f'<text x="15" y="{H/2}" text-anchor="middle" transform="rotate(-90 15 {H/2})">{ylabel}</text>']
    ticks = lambda r, log: ([10 ** e for e in range(math.floor(math.log10(r[0])), math.ceil(math.log10(r[1])) + 1)
                             if r[0] <= 10 ** e <= r[1]] if log else [r[0] + i * (r[1] - r[0]) / 5 for i in range(6)])
    for t in ticks(xr, xlog):
        out.append(f'<text x="{sx(t)}" y="{H-M+15}" text-anchor="middle">{t:g}</text>')
    for t in ticks(yr, ylog):
        out.append(f'<text x="{M-5}" y="{sy(t)+4}" text-anchor="end">{t:g}</text>')
        out.append(f'<line x1="{M}" y1="{sy(t)}" x2="{W-M}" y2="{sy(t)}" stroke="#eee"/>')
    if hline is not None:
        out.append(f'<line x1="{M}" y1="{sy(hline[0])}" x2="{W-M}" y2="{sy(hline[0])}" stroke="black" stroke-dasharray="4 3"/>')
        out.append(f'<text x="{W-M}" y="{sy(hline[0])-4}" text-anchor="end">{hline[1]}</text>')
    for i, (name, pts) in enumerate(series):
        color = COLORS[i % len(COLORS)]
        if points:
            for x, y in pts:
                out.append(f'<circle cx="{sx(x):.1f}" cy="{sy(y):.1f}" r="3" fill="{color}"/>')
        else:
            path = " ".join(f"{sx(x):.1f},{sy(y):.1f}" for x, y in pts)
            out.append(f'<polyline points="{path}" fill="none" stroke="{color}" stroke-width="2"/>')
            for x, y in pts:
                out.append(f'<circle cx="{sx(x):.1f}" cy="{sy(y):.1f}" r="2.5" fill="{color}"/>')
        out.append(f'<rect x="{M+10}" y="{M+i*16-9}" width="10" height="10" fill="{color}"/>')
        out.append(f'<text x="{M+25}" y="{M+i*16}">{name}</text>')
    out.append("</svg>")
    return "\n".join(out)


grids = {}
for label, path in GRIDS:
    for line in open(path):
        f = line.rstrip("\n").split("\t")
        if f[5]:
            grids.setdefault((label, f[0], f[1]), {}).setdefault(int(f[2]), {})[int(f[3])] = int(f[5])
runs = sorted({L for v in grids.values() for L in v})
for L in runs:
    series = []
    for (label, path, region), by_l in sorted(grids.items()):
        if region != "run" or path not in ("integrate", "replay") or L not in by_l:
            continue
        pts = sorted((n, ir / 1e6) for n, ir in by_l[L].items())
        if len(pts) > 1:
            series.append((f"{label} {path}", pts))
    if series:
        ys = [y for _, pts in series for _, y in pts]
        open(f"{OUT}/cost-L{L}.svg", "w").write(svg(
            f"Instructions, n edits into one run of {L} entries (harness, seed 1)",
            "edits n", "million instructions", series, True, True,
            (1, 256), (10 ** math.floor(math.log10(min(ys))), 10 ** math.ceil(math.log10(max(ys))))))

pts = []
for path in CENSUS:
    for line in open(path):
        f = line.rstrip("\n").split("\t")
        if f[3] == "all" and int(f[6]):
            pts.append((int(f[6]), int(f[7]) / int(f[6])))
pts = sorted(set(pts))
open(f"{OUT}/census-share.svg", "w").write(svg(
    "Share of entries in force-split runs, per tree (catalog and scale, all salts)",
    "entries in the tree", "share in runs", [("one tree", pts)], True, False,
    (100, 1_000_000), (0, 1), hline=(4 * math.exp(-3), "model 4e^-3 = 0.199"), points=True))
print("written")
