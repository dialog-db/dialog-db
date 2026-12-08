#!/usr/bin/env python3
"""Tables, charts and bar verdicts of the 2026-12-08 callgrind sitting.

    report.py <runs-dir> <svg-dir> <out.md>

Reads `<runs-dir>/read.json` (collect.py), the overlap-commit and
overlap-append TSV + JSON pairs, and writes the Markdown body of the
results file, the two-series SVGs into <svg-dir>, and `bars.json` beside
the Markdown. Instructions are callgrind's, outside the allocator (the
measure the perf gate uses), median of the runs; totals are in the TSVs.
"""
import glob
import json
import os
import re
import statistics
import sys

runs, svgdir, dest = sys.argv[1], sys.argv[2], sys.argv[3]
os.makedirs(svgdir, exist_ok=True)
read = json.load(open(os.path.join(runs, "read.json")))
R = {(r["n"], r["k"], r["variant"], r["kind"]): r for r in read}
NS = sorted({r["n"] for r in read})
KS = [1, 2, 4, 8, 16, 32]
MAIN, SPLIT = "#c2410c", "#2563eb"
out = []
bars = {}


def get(n, k, v, kind, measure):
    r = R.get((n, k, v, kind))
    if r is None:
        return None
    if measure in ("blocks", "bytes"):
        return r[measure]
    return r.get(measure)


def fmt(x, measure):
    if x is None:
        return "–"
    if measure in ("blocks",):
        return f"{x:,}"
    if measure == "bytes":
        return f"{x/1000:,.0f} KB"
    return f"{x/1e6:,.2f}"


def ratio(a, b):
    return None if a in (None, 0) or b is None else b / a


def svg(path, title, ylabel, series, ks):
    W, H, L, Rt, T, B = 780, 360, 80, 120, 40, 50
    vals = [y for _, ys, _ in series for y in ys if y is not None]
    if not vals:
        return False
    ymax = max(vals) * 1.1 or 1

    def x(i):
        return L + (W - L - Rt) * (i / max(len(ks) - 1, 1))

    def y(v):
        return H - B - (H - T - B) * (v / ymax)

    o = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" font-family="sans-serif" font-size="12">',
        f'<rect width="{W}" height="{H}" fill="white"/>',
        f'<text x="{W/2}" y="20" text-anchor="middle" font-size="13">{title}</text>',
        f'<line x1="{L}" y1="{H-B}" x2="{W-Rt}" y2="{H-B}" stroke="#444"/>',
        f'<line x1="{L}" y1="{T}" x2="{L}" y2="{H-B}" stroke="#444"/>',
        f'<text x="{(L+W-Rt)/2}" y="{H-12}" text-anchor="middle">K (attributes sharing the type)</text>',
        f'<text x="16" y="{(T+H-B)/2}" text-anchor="middle" transform="rotate(-90 16 {(T+H-B)/2})">{ylabel}</text>',
    ]
    for t in range(5):
        v = ymax * t / 4
        o.append(f'<line x1="{L-4}" y1="{y(v):.1f}" x2="{W-Rt}" y2="{y(v):.1f}" stroke="#ddd"/>')
        o.append(f'<text x="{L-8}" y="{y(v)+4:.1f}" text-anchor="end">{v:,.1f}</text>')
    for i, k in enumerate(ks):
        o.append(f'<text x="{x(i):.1f}" y="{H-B+16}" text-anchor="middle">{k}</text>')
    for j, (name, ys, color) in enumerate(series):
        pts = " ".join(f"{x(i):.1f},{y(v):.1f}" for i, v in enumerate(ys) if v is not None)
        o.append(f'<polyline fill="none" stroke="{color}" stroke-width="2.5" points="{pts}"/>')
        for i, v in enumerate(ys):
            if v is not None:
                o.append(f'<circle cx="{x(i):.1f}" cy="{y(v):.1f}" r="3.5" fill="{color}"/>')
        o.append(f'<line x1="{W-Rt+12}" y1="{T+20+j*20}" x2="{W-Rt+32}" y2="{T+20+j*20}" stroke="{color}" stroke-width="2.5"/>')
        o.append(f'<text x="{W-Rt+38}" y="{T+24+j*20}">{name}</text>')
    o.append("</svg>")
    open(path, "w").write("\n".join(o))
    return True


def mermaid(title, labels, values, unit):
    vs = [v for v in values if v is not None]
    top = max(vs) * 1.15 if vs else 1
    out.append("```mermaid\nxychart-beta\n  title \"" + title + "\"")
    out.append("  x-axis [" + ", ".join(f'"{l}"' for l in labels) + "]")
    out.append(f'  y-axis "{unit}" 0 --> {top:.0f}')
    out.append("  bar [" + ", ".join(("0" if v is None else f"{v:.2f}".rstrip("0").rstrip(".")) for v in values) + "]\n```\n")


KINDS = ["int-narrow", "float-narrow", "text-prefix", "int-wide", "int-exact", "text-exact",
         "backlink-any", "backlink-the", "text-value-only"]
MEASURES = [("blocks", "blocks read cold"), ("cold.outside", "instructions cold, M"),
            ("warm.outside", "instructions, first warm pass, M")]

# The K sweep: per kind, one table per N with every measure.
out.append("## Reads: the K sweep\n")
for kind in KINDS:
    out.append(f"### {kind}\n")
    for n in NS:
        ks = [k for k in KS if (n, k, "main", kind) in R and (n, k, "split", kind) in R]
        if not ks:
            continue
        out.append(f"N = {n:,}; runs per point: "
                   + ", ".join(f"K{k} {R[(n,k,'main',kind)]['runs']}/{R[(n,k,'split',kind)]['runs']}" for k in ks)
                   + " (main/split).\n")
        out.append("| measure | variant | " + " | ".join(f"K={k}" for k in ks) + " | K16/K1 |")
        out.append("|---|---|" + "---|" * len(ks) + "---|")
        for m, label in MEASURES + [("bytes", "bytes read cold")]:
            for v in ("main", "split"):
                xs = [get(n, k, v, kind, m) for k in ks]
                r16 = ratio(get(n, 1, v, kind, m), get(n, 16, v, kind, m))
                out.append(f"| {label} | {v} | " + " | ".join(fmt(x, m) for x in xs) + " | "
                           + ("–" if r16 is None else f"{r16:.2f}×") + " |")
        spread = max((R[(n, k, v, kind)].get(f"{p}.outside.spread", 0) for k in ks for v in ("main", "split") for p in ("cold", "warm")), default=0)
        out.append(f"\nLargest spread of instructions outside the allocator over the runs here: {spread*100:.3f}%.\n")
        for m, label in MEASURES[:2]:
            name = f"{kind}-n{n}-{m.split('.')[0]}.svg"
            unit = "blocks" if m == "blocks" else "M instructions"
            scale = 1 if m == "blocks" else 1e6
            ok = svg(os.path.join(svgdir, name), f"overlap-read {kind}, N = {n:,}: {label} (callgrind, Linux, 2026-12-08)", unit,
                     [("main", [None if get(n, k, "main", kind, m) is None else get(n, k, "main", kind, m) / scale for k in ks], MAIN),
                      ("split", [None if get(n, k, "split", kind, m) is None else get(n, k, "split", kind, m) / scale for k in ks], SPLIT)], ks)
            if ok:
                out.append(f"![{kind} {n:,} {label}](2026-12-08/{name})\n")

# The read bar.
out.append("## The read bar\n")
out.append("Success: the split's K = 16 within 1.5× of its K = 1 and main's K = 16 at least 3× its K = 1, "
           "on blocks and instructions. Failure: main's K = 16 under 2× its K = 1.\n")
out.append("| kind | N | measure | main K16/K1 | split K16/K1 | standing |")
out.append("|---|---|---|---|---|---|")
for kind in ("int-narrow", "float-narrow", "text-prefix"):
    for n in NS:
        for m, label in MEASURES:
            a = ratio(get(n, 1, "main", kind, m), get(n, 16, "main", kind, m))
            b = ratio(get(n, 1, "split", kind, m), get(n, 16, "split", kind, m))
            if a is None or b is None:
                continue
            standing = ("success" if a >= 3 and b <= 1.5 else "failure" if a < 2 else "middle")
            if b > 1.5:
                standing += " (split > 1.5×)"
            bars[f"read/{kind}/{n}/{m}"] = {"main": a, "split": b, "standing": standing}
            out.append(f"| {kind} | {n:,} | {label} | {a:.2f}× | {b:.2f}× | {standing} |")
out.append("")

# The backlink bar.
out.append("## The backlink bar\n")
out.append("Within 1% of main on blocks read and instructions, at every K.\n")
out.append("| kind | N | K | blocks main / split | cold instr split/main | warm instr split/main | within 1% |")
out.append("|---|---|---|---|---|---|---|")
for kind in ("backlink-any", "backlink-the"):
    for n in NS:
        for k in KS:
            if (n, k, "main", kind) not in R or (n, k, "split", kind) not in R:
                continue
            bm, bs = get(n, k, "main", kind, "blocks"), get(n, k, "split", kind, "blocks")
            c = ratio(get(n, k, "main", kind, "cold.outside"), get(n, k, "split", kind, "cold.outside"))
            w = ratio(get(n, k, "main", kind, "warm.outside"), get(n, k, "split", kind, "warm.outside"))
            ok = bm == bs and c is not None and abs(c - 1) <= 0.01 and abs(w - 1) <= 0.01
            bars[f"backlink/{kind}/{n}/{k}"] = {"blocks": [bm, bs], "cold": c, "warm": w, "ok": ok}
            out.append(f"| {kind} | {n:,} | {k} | {bm} / {bs} | {(c-1)*100:+.2f}% | {(w-1)*100:+.2f}% | {'yes' if ok else 'no'} |")
out.append("")


# The write scenarios.
def writes(scenario):
    rows = {}
    pat = re.compile(scenario + r"-n(\d+)-k(\d+)-(main|split)-r(\d+)\.tsv$")
    for tsv in glob.glob(os.path.join(runs, "*", f"{scenario}-*.tsv")):
        m = pat.search(tsv)
        if not m:
            continue
        report = json.load(open(tsv[:-4] + ".json"))
        tail = [l.split("\t") for l in open(tsv) if l.startswith("tail\t")][0]
        c = report["counters"]
        key = (int(m[1]), int(m[2]), m[3])
        row = rows.setdefault(key, {"blocks": set(), "bytes": set(), "outside": [], "total": []})
        row["blocks"].add(c.get("archive.put"))
        row["bytes"].add(c.get("archive.put.bytes"))
        row["outside"].append(int(tail[3]))
        row["total"].append(int(tail[1]))
    return rows


for scenario, about in (("overlap-commit", "the seed, measured (about 20,000 claims a transaction)"),
                        ("overlap-append", "50 rows, one transaction each, onto N rows")):
    rows = writes(scenario)
    if not rows:
        continue
    out.append(f"## {scenario}: {about}\n")
    out.append("| N | K | runs | blocks written main / split | bytes written main / split | instructions main / split (M) | blocks | bytes | instructions | spread | standing |")
    out.append("|---|---|---|---|---|---|---|---|---|---|---|")
    for (n, k) in sorted({(n, k) for n, k, _ in rows}):
        a, b = rows.get((n, k, "main")), rows.get((n, k, "split"))
        if not a or not b:
            continue
        def one(s):
            return sorted(s)[0] if len(s) == 1 else sorted(s)
        bm, bs, ym, ys = one(a["blocks"]), one(b["blocks"]), one(a["bytes"]), one(b["bytes"])
        im, is_ = statistics.median(a["outside"]), statistics.median(b["outside"])
        sp = max((max(x) - min(x)) / statistics.median(x) for x in (a["outside"], b["outside"]))
        db, dy, di = bs / bm - 1, ys / ym - 1, is_ / im - 1
        worst = max(db, dy)
        standing = "success" if max(db, dy, di) <= 0.02 else "failure" if worst > 0.05 else "middle"
        bars[f"{scenario}/{n}/{k}"] = {"blocks": [bm, bs], "bytes": [ym, ys], "instructions": [im, is_], "standing": standing}
        out.append(f"| {n:,} | {k} | {len(a['outside'])}/{len(b['outside'])} | {bm:,} / {bs:,} | {ym/1e6:,.2f} / {ys/1e6:,.2f} MB | "
                   f"{im/1e6:,.1f} / {is_/1e6:,.1f} | {db*100:+.1f}% | {dy*100:+.1f}% | {di*100:+.1f}% | {sp*100:.2f}% | {standing} |")
    out.append("")

open(dest, "w").write("\n".join(out) + "\n")
json.dump(bars, open(os.path.join(os.path.dirname(dest), "bars.json"), "w"), indent=1)
print("wrote", dest)
