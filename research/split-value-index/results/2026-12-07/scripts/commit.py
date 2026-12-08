"""Summarize overlap-commit runs: runs/commit/overlap-commit-*.json.
Usage: commit.py DIR"""
import json, glob, os, sys, statistics, collections

runs = collections.defaultdict(list)
for path in glob.glob(os.path.join(sys.argv[1], 'overlap-*.json')):
    d = json.load(open(path))
    runs[(d['size'], d['outcome']['k'], d['variant'])].append(d)


def one(ds, key):
    values = {d['counters'].get(key, 0) for d in ds}
    return values


def med(ds, key):
    xs = [d['counters'].get(key) for d in ds if d['counters'].get(key)]
    if not xs:
        return None, None
    m = statistics.median(xs)
    return m, (max(xs) - min(xs)) / m * 100


print('| N | K | facts | blocks written main / split | Δ | KB written main / split | Δ | instructions main (M) | split (M) | Δ | runs |')
print('|---|---|---|---|---|---|---|---|---|---|---|')
for (n, k) in sorted({(n, k) for n, k, _ in runs}):
    a, b = runs.get((n, k, 'main')), runs.get((n, k, 'split'))
    if not a or not b:
        continue
    pa, pb = one(a, 'archive.put'), one(b, 'archive.put')
    ba, bb = one(a, 'archive.put.bytes'), one(b, 'archive.put.bytes')
    x, y = min(pa), min(pb)
    u, v = min(ba), min(bb)
    ia, sa = med(a, 'commit.instructions')
    ib, sb = med(b, 'commit.instructions')
    flag = '' if len(pa) == len(pb) == len(ba) == len(bb) == 1 else ' (varies)'
    print(f"| {n:,} | {k} | {a[0]['outcome']['facts']:,} | {x:,} / {y:,}{flag} | {(y - x) / x * 100:+.2f}% | "
          f"{u // 1024:,} / {v // 1024:,} | {(v - u) / u * 100:+.2f}% | {ia / 1e6:,.1f} ±{sa:.1f}% | {ib / 1e6:,.1f} ±{sb:.1f}% | "
          f"{(ib - ia) / ia * 100:+.1f}% | {len(a)}/{len(b)} |")
