"""Summarize overlap-read runs: per (N, K, variant, kind) median and spread
of blocks, bytes, instructions (warm, cold). Prints markdown tables."""
import json, glob, os, sys, statistics, collections
runs = collections.defaultdict(list)
for path in glob.glob(os.path.join(sys.argv[1], 'overlap-read-*.json')):
    d = json.load(open(path))
    k = d['outcome']['k']; n = d['size']; v = d['variant']
    runs[(n, k, v)].append(d)
kinds = ['int-narrow','float-narrow','text-prefix','int-wide','int-exact','text-exact','backlink-any','backlink-the','text-value-only']
def stat(xs):
    xs = [x for x in xs if x is not None]
    if not xs: return None, None, 0
    m = statistics.median(xs)
    spread = (max(xs) - min(xs)) / m * 100 if m else 0
    return m, spread, len(xs)
summary = {}
for (n, k, v), ds in sorted(runs.items()):
    for q in kinds:
        rows = {d['outcome'][q + '.rows'] for d in ds}
        exp = {d['outcome'][q + '.expected'] for d in ds}
        blocks = {d['counters'][q + '.blocks'] for d in ds}
        bytes_ = {d['counters'][q + '.bytes'] for d in ds}
        warm = stat([d['counters'].get(q + '.instructions.warm') for d in ds])
        cold = stat([d['counters'].get(q + '.instructions.cold') for d in ds])
        summary[(n, k, v, q)] = dict(rows=rows, expected=exp, blocks=blocks, bytes=bytes_, warm=warm, cold=cold, runs=len(ds))
    for e in ['estimate.attribute','estimate.int-narrow','estimate.int-exact','estimate.text-prefix','estimate.backlink-any']:
        summary[(n, k, v, e)] = {d['counters'][e] for d in ds}
json.dump({repr(k): (sorted(v) if isinstance(v, set) else {a: (sorted(b) if isinstance(b, set) else b) for a, b in v.items()}) for k, v in summary.items()}, open(os.path.join(sys.argv[1], '..', 'summary.json'), 'w'), indent=1)
ns = sorted({n for n, _, _ in runs}); ks = sorted({k for _, k, _ in runs})
def fmt(x): return f'{x:,.0f}' if isinstance(x, (int, float)) else str(x)
for q in kinds:
    print(f'\n#### {q}\n')
    print('| N | K | main blocks | split blocks | main KB | split KB | main instr warm (M) | split instr warm (M) | main instr cold (M) | split instr cold (M) | runs | rows ok |')
    print('|---|---|---|---|---|---|---|---|---|---|---|---|')
    for n in ns:
        for k in ks:
            a = summary.get((n, k, 'main', q)); b = summary.get((n, k, 'split', q))
            if not a or not b: continue
            ok = a['rows'] == a['expected'] == b['rows'] == b['expected']
            def one(s): return '/'.join(fmt(x) for x in sorted(s))
            def ins(t): return f'{t[0]/1e6:.2f} ±{t[1]:.1f}%' if t[0] else 'n/a'
            print(f"| {n:,} | {k} | {one(a['blocks'])} | {one(b['blocks'])} | {one({x//1024 for x in a['bytes']})} | {one({x//1024 for x in b['bytes']})} | {ins(a['warm'])} | {ins(b['warm'])} | {ins(a['cold'])} | {ins(b['cold'])} | {a['runs']}/{b['runs']} | {'yes' if ok else 'NO'} |")
print('\n#### estimates (main / split)\n')
print('| N | K | attribute | int-narrow (10 rows) | int-exact (1 row) | text-prefix (10 rows) | backlink-any (40 rows) |')
print('|---|---|---|---|---|---|---|')
for n in ns:
    for k in ks:
        if (n, k, 'main', 'estimate.attribute') not in summary or (n, k, 'split', 'estimate.attribute') not in summary: continue
        cells = []
        for e in ['estimate.attribute','estimate.int-narrow','estimate.int-exact','estimate.text-prefix','estimate.backlink-any']:
            cells.append('/'.join(map(str, sorted(summary[(n,k,'main',e)]))) + ' / ' + '/'.join(map(str, sorted(summary[(n,k,'split',e)]))))
        print(f'| {n:,} | {k} | ' + ' | '.join(cells) + ' |')
