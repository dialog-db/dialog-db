"""Charts for the split-value-index results: Mermaid (one series each) and
two-series SVGs (main vs split over K). Reads runs/read; writes SVGs to the
directory given and prints the Mermaid+table markdown for the headline
charts."""
import json, glob, os, sys, statistics, collections
src, svgdir = sys.argv[1], sys.argv[2]
os.makedirs(svgdir, exist_ok=True)
runs = collections.defaultdict(list)
for path in glob.glob(os.path.join(src, 'overlap-read-*.json')):
    d = json.load(open(path)); runs[(d['size'], d['outcome']['k'], d['variant'])].append(d)
def blocks(n, k, v, q):
    ds = runs.get((n, k, v)); return ds and ds[0]['counters'][q + '.blocks']
def warm(n, k, v, q):
    ds = runs.get((n, k, v))
    xs = [d['counters'].get(q + '.instructions.warm') for d in ds or []]
    xs = [x for x in xs if x]
    return xs and statistics.median(xs) / 1e6
def ks_for(n): return sorted({k for (m, k, v) in runs if m == n and (m, k, 'main') in runs and (m, k, 'split') in runs})
def svg(path, title, ylabel, series, ks):
    W, H, L, R, T, B = 640, 360, 70, 120, 40, 50
    ymax = max(y for _, ys, _ in series for y in ys if y is not None) * 1.1
    def x(i): return L + (W - L - R) * (i / max(len(ks) - 1, 1))
    def y(v): return H - B - (H - T - B) * (v / ymax)
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" font-family="sans-serif" font-size="12">',
           f'<rect width="{W}" height="{H}" fill="white"/>',
           f'<text x="{W/2}" y="20" text-anchor="middle" font-size="14">{title}</text>',
           f'<line x1="{L}" y1="{H-B}" x2="{W-R}" y2="{H-B}" stroke="#444"/>',
           f'<line x1="{L}" y1="{T}" x2="{L}" y2="{H-B}" stroke="#444"/>',
           f'<text x="{(L+W-R)/2}" y="{H-12}" text-anchor="middle">K (attributes sharing the type)</text>',
           f'<text x="16" y="{(T+H-B)/2}" text-anchor="middle" transform="rotate(-90 16 {(T+H-B)/2})">{ylabel}</text>']
    for t in range(5):
        v = ymax * t / 4
        out.append(f'<line x1="{L-4}" y1="{y(v):.1f}" x2="{W-R}" y2="{y(v):.1f}" stroke="#ddd"/>')
        out.append(f'<text x="{L-8}" y="{y(v)+4:.1f}" text-anchor="end">{v:,.0f}</text>')
    for i, k in enumerate(ks):
        out.append(f'<text x="{x(i):.1f}" y="{H-B+16}" text-anchor="middle">{k}</text>')
    for j, (name, ys, color) in enumerate(series):
        pts = ' '.join(f'{x(i):.1f},{y(v):.1f}' for i, v in enumerate(ys) if v is not None)
        out.append(f'<polyline fill="none" stroke="{color}" stroke-width="2.5" points="{pts}"/>')
        for i, v in enumerate(ys):
            if v is not None: out.append(f'<circle cx="{x(i):.1f}" cy="{y(v):.1f}" r="3.5" fill="{color}"/>')
        out.append(f'<line x1="{W-R+12}" y1="{T+20+j*20}" x2="{W-R+32}" y2="{T+20+j*20}" stroke="{color}" stroke-width="2.5"/>')
        out.append(f'<text x="{W-R+38}" y="{T+24+j*20}">{name}</text>')
    out.append('</svg>')
    open(path, 'w').write('\n'.join(out))
MAIN, SPLIT = '#c2410c', '#2563eb'
for n in sorted({n for n, _, _ in runs}):
    ks = ks_for(n)
    for q in ['int-narrow', 'float-narrow', 'text-prefix', 'int-wide', 'backlink-any']:
        svg(os.path.join(svgdir, f'{q}-n{n}-blocks.svg'), f'{q}, {n:,} rows: blocks read cold', 'blocks read',
            [('main', [blocks(n, k, 'main', q) for k in ks], MAIN), ('split', [blocks(n, k, 'split', q) for k in ks], SPLIT)], ks)
        svg(os.path.join(svgdir, f'{q}-n{n}-instructions.svg'), f'{q}, {n:,} rows: instructions warm (M)', 'M instructions',
            [('main', [warm(n, k, 'main', q) for k in ks], MAIN), ('split', [warm(n, k, 'split', q) for k in ks], SPLIT)], ks)
def mermaid(title, labels, values, ylabel):
    top = max(values) * 1.15
    print('```mermaid\nxychart-beta\n  title "' + title + '"')
    print('  x-axis [' + ', '.join(f'"{l}"' for l in labels) + ']')
    print(f'  y-axis "{ylabel}" 0 --> {top:.0f}')
    print('  bar [' + ', '.join(f'{v:.2f}'.rstrip('0').rstrip('.') for v in values) + ']\n```\n')
for n in [int(a) for a in sys.argv[3].split(',')]:
    ks = ks_for(n)
    for q, what in [('int-narrow', 'narrow integer range'), ('text-prefix', 'text prefix')]:
        for measure, fn, unit in [('blocks read cold', blocks, 'blocks'), ('instructions warm, M', warm, 'M instructions')]:
            labels, values = [], []
            for v in ['main', 'split']:
                for k in ks:
                    labels.append(f'{v} K{k}'); values.append(fn(n, k, v, q))
            mermaid(f'{what}, {n:,} rows: {measure}', labels, values, unit)
            print('| variant | ' + ' | '.join(f'K={k}' for k in ks) + ' |')
            print('|---|' + '---|' * len(ks))
            for v in ['main', 'split']:
                print(f'| {v} | ' + ' | '.join((f'{fn(n,k,v,q):.2f}' if unit != 'blocks' else str(fn(n,k,v,q))) for k in ks) + ' |')
            print()
