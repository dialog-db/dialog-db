"""Compare catalog sweeps: runs/catalog/<variant>-r<i>/<scenario>.json.
Counters are compared exactly (they repeat run to run); retired
instructions by median over runs with the spread. Prints markdown.
Usage: catalog.py DIR"""
import json, glob, os, sys, statistics, collections

root = sys.argv[1]
reports = collections.defaultdict(lambda: collections.defaultdict(list))
for path in glob.glob(os.path.join(root, '*-r*', '*.json')):
    variant = os.path.basename(os.path.dirname(path)).rsplit('-r', 1)[0]
    d = json.load(open(path))
    if 'scenario' not in d:
        continue
    reports[d['scenario']][variant].append(d)

BLOCKS = ['archive.get', 'archive.get.bytes', 'archive.put', 'archive.put.bytes']


def med(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return None, None
    m = statistics.median(xs)
    return m, ((max(xs) - min(xs)) / m * 100 if m else 0.0)


def counters_of(ds):
    seen = {json.dumps({k: v for k, v in d['counters'].items() if k != 'retired.instructions'}, sort_keys=True) for d in ds}
    return seen


print('| scenario | runs main/split | blocks read main → split | KB read main → split | blocks written main → split | KB written main → split | retired instr main (M) | retired instr split (M) | Δ instr | counters repeat |')
print('|---|---|---|---|---|---|---|---|---|---|')
moved = []
for scenario in sorted(reports):
    main = reports[scenario].get('main', [])
    split = reports[scenario].get('split', [])
    if not main or not split:
        continue
    a, b = main[0]['counters'], split[0]['counters']
    cells = []
    for key in BLOCKS:
        x, y = a.get(key, 0), b.get(key, 0)
        if key.endswith('bytes'):
            x, y = x // 1024, y // 1024
        cells.append(f'{x:,}' if x == y else f'**{x:,} → {y:,}**')
        if a.get(key, 0) != b.get(key, 0):
            moved.append((scenario, key, a.get(key, 0), b.get(key, 0)))
    im, isp = med([d['counters'].get('retired.instructions') for d in main])
    sm, ssp = med([d['counters'].get('retired.instructions') for d in split])
    delta = f'{(sm - im) / im * 100:+.1f}%' if im and sm else 'n/a'
    repeat = 'yes' if len(counters_of(main)) == 1 and len(counters_of(split)) == 1 else 'NO'
    ins = lambda m, s: f'{m / 1e6:,.1f} ±{s:.1f}%' if m else 'n/a'
    print(f'| {scenario} | {len(main)}/{len(split)} | ' + ' | '.join(
        f'{c}' for c in [cells[0], cells[1], cells[2], cells[3]]) + f' | {ins(im, isp)} | {ins(sm, ssp)} | {delta} | {repeat} |')

print('\nCounters that differ between main and split (first run of each):\n')
for scenario, key, x, y in moved:
    print(f'- {scenario} `{key}`: {x:,} → {y:,} ({(y - x) / x * 100 if x else float("inf"):+.2f}%)')

old = {s: v['old'][0] for s, v in reports.items() if v.get('old')}
if old:
    print('\nmain (the setting unset) against the build without the variant (`old`), counters other than retired instructions:\n')
    same, differ = 0, []
    for scenario, d in sorted(old.items()):
        m = reports[scenario].get('main')
        if not m:
            continue
        x = {k: v for k, v in m[0]['counters'].items() if k != 'retired.instructions'}
        y = d['counters']
        if x == y:
            same += 1
        else:
            keys = sorted(k for k in set(x) | set(y) if x.get(k) != y.get(k))
            differ.append((scenario, [(k, y.get(k), x.get(k)) for k in keys]))
    print(f'- {same} scenarios identical')
    for scenario, keys in differ:
        print(f'- {scenario}: ' + ', '.join(f'`{k}` {a} → {b}' for k, a, b in keys))
