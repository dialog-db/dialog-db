"""Side by side shape.* and path.* counters of overlap-shape runs.
Usage: shapeview.py DIR n k tag [prefix ...]"""
import json, sys
d, n, k, tag = sys.argv[1:5]
prefixes = sys.argv[5:] or ['shape.', 'path.']
a = json.load(open(f'{d}/overlap-shape-n{n}-k{k}-main-{tag}-r0.json'))['counters']
b = json.load(open(f'{d}/overlap-shape-n{n}-k{k}-split-{tag}-r0.json'))['counters']
for key in sorted(set(a) | set(b)):
    if any(key.startswith(p) for p in prefixes):
        x, y = a.get(key, 0), b.get(key, 0)
        print(f'{key:45} {x:>12,} {y:>12,}')
