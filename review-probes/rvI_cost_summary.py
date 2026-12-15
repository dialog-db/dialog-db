import re, collections, statistics, sys

d = collections.defaultdict(list)
eff = {}


def us(t):
    m = re.match(r'([\d.]+)(µs|ms|s)', t)
    v = float(m.group(1))
    return v * {'µs': 1, 'ms': 1000, 's': 1e6}[m.group(2)]


for line in open(sys.argv[1]):
    m = re.match(
        r'(\w+) round (\d) (.*): n=\d+ min=(\S+) p10=(\S+) median=(\S+) p90=(\S+) max=\S+; effects per op ([\d.]+)',
        line,
    )
    if not m:
        continue
    v, r, what, mn, p10, med, p90, e = m.groups()
    d[(what, v)].append((us(mn), us(med), us(p90)))
    eff.setdefault((what, v), set()).add(e)
for what in sorted({k[0] for k in d}):
    for v in ['b5be', 'head']:
        x = d[(what, v)]
        print(
            f"{what:66s} {v:5s} batches={len(x)} min={min(a for a, _, _ in x):8.1f}us "
            f"median-of-medians={statistics.median(b for _, b, _ in x):8.1f}us "
            f"medians {min(b for _, b, _ in x):.1f}..{max(b for _, b, _ in x):.1f}us "
            f"worst p90 {max(c for _, _, c in x):.1f}us effects/op {sorted(eff[(what, v)])}"
        )
