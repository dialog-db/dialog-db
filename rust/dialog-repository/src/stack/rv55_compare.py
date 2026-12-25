"""Compare two outputs of rv55_chain, sync by sync: before, then after."""
import collections, re, sys


def read(path):
    out = {}
    for line in open(path, errors="replace"):
        m = re.match(r"CHAIN size=(\d+) writes=(\d+) layers=(\d+) kind=(\d+) seed=(\d+) sync=(\d+) trips=(\d+) blocks=(\d+) bytes=(\d+)", line)
        if m:
            v = list(map(int, m.groups()))
            out[tuple(v[:6])] = v[6:]
    return out


before, after = read(sys.argv[1]), read(sys.argv[2])
assert before.keys() == after.keys(), (len(before), len(after))
groups = collections.defaultdict(list)
for key in before:
    groups[(key[0], key[2], key[1])].append((key, before[key], after[key]))
for (size, layers, writes), rows in sorted(groups.items()):
    more = collections.Counter(b[0] - a[0] for _, a, b in rows if b[0] > a[0])
    trips = [sum(r[i][0] for r in rows) for i in (1, 2)]
    blocks = [sum(r[i][1] for r in rows) for i in (1, 2)]
    print(f"notes {size} layers {layers} writes {writes}: {len(rows)} syncs, trips {trips}, blocks {blocks}, syncs by trips more {dict(more)}")
    for key, a, b in rows:
        if b[0] > a[0] + 1:
            print("   size, writes, layers, kind, seed, sync", key, "trips, blocks, bytes", a, b)
