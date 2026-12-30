#!/usr/bin/env python3
"""compare.py BEFORE AFTER: what zz_cold_stack_tests.rs printed on two commits.

Counts the reads that take more round trips after, and prints each. A read
whose rows differ is printed too. `first` is a replica's first read, `second`
one on the same replica, `both` the two together."""
import re, sys

def read(path):
    found = {}
    for line in open(path):
        at = re.match(r"ZZ seed (\d+) (q\d+)\.(\d) ahead (\w+).*?\| \((.*?)\) \| (.*)", line)
        if at:
            found[at[1], at[2], at[4], at[3]] = (tuple(map(int, at[5].split(", "))), at[6])
    return found

before, after = read(sys.argv[1]), read(sys.argv[2])
both = sorted(set(before) & set(after))
print(f"{len(before)} reads before, {len(after)} after, {len(both)} compared")
asks = [key for key in both if before[key][1] != after[key][1]]
assert not asks, f"not the same programs: {asks[:3]}"
for nth, name in (("0", "first"), ("1", "second")):
    some = [(before[key][0], after[key][0]) for key in both if key[3] == nth]
    if not some:
        continue
    print(f"{name}: {len(some)} reads, {sum(a[1] > b[1] for b, a in some)} longer (worst {max(a[1] - b[1] for b, a in some):+d}), "
          f"{sum(a[1] < b[1] for b, a in some)} shorter; round trips {sum(b[1] for b, _ in some)} -> {sum(a[1] for _, a in some)}, "
          f"requests {sum(b[2] for b, _ in some)} -> {sum(a[2] for _, a in some)}, rows differ in {sum(a[0] != b[0] for b, a in some)}")
pairs = [key for key in both if key[3] == "0" and key[:3] + ("1",) in before and key[:3] + ("1",) in after]
trips = lambda side, key: side[key][0][1] + side[key[:3] + ("1",)][0][1]
print(f"both: {sum(trips(after, key) > trips(before, key) for key in pairs)} longer, {sum(trips(after, key) < trips(before, key) for key in pairs)} shorter")
for key in both:
    b, a = before[key][0], after[key][0]
    if a[1] > b[1] or a[0] != b[0]:
        print("LONGER" if a[0] == b[0] else "ROWS", "seed", *key[:2], "read", key[3], "ahead", key[2], b, "->", a, before[key][1])
