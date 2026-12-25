"""joins.py FIRST COUNT LABEL...: joins of two relations over random stores, against the join of their two reads.

Reads 5 to 10 of `queries` each read one relation alone; 0 to 4 are the joins. The expected
rows are the two reads joined here, so a fault of a single read is not seen."""
import collections
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
JOINS = {0: (5, 6), 1: (5, 7), 2: (5, 8), 3: (9, 8), 4: (10, 6)}


def read(label, seed):
    """The store's title, and the rows each read answers on a fresh replica."""
    env = dict(os.environ, Q=HERE + "/queries", SHOW="999999")
    done = subprocess.run([f"{HERE}/zz-{label}", str(seed), "1", "11"], capture_output=True, text=True, env=env, timeout=1800)
    rows, at, into = {}, None, None
    for line in done.stdout.split("\n"):
        if re.match(r"^q\d+ ", line):
            at = int(line.split()[0][1:])
        elif "cold demand" in line:
            into = rows.setdefault(at, [])
        elif line.startswith("   ") and not line.startswith("      "):
            into = None
        elif into is not None:
            into.append(dict(re.findall(r'"(\w+)": \w+\("?([^")]*)"?\)', line)))
    return done.stdout.split("\n")[0][3:70], rows


def as_set(rows):
    return {tuple(sorted(row.items())) for row in rows}


def main():
    first, count, labels = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3:]
    total = {label: collections.Counter() for label in labels}
    for seed in range(first, first + count):
        for label in labels:
            title, rows = read(label, seed)
            tally = total[label]
            if len(rows) < 11:
                tally["not read"] += 1
                print(f"{label} seed {seed}: only {len(rows)} of 11 reads answered")
                continue
            loses = False
            for join, (left, right) in JOINS.items():
                want = as_set({**a, **b} for a in rows[left] for b in rows[right] if a["x"] == b["x"])
                got = as_set(rows[join])
                missing, extra, twice = len(want - got), len(got - want), len(rows[join]) - len(got)
                tally.update({"rows wanted": len(want), "missing": missing, "extra": extra, "twice": twice})
                loses |= missing > 0
                if missing or extra or twice:
                    print(f"{label} {title} | join {join}: {len(want)} wanted, {missing} missing, {extra} extra, {twice} twice")
            tally.update({"stores": 1, "stores that lose": int(loses)})
    for label in labels:
        print(label, dict(total[label]))


main()
