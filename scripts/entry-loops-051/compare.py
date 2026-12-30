"""Compare what programs stored by 0.5.1 answer on two versions of 0.6.

    python3 compare.py BEFORE.log AFTER.log

Each file is the output of `zz_random_stored`, or a rows-*.txt.gz of this
directory. Prints every row that 0.5.1 and BEFORE give and AFTER does not, then
the rows AFTER gives that BEFORE does not.
"""
import ast, gzip, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))


def load(name):
    read = gzip.open if name.endswith(".gz") else open
    rows = {}
    with read(name, "rt") as lines:
        for line in lines:
            if "ZZR\t" in line:
                part = line[line.index("ZZR\t"):].rstrip("\n").split("\t")
                rows[int(part[1])] = (part[2], set(ast.literal_eval(part[3])))
    return rows


old = load(os.path.join(HERE, "rows-0.5.1.txt.gz"))
before, after = load(sys.argv[1]), load(sys.argv[2])
seeds = sorted(old.keys() & before.keys() & after.keys())
whole = [seed for seed in seeds if set(old[seed][0]) == {"."}]
print(f"{len(seeds)} programs in all three, {len(whole)} that 0.5.1 took whole")
for title, chosen in (("whole", whole), ("in part", sorted(set(seeds) - set(whole)))):
    lost = {s: (old[s][1] & before[s][1]) - after[s][1] for s in chosen}
    more = {s: after[s][1] - before[s][1] for s in chosen}
    back = {s: more[s] & old[s][1] for s in chosen}
    print(f"\nTaken {title}: {sum(map(bool, lost.values()))} lose a row that 0.5.1 and BEFORE give,"
          f" {sum(map(bool, back.values()))} get one of 0.5.1's back,"
          f" {sum(map(bool, more.values()))} have a row BEFORE has not")
    for seed in chosen:
        if lost[seed]:
            print("  lost", seed, sorted(lost[seed]))
        if more[seed]:
            print("  more", seed, sorted(more[seed]), "0.5.1's:", sorted(back[seed]))
