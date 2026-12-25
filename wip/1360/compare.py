"""compare.py BASE HERE: two directories that trips.sh wrote, a line for each
movement and query: trips in all, the longest poll, the polls that are longer
and by how much, and how far the running total is above the base at most."""
import collections, glob, os, re, sys
def load(path):
    found = collections.defaultdict(dict)
    for line in open(path):
        m = re.match(r'T (\w+ \w+) round (\d+) trips/blocks (\d+)/(\d+)', line)
        if m: found[m[1]][int(m[2])] = int(m[3])
    return found
for path in sorted(glob.glob(sys.argv[1] + '/*.txt')):
    name = os.path.basename(path); base, here = load(path), load(os.path.join(sys.argv[2], name))
    for query in sorted(base):
        a = [base[query][at] for at in sorted(base[query])]
        b = [here[query].get(at) for at in sorted(base[query])]
        if None in b: print(name, query, 'not the same polls'); continue
        longer = [y - x for x, y in zip(a, b) if y > x]; above = run = 0
        for x, y in zip(a, b): run += y - x; above = max(above, run)
        print(f'{name[:-4]:14} {query:12} {sum(a)} -> {sum(b)}  longest {max(a)} -> {max(b)}  '
              f'longer {len(longer)} of {len(a)}, by at most {max(longer, default=0)}  above by at most {above}')
