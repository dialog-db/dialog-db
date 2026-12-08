import json, sys, collections
path = sys.argv[1]
attrs = {}
for line in open(path):
    d = json.loads(line)
    if d.get('kind') != 'concepts': continue
    for cname, c in d['concepts'].items():
        for fname, f in c.get('with', {}).items():
            if isinstance(f, dict) and 'the' in f:
                attrs.setdefault(f['the'], set()).add(f.get('as', '?'))
band = lambda t: 'number' if t.split(':')[0] in ('natural','integer','float') else t.split(':')[0]
by = collections.Counter()
names = collections.defaultdict(list)
for a, ts in attrs.items():
    for t in ts:
        by[band(t)] += 1; names[band(t)].append(a)
print('distinct attributes', len(attrs))
for t, n in by.most_common(): print(f'{t:10} {n}')
# time-like attributes
for t in ('number','text'):
    tl = [a for a in names[t] if any(k in a for k in ('time','-at','date','created','updated','order','position'))]
    print(t, 'time/order-like:', len(tl))
    print('  ', sorted(tl)[:60])
