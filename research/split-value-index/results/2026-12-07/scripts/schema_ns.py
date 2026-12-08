import json, sys, collections
attrs = {}
for line in open(sys.argv[1]):
    d = json.loads(line)
    if d.get('kind') != 'concepts': continue
    for c in d['concepts'].values():
        for f in c.get('with', {}).values():
            if isinstance(f, dict) and 'the' in f:
                attrs.setdefault(f['the'], set()).add(f.get('as', '?').split(':')[0])
band = lambda t: 'number' if t in ('natural','integer','float') else t
num = collections.Counter(); txt = collections.Counter(); kinds = collections.Counter()
for a, ts in attrs.items():
    for t in ts:
        kinds[t]+=1
        ns = a.split('/')[0]
        if band(t)=='number': num[ns]+=1
        if t=='text': txt[ns]+=1
print('declared kinds:', dict(kinds))
print('number attrs by namespace (top):', num.most_common(8))
print('text attrs by namespace (top):', txt.most_common(8))
multi = [a for a,ts in attrs.items() if len({band(t) for t in ts})>1]
print('attributes declared with >1 band:', len(multi))
