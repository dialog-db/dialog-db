import json,statistics as s,collections,sys
R=[json.loads(l) for l in open(sys.argv[1])]; g=collections.defaultdict(list)
for r in R: g[r['kind'],r['V']].append(r)
for k in('first','second','again','warm'):
    for v in('main','new'):
        x=g[k,v]
        if not x: continue
        ms=sorted(r['ms'] for r in x); f=lambda q:[r[q] for r in x if r[q] is not None]
        m=lambda q:s.median(f(q)) if f(q) else None
        print(f"{k:7}{v:5} n={len(x):2} ms {s.median(ms):6.0f} ({ms[0]}-{ms[-1]}) boot {m('boot')} bootEnd {m('bootEnd')} after {s.median([r['ms']-r['bootEnd'] for r in x if r['bootEnd']]) if f('bootEnd') else None} n {m('n')} trips {m('trips')} srvN {m('srvN')} srvTrips {m('srvTrips')} kb {m('kb')}")
