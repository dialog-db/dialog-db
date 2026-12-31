import json,sys,collections as C,statistics as s
R=[json.loads(l) for l in open(sys.argv[1])][1:]; g=C.defaultdict(list); [g[r['mode']].append(r) for r in R if r['ms']>0]
print('failed',sum(r['ms']<=0 for r in R))
for m in sorted(g):
    x=g[m]; md=lambda k:s.median(r[k] for r in x); print(m,len(x),'ms %d (%d-%d) ready %d after %d load %d read %d counts %s loaded %s'%(md('ms'),min(r['ms'] for r in x),max(r['ms'] for r in x),md('ready'),md('after'),md('load'),md('read'),x[-1]['counts'],x[-1].get('loaded')))
b=C.defaultdict(dict)
for i,r in enumerate(R): b[i//4][r['mode']]=r
for m in (1,2,3):
    d=sorted(v[0]['ms']-v[m]['ms'] for v in b.values() if len(v)==4); print('mode',m,'sooner by median',s.median(d),'in',sum(q>0 for q in d),'of',len(d),d)
