import json,sys,statistics as s
R=[json.loads(l) for l in open(sys.argv[1])][1:]; P=[R[i:i+2] for i in range(0,len(R)-1,2)]; P=[{r['mode']:r for r in p} for p in P if len({r['mode'] for r in p})==2 and all(r['ms']>0 for r in p)]
f=lambda n,q:print(n,*['%d: %d'%(m,s.median(q(p[m]) for p in P)) for m in (0,1)],'| pairs: median %d, mean %d ± %d, sooner in %d of %d'%(s.median(d:=[q(p[0])-q(p[1]) for p in P]),s.mean(d),s.stdev(d)/len(d)**.5,sum(x>0 for x in d),len(d)))
f('drawn',lambda r:r['ms']); f('ready',lambda r:r['ready']); f('after',lambda r:r['after']); f('load',lambda r:r['load']+r['read']); f('drawn if reading back were free',lambda r:r['ms']-r['load']-r['read'])
