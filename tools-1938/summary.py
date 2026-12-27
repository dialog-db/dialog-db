import json,glob,sys,collections
O,M,N=['m1','m2','m3'],['m16'],['m17','m18','m19']
n=bad=cut=0;v=collections.Counter();T=collections.Counter();c=collections.Counter();L=[]
for f in glob.glob(sys.argv[1]+"/*.jsonl"):
  for l in open(f):
    try: x=json.loads(l)
    except ValueError: cut+=1; continue
    if 'by' not in x: continue
    m=x['by'];n+=1
    bad+=len({json.dumps(m[k]['told']) for k in m})>1
    t=lambda K:sorted(m[k]['trips'] for k in K if k in m)
    a,b=t(O),t(N)
    for K,na in((O,'old'),(M,'order'),(N,'hints')):
      if t(K):
        T[na,'trips']+=sum(t(K))/len(t(K));T[na,'blocks']+=sum(m[k]['blocks'] for k in K if k in m)/len(t(K))
        v[na]+=len(set(t(K)))>1
    c['by median',b[len(b)//2]-a[len(a)//2]]+=1
    c['always longer']+=b[0]>a[-1]; c['always shorter']+=b[-1]<a[0]
    if b[len(b)//2]>a[len(a)//2]: L.append((x['body'],f.rsplit('_')[1][0],x['naming'],a,t(M),b))
print(n,'bad',bad,'cut',cut,{k:round(z) for k,z in T.items()},'vary',dict(v));print(dict(c));print(*sorted(L),sep='\n')
