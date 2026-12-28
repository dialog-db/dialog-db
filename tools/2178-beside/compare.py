import json,collections,glob
import sys; K=sys.argv[1].rstrip('/')+'/'
def l(g):
    r={}
    for f in glob.glob(K+g):
        for x in open(f):
            try: d=json.loads(x)
            except: continue
            if 'refused' not in d: r[d['case']]=d
    return r
h,b=l('head*.jsonl'),l('base*.jsonl'); ks=[k for k in h if k in b]
print(len(ks),'reads; rows differ',sum(h[k]['rows']!=b[k]['rows'] for k in ks),'errors differ',sum(h[k]['error']!=b[k]['error'] for k in ks),'empty',sum(not h[k]['rows'] for k in ks))
t=collections.Counter(len(h[k]['rounds'])-len(b[k]['rounds']) for k in ks); print('trips',sorted(t.items()))
bl=collections.Counter(max(-9,min(9,h[k]['blocks']-b[k]['blocks'])) for k in ks); print('blocks',sorted(bl.items()))
g=collections.defaultdict(lambda:[0]*5)
for k in ks:
    p=k.split('/',2)[2]; a=g[p,h[k]['layered']]; a[0]+=1;a[1]+=len(b[k]['rounds']);a[2]+=len(h[k]['rounds']);a[3]+=b[k]['blocks'];a[4]+=h[k]['blocks']
for k in sorted(g,key=str): print(k,g[k])
w=sorted(ks,key=lambda k:len(b[k]['rounds'])-len(h[k]['rounds']))
for k in w[:12]:
    if len(h[k]['rounds'])>len(b[k]['rounds']): print('T',k,h[k]['layered'],b[k]['rounds'],h[k]['rounds'],len(h[k]['rows']))
w=sorted(ks,key=lambda k:b[k]['blocks']-h[k]['blocks'])
for k in w[:8]: print('B',k,h[k]['layered'],b[k]['blocks'],h[k]['blocks'],b[k]['rounds'],h[k]['rounds'],len(h[k]['rows']))
