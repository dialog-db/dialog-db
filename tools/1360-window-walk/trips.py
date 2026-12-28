import json,sys,collections
K=sys.argv[1].rstrip('/')+'/'
def load(fs):
    r={}
    for f in fs:
        try:
            for l in open(K+f):
                try: d=json.loads(l)
                except: continue
                r[d['case'],d['turn']]=d
        except FileNotFoundError: pass
    return r
h=load(['head.jsonl']); b=load(['base.jsonl'])
ks=[k for k in h if k in b]; print(len(ks),'polls; rows differ',sum(h[k]['rows']!=b[k]['rows'] for k in ks))
tab=collections.defaultdict(lambda:[0,0,0,0,0,0]); hist=collections.Counter(); per=collections.defaultdict(lambda:[0,0])
for k in ks:
    x,y=b[k],h[k]
    if k[1]==0: continue
    t=tab[x['walk'],x['edits'],k[0].split('/')[1]]
    t[0]+=1;t[1]+=x['trips'];t[2]+=y['trips'];t[3]+=x['blocks'];t[4]+=y['blocks'];t[5]+=y['trips']>x['trips']
    hist[y['trips']-x['trips']]+=1; per[k[0]][0]+=x['trips'];per[k[0]][1]+=y['trips']
for k in sorted(tab): print(k,tab[k])
print('per poll diff',sorted(hist.items())); w=sorted(per.items(),key=lambda i:i[1][0]-i[1][1])[:8]; print('worst cases over all polls',w)
for k in ks:
    if h[k]['trips']-b[k]['trips']>=3 and k[1]>0: print(k,b[k]['trips'],h[k]['trips'],b[k]['blocks'],h[k]['blocks'],b[k]['walk'])
