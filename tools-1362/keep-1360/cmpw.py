import re,sys,collections
def load(f):
    d={};w=set()
    for l in open(f):
        if l.startswith('S '):
            a,_,txt=l.partition(' | '); p=a.split(); k=tuple(p[1:5]); m=dict(re.match(r'([a-z]+)(\d+)$',x).groups() for x in p[5:]); m['t']=txt.strip(); d[k]={a:(int(b) if a!='t' else b) for a,b in m.items()}
        elif l.startswith('WRONG'): w.add(tuple(l.split()[1:5]))
    return d,w
h,hw=load(sys.argv[1]); b,bw=load(sys.argv[2])
c=collections.Counter
print('steps',len(h),len(b),'wrong head',len(hw),'base',len(bw),'head only',len(hw-bw))
print('head wrong by shape/layer',sorted(c((k[0],k[1]) for k in hw).items()))
print('base wrong by shape/layer',sorted(c((k[0],k[1]) for k in bw).items()))
for k in sorted(hw-bw)[:10]: print('HEADONLY',k,h.get(k))
both=[k for k in h if k in b and 'read' in h[k]]
print('text differs',sum(h[k]['t']!=b[k]['t'] for k in both))
ok=[k for k in both if k not in hw and k not in bw]
print('fresh order differs',sum(h[k]['ford']!=b[k]['ford'] for k in ok))
rec=[k for k in ok if h[k]['full'] and not b[k]['full']]; print('head recomputed where base kept',len(rec),'order=fresh',sum(h[k]['same'] for k in rec))
print('reads kept head',sum(h[k]['read'] for k in ok),'base',sum(b[k]['read'] for k in ok))
agg=collections.defaultdict(lambda:[0,0,0,0,0])
for k in ok:
    a=agg[k[0]]; a[0]+=h[k]['read']; a[1]+=b[k]['read']; d=h[k]['read']-b[k]['read']; a[2]+=d>0; a[3]=max(a[3],d); a[4]+=1
for n,a in sorted(agg.items(),key=lambda x:-x[1][3]): print(f'{n:13} head {a[0]:7} base {a[1]:7} worse {a[2]:4}/{a[4]} max +{a[3]}')
for k in sorted(ok,key=lambda k:b[k]['read']-h[k]['read'])[:15]: print('WORSE',k,'head',h[k]['read'],'full',h[k]['full'],'base',b[k]['read'],'full',b[k]['full'],h[k]['t'][:140])
# edits must keep the base's order: same order when neither side ever recomputed since last same
prev={}
diff=c()
for k in ok:
    if not h[k]['full'] and not b[k]['full'] and h[k]['ord']!=b[k]['ord']: diff[k[0]]+=1
print('order differs on steps neither recomputed (history may differ)',sum(diff.values()))
