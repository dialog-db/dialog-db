import os
def load(f):
    d={}
    if os.path.exists(f):
        for l in open(f,errors='replace'):
            if l.startswith('%%\t'):
                _,a,m,p,t,r,k=l.rstrip().split('\t'); d[(m,p)]=(t,r,k)
    return d
def s(x):
    if not x: return '–'
    t=sorted({int(i) for i in x[0].split(',')}); return str(t[0]) if len(t)==1 else f"{t[0]} to {t[-1]}"
src={'plain':('m-05-min','m-06-min','m-13-min'),'rules':('m-05-min','m-06-min','m-13-min'),'layer1':('l-05-min','l-06-min','m-13-min'),'layer3':('l-05-min','l-06-min','m-13-min')}
import sys
for m in('ahead','demand'):
    print('##',m)
    D={a:[load(f'{p}-{a}.txt') for p in ps] for a,ps in src.items()}
    seen=[]
    for d in D.values():
        for x in d:
            for (mm,p) in x:
                if p not in seen: seen.append(p)
    for p in sorted(seen):
        print('|',p,'|',' | '.join(' → '.join(s(x.get((m,p))) for x in D[a]) for a in D),'|')
