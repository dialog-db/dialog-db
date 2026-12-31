# gaps.py <profile> <least ms>: where nothing runs, with what ran before and after
import json,sys,re
d=json.load(open(sys.argv[1])); p=d['profile']; N={n['id']:n for n in p['nodes']}; par={c:n['id'] for n in p['nodes'] for c in n.get('children',[])}
def st(n):
    o=[]
    while n is not None:
        f=re.sub(r'\[[0-9a-f]{13,16}\]','',N[n]['callFrame']['functionName'] or '');
        m=re.findall(r'((?:tonk|dialog)\w+(?:::[\w{}#]+)+)',f)
        o.append(m[-1] if m else f[:40]); n=par.get(n)
    o=[x for x in o if re.match('tonk|dialog',x)] or o[:3]
    return ' < '.join(o[:3]) 
t=0;ev=[]
for s,dt in zip(p['samples'],p['timeDeltas']):
    t+=dt/1000; ev.append((t-dt/1000,t,s,N[s]['callFrame']['functionName'] in('(idle)','(program)')))
g=[];cur=None;last=None
for a,b,s,i in ev:
    if i:
        if cur is None: cur=[a,b,last,None]
        cur[1]=b
    else:
        if cur: cur[3]=s; g.append(cur); cur=None
        last=s
if cur: g.append(cur)
tot=sum(x[1]-x[0] for x in g); print('gaps',len(g),'sum %.0f'%tot)
for a,b,l,n in g:
    if b-a>=float(sys.argv[2]): print('%5.0f..%5.0f %4.0f  before: %s\n                  after: %s'%(a,b,b-a,l and st(l)[:200],n and st(n)[:200]))
