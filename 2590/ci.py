import re,sys,os,statistics as st
from datetime import datetime as D
p=lambda s:D.fromisoformat(s[:19])
rows=[]
for l in open('jobs'):
    j,r,c,_,n,s,e=l.split()
    n=n.strip('()')[5:]
    f=j+'.log'; t=open(f,errors='replace').read() if os.path.exists(f) else ''
    if len(t)<2000:
        if c=='failure': rows.append((n,'LOST?',(p(e)-p(s)).seconds/60,None,None,None,None,s,j))
        continue
    m=re.search(r'^(\S+)\s+Starting \d+ tests',t,re.M); a=(p(m[1])-p(s)).total_seconds()/60 if m else None
    m2=re.search(r'^(\S+)\s+Summary \[',t,re.M); b=(p(m2[1])-p(s)).total_seconds()/60 if m2 else None
    h=re.search(r'Highest use: (\d+) MB of swap, (\d+)',t)
    kind=('cow' if 'cow-root' in t else 'root')+('+zram' if 'zram0' in t else '')
    img=re.search(r'Version: (20\S+)',t)
    rows.append((n,c,(p(e)-p(s)).seconds/60,a,b,(int(h[1]),int(h[2])) if h else None,kind+' '+(img[1] if img else '?'),s,j))
for n in ['native:debug','native:release','web:debug','web:release']:
    x=[r for r in rows if r[0]==n]
    print('##',n)
    lost=sorted(round(r[2]) for r in x if r[1]=='LOST?'); print(' lost after',lost)
    ok=[r for r in x if r[3]]
    q=lambda k:[round(v) for v in sorted(r[k] for r in ok if r[k])]
    print(' tests start',q(3)); print(' tests end',q(4))
    print(' tests take',sorted(round(r[4]-r[3]) for r in ok if r[4]))
    print(' swap',sorted(r[5][0] for r in ok if r[5]))
    k={}
    for r in x: k[(r[6],r[1])]=k.get((r[6],r[1]),0)+1
    print(' kinds',k)
