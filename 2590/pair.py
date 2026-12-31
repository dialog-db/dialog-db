# lost jobs, with the clock of their siblings of the same tree
import re,os
from datetime import datetime as D
p=lambda s:D.fromisoformat(s[:19]); R={}
for l in open('jobs'):
    j,r,c,_,n,s,e=l.split(); n=n[6:-1]; f=j+'.log'
    t=open(f,errors='replace').read() if os.path.exists(f) else ''
    m=re.search(r'^(\S+)\s+Starting \d+ tests',t,re.M)
    lost=c=='failure' and len(t)<2000
    R.setdefault(r,[]).append((n,'LOST' if lost else c,round((p(e)-p(s)).seconds/60),round((p(m[1])-p(s)).total_seconds()/60) if m else None))
for r,x in R.items():
    if any(y[1]=='LOST' for y in x): print(r,x)
# speed of the machine by the minute the archive starts compiling to its Finished
