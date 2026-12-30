# The two heads answer alike: random programs, every read compared.
import sys,os
sys.argv=['x','a','on','0']
S=os.environ['TOOLS']
src=open(os.path.join(os.path.dirname(os.path.abspath(__file__)),'three.py')).read().split("b,off,n=")[0]; exec(src)
import random
from concurrent.futures import ThreadPoolExecutor
V=['ta','tb','u3','u5','f3.0','i3','ee:1','ee:2','tz']
def prog(seed):
    r=random.Random(seed+9000); s=['vault','new a','new b']
    for _ in range(14):
        w=r.choice('ab'); k=r.random(); vals=r.sample(V,r.choice([1,1,2,3]))
        if k<.45: s.append(f'put {w} '+' '.join('p/x e:1 '+v for v in vals))
        elif k<.6: s.append(f'form {w} p/x e:1 '+' '.join(v for v in vals if v[0] in 'teu') if any(v[0] in 'teu' for v in vals) else f'push {w}')
        elif k<.7: s.append(f'add {w} p/x e:1 {vals[0]}')
        elif k<.85: s+=[f'pull {w}',f'push {w}']
        s+=[f'any {w} p/x',f'head {w}']
    return s
def norm(o):
    out=[];last={}
    for l in o.splitlines():
        if l.startswith('head'):
            k=l.split(':')[0]; out.append(k+(' same' if last.get(k)==l else ' NEW')); last[k]=l
        elif l.startswith('any') or 'ERROR' in l: out.append(l[:400])
    return out
ONE=os.environ.get('ONE')
A=os.environ.get('A','dev-again-3')
def one(seed):
    s=prog(seed)
    if ONE: s=[x.replace(' b ',' a ') if not x.endswith(' b') else x[:-1]+'a' for x in s if x!='new b' and not x.startswith(('pull','push'))]
    return seed,s,norm(run(A,s,False)),norm(run('dev-again',s,False)),norm(run('dev-again-1',s,True))
d=i=e=0
with ThreadPoolExecutor(4) as p:
    for seed,s,x,y,z in p.map(one,range(500)):
        i+=y!=z; e+=any('ERROR' in l for l in y)
        if x!=y:
            d+=1
            if d<3: print(seed,str([(a,b) for a,b in zip(x,y) if a!=b][:1])[:500])
print(A,'one device' if ONE else 'two devices','500 programs,',d,'answer otherwise than 2563c1ba;',i,'otherwise than integration;',e,'with an error')
