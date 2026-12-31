import json,sys,re,collections as C,bisect
from budget import *
def samples(f,N):
    d,E,T,a,b,by,sw,mains,m=read(f)
    P=[e for e in E if e['name']=='Profile' and (e['pid'],e['tid'])==sw]; ids={e['id'] for e in P}; assert P
    t=P[0]['args']['data']['startTime']; nodes={}; out=[]
    for e in sorted((e for e in E if e['name']=='ProfileChunk' and e['pid']==sw[0] and e['id'] in ids),key=lambda e:e['ts']):
        q=e['args']['data']; c=q.get('cpuProfile',{})
        for n in c.get('nodes',[]): nodes[n['id']]=(n.get('parent'),n['callFrame'])
        for s,dt in zip(c.get('samples',[]),q.get('timeDeltas',[])): t+=dt; out.append((t,s))
    iv=lambda p:union([[e['ts'],e['ts']+e['dur']] for e in by[sw] if p(e['name'])])
    lazy=iv(lambda n:n=='wasm.CompileLazy'); gc=iv(lambda n:n.startswith('V8.GC'))
    memo={}
    def stack(i):
        if i in memo: return memo[i]
        p,cf=nodes[i]; n=cf['functionName']; k=re.match(r'wasm-function\[(\d+)\]',n)
        if k: n=N(int(k.group(1)))
        memo[i]=(stack(p) if p else ())+(n,); return memo[i]
    def at(I,t):
        j=bisect.bisect(I,[t,1e30])-1; return j>=0 and I[j][1]>=t
    res=[]
    for (t,s),(u,_) in zip(out,out[1:]):
        if t<a or t>b: continue
        what='compile' if at(lazy,t) else 'gc' if at(gc,t) else 'run'
        ph='start' if t<m['a'] else 'program' if t<m['i'] else 'activate' if t<m['o'] else 'page'
        res.append((ph,what,min(u-t,5000)/1000,stack(s)))
    return res
def namer(w):
    from size import load
    F=[re.sub(r'\[[0-9a-f]{13,16}\]','',n) for _,n in load(w)]; b=open(w,'rb').read(); i=8; imp=0
    def leb(i):
        r=s=0
        while True:
            x=b[i]; i+=1; r|=(x&127)<<s; s+=7
            if x<128: return r,i
    while i<len(b):
        k=b[i]; n,j=leb(i+1)
        if k==2:
            c,q=leb(j)
            for _ in range(c):
                for _ in range(2): l,q=leb(q); q+=l
                kind=b[q]; q+=1
                if kind==0: imp+=1; _,q=leb(q)
                elif kind==1: q+=1; fl,q=leb(q); _,q=leb(q); q=(leb(q)[1] if fl&1 else q)
                elif kind==2: fl,q=leb(q); _,q=leb(q); q=(leb(q)[1] if fl&1 else q)
                elif kind==3: q+=2
            break
        i=j+n
    return lambda k:F[k-imp] if 0<=k-imp<len(F) else 'import'
