import re,sys,collections
def rd(f):
    o=collections.defaultdict(dict); n=''
    for l in open(f,errors='replace'):
        if l.startswith('## '): n=l.strip()
        m=re.match(r'A (\d+) r(\d+) read (\d+) (\S+) ?(.*)',l)
        if m: i=int(m[2]); o[n,m[1],i//100][i%100]=(int(m[3]),m[4],re.sub(r':q/r\d+','',m[5]))
        elif l.startswith(('REF','FAIL')): print(f,l[:200])
    return o
N=open(sys.argv[3]).read().split('\n'); a,b=rd(sys.argv[1]),rd(sys.argv[2])
for k in a:
    if not b.get(k): continue
    x,y=[sorted({v[0] for v in d[k].values()}) for d in(a,b)]; rows={v[2] for d in(a,b) for v in d[k].values()}
    print(*k[:2],N[k[2]],'| new',x[:6],'| old',y[:8],'| answers',len(rows),'of',next(iter(rows)).count(' ; ')+1, '' if x[-1]<=y[-1] else ' <-- worst is worse', '' if x[0]<=y[0] else ' <-- best is worse')
