import collections
K=__import__('os').environ['S']+'/keep-1315b/'
def L(t):
    d={}
    for l in open(K+t+'-steps.txt'):
        if l.startswith('T '):
            p=l.strip().split(' | '); d[p[0][2:]]=([(s.split(':')[0],*map(int,s.split(':')[1].split('/'))) for s in p[1].split()],p[2])
    return d
b,h=L('rb'),L('rh'); print(len(b),len(h),'answers differ',sum(b[k][1]!=h[k][1] for k in b if k in h))
T=lambda x:sum(s[1] for s in x[0])
more=[k for k in b if k in h and T(h[k])>T(b[k])]; less=[k for k in b if k in h and T(h[k])<T(b[k])]
print('sessions fewer',len(less),'more',len(more),'total trips',sum(T(b[k]) for k in b),sum(T(h[k]) for k in h))
c=collections.Counter(); n=collections.Counter(); st=collections.defaultdict(lambda:[0,0,0,0])
for k in b:
    plan=k[k.index('['):]; u=k.split()
    n[(u[1],u[4],plan)]+=1; c[(u[1],u[4],plan)]+=T(h[k])>T(b[k])
    for i,(x,y) in enumerate(zip(b[k][0],h[k][0])):
        a=st[(u[4],plan,i,x[0])]; a[0]+=x[1]; a[1]+=y[1]; a[2]+=y[1]>x[1]; a[3]+=y[1]<x[1]
for k,v in sorted(c.items()):
    if v: print(k,v,'of',n[k])
print('per step: base trips, head trips, more, fewer')
for k,v in st.items():
    if k[0]=='ahead': print('  ',k,v)
for k in sorted(more,key=lambda k:T(b[k])-T(h[k]))[:20]: print(k,'\n     ',T(b[k]),[f'{s[0]}:{s[1]}/{s[2]}' for s in b[k][0]],'->',T(h[k]),[f'{s[0]}:{s[1]}/{s[2]}' for s in h[k][0]])
