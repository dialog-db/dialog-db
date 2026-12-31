# covsum.py <cov json> <the wasm it was made of>: how much code an opening calls, and with names, whose
import sys,json,re,collections as C
from size import load
F=load(sys.argv[2]); R=json.load(open(sys.argv[1]))
S=lambda I:sum(F[i][0] for i in I)
al=lambda k:set.intersection(*[set(r[k]) for r in R])
a,d,l=al('ready'),al('drawn'),al('later'); print('all',len(F),round(sum(x for x,_ in F)/1e6,2),'MB')
for n,I in (('until ready',a),('after ready until drawn',d-a),('until drawn',d),('later',l-d)): print('%-26s %6d functions %6.2f MB, over 10 KB: %d with %.2f MB'%(n,len(I),S(I)/1e6,sum(F[i][0]>10000 for i in I),sum(F[i][0] for i in I if F[i][0]>10000)/1e6))
if all(n=='?' for _,n in F[:50]): sys.exit()
cl=lambda s:re.sub(r'\[[0-9a-f]{13,16}\]','',s)
def strip(s):
    # the source function: generic arguments of the path away
    o='';depth=0;i=0
    s=re.sub(r'\{closure#\d+\}','{closure}',s)
    while True:
        t=re.sub(r'::<(?:[^<>]|<[^<>]*>)*>','',s)
        if t==s: return s
        s=t
for title,I in (('until ready',a),('after ready until drawn',d-a),('until drawn',d)):
    cr=C.Counter(); g=C.defaultdict(list)
    for i in I:
        n=cl(F[i][1]); m=re.search(r'([a-z][a-z_0-9]+)::',n); cr[m.group(1) if m else 'other']+=F[i][0]; g[strip(n)].append(F[i][0])
    print('==',title); print('  crates (KB):',', '.join('%s %d'%(k,v/1000) for k,v in cr.most_common(18)))
    if title!='until drawn':
        print('  largest single:'); 
        for i in sorted(I,key=lambda i:-F[i][0])[:28]: print('   %4d KB  %s'%(F[i][0]/1000,cl(F[i][1])[:230]))
    print('  several copies called:')
    for k,v in sorted(((k,v) for k,v in g.items() if len(v)>1),key=lambda t:-(sum(t[1])-max(t[1])))[:22]: print('   %4d KB in %3d, largest %3d  %s'%(sum(v)/1000,len(v),max(v)/1000,k[:190]))
