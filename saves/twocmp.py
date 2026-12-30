import re,sys,collections
def r(files):
    d={};
    for f in files:
        for l in open(f):
            m=re.match(r'ZZ seed (\d+) (t\d)\.(\d+) (\S+) ahead (\S+) rules (\d+) \| \((\d+), (\d+), (\d+), (\d+)\) \| (.*)',l)
            if m: g=m.groups(); d[(int(g[0]),g[1],int(g[2]),g[3])]=(int(g[5]),)+tuple(map(int,g[6:10]))+(g[10],)
    return d
import glob
A,B=r(glob.glob(sys.argv[1])),r(glob.glob(sys.argv[2])); show=int(sys.argv[3]) if len(sys.argv)>3 else 0
print(len(A),len(B),'only in one',len(set(A)^set(B)))
t=collections.defaultdict(lambda:[0,0,0,0,0,0,0,0,0]); far=collections.Counter(); differ=collections.Counter()
for k in sorted(set(A)&set(B)):
    a,b=A[k],B[k]; x=t[(k[3],a[0])]
    x[0]+=1; dd=b[2]-a[2]; x[1]+=dd>0; x[2]+=dd<0; x[3]=max(x[3],dd); x[4]=min(x[4],dd); x[5]+=a[2]; x[6]+=b[2]; x[7]+=a[3]; x[8]+=b[3]
    if a[1]!=b[1]: differ[(k[3],a[0])]+=1
    if show and dd>=show: print('LONG',k,a[:5],b[:5],a[5][:300])
for k,x in sorted(t.items()): print('%-10s rules %2d n %5d longer %4d shorter %4d worst %+d best %+d trips %d>%d requests %d>%d'%(k[0],k[1],*x), 'ANSWERS DIFFER %d'%differ[k] if differ[k] else '')
