import sys
def rd(p):
    d={}
    for f in p.split(','):
        for l in open(f):
            w=l.split()
            if w[:1]==['SEED'] and w[3]!='refused': d[w[1],w[2]]=(int(w[3]),int(w[4]))
    return d
a,b=rd(sys.argv[1]),rd(sys.argv[2]); k=[x for x in a if x in b]
print(len(a),len(b),'both',len(k),'longer',sum(b[x][0]>a[x][0] for x in k),'shorter',sum(b[x][0]<a[x][0] for x in k),'trips',sum(a[x][0] for x in k),sum(b[x][0] for x in k),'requests',sum(a[x][1] for x in k),sum(b[x][1] for x in k))
for x in sorted(k,key=lambda x:a[x][0]-b[x][0])[:12]:
    if b[x]!=a[x]: print(x,a[x],b[x])
