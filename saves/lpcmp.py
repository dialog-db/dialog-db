import re,sys,glob,collections
def r(p):
    d={}
    for f in glob.glob(p):
        for l in open(f):
            m=re.match(r'ZZ seed (\d+) (l\d)\.(\d+) (\S+) ahead \S+ rules (\d+) \| \((\d+), (\d+), (\d+), (\d+)\) \| (.*)',l)
            if m: g=m.groups(); d[(int(g[0]),g[1],int(g[2]),g[3])]=tuple(map(int,g[5:9]))+(g[9],)
    return d
A,B=r(sys.argv[1]),r(sys.argv[2]); ks=sorted(set(A)&set(B)); print(len(A),len(B),'only in one',len(set(A)^set(B)))
aside={s for (s,l,n,w) in ks if w=='aside-cold' and A[(s,l,n,w)][0]!=B[(s,l,n,w)][0]}
print('seeds whose rules set aside differ',sorted(aside))
for label,pick in (('same rules set aside',lambda s:s not in aside),('others',lambda s:s in aside)):
    t=collections.defaultdict(lambda:[0]*8)
    for k in ks:
        if not pick(k[0]): continue
        a,b=A[k],B[k]; x=t[k[3]]; x[0]+=1; x[1]+=a[0]!=b[0]; x[2]+=b[1]>a[1]; x[3]+=b[1]<a[1]; x[4]+=a[1]; x[5]+=b[1]; x[6]+=a[2]; x[7]+=b[2]
        if pick(k[0]) and label[0]=='s' and (a[0]!=b[0] or b[1]>a[1]) and len(sys.argv)>3: print('  ',k,a[:4],b[:4],a[4][:400])
    print(label)
    for w,x in sorted(t.items()): print('  %-14s n %5d answers differ %4d longer %4d shorter %4d trips %d>%d requests %d>%d'%(w,*x))
