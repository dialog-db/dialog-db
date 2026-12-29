import sys,collections
def rd(f):
    r={}
    for l in open(f):
        p=l.rstrip('\n').split('\t')
        if len(p)<7: continue
        r[tuple(p[:3])]=(p[3],int(p[4]),int(p[5]),int(p[6]))
    return r
def cmp(x,y,name):
    a,b=rd(x),rd(y); ks=[k for k in a if k in b]
    print(name,len(ks),'questions of',len({k[0] for k in ks}),'rules')
    for w in ('all','all, alone','one'):
        for f in ('even','first','last'):
            q=[k for k in ks if k[2]==w and k[1]==f]
            up=[k for k in q if a[k][1]>b[k][1]]; dn=[k for k in q if a[k][1]<b[k][1]]
            print(f'  {w:11}{f:6} more trips {len(up):3} fewer {len(dn):3} same {len(q)-len(up)-len(dn):3}; trips {sum(a[k][1] for k in q)} was {sum(b[k][1] for k in q)}; MB {sum(a[k][3] for k in q)/1e6:.1f} was {sum(b[k][3] for k in q)/1e6:.1f}; most more {max([a[k][1]-b[k][1] for k in q]+[0])} most fewer {max([b[k][1]-a[k][1] for k in q]+[0])}; rows differ {sum(a[k][0]!=b[k][0] for k in q)}; with rows {sum(not a[k][0].startswith("0 ") for k in q)}')
cmp(sys.argv[1],sys.argv[2],' '.join(sys.argv[1:3]))
