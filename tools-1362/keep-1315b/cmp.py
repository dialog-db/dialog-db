import sys,collections
K=__import__('os').environ['S']+'/keep-1315b/'
def L(f):
    d={}
    for l in open(K+f):
        if not l.startswith('R '): continue
        p=l.rstrip('\n').split(' | '); k=tuple(p[0].split()[1:]); d[k]=(tuple(map(int,p[1].split())),p[2],p[3] if len(p)>3 else '')
    return d
h=L(sys.argv[1])
if len(sys.argv)>2:
    b=L(sys.argv[2]); assert set(h)==set(b),(len(h),len(b))
    print('ops',len(h),'answers differ',sum(h[k][1]!=b[k][1] for k in h))
    for k in h:
        if h[k][1]!=b[k][1]: print('  ANS',k,b[k][1][:150],'=>',h[k][1][:150]); 
    for i,n in enumerate(('trips','blocks','bytes')): print(n,sum(b[k][0][i] for k in b),'->',sum(h[k][0][i] for k in h),'fewer',sum(h[k][0][i]<b[k][0][i] for k in h),'more',sum(h[k][0][i]>b[k][0][i] for k in h))
    print('trips more:')
    for k in h:
        if h[k][0][0]>b[k][0][0]: print('  ',' '.join(k),b[k][0],'->',h[k][0])
    print('blocks more by >=3:'); 
    for k in sorted(h,key=lambda k:b[k][0][1]-h[k][0][1])[:25]: print('  ',' '.join(k),b[k][0],'->',h[k][0])
else:
    print('ahead takes more trips than demand:')
    for k in h:
        if k[4]=='ahead':
            d=h[k[:4]+('demand',)+k[5:]]
            if h[k][0][0]>d[0][0]: print('  ',k,d[0],h[k][0])
            if h[k][1]!=d[1]: print('  ANS',k)
    c=collections.Counter()
    for k in h:
        if k[4]=='ahead': c[(k[5],h[k][0][1]-h[k[:4]+('demand',)+k[5:]][0][1])]+=1
    print({k:v for k,v in sorted(c.items(),key=lambda x:-x[0][1])[:20]})
