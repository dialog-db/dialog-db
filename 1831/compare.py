import sys,collections
def rd(p):
    d={}
    for l in open(p):
        if l.startswith('COST '):
            k,f,c=l[5:].rsplit(' | ',2); t,b,by=c.split(); d[k]=(f,int(t),int(b),int(by))
    return d
for part in sys.argv[1:]:
    B,F=[rd(f'/home/user/tools/out/1831/{w}-{part}.txt') for w in('base','fix')]
    g=collections.defaultdict(lambda:[0]*8); more=[]
    for k in B.keys()&F.keys():
        s,size,lay,ahead,want,q=k.split(' ',5); a=g[(int(size),int(lay))]; b,f=B[k],F[k]
        a[0]+=1;a[1]+=b[1];a[2]+=f[1];a[3]+=b[2];a[4]+=f[2];a[5]+=f[1]<b[1];a[6]+=f[1]>b[1];a[7]+=f[0]!=b[0]
        if f[1]>b[1] or f[0]!=b[0]: more.append((f[1]-b[1],k,b,f))
    print(part,len(B),len(F),'size,layers: n trips before/after blocks before/after fewer MORE differ')
    for k,a in sorted(g.items()): print('  ',k,a)
    for m in sorted(more,reverse=True)[:25]: print('   +',m)
    if part=='big':
        for k in sorted(B.keys()&F.keys()):
            if k.split(' ')[4]=='0': print('  ',k[:120],'|',B[k][0],'|',B[k][1:3],'->',F[k][1:3])
