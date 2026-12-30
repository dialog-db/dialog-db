import sys,ast,collections
def rd(f):
    d={}
    for l in open(f):
        if l.startswith('LIVE '):
            k,a,b=l[5:].rsplit(' | ',2); d[k]=(ast.literal_eval(a),ast.literal_eval(b))
    return d
for n in sys.argv[1:]:
    B,F=[rd(f'/home/user/tools/out/1831/live{n}-{w}.txt') for w in('base','fix')]
    ks=B.keys()&F.keys(); print(n,len(B),len(F))
    for i,s in enumerate(('first poll','poll after a write')):
        g=collections.defaultdict(lambda:[0]*8); more=[]
        for k in ks:
            b,f=B[k][i],F[k][i]; a=g[' '.join(k.split()[:2])]
            a[0]+=1;a[1]+=b[2];a[2]+=f[2];a[3]+=b[3];a[4]+=f[3];a[5]+=f[2]<b[2];a[6]+=f[2]>b[2];a[7]+=f[:2]!=b[:2]
            if f[2]>b[2] or f[:2]!=b[:2]: more.append((f[2]-b[2],k,b,f))
        print(s,'n trips b/f blocks b/f fewer MORE differ')
        for k,a in sorted(g.items()): print('  ',k,a)
        for m in sorted(more,reverse=True)[:30]: print('   +',m)
