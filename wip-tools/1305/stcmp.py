import re,sys
S='/tmp/claude-0/s/610851845494/scratchpad/'
def l(n):
    d={}
    for x in open(S+n+'.log'):
        m=re.search(r'T (.*?) \[(.*?)\] \|(.*?) \| (\w+)$',x.strip())
        if m: d[(m[1],m[2])]=([tuple(map(int,t.split(':')[1].split('/'))) for t in m[3].split()],m[4])
    return d
a,b=l(sys.argv[1]),l(sys.argv[2]); ks=[k for k in a if k in b]; print(len(a),len(b),len(ks),'answers differ',sum(a[k][1]!=b[k][1] for k in ks))
f=lambda v:'+'.join(str(t[0]) for t in v[0])
for w in ('ahead','demand'):
    q=[k for k in ks if k[0].endswith(w)]
    tot=lambda d,i:sum(t[i] for k in q for t in d[k][0])
    print(w,len(q),'trips',tot(a,0),tot(b,0),'blocks',tot(a,1),tot(b,1))
    ws='cpix'
    aw=[(k,i) for k in q for i,s in enumerate(k[1].split()) if s in ws]
    print('  writes',sum(a[k][0][i][0] for k,i in aw),sum(b[k][0][i][0] for k,i in aw),'write worse:',sum(b[k][0][i][0]>a[k][0][i][0] for k,i in aw))
    bad=[k for k in q if sum(t[0] for t in b[k][0])>sum(t[0] for t in a[k][0])]
    print('  session worse',len(bad))
    step=[k for k in q if any(y[0]>x[0] for x,y in zip(a[k][0],b[k][0]))]
    print('  a step worse',len(step))
    for k in (bad+[k for k in step if k not in bad])[:int(sys.argv[3]) if len(sys.argv)>3 else 25]: print('   ',k[0],k[1],f(a[k]),'->',f(b[k]), 'SESSION' if k in bad else '')
