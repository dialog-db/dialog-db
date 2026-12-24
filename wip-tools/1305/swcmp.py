import re,sys
S='/tmp/claude-0/s/610851845494/scratchpad/'
def l(n):
    d={}
    for x in open(S+n+'.log'):
        m=re.search(r'R (u.*?) \| (\d+) (\d+) (\d+) \| (.*) \| warm (.*)$',x.strip())
        if m: d[m[1]]=(int(m[2]),int(m[3]),int(m[4]),m[5],m[6])
    return d
a,b=l(sys.argv[1]),l(sys.argv[2]); ks=[k for k in a if k in b]; print(len(a),len(b),len(ks),'answers differ',sum(a[k][3]!=b[k][3] for k in ks),'warm differ',sum(a[k][4]!=b[k][4] for k in ks))
for w in ('demand','ahead'):
    q=[k for k in ks if ' %s '%w in k]
    print(w,len(q),'trips',sum(a[k][0] for k in q),sum(b[k][0] for k in q),'blocks',sum(a[k][1] for k in q),sum(b[k][1] for k in q),'MB',sum(a[k][2] for k in q)/1e6,sum(b[k][2] for k in q)/1e6,'fewer/more trips',sum(b[k][0]<a[k][0] for k in q),sum(b[k][0]>a[k][0] for k in q),'more blocks',sum(b[k][1]>a[k][1] for k in q),max(b[k][1]-a[k][1] for k in q))
    for k in q:
        if b[k][0]>a[k][0]: print('  ',k,a[k][:3],b[k][:3])
for k in ks:
    if re.match(sys.argv[3] if len(sys.argv)>3 else 'zz',k): print(k,a[k][:3],b[k][:3])
print({re.match(r'(u\d+) (l\d+) (b\d+) (r\d+)',k)[0] for k in ks} if len(sys.argv)>4 else '')
