import re,sys
def rd(p):
    d={}
    for l in open(p):
        m=re.match(r"ZZ seed (\d+) (\w\d)\.(\d) (\S+) ahead (\w+) rules (\d+) \| \((.*?)\) \| (.*)",l)
        if m: d[int(m[1]),m[2],int(m[3])]=tuple(map(int,m[7].split(', ')))
    return d
a,b=rd(sys.argv[1]),rd(sys.argv[2]); out=[0,0,0]
for k in a:
    if k[1][0]=='w' and k[2]==0 and all(q in d for d in(a,b) for q in(k,k[:2]+(1,))):
        q=k[:2]+(1,); x=a[k][1]+a[q][1]; y=b[k][1]+b[q][1]; out[(y>x)-(y<x)]+=1
        if y>x: print('PAIR LONGER',k[:2],a[k],a[q],'->',b[k],b[q])
print('pairs same, longer, shorter',out)
