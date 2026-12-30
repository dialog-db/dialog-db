import re,sys
"""split.py BEFORE AFTER: trips and requests of first and second reads, by budget."""
def rd(p):
    d={}
    for l in open(p):
        m=re.match(r"ZZ seed (\d+) (q\d+)\.(\d) ahead (\w+).*?\| \((.*?)\) \| (.*)",l)
        if m: d[m[1],m[2],m[4],m[3]]=(tuple(map(int,m[5].split(', '))),m[6])
    return d
a,b=rd(sys.argv[1]),rd(sys.argv[2])
print(len(a),len(b),'rows differ',sum(a[k][0][0]!=b[k][0][0] for k in a if k in b),'missing',sorted({k[0] for k in a}-{k[0] for k in b}))
for ah in('true','false'):
  for n in '01':
    k=[x for x in a if x in b and x[2:]==(ah,n)]; t=lambda d,i:sum(d[x][0][i] for x in k)
    up=[x for x in k if b[x][0][1]>a[x][0][1]]
    print('ahead',ah,'read',n,len(k),'longer',len(up),'shorter',sum(b[x][0][1]<a[x][0][1] for x in k),'trips',t(a,1),t(b,1),'requests',t(a,2),t(b,2),'more requests in',sum(b[x][0][2]>a[x][0][2] for x in k))
    for x in up[:8]: print('  ',x,a[x][0],b[x][0])
