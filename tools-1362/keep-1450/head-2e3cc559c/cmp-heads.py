import re,sys
def pages(p):
    R={};c=[]
    for l in open(p,errors='replace'):
        if l.startswith('LIVE '): R[l.split()[1]]=(c,l.split(' ',2)[2].strip()); c=[]
        elif l.startswith('  '): c.append(re.sub('<!--.*?-->','',re.search(r'<main.*',l)[0]) if '<main' in l else '')
    return R
A,B=pages(sys.argv[1]),pages(sys.argv[2]); n=same=0; D=[]
for f in A:
    if f not in B: continue
    n+=1; a,b=A[f],B[f]
    if a==b: same+=1; continue
    k=next((i for i,(x,y) in enumerate(zip(a[0],b[0])) if x!=y),None); D.append((len(open(f).readline()),f,k,a,b))
print(n,'views',same,'the same')
for _,f,k,a,b in sorted(D,key=lambda d:d[0])[:4]: print(f,k,open(f).readline(),' old',(a[0][k] if k is not None else a[1])[:500],'\n  new',(b[0][k] if k is not None else b[1])[:500])
