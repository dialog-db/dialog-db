# size of the functions of each crate, by the names in the unoptimized program
import sys,re,collections
def leb(b,i):
    r=s=0
    while 1:
        x=b[i]; i+=1; r|=(x&127)<<s; s+=7
        if x<128: return r,i
for f in sys.argv[1:]:
    b=open(f,'rb').read(); i=8; sizes=[]; names={}; imp=0
    while i<len(b):
        t=b[i]; n,i=leb(b,i+1); e=i+n
        if t==2:
            c,j=leb(b,i)
            for _ in range(c):
                l,j=leb(b,j); j+=l; l,j=leb(b,j); j+=l; k=b[j]; j+=1
                if k==0: imp+=1; _,j=leb(b,j)
                elif k==1: j+=1; fl=b[j]; j+=1; _,j=leb(b,j); j=leb(b,j)[1] if fl&1 else j
                elif k==2: fl=b[j]; j+=1; _,j=leb(b,j); j=leb(b,j)[1] if fl&1 else j
                elif k==3: j+=2
        if t==10:
            c,j=leb(b,i)
            for _ in range(c): l,j=leb(b,j); sizes.append(l); j+=l
        if t==0:
            l,j=leb(b,i)
            if b[j:j+l]==b'name':
                j+=l
                while j<e:
                    k=b[j]; m,j=leb(b,j+1); q=j; j+=m
                    if k==1:
                        c,q=leb(b,q)
                        for _ in range(c): x,q=leb(b,q); l,q=leb(b,q); names[x]=b[q:q+l].decode('utf8','replace'); q+=l
        i=e
    by=collections.Counter()
    for k,s in enumerate(sizes):
        n=names.get(k+imp,'?'); m=re.search(r'([a-z][a-z0-9_]+)(\[[0-9a-f]+\])?::',n); m2=re.findall(r'_?R?[A-Za-z]*Cs[0-9A-Za-z]+_(\d+)([a-z0-9_]+)',n)
        by[(m2[0][1][:int(m2[0][0])] if m2 else m.group(1) if m else n[:14])]+=s
    print(f,sum(sizes),len(names)); print('  ',[(a,round(s/1e6,2)) for a,s in by.most_common(28)])
