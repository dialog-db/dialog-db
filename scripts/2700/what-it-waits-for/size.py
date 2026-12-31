import re,sys,collections as C
def leb(b,i):
    r=s=0
    while True:
        x=b[i]; i+=1; r|=(x&127)<<s; s+=7
        if x<128: return r,i
def load(f):
    b=open(f,'rb').read(); i=8; L=[]; names={}; imp=0
    while i<len(b):
        t=b[i]; n,i=leb(b,i+1); e=i+n
        if t==2:
            c,j=leb(b,i)
            for _ in range(c):
                k,j=leb(b,j); j+=k; k,j=leb(b,j); j+=k; kind=b[j]; j+=1
                if kind==0: _,j=leb(b,j); imp+=1
                elif kind==1: j+=1; fl,j=leb(b,j); _,j=leb(b,j); 
                elif kind==2: fl,j=leb(b,j); _,j=leb(b,j)
                elif kind==3: j+=2
        if t==10:
            c,j=leb(b,i)
            for _ in range(c): k,j=leb(b,j); L.append(k); j+=k
        if t==0:
            k,j=leb(b,i); nm=b[j:j+k]; j+=k
            if nm==b'name':
                while j<e:
                    s=b[j]; k,j=leb(b,j+1); q=j+k
                    if s==1:
                        c,j=leb(b,j)
                        for _ in range(c): x,j=leb(b,j); k,j=leb(b,j); names[x]=b[j:j+k].decode('utf8','replace'); j+=k
                    j=q
        i=e
    return [(L[k],names.get(k+imp,'?')) for k in range(len(L))]
if __name__=='__main__':
  for f in sys.argv[1:]:
    F=load(f); cl=lambda s:re.sub(r'\[[0-9a-f]{13,16}\]','',s); print('==',f,len(F),sum(x for x,_ in F))
    cr=C.Counter(); gen=C.defaultdict(list)
    for x,n in F:
        n=cl(n); m=re.search(r'([a-z_0-9]+)::',n); cr[m.group(1) if m else n[:20]]+=x
        # generic arguments away: what is left is the source function
        s=n; prev=None
        while prev!=s: prev=s; s=re.sub(r'::<[^<>]*>','',s)
        prev=None
        while prev!=s: prev=s; s=re.sub(r'<([^<>]*)>',lambda m:'('+m.group(1)[:60]+')',s,count=1) if False else s; break
        gen[s[:170]].append(x)
    print('  by crate named first:',cr.most_common(16))
    print('  most copies by size:')
    for k,v in sorted(((k,v) for k,v in gen.items() if len(v)>3),key=lambda t:-sum(t[1]))[:22]: print('   %8d in %4d  %s'%(sum(v),len(v),k))
