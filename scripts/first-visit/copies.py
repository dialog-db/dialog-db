"""copies.py NAMED.wasm [N]: functions compiled more than once: the same source function with other type arguments."""
import sys,re,collections
sys.path.insert(0,'/home/user/tools')
from parts import load
HASH=re.compile(r'\[[0-9a-f]{5,}\]')
def source(n):
    """The function in the source: every type argument dropped, closures of a function told apart."""
    n=re.sub(r'(\[\d+\]|\.llvm\.\d+)$','',HASH.sub('',n))
    m=WRAP.match(n)
    if m:   # its body is the wrapped function's, inlined: told apart by that
        i=m.end(); d=1; j=i
        while j<len(n) and d:
            d+= n[j]=='<'; d-= n[j]=='>' and n[j-1] not in '-='; j+=1
        return m[1]+' of '+plain(re.sub(r'^(alloc::boxed::Box<|core::pin::Pin<|&mut )+','',n[i:j-1]))[:200]
    return plain(n)
WRAP=re.compile(r'^<?(core::pin::Pin|async_stream::async_stream::AsyncStream|futures_util::stream::try_stream::try_collect::TryCollect|futures_util::future::try_future::into_future::IntoFuture|js_sys::futures::future_to_promise::|core::iter::adapters::map::Map|core::iter::adapters::GenericShunt)<')
def plain(n):
    out=[]; i=0; L=len(n); stack=[]
    # `<A<B> as T<C>>::f::<D>` -> `<A as T>::f`: a `<` that opens a path stays, any other goes with all in it
    def skip(i):
        d=0
        while i<L:
            c=n[i]
            if c=='<': d+=1
            elif c=='>' and n[i-1] not in '-=':
                d-=1
                if d==0: return i+1
            i+=1
        return L
    while i<L:
        c=n[i]
        if c=='<':
            prev=out[-1] if out else ''
            if not out or prev in ' (&<[,*': out.append(c)      # `<X as T>` or `<X>::f`
            elif ''.join(out).endswith('provider::Provider'):    # one source for each thing provided
                j=skip(i); out.append('['+plain(n[i+1:j-1])+']'); i=j; continue
            else:
                if ''.join(out[-2:])=='::': out=out[:-2]
                i=skip(i); continue
        else: out.append(c)
        i+=1
    return ''.join(out)
def groups(path):
    b,s,f=load(path); g=collections.defaultdict(list)
    for n,o,l in f: g[source(n)].append((l,n,o))
    return b,s,f,g
if __name__=='__main__':
    N=int(sys.argv[2]) if len(sys.argv)>2 else 30
    b,s,f,g=groups(sys.argv[1]); tot=sum(l for _,_,l in f); many={k:v for k,v in g.items() if len(v)>1}
    ex=lambda v:sum(x[0] for x in v)-max(x[0] for x in v)
    print(len(b),'bytes;',len(f),'functions of',tot,'bytes;',len(g),'in the source;',sum(len(v) for v in many.values()),'functions,',sum(sum(x[0] for x in v) for v in many.values()),'bytes, are of one written more than once; past the largest copy',sum(map(ex,many.values())))
    print('\nMOST COPIES'); [print(f'{len(v):5} {sum(x[0] for x in v):9} {k[:150]}') for k,v in sorted(many.items(),key=lambda x:-len(x[1]))[:N]]
    print('\nMOST BYTES'); [print(f'{len(v):5} {sum(x[0] for x in v):9} {ex(v):9} {k[:150]}') for k,v in sorted(many.items(),key=lambda x:-sum(y[0] for y in x[1]))[:N]]
