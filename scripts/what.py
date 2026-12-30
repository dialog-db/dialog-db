import re,subprocess,collections,concurrent.futures as cf
def leb(b,i):
    r=s=0
    while 1:
        x=b[i]; i+=1; r|=(x&127)<<s; s+=7
        if x<128: return r,i
def enc(n):
    o=bytearray()
    while 1:
        x=n&127; n>>=7
        if n: o.append(x|128)
        else: o.append(x); return bytes(o)
N=[l.rstrip('\n').split('\t',1) for l in open('opt/named.txt')]; sz=[int(a) for a,_ in N]; nm=[b for _,b in N]
b=open('opt/named.opt.wasm','rb').read(); secs=[]; i=8
while i<len(b):
    t=b[i]; n,j=leb(b,i+1); secs.append((t,i,j,j+n)); i=j+n
def make(drop,out):
    o=bytearray(b[:8])
    for t,i,j,e in secs:
        if t==0: 
            continue
        if t==10:
            c,p=leb(b,j); body=bytearray(enc(c))
            for k in range(c):
                l,q=leb(b,p); body+= b'\x03\x00\x00\x0b' if k in drop else b[p:q+l]; p=q+l
            o+=b'\x0a'+enc(len(body))+body
        else: o+=b[i:e]
    open(out,'wb').write(o)
def owner(n):
    n2=re.sub(r'dialog_peer::peer::Peer|dialog_storage::[\w:]+|dialog_capability::[\w:]+|dialog_common::[\w:]+','',n)
    m=re.search(r'\b((?:dialog|tonk)_\w+)::',n2) or re.search(r'\b((?:dialog|tonk)_\w+)::',n)
    return m.group(1) if m else 'other'
def copies():
    def key(n):
        out='';d=0;s=n
        lead=0
        if n.startswith('<'):
            for i,c in enumerate(n):
                if c=='<': d+=1
                elif c=='>' and n[i-1]!='-':
                    d-=1
                    if d==0: lead=i+1; break
            d=0; s=n[lead:]
        for i,c in enumerate(s):
            if c=='<': d+=1
            if d==0: out+=c
            if c=='>' and s[i-1]!='-': d-=1
        return n[:lead],out
    # copies of a dialog/tonk function that differ in their type arguments only
    g=collections.defaultdict(list)
    for k,n in enumerate(nm):
        if re.match(r'<*&?(?:mut )?(dialog|tonk)_',n):
            a,o=key(n); a=re.sub(r'dialog_peer::peer::mode::\w+|, dialog_peer::peer::mode::Session','',a); g[(a if not a.startswith('<dialog_repository') else re.sub(r'<(?=dialog_peer).*','',a),o)].append(k)
    return {k for v in g.values() if len(v)>1 for k in sorted(v,key=lambda k:-sz[k])[1:]}
sort={k for k,n in enumerate(nm) if 'core::slice::sort::' in n}
G={'nothing':set(),'extra copies':copies(),'copies+sorts':copies()|sort}
G['owner-mode Peer']={k for k,n in enumerate(nm) if re.search(r'Peer<dialog_storage::storage::provider::space::Space<[^<>]*>>',n)}
own=[owner(n) for n in nm]
for c in ('dialog_notation','dialog_query','dialog_repository','dialog_corpus','dialog_search_tree','tonk_worker','tonk_language_server','tonk_document','dialog_html','other'): G[c]={k for k,o in enumerate(own) if o==c}
G['language server only']={k for k,n in enumerate(nm) if re.match(r'<*&?tonk_language_server::',n)}
def run(x):
    n,d=x; f='opt/w-%s.wasm'%re.sub(r'\W','_',n); make(d,f); r=subprocess.run(['node','br.mjs',f],capture_output=True,text=True).stdout.split(); subprocess.run(['rm',f]); return n,len(d),sum(sz[k] for k in d),int(r[1]),int(r[2])
with cf.ThreadPoolExecutor(3) as p:
    R=list(p.map(run,G.items()))
z=R[0][4]
for n,c,raw,a,q in R: print('%-22s %6d fns %6.2f MB raw %6.3f MB sent'%(n,c,raw/1e6,(z-q)/1e6 if n!='nothing' else q/1e6))
