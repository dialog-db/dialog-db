"""What the file is as sent (brotli 11) without a group of functions: python leave.py wasm outdir ; groups below"""
import sys,re,os,subprocess,collections
sys.path.insert(0,'/home/user/tools')
from dups import *
from concurrent.futures import ThreadPoolExecutor
p,out=sys.argv[1:3];want=sys.argv[3:]
b,s,f=load(p);f=[(H.sub('',n),o,l) for n,o,l in f]
code=[x for x in s if x[0]==10][0]
rest=[b[i:i+n] for sid,nm,i,n in s if sid!=10 and nm!='name']
def dup(sub,pred=lambda n:True):
    g=collections.defaultdict(list)
    for i,(n,o,l) in enumerate(f):
        if pred(n):g[sub(n)].append(i)
    r=set()
    for v in g.values():
        if len({f[i][0] for i in v})>1:
            v.sort(key=lambda i:-f[i][2]);r|=set(v[1:])
    return r
R=lambda rx:{i for i,(n,_,_) in enumerate(f) if re.search(rx,n)}
G={
 'peer-mode copies':lambda:dup(lambda n:n.replace(', dialog_peer::peer::mode::Session','')),
 'sorts, all':lambda:R(r'^core::slice::sort'),
 'formula,resolver,constraint readers beyond one':lambda:dup(strip_generics,lambda n:re.search(r'(FormulaQuery|ResolverQuery|Constraint) as serde_core::de',n)),
 'watch and serde_ignored readers':lambda:R(r'body::watch::|serde_ignored'),
 'serde, all reading':lambda:R(r'serde_core::de::|serde_json::de::|serde_ipld_dagcbor::de|serde::private::de|Content'),
 'what 0.5 needs, dialog':lambda:R(r'dialog_\w+::[\w:<>]*(migrat|upgrade|legacy|migration)')-R('tonk_migration'),
 'tonk_migration and moving':lambda:R(r'tonk_migration|dialog_reactor::moving'),
 'drop glue':lambda:R(r'^core::ptr::drop_glue'),
 'lsp':lambda:R(r'lsp'),
 'btree clones, inserts':lambda:R(r'^<alloc::collections::btree|^alloc::collections::btree'),
 'generic copies, all':lambda:dup(strip_generics),
}
def pack(name,skip):
    d=b''.join(rest)+b''.join(b[o:o+l] for i,(n,o,l) in enumerate(f) if i not in skip)
    fn=os.path.join(out,re.sub(r'\W+','_',name));open(fn,'wb').write(d)
    subprocess.run(['/home/user/tools/brotli/bin/brotli','-q',os.environ.get('Q','11'),'--lgwin=24','-f',fn,'-o',fn+'.br'],check=True)
    r=len(d),os.path.getsize(fn+'.br');os.remove(fn);os.remove(fn+'.br');return r
if __name__=='__main__':
    os.makedirs(out,exist_ok=True)
    J=[('whole',set())]+[(k,v()) for k,v in G.items() if not want or k in want]
    with ThreadPoolExecutor(4) as ex:
        R_=list(ex.map(lambda j:pack(*j),J))
    w=R_[0]
    for (k,v),r in zip(J,R_):print('%-50s fns %6d  bytes %9d  as sent %8d'%(k,len(v),w[0]-r[0],w[1]-r[1]))
    print('whole',w)
