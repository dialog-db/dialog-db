import sys,os,subprocess,re; sys.path.insert(0,'/home/user/tools')
from copies import *; from concurrent.futures import ThreadPoolExecutor
def job(t):
    path,name,rx=t; b,s,f,g=groups(path); rest=b''.join(b[i:i+n] for sid,nm,i,n in s if sid!=10 and nm!='name')
    skip={o for k,v in g.items() if len(v)>1 and re.search(rx,k) for _,_,o in sorted(v,reverse=True)[1:]} if rx else set()
    d=rest+b''.join(b[o:o+l] for n,o,l in f if o not in skip); fn=f'/home/user/out/ls-{os.getpid()}-{abs(hash((path,name)))}'; open(fn,'wb').write(d)
    subprocess.run(['/home/user/tools/brotli/bin/brotli','-q','11','--lgwin=24','-f',fn,'-o',fn+'.br'],check=True); r=(path.split('/')[-2],name,len(skip),len(d),os.path.getsize(fn+'.br')); os.remove(fn); os.remove(fn+'.br'); return r
P='/home/user/out/pin/named.wasm'; O='/home/user/out/old/named.wasm'; OURS=r'^(<|&mut |\()*(dialog_|tonk_)|^(core::pin::Pin|async_stream|futures_util|core::iter|js_sys)\S* of (<|\()*(dialog_|tonk_|core::result::Result, <dialog)'
J=[(P,'whole',None),(P,'our own functions',OURS),(P,'sorts',r'^core::slice::sort'),(P,'drops',r'drop_glue|drop_slow|as core::ops::drop::Drop'),(P,'maps and sets',r'btree|hashbrown'),(O,'whole',None),(O,'all copies','.')]
with ThreadPoolExecutor(4) as ex:
    w={}
    for d,n,k,l,z in ex.map(job,J):
        if n=='whole': w[d]=(l,z); print(d,l,z)
        else: print(f'  {d} {n}: {k} functions, {w[d][0]-l} raw, {w[d][1]-z} sent')
