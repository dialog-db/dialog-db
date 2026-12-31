"""leaveall.py NAMED N: the N heaviest repeated sources, each weighed as sent (brotli 9 to rank), then removed together in that order (brotli 11)"""
import sys,os,subprocess,re,json; sys.path.insert(0,'/home/user/tools')
from copies import *; from concurrent.futures import ThreadPoolExecutor
b,s,f,g=groups(sys.argv[1]); N=int(sys.argv[2]); rest=b''.join(b[i:i+n] for sid,nm,i,n in s if sid!=10 and nm!='name')
m={k:v for k,v in g.items() if len(v)>1}; ex=lambda v:sum(x[0] for x in v)-max(x[0] for x in v)
drop={k:{o for _,_,o in sorted(v,reverse=True)[1:]} for k,v in sorted(m.items(),key=lambda x:-ex(x[1]))}
def pack(i,skip,q):
    d=rest+b''.join(b[o:o+l] for n,o,l in f if o not in skip); fn=f'/home/user/out/la-{i}'; open(fn,'wb').write(d)
    subprocess.run(['/home/user/tools/brotli/bin/brotli','-q',str(q),'--lgwin=24','-f',fn,'-o',fn+'.br'],check=True); z=os.path.getsize(fn+'.br'); os.remove(fn); os.remove(fn+'.br'); return z
ks=list(drop)[:N]
with ThreadPoolExecutor(4) as e:
    w9=e.submit(pack,'w9',set(),9); z=list(e.map(lambda t:pack(t[0],drop[t[1]],9),enumerate(ks))); w9=w9.result(); r=sorted(((w9-x,k) for x,k in zip(z,ks)),reverse=True)
    json.dump([(a,ex(m[k]),len(m[k]),k) for a,k in r],open('/home/user/out/leaveall.json','w'))
    cum=[10,25,50,100,N]; js=[('whole',set())]+[(c,set().union(*(drop[k] for _,k in r[:c]))) for c in cum]
    own=re.compile(r'^(<|&mut |\()*(dialog_|tonk_)|^(core::pin::Pin|async_stream|futures_util|core::iter|js_sys)\S* of (<|\()*(dialog_|tonk_|core::result::Result, <dialog)')
    o=[k for _,k in r if own.search(k)]; js+=[(f'own {c}',set().union(*(drop[k] for k in o[:c]))) for c in (10,25,50)]
    R=list(e.map(lambda t:pack('c'+str(t[0]).replace(' ',''),t[1],11),js))
print('ranked by brotli 9, whole',w9); [print(name,R[0],'saved',R[0]-x) for (name,_),x in zip(js,R)]
print('own, by weight as sent'); [print(f'{a:7} {ex(m[k]):7} {len(m[k]):4} {k[:140]}') for a,k in r if own.search(k)][:0]
for a,k in [x for x in r if own.search(x[1])][:30]: print(f'{a:7} {ex(m[k]):7} {len(m[k]):4} {k[:140]}')
