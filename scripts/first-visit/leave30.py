"""leave30.py NAMED: what the file is as sent (brotli 11) with one copy, the largest, of each of the heaviest sources"""
import sys,os,subprocess; sys.path.insert(0,'/home/user/tools')
from copies import *; from concurrent.futures import ThreadPoolExecutor
b,s,f,g=groups(sys.argv[1]); N=int(sys.argv[2]); rest=b''.join(b[i:i+n] for sid,nm,i,n in s if sid!=10 and nm!='name')
drop={k:{o for _,_,o in sorted(v,reverse=True)[1:]} for k,v in sorted(((k,v) for k,v in g.items() if len(v)>1),key=lambda x:-sum(y[0] for y in x[1]))}
def pack(t):
    name,skip=t; d=rest+b''.join(b[o:o+l] for n,o,l in f if o not in skip); fn=f'/home/user/out/l30-{abs(hash(name))}'; open(fn,'wb').write(d)
    subprocess.run(['/home/user/tools/brotli/bin/brotli','-q','11','--lgwin=24','-f',fn,'-o',fn+'.br'],check=True); r=(name,len(d),os.path.getsize(fn+'.br')); os.remove(fn); os.remove(fn+'.br'); return r
J=[('whole',set())]+list(drop.items())[:N]+[('all copies',set().union(*drop.values()))]
with ThreadPoolExecutor(3) as ex: R=list(ex.map(pack,J))
w=R[0]; print('whole',w[1],w[2])
for n,l,z in R[1:]: print(f'{w[1]-l:9} {w[2]-z:8} {n[:140]}')
