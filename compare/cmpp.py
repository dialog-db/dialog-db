"""Writes one set of facts for every concept of the library, as YAML and as notation."""
import re,sys,json,io,contextlib,os
D=os.path.dirname(os.path.abspath(__file__))+'/'
g={}
src=open(D+'draftp.py').read()
with contextlib.redirect_stdout(io.StringIO()): exec(src,g)
index,HEADOF=g['index'],g['HEADOF']
def val(ty,n):
    return {'text':f'"w{n}"','entity':f'v:{n}','boolean':'true','natural':str(n),'float':f'{n}.5','any':f'"w{n}"'}[ty]
attrs={}   # the -> (claim, type, many)
for key,(rec,fs) in index.items():
    for n,c,t,o,l,many,the in fs: attrs.setdefault(the,(c,t,many))
import yaml
def split(the): return the.split('/')
skip=set(); facts=[]  # (entity, the, value, round)
ents={}
for key,(rec,fs) in index.items():
    if key not in HEADOF: continue
    use=[f for f in fs if f[2]!='{text text}']
    bad=[f[6] for f in fs if f[6].startswith('dialog.') or f[2]=='{text text}']
    if bad: skip.add((key,tuple(bad))); 
    if any(f[6].startswith('dialog.') or f[2]=='bytes' for f in fs): continue
    slug=re.sub(r'[^a-z0-9]','-',key)
    for i,f in enumerate(use): facts.append((f'full:{slug}',f[6],val(f[2],i+1),0))
    for k in range(len(use)):
        for i,f in enumerate(use):
            if i!=k: facts.append((f'less{k}:{slug}',f[6],val(f[2],i+1),0))
        if len(use)>0:
            for i,f in enumerate(use): facts.append((f'two{k}:{slug}',f[6],val(f[2],i+1),0))
            if use[k][2]!='boolean': facts.append((f'two{k}:{slug}',use[k][6],val(use[k][2],k+21),1))
if __name__=='__main__':
    for r in (0,1):
        by={}
        for e,the,v,rr in facts:
            if rr==r: by.setdefault((e,split(the)[0]),{})[split(the)[1]]=v
        with open(D+f'pf/cmp{r}.yaml','w') as f:
            for (e,d),m in by.items():
                f.write(f'{d}!:\n  this: {e}\n'+''.join(f'  {k}: {v}\n' for k,v in m.items())+'\n')
        with open(D+f'pf/cmp{r}.txt','w') as f:
            for e in dict.fromkeys(x[0] for x in facts if x[3]==r):
                f.write('+ '+' '.join(f'(assert ({e} :{attrs[t][0]} {v}))' for ee,t,v,rr in facts if ee==e and rr==r)+'\n')
    with open(D+'pf/cmpq.txt','w') as f:
        for key,(h,rec) in HEADOF.items(): f.write(f'> (select (?t :{h} ?r))\n')
    print(len(index),len(HEADOF),len(facts)); print(*skip,sep='\n')
