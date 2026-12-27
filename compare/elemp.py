"""elemp.py SRC DIR OUT: the elements of a library file, each text in a file of DIR."""
import sys,os
sys.argv,av=[sys.argv[0]],sys.argv
exec(open('/tmp/port-2085/port/viewp.py').read().split("if __name__")[0])
src,dr,out=av[1:4]; L=open('/home/user/tonk-labs/tonk/rust/tonk-core/assets/library/'+src).read().split('\n')
os.makedirs(S+'lib/'+dr,exist_ok=True)
o=[];n=0
for ln,h,b in blocks('element'):
    d=load(b); name=h.split('&')[1].strip(); e=f'tonk:element/{name}'
    x=set(d)-{'description','method','getter','setter','attribute','tag','this'}; assert not x,(name,x)
    o.append(f'; YAML {ln}.\n(assert (id:{name} :name/referent {e}))\n(assert ({e} :element/description {q(" ".join(d["description"].split()))}))')
    for k in ('attribute','getter','setter','method'):
        for m,v in (d.get(k) or {}).items():
            v='' if v is None else v if isinstance(v,str) else {True:'true',False:'false'}.get(v,str(v))
            n+=1
            if k=='attribute' or len(v)<60 and '\n' not in v: o.append(f'(assert ({e} :element/{k} {{"{m}" {q(v)}}}))')
            else:
                f=f'{dr}/{name}'; os.makedirs(S+'lib/'+f,exist_ok=True); fn=m+('' if k=='method' else '.'+k)+'.js'
                open(S+f'lib/{f}/{fn}','w').write(v); o.append(f'(assert ({e} :element/{k} {{"{m}" "@include ./{f}/{fn}"}}))')
    o.append('')
open(S+'lib/'+out,'w').write(open(S+'t2/'+out+'.head').read()+'\n'.join(o)); print(out,n,'texts')
