import random,sys,re,collections
sys.argv=['x','none','1','1']; K='/SCRATCH/gen/'
src=open(K+'multi.py').read().split("N,seed=int")[0]; exec(src)
import os
P=build(500,9); rnd=random.Random(3)
mode=os.environ['M']
if mode=='gen':
    out=[]
    for k,p in enumerate(P):
        a=text(k,p,'A',rnd).split('\n'); b=text(k,p,'B',rnd).split('\n')
        sw=lambda l: l.replace(':h/',':g/').replace('demo.h/','demo.g/').replace(':c/',':d/')
        defs=lambda t:[l for l in t if l[:1]=='(']
        head=defs(a); extra=[sw(l) for l in defs(b) if 'app.n/' not in l]+[sw(l) for l in b if l.startswith('(claim') and 'demo' in l and 'app.n/' in l]
        writes=[l for l in a if l[:1]=='!']
        # split the write in several commits half of the time
        if k%2: fs=re.findall(r'\(assert \(.*?\)\)',writes[0]); writes=['!'+f for f in fs]
        qs=[l for l in a if l[:1]=='?']
        out.append('\n'.join([f'# {k}']+head+extra+writes+[x for q in qs for x in (q,sw(q))]))
    open(K+'samer.txt','w').write('\n----\n'.join(out))
else:
    d=collections.defaultdict(dict); st=0; op=0
    for l in open(K+'samer.out'):
        a=l.rstrip('\n').split(' | ',2)
        if 'STANDING' in l: st+=1; print(l[:400]); continue
        if a[1]=='OPEN': op+=1; continue
        d[a[0]][a[1]]=a[2]
    sw=lambda l: l.replace(':h/',':g/').replace('demo.h/','demo.g/').replace(':c/',':d/')
    n=bad=0
    for k,q in d.items():
        for s,x in q.items():
            if ':g/' in s or ':d/' in s: continue
            n+=1; y=q[sw(s)]
            if sorted(sw(x))!=sorted(y): bad+=1; (bad<6 and print(k,s,x[:260],'\n    ',y[:260]))
    print('compared',n,'differ',bad,'stale',st,'open',op)
