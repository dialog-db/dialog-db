# many-valued sources only: a full model of every derivation, and what may be answered
import random,sys,re,collections,itertools
K='/SCRATCH/gen/'
L=[':memory',':session','memory:a','memory:b']
def build(N,seed):
    rnd=random.Random(seed); progs=[]
    for k in range(N):
        rules={}
        def body(rels):
            n=rnd.choice([1,2,2,3]); ms=[(rnd.choice(rels),'v')]
            for i in range(n-1): ms.append((rnd.choice(rels),rnd.choice(['_','_','q%d'%i,'v'])))
            rnd.shuffle(ms); return ms
        B=['w','u','z']
        rules['i']=[body(B)]+([body(B)] if rnd.random()<.4 else [])
        rules['j']=[[('i','v')]]
        rules['k']=[body(B+['i'])]
        rules['l']=[[('k','v')]]
        rules['m']=[body(B+['j','l'])]
        facts=[]
        for r in B:
            for _ in range(rnd.randint(1,3)): facts.append((r,rnd.randint(1,3),rnd.choice(L)))
        progs.append((rules,sorted(set(facts)),rnd.random()<.5))
    return progs
def text(k,p,variant,rnd):
    rules,facts,one=p
    t=f'# {k} {variant}\n'+''.join(f'(claim (:n/{r}* integer) :app.n/{r}) ' for r in 'wuz')+'\n'+''.join(f'(claim (:h/{r}* integer) :demo.h/{r}) ' for r in rules)+'\n'
    ds=[]
    for r,bs in rules.items():
        for b in bs:
            b=list(b); nm={'v':'x','q0':'a','q1':'b'} if variant!='B' else {'v':'zz','q0':'y9','q1':'c'}
            if variant=='B': b.reverse()
            ds.append(f'(deduce (?t :h/{r}* ?{nm["v"]}) '+' '.join(f'(?t :{"n" if s in "wuz" else "h"}/{s}* {"_" if v=="_" else "?"+nm[v]} :in _)' for s,v in b)+')')
    if variant=='B': ds.reverse()
    t+='\n'.join(ds)+'\n'+''.join(f'(concept (?t :c/{r}* {{:x ?x :l ?l}}) (?t :h/{r}* ?x :in ?l))\n' for r in rules)
    fs=list(facts)
    if variant=='B': rnd.shuffle(fs)
    w=[f'(assert (n:1 :n/{r}* {v} :in {l}))' for r,v,l in fs]
    t+= '!'+' '.join(w)+'\n'
    t+='\n'.join(f'? (select (?t :c/{r}* {{:x ?x :l ?l}}))\n? (select (?t :h/{r}* ?x :in ?l))' for r in rules)+'\n'+'\n'.join(f'? (select (n:1 :h/{r}* {v} :in _))' for r in rules for v in(1,2,3))
    return t
def model(p):
    rules,facts,_=p; D=collections.defaultdict(lambda: collections.defaultdict(set))
    for r,v,l in facts: D[r][v].add(frozenset() if l==':memory' else frozenset([l]))
    for r,bs in rules.items():
        for b in bs:
            for vals in itertools.product(*[sorted(D[s]) for s,_ in b]):
                e={}; ok=True
                for (s,v),x in zip(b,vals):
                    if v!='_' and e.setdefault(v,x)!=x: ok=False
                if not ok: continue
                for prov in itertools.product(*[D[s][x] for (s,_),x in zip(b,vals)]): D[r][e['v']].add(frozenset().union(*prov))
    return D
N,seed=int(sys.argv[2]),int(sys.argv[3]); P=build(N,seed)
if sys.argv[1]=='gen':
    rnd=random.Random(seed+1)
    open(K+'multi.txt','w').write('\n----\n'.join(text(k,p,v,rnd) for k,p in enumerate(P) for v in 'AB'))
else:
    out=collections.defaultdict(dict); stale=0
    for l in open(K+sys.argv[4]):
        a=l.rstrip('\n').split(' | ',2); k,v=a[0].split()
        if 'STANDING' in l: stale+=1; print(l[:300]); continue
        out[int(k),v][a[1]]=a[2]
    c=collections.Counter(); show=[]
    for k,p in enumerate(P):
        D=model(p); A,B=out[k,'A'],out[k,'B']
        for q in A:
            c['asked']+=1
            if A[q]!=B.get(q): c['ORDER']+=1; show.append((k,'order',q,A[q][:200],B.get(q,'')[:200]))
        for r in p[0]:
            s=A[f'(select (?t :c/{r}* {{:x ?x :l ?l}}))']
            got=set((int(x),l) for l,x in re.findall(r':l (\S+) :x (\d+)\}',s)); reported='left something' in s
            for x,l in got:
                c['rows']+=1
                want=frozenset() if l==':memory' else frozenset([l])
                if want not in D[r][x]: c['UNTRUE']+=1; show.append((k,r,x,l,D[r][x]))
            allr=set((x,next(iter(s),':memory')) for x in D[r] for s in D[r][x] if len(s)<2)
            c['derivable']+=len(allr); lost=allr-got; c['lost row, value answered elsewhere']+=len([1 for x,l in lost if any(g[0]==x for g in got)])
            gone={x for x,l in lost if not any(g[0]==x for g in got)}
            c['lost value']+=len(gone)
            if gone and not reported: c['LOST UNREPORTED']+=1; show.append((k,r,gone,s[:200]))
    print(dict(c),'stale',stale); [print(x) for x in show[:6]]
