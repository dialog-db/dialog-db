# gen.py SEED COUNT ORDERS [loops] -> lines "id<TAB>body" on stdout (body in a shuffled order of premises)
import random,sys
seed,count,orders=map(int,sys.argv[1:4]); LOOPS=len(sys.argv)>4
def program(r):
    ents=['?p']; texts=[]; prem=['(?p :z/title ?h)']; texts.append('?h'); n=[0]; holder={'?h':'?p'}; keys={}
    def new(): n[0]+=1; return f'?v{n[0]}'
    for _ in range(r.randint(2,7)):
        a=r.choice(ents); k=r.random()
        if LOOPS and r.random()<.4:   # a premise that shares a value with another: a loop
            again=[p[1:-1].split() for p in prem if p.startswith('(?') and p.split()[1] in(':z/by',':z/inside',':z/name',':z/note',':z/tag*') and p.split()[2][0]=='?']
            if again:
                x=r.choice(again); s=[e for e in ents if e!=x[0] and e!=x[2] and not any(p.startswith(f'({e} {x[1]} ') for p in prem)]
                if s: rel={':z/by':':z/by',':z/inside':':z/by'}.get(x[1]) or r.choice([':z/name',':z/note']); prem.append(f'({r.choice(s)} {rel} {x[2]})'); continue
            else: b=new(); prem.append(f'({a} :z/by {b})'); ents.append(b); continue
        if k<.36:
            b=new() if r.random()<.82 or len(ents)<3 else r.choice([e for e in ents if e!=a])
            rel=r.choice(['has*','has*','to*','block*','by','inside'])
            if r.random()<.2: a,b=b,a
            prem.append(f'({a} :z/{rel} {b})')
            for e in (a,b):
                if e not in ents: ents.append(e)
        elif k<.62:
            t=new() if r.random()<.85 or not [x for x in texts if x!='?h' and x not in keys] else r.choice([x for x in texts if x!='?h' and x not in keys])
            prem.append(f"({a} :z/{r.choice(['name','name','note','tag*'])} {t})")
            if t not in texts: texts.append(t); holder[t]=a
        elif k<.74:
            key,b=new(),new(); prem.append(f'({a} :z/log {{{key} {b}}})'); ents.append(b); texts.append(key); keys[key]=b
        elif k<.82: prem.append(f"({a} :z/{r.choice(['name','note','has*','tag*'])} _)")
        elif k<.90:
            b=r.choice(ents); prem.append(f"(unless ({a} :z/{r.choice(['block*','has*'])} {b}))" if r.random()<.6 and a!=b else f"(unless ({a} :z/hide _))")
        elif k<.95:
            ts=[x for x in texts if x!='?h']
            if ts: t=r.choice(ts); l=new(); prem.append(f'({t} text/length ?n{l[2:]})'); texts.append(f'?n{l[2:]}'); holder[f'?n{l[2:]}']=t
        else:
            ts=[x for x in texts if x!='?h']
            if ts: t=r.choice(ts); l=new(); prem.append(f'({l} = {t})'); texts.append(l); holder[l]=t
    prem=list(dict.fromkeys(prem))
    if LOOPS and len(ents)>1:   # a text of an entity, so that a row can show it and not the entity
        for e in r.sample(ents[1:],min(2,len(ents)-1)): t=new(); prem.append(f'({e} :z/tag* {t})'); texts.append(t); holder[t]=e
    pool=[x for x in ents[1:]+texts[1:] if r.random()<(.75 if not LOOPS else .4 if x in ents else .8)]; r.shuffle(pool)
    used=set()
    def row(show): return ''.join(f' [:b {v}]' for v in show)
    def part(d):
        if not pool: return ''
        keyed=[k for k in keys if k in pool]
        if keyed and r.random()<.5:
            k=r.choice(keyed); pool.remove(k); show=[]; 
            for _ in range(r.choice([0,1,1,2])):
                if pool: show.append(pool.pop())
            inner=''.join(part(d+1) for _ in range(r.choice([0,1,1])) ) if d<3 else ''
            return f' [:ol ... {{{k} [:li{row(show)}{inner}]}}]'
        show=[]
        for _ in range(r.choice([1,1,2])):
            if pool: show.append(pool.pop())
        inner=''.join(part(d+1) for _ in range(r.choice([0,1,1,2]))) if d<3 else ''
        return f' [:ul ... #{{[:li{row(show)}{inner}]}}]'
    top=[x for x in ['?h'] if r.random()<.4]
    if pool and r.random()<.2 : top.append(pool.pop())
    body=''.join(part(1) for _ in range(r.choice([1,1,2])))
    if pool and r.random()<.15: v=pool.pop(); body+=f' [:s (count {v})]'
    if not body: return None
    return prem+[f'(?view = [:main{row(top)}{body}])']
i=0; s=seed
while i<count:
    r=random.Random(s); s+=1; P=program(r)
    if not P: continue
    for o in range(orders):
        Q=P[:]; 
        if o: r.shuffle(Q)
        print(f'{s-1}.{o}\t'+' '.join(Q))
    i+=1
