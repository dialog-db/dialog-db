# exact placement oracle: standings are per-layer commit counts, made far apart with !fill.
import random,sys,re,json,itertools
L=[':memory','memory:a','memory:b'];E=['n:1','n:2','n:3','n:4'];SRC=['u','v','w']
D='!decl (claim (:layer/type entity) :dialog.layer/type) (claim (:n/fill* integer) :app.n/fill) (claim (:n/next* entity) :app.n/next) '+' '.join(f'(claim (:n/{s}* integer) :app.n/{s})' for s in SRC)+' '+' '.join(f'(claim (:h/{i}* integer) :demo.h/{i})' for i in 'rqde')+'\n---\n(assert (memory:a :layer/type :branch)) (assert (memory:b :layer/type :branch))\n---\n!stack\n---\n'
# member: (kind, rel, ent, val) kind '+','-' ; ent 't'/'u' ; val 'x','_'  ; next: ('+','next','t','u')
def rules(r):
    mutual=r.random()<.3; R=[]
    def extra(ents):
        m=[]
        for _ in range(r.choice([0,0,1,1,2])):
            m.append((r.choice('+++-') if True else '+',r.choice(SRC),r.choice(ents),r.choice('xx_')))
        return m
    for _ in range(r.choice([1,2,2,3])): R.append(('r',[('+',r.choice(SRC),'t','x')]+extra('t')))
    R.append(('r',[('+','next','t','u'),('+','q' if mutual else 'r','u','x')]+extra('tu')))
    if mutual:
        R.append(('q',[('+','r',*r.choice([('t','x')]))]+extra('t')))
        if r.random()<.5: R.append(('q',[('+',r.choice(SRC),'t','x')]+extra('t')))
    if r.random()<.3: R.append(('r',[('+','next','t','u'),('+','r','u','x'),('+','r' if not mutual else 'q','t','x' if r.random()<.6 else '_')]))
    return R,mutual
def show(x,r,sh=True):
    h,ms=x; ms=ms[:]
    if sh: r.shuffle(ms)
    ms=[m for m in ms if m[0]=='+']+[m for m in ms if m[0]=='-'] if not sh else ms
    def one(m):
        rel='n/'+m[1] if m[1] in SRC+['next'] else 'h/'+m[1]
        v='_' if m[3]=='_' else '?'+m[3]
        s=f'(?{m[2]} :{rel}* {v} :in _)'; return s if m[0]=='+' else f'(unless {s})'
    return f'(deduce (?t :h/{h}* ?x) {" ".join(one(m) for m in ms)})'
def derive(R,facts):
    # facts: {(rel,e,v,l):edition}; newest copy of each (rel,e,v)
    T={}
    best={}
    for (rel,e,v,l),t in facts.items():
        if (rel,e,v) not in best or best[rel,e,v][0]<t: best[rel,e,v]=(t,l)
    B={}
    for (rel,e,v),(t,l) in best.items(): B.setdefault((rel,e),[]).append((v,t,frozenset() if l==':memory' else frozenset([l])))
    dirty=True
    while dirty:
        dirty=False
        I={}
        for (rel,e,x),ds in T.items(): I.setdefault((rel,e),[]).extend((x,t,ls) for t,ls in ds)
        look=lambda rel,e:(B if rel in SRC+['next'] else I).get((rel,e),[])
        for h,ms in R:
            pos=sorted([m for m in ms if m[0]=='+'],key=lambda m:(m[2]!='t',)); pos=[m for m in pos if m[1]=='next']+[m for m in pos if m[1]!='next']; neg=[m for m in ms if m[0]=='-']
            for e in E:
                st=[({'t':e},-1,frozenset())]
                for _,rel,en,va in pos:
                    n=set()
                    for b,t,ls in st:
                        for v,t2,l2 in look(rel,b[en]):
                            if va=='_': n.add((tuple(sorted(b.items())),t,ls|l2)); continue
                            if va in b and b[va]!=v: continue
                            c=dict(b); c[va]=v; n.add((tuple(sorted(c.items())),max(t,t2) if va=='x' else t,ls|l2))
                    st=[(dict(b),t,ls) for b,t,ls in n]
                for b,t,ls in st:
                    if any((va=='_' and look(rel,b[en])) or (va!='_' and any(v==b['x'] for v,_,_ in look(rel,b[en]))) for _,rel,en,va in neg): continue
                    s=T.setdefault((h,e,b['x']),set())
                    if (t,ls) not in s: s.add((t,ls)); dirty=True
    return T
def chosen(ds):
    m=max(t for t,_ in ds); c=[ls for t,ls in ds if t==m]; k=min(map(len,c)); return {next(iter(ls)) if len(ls)==1 else ':memory' if not ls else None for ls in c if len(ls)==k}
class State:
    # a commit to a layer counts there and in the primary, which keeps its pointer
    def __init__(s): s.p=4; s.c={'memory:a':0,'memory:b':0}
    def next(s,l,k=1):
        s.p+=k
        if l!=':memory': s.c[l]+=k
        return s.p if l==':memory' else s.c[l]
def plan(W,r):
    st=State(); F=[]; E=[]
    for op,f in W:
        l=f[3]; at=st.p if l==':memory' else st.c[l]; k=0
        if r.random()<.6 and E: k=max(0,max(E)+3-at-1)
        while any(abs(at+k+1-e)<2 for e in E): k+=1
        F.append(k); E.append(st.next(l,k+1))
    return F,E
def gen(seed,n,out,steps=11):
    r=random.Random(seed);o='';M=[]
    for i in range(n):
        R,mut=rules(r); W=[]; have=set()
        for k in range(steps+8):
            if have and r.random()<(.12 if k<8 else .4): f=r.choice(sorted(have)); W.append(('retract',f)); have.discard(f)
            else:
                if have and r.random()<.3: g=r.choice(sorted(have)); f=(g[0],g[1],g[2],r.choice(L))
                elif r.random()<.4: f=('next',r.choice(E),r.choice(E),r.choice(L))
                else: f=(r.choice(SRC),r.choice(E),r.choice([1,1,2]),r.choice(L))
                if f in have: continue
                W.append(('assert',f)); have.add(f)
        fills,eds=plan(W,r)
        for t in 'ab':
            rr=R[:]
            if t=='b': r.shuffle(rr)
            c=[]; ed=eds; st=State()
            split=r.randrange(0,9)
            q=['(select (?a :h/r* ?x))','(select (?a :h/r* ?x :in ?l))','(select (?a :h/r* ?x :in memory:a))','(select (?a :h/r* ?x :in _))','(select (?a :h/p* {:x ?x :l ?l}))','(select (?a :h/d* ?x :in ?l))','(select (?a :h/e* ?x))']+(['(select (?a :h/q* ?x))'] if mut else [])
            for j,(op,f) in enumerate(W):
                l=f[3]; k=fills[j]
                if k: c.append(f'!fill {l} {k}')
                c.append(f'({op} ({f[1]} :n/{f[0]}* {f[2]} :in {l}))')
                if j==split: c.append('!watch\n'+'\n'.join(q))
                c.append(q[4])
            body=' '.join(show(x,r) for x in rr)+' (deduce (?t :h/d* ?x) (?t :h/r* ?x :in _)) (deduce (?t :h/e* ?x) (?t :h/r* ?x))'
            o+=f'## {t}{i}\n'+D+body+'\n---\n(concept (?a :h/p* {:x ?x :l ?l}) (?a :h/d* ?x :in ?l))\n---\n'+'\n---\n'.join(c)+'\n'
        M.append(dict(R=R,W=W,ed=ed,mut=mut))
    open(out+'.txt','w').write(o);json.dump(M,open(out+'.json','w'))
def cmp(out,tree,show_n=3):
    M=json.load(open(out+'.json'));C={};X={}
    def n(k,*x): C[k]=C.get(k,0)+1; X.setdefault(k,[]).append(x)
    for s in ('\n'+open(f'{out}.{tree}.out').read()).split('\n## ')[1:]:
        h=s.split('\n',1)[0]; m=M[int(h[1:])]
        for l in s.split('\n'):
            if 'STALE' in l: n('STALE',h,l.strip()[:300])
            if 'REPORT' in l: n('REPORT differs',h,l.strip()[:300])
            if '     ok' in l: n('standing ok')
            if 'ERR' in l or 'REFUSED' in l or 'FAILED' in l: n('ERROR',h,l[:260])
        blocks=re.split(r'^  \[',s,flags=re.M)[1:]; P=[b for b in blocks if b.startswith('(select (?a :h/p*')]
        if len(P)!=len(m['W']): n('SHORT',h,len(P),len(m['W'])); continue
        facts={}
        for j,((op,f),t,b) in enumerate(zip(m['W'],m['ed'],P)):
            f=tuple(f)
            if op=='assert': facts[f]=t
            else: facts.pop(f,None)
            T=derive([(a,[tuple(z) for z in ms]) for a,ms in m['R']],facts)
            want={(e,x):chosen(ds) for (rel,e,x),ds in T.items() if rel=='r'}
            line=b.split('\n',1)[0].split('] => ',1)[1]
            got={}
            for e,z in re.findall(r'\((\S+) :h/p\* \{(.*?)\}\)',line): got.setdefault((e,int(re.search(r':x (\d+)',z)[1])),set()).add(re.search(r':l ([\w:]+)',z)[1])
            for k in set(want)|set(got):
                w,g=want.get(k),got.get(k)
                if w is None: n('ROW NOT DERIVED',h,j,k,g); continue
                if None in w: n('no one layer, left out' if g is None else 'PLACED THOUGH IN NO ONE LAYER',h,j,k,g,sorted((t,sorted(l)) for t,l in T['r',*k])); continue
                if g is None: n('ROW MISSING',h,j,k,w,sorted((t,sorted(l)) for t,l in T['r',*k])); continue
                if len(ds:=T['r',*k])>1 and len({l for _,l in ds})>1: n('placed right, several places held' if g<=w and len(g)==1 else '-')
                n('placed right' if len(g)==1 and g<=w else 'PLACED WRONG',h,j,k,'got',sorted(g),'want',sorted(w),sorted((t,sorted(l)) for t,l in ds))
            if ('said' in b)!=any(None in w for w in want.values()): n('SAID DIFFERS',h,j,b[:300],{k:w for k,w in want.items() if None in w})
    for k in sorted(C):
        print(C[k],k)
        if re.search('STALE|[A-Z]{4}',k): [print('    ',str(x)[:420]) for x in X[k][:int(show_n)]]
(gen(int(sys.argv[2]),int(sys.argv[3]),sys.argv[4]) if sys.argv[1]=='gen' else cmp(*sys.argv[2:]))
