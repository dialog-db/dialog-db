import random,sys,re,collections
D='!decl (claim (:layer/type entity) :dialog.layer/type) (claim (:n/name* text) :app.n/name) (claim (:n/g* text) :app.n/g) (claim (:n/v* integer) :app.n/v) (claim (:n/w* integer) :app.n/w) (claim (:n/next* entity) :app.n/next) (claim (:n/on* text) :app.n/on) (claim (:h/r* integer) :demo.h/r)\n---\n(assert (memory:a :layer/type :branch)) (assert (memory:b :layer/type :branch))\n---\n!stack\n---\n'
B={ # body members for the fold: group ?g, folded ?n
'stored':['(?t :n/v* ?n :in _)'],
'two bind':['(?t :n/v* ?n :in _)','(?t :n/w* ?n :in _)'],
'recursive':['(?t :h/r* ?n :in _)'],
'recursive and stored':['(?t :h/r* ?n :in _)','(?t :n/w* ?n :in _)'],
'concept of two':['(?t :k/c* {:p ?n :q ?m} :in _)'],
'concept and stored':['(?t :k/c* {:p ?n :q ?m} :in _)','(?t :n/v* ?n :in _)'],
'wild':['(?t :n/v* ?n :in _)','(?t :n/w* _ :in _)'],
'coalesce-ish':['(?t :n/v* ?n :in _)','(unless (?t :n/on* _ :in _))']}
def gen(seed,n,out):
    r=random.Random(seed);o=''
    L=[':memory','memory:a','memory:b',':session']
    for i in range(n):
        k=r.choice(list(B)); f=r.choice(['max','min']); hop=r.random()<.5
        W=[];have=[]
        if r.random()<.8: base=[f'(n:{e} :n/g* "{r.choice("xy" if e>1 else "x")}")' for e in (1,2,3)]
        else: base=[f'(n:{e} :n/g* "x" :in {r.choice(L)})' for e in (1,2,3)]
        for _ in range(12):
            if have and r.random()<.3: x=r.choice(have);have.remove(x);W.append(f'(retract {x})');continue
            a=r.choice(['v','v','w','w','next','on']); l=r.choice(L); e=r.randint(1,3)
            v={'next':f'n:{r.randint(1,3)}','on':'"y"'}.get(a) or str(r.choice([1,2,2]))
            x=f'(n:{e} :n/{a}* {v} :in {l})'
            if x in have or (a=='on' and r.random()<.6): continue
            have.append(x);W.append(f'(assert {x})')
            if r.random()<.3: W.append(f'!fill {r.choice(L[:3])} 5')
        at=r.randrange(len(W))
        for t in 'ab':
            ms=['(?t :n/g* ?g :in _)']+B[k]
            c2=['(?t :n/v* ?p :in _)','(?t :n/w* ?q :in _)']; rs=['(deduce (?t :h/r* ?x) (?t :n/v* ?x :in _))','(deduce (?t :h/r* ?x) (?t :n/w* ?x :in _))','(deduce (?t :h/r* ?x) (?t :n/next* ?u :in _) (?u :h/r* ?x :in _))']
            if t=='b': r.shuffle(ms); r.shuffle(c2); r.shuffle(rs)
            head='(?t :h/f {:g ?g :n (%s ?n)})'%f if not hop else '(?g2 :h/f {:g ?g :n (%s ?n)})'%f
            if hop: ms=[m.replace('?t','?g2') for m in ms]
            qs=['(select (?t :h/f {:g ?g :n ?n} :in ?l))','(select (?t :h/f {:g ?g :n ?n}))','(select (?t :h/z* {:g ?g :n ?n :l ?l}))']
            body=[' '.join(rs),'(concept (?t :k/c* {:p ?p :q ?q}) %s)'%' '.join(c2),'(concept %s %s)'%(head,' '.join(ms)),'(concept (?t :h/z* {:g ?g :n ?n :l ?l}) (?t :h/f {:g ?g :n ?n} :in ?l))']
            o+=f'## {t}{i} {k} {f}\n'+D.replace('(claim (:n/on*','(claim (:n/fill* integer) :app.n/fill) (claim (:n/on*')+'\n---\n'.join(body+[f'(assert {b})' for b in base]+W[:at]+['!watch\n'+'\n'.join(qs)]+W[at:])+'\n'
    open(out,'w').write(o)
def cmp(f):
    P={};C=collections.Counter();ex=[]
    for s in ('\n'+open(f).read()).split('\n## ')[1:]:
        h=s.split('\n')[0]; P[h.split()[0]]=(h,s)
        for l in s.split('\n'):
            for w in ('STALE','REPORT','ERR','REFUSED','FAILED'):
                if w in l: C[w]+=1; C[w]<3 and ex.append((h,l[:260]))
            if ' ok ' in l: C['ok']+=1; C['nonempty']+=('): []' not in l)
    for i in {k[1:] for k in P}:
        a,b=[[l for l in P[t+i][1].split('\n') if re.match(r'\s+(ok|STALE)',l)] for t in 'ab']
        C['same in either order' if a==b else 'ORDER MATTERS']+=1
        if a!=b: d=next(((x,y) for x,y in zip(a,b) if x!=y),None); ex.append((P['a'+i][0],d))
    print(f,dict(C)); [print('  ',str(e)[:600]) for e in ex[:6]]
if sys.argv[1]=='gen': gen(int(sys.argv[2]),int(sys.argv[3]),sys.argv[4])
else: cmp(sys.argv[2])
