# keys.py gen SEED COUNT ORDERS OUT [layers] | keys.py judge SEED COUNT ORDERS RESULT [layers]
import random,sys,re,collections
mode,seed,count,orders=sys.argv[1],*map(int,sys.argv[2:5]); LAY=len(sys.argv)>6
C='''(claim (:l/log {text entity}) :eg.l.log) (claim (:l/alt {text entity}) :eg.l.alt) (claim (:l/name text) :eg.l/name) (claim (:l/from text) :eg.l/from) (claim (:p/log entity) :eg.p/log) (claim (:p/logs* entity) :eg.p/logs) (claim (:p/from text) :eg.p/from) (claim (:p/to text) :eg.p/to) (claim (:p/num text) :eg.p/num) (claim (:m/text text) :eg.m/text) (claim (:m/key text) :eg.m/key) (claim (:m/in entity) :eg.m/in) (claim (:m/next* entity) :eg.m/next) (claim (:m/hide text) :eg.m/hide) (claim (:u/reads* entity) :eg.u/reads)'''
ODD=["a","a-b","a.b","a1","ab","b","m","z","n1","n10","n1005a","zz"]; N=60
key=lambda i:f"n{1000+i}"
MANY={'p/logs','m/next','u/reads'}; ENT={'l/log','l/alt','p/log','p/logs','m/in','m/next','u/reads'}; KEYED={'l/log','l/alt'}
def cell(f): return f[:2]+((f[2],) if f[1] in KEYED else (f[2],) if f[1] in MANY else ())
def facts(r):
    F={}
    def put(*f): F[cell(f)]=f
    ms=[f"m:{i}" for i in range(90)]
    for c in range(3):
        for i in range(N):
            if r.random()<.9: put(f"log:{c}",'l/log',key(i),r.choice(ms) if r.random()<.3 else f"m:{(i+c*20)%90}")
            if r.random()<.35: put(f"log:{c}",'l/alt',key(i),r.choice(ms))
        for k in r.sample(ODD,5): put(f"log:{c}",'l/log',k,r.choice(ms))
        put(f"log:{c}",'l/name',f"log {c}"); put(f"log:{c}",'l/from',key(r.randrange(N)))
        put(f"page:{c}",'p/log',f"log:{r.randrange(3)}"); a=r.randrange(N-8)
        put(f"page:{c}",'p/from',key(a)); put(f"page:{c}",'p/to',key(a+r.randrange(1,9))); put(f"page:{c}",'p/num',str(1000+a))
        if r.random()<.7: put("page:all",'p/logs',f"log:{c}")
    for i,m in enumerate(ms):
        put(m,'m/text',f"t{r.randrange(30):02}"); put(m,'m/in',f"log:{r.randrange(3)}")
        if r.random()<.5: put(m,'m/key',key(r.randrange(N)))
        if r.random()<.4: put(m,'m/next',r.choice(ms))
        if r.random()<.2: put(m,'m/hide',"yes")
    for u in range(40): put(f"u:{u}",'u/reads',f"log:{r.choice([0,0,0,1])}")
    return F
def program(r):
    P=[];V={'k','m'}; c=r.choice(['?c']*6+['log:0']); rel='l/log'
    P.append(('f',c,'l/log','?k','?m'))
    nm=r.choice(['none','anyp','page','all','name','member','reads','owner','anyp','page']) if c=='?c' else 'none'
    p='?p'
    if nm=='anyp': P.append(('f','?p','p/log','?c'))
    if nm=='page': P.append(('f','page:1','p/log','?c')); p='page:1'
    if nm=='all': P.append(('f','page:all','p/logs','?c'))
    if nm=='name': P.append(('f','?c','l/name','"log 1"'))
    if nm=='member': P.append(('f','?m','m/in','?c'))
    if nm=='reads': P.append(('f','?u','u/reads','?c'))
    if c=='?c' and r.random()<.15: P.append(('f',r.choice(['?p','?u']),r.choice(['p/logs']),'?c'))
    used=set()
    def bound(sign,var,which):
        k=r.random()
        if k<.5: b='"'+(r.choice([key(r.randrange(N)),key(r.randrange(N))]+[r.choice(ODD+["","n1010!","n1010/x"," ","m"*300])]))+'"'
        elif k<.68: b='?'+which; P.append(('f',p,'p/from' if which=='a' else 'p/to',b))
        elif k<.8: P.append(('f',p,'p/num','?s'+which)); b='?'+which; P.append(('cat','"n"','?s'+which,b))
        elif k<.9: b='?'+which; P.append(('f',c,'l/from',b))
        else: b='?'+which; P.append(('f','?m','m/key',b))
        P.append(('<',var,sign,b) if r.random()<.6 else ('<',b,{'<':'>','<=':'>=','>':'<','>=':'<=','=':'='}[sign],var))
    s=r.random()
    if s<.07: bound('=','?k','a')
    else:
        if s<.75 or s>.95: bound(r.choice(['>=','>=','>']),'?k','a')
        if s>.35: bound(r.choice(['<','<=']),'?k','b')
        if s<.12: P.append(('<','?k','>=','"n1003"'))
    j=r.random()
    if j<.3:
        c2=r.choice([c,c,'log:2','?d']); P.append(('f',c2,r.choice(['l/log','l/alt','l/alt']),r.choice(['?j','?j','?k']),r.choice(['?n','?n','?m'])))
        if '?j' in P[-1]:
            w=r.random()
            if w<.4: P.append(('<','?j',r.choice(['>=','<=','=']),'?k'))
            if w>.25: P.append(('<','?j','>=','"n1050"'))
        if c2=='?d' and r.random()<.7: P.append(('f',r.choice(['page:2','?p']),'p/log','?d'))
    if r.random()<.6: P.append(('f','?m','m/text','?x'))
    if r.random()<.15: P.append(('f','?m','m/key','?k'))
    if r.random()<.2: P.append(('f','?m','m/next','?y'))
    if ('f','?m','m/text','?x') in P and r.random()<.35: P.append(('<','?x','<','"t12"'))
    if r.random()<.2: P.append(('u','?m','m/hide'))
    out=[]
    for q in P:
        if q not in out: out.append(q)
    return out
def vars_(q):
    return [v for v in q if v[0]=='?']
def say(q):
    st=lambda a:a+('*' if a in MANY else '')
    if q[0]=='f':
        if len(q)==5: return f"({q[1]} :{q[2]} {{{q[3]} {q[4]}}})"
        return f"({q[1]} :{st(q[2])} {q[3]})"
    if q[0]=='cat': return f"({{:first {q[1]} :second {q[2]}}} text/concatenate {q[3]})"
    if q[0]=='<': return f"({q[1]} {q[2]} {q[3]})"
    return f"(unless ({q[1]} :{q[2]} _))"
OPS={'<':lambda a,b:a<b,'<=':lambda a,b:a<=b,'>':lambda a,b:a>b,'>=':lambda a,b:a>=b,'=':lambda a,b:a==b}
B=lambda s:s.encode()
def solve(P,F):
    by=collections.defaultdict(list); [by[f[1]].append(f) for f in F.values()]
    val=lambda e,t: e.get(t) if t[0]=='?' else t.strip('"')
    envs=[{}]; todo=list(P); idx={}
    while todo:
        bd=set(envs[0]) if envs else set(v for q in P for v in vars_(q))
        def sc(q):
            free=[v for v in vars_(q) if v not in bd]
            if q[0]=='f': return 3 if len(free)==len(q)-2 else len(free)
            if q[0]=='cat': return 0 if q[2] in bd else 99
            return 0 if not free else 99
        q=min(todo,key=sc); todo.remove(q); new=[]
        if q[0]=='f':
            pos=[i for i,t in enumerate((q[1],)+q[3:]) if t[0]!='?' or t in bd]; kk=(q[2],tuple(pos))
            if kk not in idx:
                d=collections.defaultdict(list); [d[tuple(((f[0],)+f[2:])[i] for i in pos)].append((f[0],)+f[2:]) for f in by[q[2]]]; idx[kk]=d
            T=(q[1],)+q[3:]
            for e in envs:
                for f in idx[kk][tuple(val(e,T[i]) for i in pos)]:
                    n=dict(e); ok=True
                    for t,v in zip(T,f):
                        if t[0]=='?':
                            if n.setdefault(t,v)!=v: ok=False
                    if ok: new.append(n)
        elif q[0]=='cat':
            for e in envs:
                v=val(e,q[1])+val(e,q[2])
                if e.get(q[3],v)==v: new.append({**e,q[3]:v})
        elif q[0]=='<': new=[e for e in envs if OPS[q[2]](B(val(e,q[1])),B(val(e,q[3])))]
        else: new=[e for e in envs if (e[q[1]],q[2]) not in F]
        envs=new
    return envs
def head(P):
    vs=sorted({v for q in P if q[0]!='u' for v in vars_(q)}); return [v for v in vs if v!='?m']
def rows(P,F): 
    h=head(P); return {(e['?m'],)+tuple(e[v] for v in h) for e in solve(P,F)}
def fsay(f,lay=''):
    q=lambda a,v:v if a in ENT else f'"{v}"'
    if len(f)==4: return f'({f[0]} :{f[1]} {{"{f[2]}" {f[3]}}}{lay})'
    return f"({f[0]} :{f[1]}{'*' if f[1] in MANY else ''} {q(f[1],f[2])}{lay})"
def writes(r,F):
    F=dict(F); out=[]
    for _ in range(8):
        docs=[]
        for _ in range(r.choice([1,1,2])):
            k=r.random(); 
            if k<.3: f=(f"page:{r.randrange(3)}",r.choice(['p/from','p/to']),key(r.randrange(N)))
            elif k<.38: f=(f"page:{r.randrange(3)}",'p/num',str(1000+r.randrange(N)))
            elif k<.48: f=(f"page:{r.randrange(3)}",'p/log',f"log:{r.randrange(3)}")
            elif k<.53: f=(f"log:{r.randrange(3)}",'l/from',key(r.randrange(N)))
            elif k<.72: f=(f"log:{r.randrange(3)}",r.choice(['l/log','l/alt']),r.choice([key(r.randrange(N)),r.choice(ODD)]),f"m:{r.randrange(90)}")
            elif k<.8: f=(f"m:{r.randrange(90)}",r.choice(['m/hide','m/text','m/key']),r.choice(['t03','n1020','n1052']))
            else:
                f=r.choice([x for x in F.values() if x[1] in('l/log','l/alt','p/logs','p/log','p/from','m/next')]); del F[cell(f)]; docs.append(('retract',f)); continue
            F[cell(f)]=f; docs.append(('assert',f))
        out.append((docs,dict(F)))
    return out
def layer(f,r,s):  # a list is split between the layers with what its members say
    if f[1] in KEYED or f[0][0]=='m':
        z=(sum(map(ord,f[2])) if f[1] in KEYED else int(f[0][2:]))%3
        return ['',' :in memory:layer-1',' :in memory:layer-2'][z]
    return ''
def worlds():
    for i in range(count):
        r=random.Random(seed*1000+i); F=facts(r); P=program(r); O=[P]
        for _ in range(orders-1): q=P[:]; r.shuffle(q); O.append(q)
        yield i,F,P,O,writes(r,F)
if mode=='gen':
    out=[]
    for i,F,P,O,W in worlds():
        ly=lambda f:layer(f,0,0) if LAY else ''
        b=[f"{i} {'layers' if LAY else ''}",'C '+C,'S','F '+' '.join(f"(assert {fsay(f,ly(f))})" for f in F.values())]
        h=head(P)
        for o,Q in enumerate(O): b.append(f"R (concept (?m :q/r{o}* {{{' '.join(':'+v[1:]+' '+v for v in h)}}}) {' '.join(map(say,Q))})")
        b.append('P')
        for docs,_ in W: b.append('L '+' '.join(f"({a} {fsay(f,ly(f))})" for a,f in docs))
        out.append('\n'.join(b))
    open(sys.argv[5],'w').write('\n==\n'.join(out))
else:
    B_=open(sys.argv[5]).read().split('## ')[1:]; c=collections.Counter(); read=collections.Counter(); shown=0
    for (i,F,P,O,W),b in zip(worlds(),B_):
        assert b.startswith(f"{i} "); h=head(P); w=[rows(P,F)]+[rows(P,f) for _,f in W]
        for l in b.split('\n'):
            l=l.rstrip()
            if l.startswith(('REFUSED','FAILED','NOWRITE')): c[l.split()[0]]+=1; c['x '+l[:140]]+=1
            m=re.match(r'A (\d+) (r\d+) read (\d+) (ok|ERR.*?)(?: (\(.*))?$',l)
            if not m: continue
            s=int(m[1]); got=[]
            for x in (m[5] or '').split(' ; '):
                if not x: continue
                d=dict(re.findall(r':(\w+) ("[^"]*"|[^\s{}]+)',x[x.index('{'):])); got.append((x[1:].split()[0],)+tuple(d[v[1:]].strip('"') for v in h))
            if m[4]!='ok': c['ERR']+=1; c['x '+m[4][:120]]+=1; continue
            ok=set(got)==w[s] and len(got)==len(set(got)); c[('first ' if s==0 else 'live ')+('right' if ok else 'WRONG')]+=1; c['with rows']+=bool(got)
            if not ok and not LAY and shown<4: shown+=1; print('WRONG',i,m[1],m[2],' '.join(map(say,O[int(m[2][1:])])),'\n missing',sorted(w[s]-set(got))[:3],'extra',sorted(set(got)-w[s])[:3], len(got),len(w[s]))
    for a in sorted(c.items()): print(a[1],a[0])
