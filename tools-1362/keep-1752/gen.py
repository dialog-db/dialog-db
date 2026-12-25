import os
DIV=os.environ.get('DIV')
import random,sys,itertools
CL='''D (claim (:k/a any) :demo.k/a) (claim (:k/b any) :demo.k/b) (claim (:k/m* any) :demo.k/m) (claim (:k/log {text any}) :demo.k.log) (claim (:k/rec {:a any :b any}) :demo.k/rec) (claim (:k/opt {:a any :b (option any)}) :demo.k/opt) (claim (:k/t text) :demo.k/t) (claim (:k/z natural) :demo.k/z) (claim (:k/n natural) :demo.k/n) (claim (:k/f float) :demo.k/f)
D (concept (?s :k/con {:x ?x :y ?y}) (?s :k/a ?x) (?s :k/b ?y))
D (deduce (?s :k/der* ?x) (?s :k/a (integer ?x))) (claim (:k/der* any) :demo.k/der)'''.split('\n')
CL[2]='D (claim (:k/der* any) :demo.k/der) (deduce (?s :k/der* ?x) (?s :k/a (integer ?x)))'
V=['0','1','2','3','-1','-2','1.5','2.0','0.5','-1.5']
def facts(r):
    o=[]
    for e in('e:1','e:2','e:3','e:4'):
        o.append(f'D (assert ({e} :k/z 1)) (assert ({e} :k/a {r.choice(V)})) (assert ({e} :k/b {r.choice(V)})) (assert ({e} :k/t "{"abcd"[:r.randint(1,4)]}")) (assert ({e} :k/n {r.randint(0,3)})) (assert ({e} :k/f {r.choice(["0.5","1.0","2.0","-1.5"])}))')
        for k in('x','y'):
            if r.random()<.6: o.append(f'D (assert ({e} :k/log {{"{k}" {r.choice(V)}}}))')
            if r.random()<.6: o.append(f'D (assert ({e} :k/m* {r.choice(V)}))')
        o.append(f'D (assert ({e} :k/rec {{:a {r.choice(V)} :b {r.choice(V)}}}))')
        o.append(f'D (assert ({e} :k/opt {{:a {r.choice(V)}'+(f' :b {r.choice(V)}' if r.random()<.5 else '')+'}))')
    return o
def body(r,feed=None,calm=False):
    vs=[]; ps=[]
    def T(): return r.choice(['integer']*5+['natural','float']) if calm else r.choice(['natural','natural','integer','integer','float'])
    def v(new=.6):
        if not vs or r.random()<new: vs.append(f'?v{len(vs)}')
        else: return r.choice(vs)
        return vs[-1]
    def rd(x): return f'({T()} {x})'
    def reads():
        k=r.choice(['raw','log','rec','rec','opt','opt','con','con','m','der','t','fold','n','f'])
        x=v(.75)
        if k=='raw': return f'(_ claim/one {{:the :demo.k/{r.choice("ab")} :of ?s :is {rd(x)}}})'
        if k=='log': return f'(?s :k/log {{{r.choice(["_",chr(34)+"x"+chr(34)])} {rd(x)}}})'
        if k=='rec': return f'(?s :k/rec {{:a {rd(x)} :b {rd(v(.7))}}})'
        if k=='opt': 
            y=v(1); return f'(?s :k/opt {{:a {rd(x)} :b (option {rd(y)})}})' if r.random()<.6 else [f'(?s :k/opt {{:b (option {rd(y)})}})',f'({{:source {y} :fallback {r.choice(["0","4","-1","1.5",x])}}} coalesce {v(1)})',f'(?s :k/a {rd(x)})']
        if k=='con': return f'(?s :k/con {{:x {rd(x)} :y {rd(v(.7))}}})' if r.random()<.6 else f'(?s :k/con {{:x {rd(x)}}})'
        if k=='m': return f'(?s :k/m* {rd(x)})'
        if k=='der': return f'(?s :k/der* {rd(x)})'
        if k=='t': return ['(?s :k/t ?t)',f'(?t text/length {x})']+([rd(x)] if r.random()<.5 else [])
        if k=='fold': return ['(?s :k/z _)',f'(?s :k/m* ({r.choice(["count","count","max","min"])} {x}))']
        if k=='n': return f'(?s :k/n {x})'
        return f'(?s :k/f {x})'
    def add(p): ps.extend(p if isinstance(p,list) else [p])
    if feed: add(f'(?s {feed} {rd(v(1))})')
    for _ in range(r.randint(1,2)): add(reads())
    used=list(vs)
    lit=lambda: r.choice(['1','2','0','-1']) if calm else r.choice(['1','2','0','-1','1.5','-2'])
    for _ in range(r.randint(1,2)):
        f,a,b=r.choice([('sum','of','with'),('product','of','times'),('difference','of','subtract')]+([('quotient','of','by'),('modulo','of','by')]*3 if DIV else []))
        x=r.choice(vs); y=r.choice([lit(),r.choice(vs),r.choice(vs)]); 
        if r.random()<.5: x,y=y,x
        z=v(1) if r.random()<.75 else r.choice(vs)
        ps.append(f'({{:{a} {x} :{b} {y}}} math/{f} {z})'.replace(':a ',':of ') if False else f'({{:{a} {x} :{b} {y}}} math/{f} {z})')
    k=r.random()
    if k<.2: ps.append(rd(r.choice(vs)))
    elif k<.3: ps.append(f'({r.choice(vs)} {r.choice("<>")} {r.choice(["1","0","1.5",r.choice(vs)])})')
    elif k<.4: ps.append(f'({r.choice(vs)} = {r.choice(["1","2","-1","1.5",r.choice(vs)])})')
    if r.random()<.35:
        x=r.choice(vs); ps.append('(unless '+r.choice([f'({x} = {r.choice(["1","2","1.5",r.choice(vs)])})',f'(?s :k/b {x})',f'(?s :k/m* {rd(x)})',f'(?s :k/con {{:y {x}}})',f'({x} > 1)',f'(?s :k/log {{"x" {rd(x)}}})'])+')')
    return list(dict.fromkeys(ps)),vs[-1] if r.random()<.6 else r.choice(vs)
def orders(r,n,k=8):
    a=list(itertools.permutations(range(n))) if n<6 else [tuple(r.sample(range(n),n)) for _ in range(60)]
    base=tuple(range(n)); rest=[x for x in dict.fromkeys(a) if x!=base]; return [base]+[tuple(reversed(base))]*(n>1)+r.sample([x for x in rest if x!=tuple(reversed(base))],min(k-2,max(0,len(rest)-1)))
def case(seed,mode):
    r=random.Random(seed*7+mode); out=['#case %d'%seed]+CL+facts(r); rules=[]
    if mode==0:
        ps,h=body(r); f=r.random()
        head=lambda i: f'(_ claim/many {{:the :demo.out/o{i} :of ?s :is '+(f'(count {h})' if f<.15 else h)+'})'
        for i,o in enumerate(orders(r,len(ps))):
            out.append(f'D (deduce {{:when #{{{" ".join(ps[j] for j in o)}}} :assert #{{{head(i)}}}}})'); out.append(f'S (select (_ claim/many {{:the :demo.out/o{i} :of ?s :is ?r}}))')
        return out,(ps,h)
    a,ha=body(r,':q',mode==2); b,hb=body(r,':p',mode==2); base,hx=body(r,None,mode==2)
    # a cycle: p from q and q from p, and p from facts, bounded by a comparison
    for i in range(6):
        cl=f'D (claim (:p{i}* any) :demo.p/o{i}) (claim (:q{i}* any) :demo.q/o{i})'; out.append(cl)
        for ps,h,o in((base,hx,'p'),(a,ha,'p'),(b,hb,'q')):
            q=list(ps)+[f'({h} < 6)',f'({h} > -6)']; 
            if i: random.Random(seed*31+i*7+len(ps)).shuffle(q)
            q=[x.replace('(?s :q ',f'(?s :q{i}* ').replace('(?s :p ',f'(?s :p{i}* ') for x in q]
            out.append(f'D (deduce {{:when #{{{" ".join(q)}}} :assert #{{(_ claim/many {{:the :demo.{o}/o{i} :of ?s :is {h}}})}}}})')
        out.append(f'S (select (_ claim/many {{:the :demo.p/o{i} :of ?s :is ?r}}))'); out.append(f'S (select (_ claim/many {{:the :demo.q/o{i} :of ?s :is ?r}}))')
    return out,((base,hx),(a,ha),(b,hb))
if __name__=='__main__':
    a,n,m,f=int(sys.argv[1]),int(sys.argv[2]),int(sys.argv[3]),sys.argv[4]
    with open(f,'w') as o:
        for s in range(a,a+n): o.write('\n'.join(case(s,m)[0])+'\n')
