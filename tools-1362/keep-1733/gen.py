import random,sys,re,json
CL='D (claim (:z/title text) :app.z/title) (claim (:z/log {text entity}) :app.z.log) (claim (:z/kw {keyword entity}) :app.z.kw) (claim (:z/say {text text}) :app.z.say) (claim (:z/name text) :app.z/name) (claim (:z/tag* text) :app.z/tag) (claim (:z/has* entity) :app.z/has) (claim (:z/by entity) :app.z/by)'
E=['page:1','page:2','e:1','e:2','e:3']; T=['"a"','"b"','"c"']; K=[':a',':b',':c']
import os
if os.environ.get('DENSE'): E=['page:1','page:2','e:1','e:2']
R={'log':(T,E[2:]),'kw':(K,E[2:]),'say':(T,T),'name':(None,T),'tag*':(None,T),'has*':(None,E[2:]),'by':(None,E[2:])}
def fact(r,rel=None):
    rel=rel or r.choice(['log','log','log','kw','kw','say','name','tag*','has*','by']); ks,vs=R[rel]
    return (rel,r.choice(E),r.choice(ks) if ks else None,r.choice(vs))
def show(rel,x,k,v): return f'({x} :z/{rel} '+(f'{{{k} {v}}}' if k is not None else v)
class DB:
    def __init__(s): s.l={'branch':{}, 'session':{}}
    def key(s,f): return (f[0],f[1],f[2] if f[2] is not None else (f[3] if f[0].endswith('*') else None))
    def put(s,f,l): s.l[l][s.key(f)]=f
    def drop(s,f,l):
        if s.l[l].get(s.key(f))==f: del s.l[l][s.key(f)]
    def rows(s,rel,any_):
        out=set()
        for l,n in(('branch',':memory'),('session',':session')):
            for k,f in s.l[l].items():
                if f[0]!=rel: continue
                if not any_ and l=='session': continue
                out.add((f[1],f[2],f[3],n if any_ else None))
        return out
def case(seed,two):
    r=random.Random(seed); db=DB(); out=['#case %d'%seed,CL,'D (assert (page:1 :z/title "p")) (assert (page:2 :z/title "q"))']; fs=[]
    for _ in range(r.randint(8,18)): f=fact(r); fs.append(f)
    lay=r.random()<.4
    for f in fs:
        l='session' if lay and r.random()<.3 else 'branch'; db.put(f,l); out.append('D (assert '+show(*f)+(' :in :session' if l=='session' else '')+'))')
    ents=['?p']; texts=[]; keys=[]; ls=[]; prem=[]; vars_=[]; n=0
    def new(p): 
        nonlocal n; n+=1; v=f'?{p}{n}'; vars_.append(v); return v
    for i in range(r.randint(1,4)):
        rel=r.choice(['log','log','kw','say','name','tag*','has*','by']); ks,vs=R[rel]; x=ents[0] if i==0 else r.choice(ents)
        k=None
        if ks: 
            pool=[t for t in keys if t[1]==rel or {t[1],rel}<={'log','say'}]
            if pool and r.random()<.2: k=r.choice(pool)[0]
            elif rel!='kw' and texts and r.random()<.1: k=r.choice(texts)
            else: k=new('k'); keys.append((k,rel))
        pool=ents[1:] if vs is not T else texts
        if pool and r.random()<.25: v=r.choice(pool)
        else:
            v=new('m' if vs is not T else 't'); (ents if vs is not T else texts).append(v)
        l=None
        if lay and r.random()<.4: l=new('l'); ls.append(l)
        prem.append((rel,x,k,v,l))
    ks=[k for k,_ in keys]; g=[]
    if ks and r.random()<.75: g.append(r.choice(ks))
    while len(g)<(2 if two else 1):
        v=r.choice(vars_); 
        if v not in g or len(vars_)==1: g.append(v)
    g=list(dict.fromkeys(g)); forms=[r.choice(['distinct','count']) for _ in g]; w=[show(rel,x,k,v)+(f' :in {l}' if l else '')+')' for rel,x,k,v,l in prem]; r.shuffle(w)
    out.append('D (concept (?p :z/c {'+' '.join(f':n{i} ({f} {v})' for i,(v,f) in enumerate(zip(g,forms)))+'}) (?p :z/title _) '+' '.join(w)+')')
    q='(select (?p :z/c {'+' '.join(f':n{i} ?n{i}' for i in range(len(g)))+'}))'; out.append('S '+q); vi='(view/html (?p :z/v [:p '+' '.join(f'[:b (count {v})]' for v in g)+']) (?p :z/title _) '+' '.join(w)+')'; out.append('D '+vi); out.append('V (select (page:1 :z/v {:html ?h}))')
    KW={k for k,r_ in keys if r_=='kw'}
    def ans():
        def join(ps):
            rows=[{'?p':'page:1'},{'?p':'page:2'}]
            for rel,x,k,v,l in ps:
                F=db.rows(rel,l is not None); nr=[]
                for b in rows:
                    for f in F:
                        c=dict(b); ok=True
                        for a,z in((x,f[0]),(k,f[1]),(v,f[2]),(l,f[3])):
                            if a is None: continue
                            if c.setdefault(a,z)!=z: ok=False; break
                        if ok: nr.append(c)
                rows=nr
            return rows
        left=list(prem); comps=[]
        while left:
            c=[left.pop()]; V=set(c[0][1:])-{None,'?p'}; go=True
            while go:
                go=False
                for q in list(left):
                    if V&(set(q[1:])-{None,'?p'}): c.append(q); left.remove(q); V|=set(q[1:])-{None,'?p'}; go=True
            comps.append((c,V))
        J=[(join(c),V) for c,V in comps]; res=[]; cnt={}
        for p in('page:1','page:2'):
            if any(not any(b['?p']==p for b in rows) for rows,V in J if not V&set(g)): cnt[p]=None; continue
            fs=[]; cnt[p]=[]
            for i,(v,f) in enumerate(zip(g,forms)):
                rows=next(R for R,V in J if v in V); s_=sorted({b[v].lstrip(':') if v in KW else b[v] for b in rows if b['?p']==p}); s_=['"%s"'%x if v in KW else x for x in s_]; cnt[p].append(len(s_)); fs.append(f':n{i} '+(str(len(s_)) if f=='count' else '#{'+' '.join(s_)+'}'))
            res.append(f'({p} :z/c {{'+' '.join(fs)+'})')
        c=cnt['page:1']; return sorted(res) or [''],'' if c is None else '<p>'+''.join('<b>%d</b>'%x for x in c)+'</p>'
    want=[ans()]
    for _ in range(6):
        held=[(f,l) for l in db.l for f in db.l[l].values()]
        if held and r.random()<.5: f,l=r.choice(held); db.drop(f,l); op='retract'
        else: f=fact(r); l='session' if lay and r.random()<.3 else 'branch'; db.put(f,l); op='assert'
        out.append(f'D ({op} '+show(*f)+(' :in :session' if l=='session' else '')+'))'); out.append('S '+q); want.append(ans())
    return out,want,(g,w+[str(len(prem))],any(v in ks for v in g))
if __name__=='__main__':
    a,n,two,f=int(sys.argv[1]),int(sys.argv[2]),int(sys.argv[3]),sys.argv[4]
    with open(f,'w') as o:
        for s in range(a,a+n): o.write('\n'.join(case(s,two)[0])+'\n')
