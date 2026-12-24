# nested.py CASES FACTS OUT [SHOW]: each drawn view of one list, or of lists one inside the other,
# against the nested page its premises mean. CASES: a body a line, or id<TAB>body.
import sys,re,collections
def toks(t): return re.findall(r'"[^"]*"|#\{|[()\[\]{}]|[^\s()\[\]{}"#]+',t)
def parse(t):
    st=[[]]
    for x in toks(t):
        if x in('(','[','{','#{'): st.append([x])
        elif x in(')',']','}'): y=st.pop(); st[-1].append(y)
        else: st[-1].append(x)
    return st[0]
ONE={'title','by','inside','name','note'}; ENT={'has*','to*','block*','by','inside'}
isv=lambda x:isinstance(x,str) and x.startswith('?')
def readfacts(path):
    F=collections.defaultdict(set)
    for a in parse(open(path).read()):
        of,rel,v=a[2][1:4]; rel=rel[3:]
        F[rel].add((of,v[1].strip('"'),v[2]) if rel=='log' else (of,v.strip('"')))
    for rel in F:   # one value a subject: more than one in the facts is not modelled
        if rel in ONE and len({x[0] for x in F[rel]})<len(F[rel]): F['?many'].add(rel)
    return F
def bind(e,pairs):
    e=dict(e)
    for t,v in pairs:
        if t=='_': continue
        if isv(t):
            if e.setdefault(t,v)!=v: return None
        elif t.strip('"')!=v: return None
    return e
def match(F,p,e):
    if p[2]==':z/log': return [x for a,k,b in F['log'] if (x:=bind(e,[(p[1],a),(p[3][1],k),(p[3][2],b)])) is not None]
    return [x for a,b in F[p[2][3:]] if (x:=bind(e,[(p[1],a),(p[3],b)])) is not None]
def solve(F,prem):
    todo=[p for p in prem if p[1]!='unless']; neg=[p[2] for p in prem if p[1]=='unless']; envs=[{'?p':'page:1'}]
    while todo:
        if not envs: return []
        have=set(envs[0])
        def cost(p):
            if p[2] in('=','text/length'): return 0 if (p[3] if p[2]=='=' else p[1]) in have else 99
            return 1 if p[1] in have else 2 if any(v in have for v in (p[3][1:] if isinstance(p[3],list) else [p[3]])) else 50
        p=min(todo,key=cost); todo.remove(p); out=[]
        for e in envs:
            if p[2]=='=': out+=[x] if (x:=bind(e,[(p[1],e[p[3]])])) else []
            elif p[2]=='text/length': out+=[x] if (x:=bind(e,[(p[3],str(len(e[p[1]])))])) else []
            else: out+=match(F,p,e)
        envs=[dict(t) for t in {tuple(sorted(e.items())) for e in out}]
    return [e for e in envs if not any(match(F,n,e) for n in neg)]
def pvars(p): return [v for v in ([p[1]]+(p[3][1:] if isinstance(p[3],list) else [p[3]])) if isv(v)]
def parts(m):   # markup -> what the row shows, the lists in it, whether it counts
    show=[];kids=[];count=False
    for x in m[1:]:
        if not isinstance(x,list): continue
        if x[1]==':b': show.append(x[2])
        elif x[1]==':s': count=True
        elif x[1] in(':ul',':ol'): c=x[3]; s,k,n=parts(c[-1]); count|=n; kids.append((c[1] if c[0]=='{' else None,s,k))
    return show,kids,count
def shown(kids): return {v for key,s,k in kids for v in list(s)+([key] if key else [])+list(shown(k))}
class Unmodelled(Exception): pass
def levels(prem,show,kids,beside=()):   # per level: (shown, identity, positions shown as *)
    pos=[p for p in prem if p[1]!='unless']; logs=[p for p in pos if p[2]==':z/log']
    ents={'?p'}|{v for p in pos if p[2].startswith(':z/') for v in [p[1]]+([p[3][2]] if p[2]==':z/log' else [p[3]] if p[2][3:] in ENT else []) if isv(v)}
    def close(s):   # what these variables determine
        s=set(s)
        while True:
            n=len(s)
            for p in pos:
                if p[2]==':z/log': s|={p[3][2]} if {p[1],p[3][1]}<=s else set()
                elif p[2]=='=': s|={p[1],p[3]} if s&{p[1],p[3]} else set()
                elif p[2]=='text/length' or p[2][3:] in ONE: s|={p[3]} if p[1] in s else set()
            if len(s)==n: return s
    def hold(v,seen=()):
        if v in seen: return set()
        o=set()
        for p in pos:
            if p[2]==':z/log' and p[3][1]==v: o.add(p[1])
            elif p[2]=='=' and v in(p[1],p[3]): w=p[3] if v==p[1] else p[1]; o|={w}|hold(w,seen+(v,))
            elif p[2]=='text/length' and p[3]==v: o|={p[1]}|hold(p[1],seen+(v,))
            elif p[2].startswith(':z/') and p[3]==v and v not in ents: o.add(p[1])
        return o
    def ways(src,dst,stop):   # variables inside a way from src to dst, each premise and variable once
        found=set()
        def go(v,used,path):
            for i,p in enumerate(pos):
                if i in used or v not in pvars(p): continue
                for w in pvars(p):
                    if w==v or w in path: continue
                    if w in dst: found.update(path[1:])
                    elif w not in stop: go(w,used|{i},path+[w])
        for a in src: go(a,frozenset(),[a])
        return found
    chain=[(None,show)]; q=kids
    while q:
        if len(q)>1: raise Unmodelled('lists beside each other')
        chain.append((q[0][0],q[0][1])); q=q[0][2]
    own=[]
    for key,sh in chain: own.append(set(sh)|({key}|{p[3][2] for p in logs if p[3][1]==key} if key else set()))
    out=[];above={'?p'}
    for n,(key,sh) in enumerate(chain):
        inside=set().union(*own[n+1:]) if own[n+1:] else set()
        if n==0:
            if not set(sh)<=close({'?p'}): raise Unmodelled('the root shows several')
            if not shown(beside)<=close({'?p'}): raise Unmodelled('lists beside each other')
            out.append((sh,[],set())); continue
        known=close(above); ids=set(own[n])
        keyvars={p[3][1] for p in logs}
        for v in own[n]:
            if v not in ents and v not in known and v not in keyvars: ids|=hold(v)-inside
        # an entry's key is no identity beside its entry; it brings whose entry it is
        star={p[3][1] for p in logs if p[3][1] in ids and p[3][2] in ids and p[3][2] not in known}
        for v in own[n]&keyvars-known: ids|=hold(v)-inside
        for k in star:
            if any(p[2] in('=','text/length') and k in pvars(p) for p in pos) or sum(k in pvars(p) for p in pos)>1 or any(k in s for i,(_,s) in enumerate(chain) if i!=n): raise Unmodelled('a key left out of identity is read elsewhere')
        ids-=star; ids-=known
        # a hidden variable that the row's own way and that of a list inside both go through tells the row apart
        det=close(above|ids)
        if n+1<len(chain):
            deep=set(own[n+1])
            for v in own[n+1]:
                if v not in ents: deep|=hold(v)
            mine=ways(known,ids,det)-det   # what is determined leads to no new way
            for m in mine:
                if m in inside: continue
                if ways({m},deep-det,det|{m}) or any(m in pvars(p) and set(pvars(p))&(deep-det) for p in pos): ids.add(m)
        out.append((sh,sorted(ids),star)); above|=ids
    return out
def want(L,sols):
    def go(n,envs):
        if n==len(L): return None
        g=collections.defaultdict(list); sh,ids,star=L[n]
        for e in envs: g[tuple(e[v] for v in ids)].append(e)
        rows=[]
        for es in g.values():
            t={tuple('*' if v in star else e[v] for v in sh) for e in es}
            if len(t)>1: raise Unmodelled('a shown value its row does not determine')
            rows.append((t.pop(),go(n+1,es)))
        return tuple(sorted(rows,key=str))
    return go(0,sols)
def tree(h):
    st=[('root',[])]
    for m in re.finditer(r'<(/?)(\w+)>|([^<]+)',h):
        if m[3] is not None: st[-1][1].append(m[3])
        elif m[1]: n=st.pop(); st[-1][1].append(n)
        else: st.append((m[2],[]))
    return st[0][1]
def have(L,h,at=0):
    def row(n,node):
        b=[''.join(c for c in x[1] if isinstance(c,str)) for x in node[1] if x[0]=='b']; l=[x for x in node[1] if x[0] in('ul','ol')]
        t=tuple('*' if v in L[n][2] else x for v,x in zip(L[n][0],b))
        if n+1==len(L): return (t,None)
        k=[r for li in l[at if n==0 else 0][1] if (r:=row(n+1,li))]
        return (t,tuple(sorted(k,key=str))) if k else None   # a row with nothing in it says nothing here
    return tuple(r for x in tree(h.strip()) if (r:=row(0,x)))
def main():
    F=readfacts(sys.argv[2]); ids=[]
    for n,l in enumerate(x for x in open(sys.argv[1]) if x.strip()): a=l.rstrip('\n').split('\t'); ids.append((a[0],a[1]) if len(a)>1 else (str(n+1),a[0]))
    got=re.findall(r'   => (.*)',open(sys.argv[3],errors='replace').read()); C=collections.Counter(); bad=[]
    assert len(got)==len(ids),(len(got),len(ids))
    for (i,b),h in zip(ids,got):
        if h.startswith(('REFUSED','ERR')): C['refused']+=1; continue
        P=parse(b); prem=[p for p in P if p[1]!='?view']; show,kids,count=parts([p for p in P if p[1]=='?view'][0][3])
        try:
            if count: raise Unmodelled('a count')
            if any(p[1]!='unless' and p[2][3:] in F['?many'] for p in prem): raise Unmodelled('facts with two values for one')
            sols=solve(F,prem); each=[]; why=None
            # lists beside each other: each is judged as if it stood alone, where the page fixes all the others show
            for at in range(len(kids)):
                beside=kids[:at]+kids[at+1:]
                try:
                    L=levels(prem,show,[kids[at]],beside)
                    if beside and not sols: raise Unmodelled('lists beside each other, nothing meets all')
                    each.append((want(L,sols),have(L,h,at)))
                except Unmodelled as e: why=e
            if not each: raise why
        except Unmodelled as e: C[f'not judged: {e}']+=1; continue
        k=' (lists beside)' if len(kids)>1 else ''
        if all(w==g for w,g in each): C['right'+k]+=1
        else: C['WRONG'+k]+=1; w,g=next(x for x in each if x[0]!=x[1]); bad.append((i,b,h.strip(),w,g))
    for a,n in sorted(C.items()): print(n,a)
    for x in sorted(bad,key=lambda x:len(x[1]))[:int(sys.argv[4]) if len(sys.argv)>4 else 5]: print('##',x[0],x[1],'got  '+x[2][:500],'want '+str(x[3])[:500],'have '+str(x[4])[:500],sep='\n   ')
main()
