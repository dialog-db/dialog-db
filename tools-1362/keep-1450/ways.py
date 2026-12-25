# ways.py gen SEED VIEWS ORDERS CASES FACTS    rows that two to four ways lead to
# ways.py judge SEED VIEWS ORDERS OUT          against the rule, worked out here
# ways.py live SEED VIEWS STEPS PREFIX         a file a view for zz_live (FILES, SHOW=1): view, facts, a write a line
# ways.py lived SEED VIEWS STEPS PREFIX OUT    judges the page after every write
# A row asks for each way no list inside goes through, and for all where a list
# goes through each. It stands once; a list holds what its way meets for the row.
import sys,random,re,xml.etree.ElementTree as ET,collections
mode,seed,n,orders=sys.argv[1],*map(int,sys.argv[2:5])
def data(r):
    F=set(); E=lambda k,m:[f"{k}:{i}" for i in range(m)]
    S,A,W=E('s',4),E('a',9),E('w',5)
    for s in S[:3]: F.add(('page:1','has',s))
    for q in ['page:1','far:1']+S:
        for rel in ('has','block','to'):
            for a in r.sample(A,r.randint(1,4)):
                if not(q=='page:1' and rel=='has'): F.add((q,rel,a))
    for a in A:
        F.add((a,'by',r.choice(W)))
        for rel in('has','to','block'):
            for x in r.sample(A,r.randint(0,2)): F.add((a,rel,x))
            for x in r.sample(W,r.randint(0,2)): F.add((a,rel,x))
        for t in range(r.randint(0,2)): F.add((a,'tag',f"{a[2:]}{'xy'[t]}"))
        if r.random()<.7: F.add((a,'note','on'))
    for w in W[:4]: F.add((w,'name','N'+w[2:]))
    return F
def view(r):
    sec=r.random()<.4; ways=[]
    for i in range(r.choice([2,2,2,3,3,4])):
        L=r.choice([1,1,2]); rels=[r.choice(('block','to') if not sec else ('has','block','to'))]
        rels+=[r.choice(('has','to')) for _ in range(L-1)]+[r.choice(('by','to','block'))]
        ways.append(dict(rels=rels,note=r.random()<.2 and r.randrange(L),lst=r.choice([None,'id','tag','both','tag']),at=r.randrange(L)))
    return dict(sec=sec,ways=ways,name=r.random()<.4)
def write(v,r):
    vs=[f"?v{i}" for i in range(40)]; r.shuffle(vs); nx=vs.pop; row,nm,s=nx(),nx(),nx()
    P=["(?p :z/title ?h)"]; root='?p'; star=lambda x:x if x in('by','note','name') else x+'*'
    if v['sec']: P.append(f"(?p :z/has* {s})"); root=s
    if v['name']: P.append(f"({row} :z/name {nm})")
    ls=[]
    for w in v['ways']:
        mids=[nx() for _ in w['rels'][:-1]]; ch=[root]+mids+[row]
        P+=[f"({a} :z/{star(x)} {b})" for a,x,b in zip(ch,w['rels'],ch[1:])]
        if w['note'] is not False: P.append(f'({mids[w["note"]]} :z/note "on")')
        if w['lst']:
            m=mids[w['at']]; t=nx()
            if w['lst']!='id': P.append(f"({m} :z/tag* {t})")
            tg=f"[:ul ... #{{[:li [:b {t}]]}}]"
            ls.append(tg if w['lst']=='tag' else f"[:ul ... #{{[:li [:b {m}]{' '+tg if w['lst']=='both' else ''}]}}]")
    rows=f"[:ul ... #{{[:li [:b {nm if v['name'] else row}] {' '.join(ls)}]}}]"
    if v['sec']: rows=f"[:ul ... #{{[:li [:b {s}] {rows}]}}]"
    r.shuffle(P); return ' '.join(P)+f" (?view = [:main {rows}])"
def want(v,F):
    ix=collections.defaultdict(set); [ix[a,x].add(b) for a,x,b in F]
    ul=lambda items:('ul',tuple(sorted(items))); li=lambda t,*k:('li',t)+k
    def paths(root,w):
        ps=[(root,)]
        for x in w['rels']: ps=[p+(b,) for p in ps for b in ix[p[-1],x]]
        return [p for p in ps if w['note'] is False or 'on' in ix[p[1+w['note']],'note']]
    def rows(root):
        al=[paths(root,w) for w in v['ways']]; ends=[{p[-1] for p in ps} for ps in al]
        need=[e for e,w in zip(ends,v['ways']) if not w['lst']] or ends
        out=[]
        for x in set.intersection(*need):
            t=x
            if v['name']:
                if not ix[x,'name']: continue
                t=min(ix[x,'name'])
            k=[]
            for ps,w in zip(al,v['ways']):
                if not w['lst']: continue
                ms={p[1+w['at']] for p in ps if p[-1]==x}
                if w['lst']=='tag': k.append(ul(li(t2) for t2 in {q for m in ms for q in ix[m,'tag']}))
                elif w['lst']=='id': k.append(ul(li(m) for m in ms))
                else: k.append(ul(li(m,ul(li(q) for q in ix[m,'tag'])) for m in ms))
            out.append(li(t,*k))
        return ul(out)
    return ul(li(s,rows(s)) for s in ix['page:1','has'] if s[0]=='s') if v['sec'] else rows('page:1')
F=data(random.Random(seed)); r=random.Random(seed+1); V=[view(r) for _ in range(n)]
C=[write(v,random.Random(seed*1000+i*10+o)) for i,v in enumerate(V) for o in range(orders)]
st=lambda x:x if x in('by','note','name') else x+'*'
say=lambda f:f'({f[0]} :z/{st(f[1])} '+(chr(34)+f[2]+chr(34) if f[1] in('tag','note','name') else f[2])+')'
def nf(e):
    if e.tag=='ul': return('ul',tuple(sorted(nf(x) for x in e)))
    return('li',e[0].text)+tuple(nf(x) for x in e[1:])
def steps(i):   # writes of one or two facts that views of this kind read
    q=random.Random(seed*77+i); f=set(F); out=[]
    for _ in range(orders):
        d=[]
        for _ in range(q.choice([1,1,2])):
            old=sorted(x for x in sorted(f) if x[1]!='name' or q.random()<.3)
            if q.random()<.45: x=q.choice(old); f.discard(x); d.append(f'(retract {say(x)})'); continue
            a='a:%d'%q.randrange(9); w='w:%d'%q.randrange(5); s=q.choice(['page:1','s:0','s:1','s:2'])
            x=q.choice([(s,q.choice(['block','to']),a),(a,'by',w),(a,q.choice(['has','to','block']),w),(a,q.choice(['has','to']),'a:%d'%q.randrange(9)),(a,'tag',a[2:]+q.choice('xyz')),(a,'note','on')])
            if x[1]=='by': f={y for y in f if y[:2]!=x[:2]}
            f.add(x); d.append(f'(assert {say(x)})')
        out.append((' '.join(d),frozenset(f)))
    return out
if mode=='live':
    for i,v in enumerate(V): open(f'{sys.argv[5]}{i}','w').write('\n'.join([write(v,random.Random(seed*1000+i)),'(assert (page:1 :z/title "T")) '+' '.join(f'(assert {say(f)})' for f in sorted(F))]+[d for d,_ in steps(i)])+'\n')
elif mode=='lived':
    c=collections.Counter(); first=[]; got=open(sys.argv[6],errors='replace').read()
    lines=got.split('\n'); blocks={}; cur=[]
    for l in lines:
        if l.startswith('  '): cur.append(l)
        elif l.startswith('LIVE '): blocks[int(re.search(r'(\d+) ',l[5:]).group(1))]=(cur,l); cur=[]
    for i,v in enumerate(V):
        if i not in blocks: c['no answer']+=1; continue
        cur,l=blocks[i]; c[l.split()[2]]+=1; prev=None
        for (d,f),h in zip([('',F)]+steps(i),cur):
            h=re.sub('<!--.*?-->','',h[h.index('<main'):]); g=nf(ET.fromstring(h)[0]); w=want(v,f); c['right' if g==w else 'WRONG']+=1; c['changed']+=(prev is not None and w!=prev); prev=w
            if g!=w: first.append((i,d,w,g)); break
    for a in c.items(): print(a[1],a[0])
    for i,d,w,g in first[:3]: print('\n view',i,'after',d,'\n want',w,'\n got ',g)
elif mode=='gen':
    open(sys.argv[5],'w').write('\n'.join(C)+'\n')
    open(sys.argv[6],'w').write('(assert (page:1 :z/title "T")) '+' '.join(f'(assert ({a} :z/{st(x)} {b if x not in("tag","note","name") else chr(34)+b+chr(34)}))' for a,x,b in sorted(F)))
else:
    G=re.findall(r'   => (.*)',open(sys.argv[5],errors='replace').read()); print(len(G),'of',len(C)); c=collections.Counter(); bad=[]
    for j,g in enumerate(G):
        v=V[j//orders]; k=''.join('L' if w['lst'] else '-' for w in v['ways'])+(' sec' if v['sec'] else '')
        if g.startswith('REFUSED'): c['refused']+=1; c[g[:110]]+=1; continue
        w=want(v,F); ok=nf(ET.fromstring(g)[0])==w; c['right' if ok else 'WRONG']+=1; c['empty' if not w[1] else 'filled']+=1
        if not ok: c['wrong '+k]+=1; bad.append((len(C[j]),j,w,g))
    for a in c.items(): print(a[1],a[0])
    for _,j,w,g in sorted(bad)[:3]: print('\n',j,C[j],'\n want',w,'\n got ',g)
