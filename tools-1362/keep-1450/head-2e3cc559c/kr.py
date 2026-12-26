# kr.py live SEED VIEWS STEPS PREFIX       : a file a view for zz_live (FILES, SHOW=1). Rows show an entry's key.
# kr.py lived SEED VIEWS STEPS PREFIX OUT  : judges the page after every write against the facts
# A key and whose log it is in determine the entry, so a row asks every condition on the entry, unless a list inside shows what it leads to.
import sys,random,re,xml.etree.ElementTree as ET,collections
mode,seed,n,steps=sys.argv[1],*map(int,sys.argv[2:5]); pre=sys.argv[5]
A=[f'a:{i}' for i in range(6)]; W=[f'w:{i}' for i in range(3)]; SEC=['s:0','s:1','s:2']; KEYS='cdefg'
def data(r):
    F=set()
    for q in ['page:1']+SEC:
        for k in r.sample(KEYS,r.randint(1,4)): F.add((q,'log',(k,r.choice(A))))
    for s in SEC: F.add(('page:1','has',s))
    for a in A:
        if r.random()<.6: F.add((a,'note','on'))
        if r.random()<.8: F.add((a,'by',r.choice(W)))
        for t in 'xy':
            if r.random()<.4: F.add((a,'tag',a[2:]+t))
        for rel in('to','block'):
            for b in r.sample(A,r.randint(0,2)): F.add((a,rel,b))
    for w in W:
        if r.random()<.6: F.add((w,'note','on'))
        if r.random()<.7: F.add((w,'tag','W'+w[2:]))
    return F
def view(r):
    fam=r.choice(['K','K','K','KM','KS','KS','W'])
    cs=r.sample(['note','nonote','bynote','to'],r.choice([0,1,1,1,2]))
    if 'note' in cs and 'nonote' in cs: cs.remove('nonote')
    ls=r.sample(['tag','x','xt','xtags','otag','count','o'],r.choice([0,1,1,2,2]))
    return dict(fam=fam,sec=r.random()<.35,cs=cs,ls=ls,shareo=r.random()<.5)
def write(v,r):
    vs=[f"?v{i}" for i in range(40)]; r.shuffle(vs); nx=vs.pop; k,m,s=nx(),nx(),nx()
    P=["(?p :z/title ?h)"]; root='?p'
    if v['sec']: P.append(f"(?p :z/has* {s})"); root=s
    P.append(f"({root} :z/log {{{k} {m}}})"); o=None; w=None
    if v['fam']=='W': w=nx(); P.append(f"({m} :z/by {w})"); o=w
    def owner():
        nonlocal o
        if o is None or not(v['shareo'] or v['fam']=='W'): o2=nx(); P.append(f"({m} :z/by {o2})"); o=o or o2; return o2
        return o
    for c in v['cs']:
        if c=='note': P.append(f"({m} :z/note _)")
        if c=='nonote': P.append(f"(unless ({m} :z/note _))")
        if c=='bynote': P.append(f"({owner()} :z/note _)")
        if c=='to': P.append(f"({m} :z/to* {nx()})")
    ls=[]; ul=lambda x:f"[:ul ... #{{{x}}}]"
    for l in v['ls']:
        if l in('tag','count'):
            t=nx(); P.append(f"({m} :z/tag* {t})"); ls.append(ul(f"[:li [:b {t}]]") if l=='tag' else f"[:s (count {t})]")
        if l in('x','xt','xtags'):
            x=nx(); P.append(f"({m} :z/block* {x})")
            if l!='x': t=nx(); P.append(f"({x} :z/tag* {t})")
            ls.append(ul(f"[:li [:b {x}]]" if l=='x' else f"[:li [:b {x}] {ul(f'[:li [:b {t}]]')}]" if l=='xt' else f"[:li [:b {t}]]"))
        if l in('otag','o'):
            q=owner()
            if l=='o': ls.append(ul(f"[:li [:b {q}]]"))
            else: t=nx(); P.append(f"({q} :z/tag* {t})"); ls.append(ul(f"[:li [:b {t}]]"))
    L=' '.join(ls)
    if v['fam']=='K': row=f"#{{[:li [:b {k}] {L}]}}"
    if v['fam']=='KM': row=f"#{{[:li [:b {k}] [:i {m}] {L}]}}"
    if v['fam']=='KS': row=f"{{{k} [:li [:b {k}] {L}]}}"
    if v['fam']=='W': row=f"#{{[:li [:b {w}] {ul(f'[:li [:b {k}] {L}]')}]}}"
    b=f"[:ul ... {row}]"
    if v['sec']: b=ul(f"[:li [:b {s}] {b}]")
    r.shuffle(P); return ' '.join(P)+f" (?view = [:main {b}])"
def want(v,F):
    ix=collections.defaultdict(set); [ix[a,x].add(b) for a,x,b in F]
    ul=lambda i:('ul',tuple(sorted(i,key=str))); li=lambda t,*k:('li',t)+k
    # An owner the row's own list shows is that list's to ask of.
    shown='o' in v['ls'] and v['shareo'] and v['fam']!='W'
    def holds(m):
        for c in v['cs']:
            if c=='note' and not ix[m,'note'] or c=='nonote' and ix[m,'note'] or c=='to' and not ix[m,'to']: return False
            if c=='bynote' and not shown and not any(ix[o,'note'] for o in ix[m,'by']): return False
        return True
    def lists(m):
        out=[]
        for l in v['ls']:
            tags=lambda q:[li(t) for t in ix[q,'tag']]
            if l=='tag': out.append(ul(tags(m)))
            if l=='count': out.append(('s',str(len(ix[m,'tag']))))
            if l=='x': out.append(ul(li(x) for x in ix[m,'block']))
            if l=='xt': out.append(ul(li(x,ul(tags(x))) for x in ix[m,'block']))
            if l=='xtags': out.append(ul(li(t) for t in {t for x in ix[m,'block'] for t in ix[x,'tag']}))
            os=[o for o in ix[m,'by'] if not(shown and 'bynote' in v['cs']) or ix[o,'note']]
            # A tag is asked of an owner where the list beside shows it.
            if l=='o': out.append(ul(li(o) for o in os if not(v['shareo'] and 'otag' in v['ls']) or ix[o,'tag']))
            if l=='otag': out.append(ul(li(t) for o in os for t in ix[o,'tag']))
        return out
    def rows(root):
        E=[(k,m) for k,m in ix[root,'log'] if holds(m)]
        # An entry at two keys stands once where the row shows it or is spread by the key: at its least key.
        if v['fam'] in('KM','KS'):
            least={}
            for k,m in sorted(E): least.setdefault(m,k)
            E=[(k,m) for m,k in least.items()]
        if v['fam']=='W': return ul(li(w,ul(li(k,*lists(m)) for k,m in E if w in ix[m,'by'])) for w in {w for _,m in E for w in ix[m,'by']})
        return ul(li(k,*([('i',m)] if v['fam']=='KM' else []),*lists(m)) for k,m in E)
    return ul(li(s,rows(s)) for s in ix['page:1','has']) if v['sec'] else rows('page:1')
ix_has=lambda f:[y[2] for y in f if y[:2]==('page:1','has')]
F=data(random.Random(seed)); r=random.Random(seed+1); V=[view(r) for _ in range(n)]
st=lambda x:x if x in('by','note','log') else x+'*'; vl=lambda x,b:'{"%s" %s}'%b if x=='log' else chr(34)+b+chr(34) if x in('tag','note') else b
say=lambda f:f'({f[0]} :z/{st(f[1])} '+vl(f[1],f[2])+')'
def nf(e):
    if e.tag=='ul': return('ul',tuple(sorted((nf(x) for x in e),key=str)))
    if e.tag in('s','i'): return(e.tag,e.text)
    return('li',e[0].text)+tuple(nf(x) for x in e[1:])
def writes(i):
    q=random.Random(seed*77+i); f=set(F); out=[]
    for _ in range(steps):
        d=[]
        for _ in range(q.choice([1,1,2,3])):
            old=sorted(f,key=str)
            if q.random()<.45: x=q.choice(old); f.discard(x); d.append(f'(retract {say(x)})'); continue
            a=q.choice(A); s=q.choice(['page:1']+SEC)
            x=q.choice([(s,'log',(q.choice(KEYS),a)),(s,'log',(q.choice(KEYS),a)),(a,'by',q.choice(W)),(q.choice([a,a,q.choice(W)]),'note','on'),(a,'tag',a[2:]+q.choice('xyz')),(a,q.choice(['to','block']),q.choice(A)),('page:1','has',q.choice(SEC))])
            if x[1]=='by': f={y for y in f if y[:2]!=x[:2]}
            if x[1]=='log': f={y for y in f if not(y[:2]==x[:2] and y[2][0]==x[2][0])}
            f.add(x); d.append(f'(assert {say(x)})')
        out.append((' '.join(d),frozenset(f)))
    return out
if mode=='live':
    for i,v in enumerate(V): open(f'{pre}{i}','w').write('\n'.join([write(v,random.Random(seed*1000+i)),'(assert (page:1 :z/title "T")) '+' '.join(f'(assert {say(f)})' for f in sorted(F,key=str))]+[d for d,_ in writes(i)])+'\n')
else:
    c=collections.Counter(); bad=[]; blocks={}; cur=[]
    for l in open(sys.argv[6],errors='replace'):
        if l.startswith('  '): cur.append(l)
        elif l.startswith('LIVE '):
            f=l.split()[1]
            if f.startswith(pre): blocks[int(f[len(pre):])]=(cur,l)
            cur=[]
    for i,v in enumerate(V):
        if i not in blocks: c['no answer']+=1; continue
        cur,l=blocks[i]; c[l.split()[2]]+=1; prev=None; kind=f"{v['fam']}{' sec' if v['sec'] else ''} {'+'.join(sorted(v['cs']))} / {'+'.join(sorted(v['ls']))}{' shared' if v['shareo'] else ''}"
        if l.split()[2]!='SAME': bad.append((l.split()[2],i,l[-250:],'','',kind))
        for (d,f),h in zip([('',F)]+writes(i),cur):
            if '<main' not in h: c['no page']+=1; continue
            h=re.sub('<!--.*?-->','',h[h.index('<main'):]); g=nf(ET.fromstring(h)[0]); w=want(v,f); 
            if g!=w and v['fam']=='KM':
                loose=lambda x:('li','*')+x[2:] if len(x)>2 and x[0]=='li' and x[2] and x[2][0]=='i' else tuple(loose(y) if isinstance(y,tuple) else y for y in x)
                so=lambda x:x if not x else (x[0],tuple(sorted((so(y) for y in x[1]),key=str))) if x[0]=='ul' else tuple(so(y) if isinstance(y,tuple) else y for y in x)
                if so(loose(g))==so(loose(w)): c['right but for a key that is not the least']+=1; prev=w; continue
            c['right' if g==w else 'WRONG']+=1; c['changed']+=(prev is not None and w!=prev); prev=w
            if g!=w:
                E=[m for q in({'page:1'}|{s for s in ix_has(f)}) for m in [y[2][1] for y in f if y[:2]==(q,'log')]]
                two=any(len({y[2][0] for y in f if y[:2]==(q,'log') and y[2][1]==m})>1 for q in [y[0] for y in f if y[1]=='log'] for m in A)
                bad.append((('two keys ' if two else 'ONE KEY ')+v['fam']+' cond' * bool(v['cs']),i,d,w,g,kind)); break
    print(dict(c)); k=collections.Counter(b[0] for b in bad); print(*k.most_common(12),sep='\n')
    for b in [b for b in bad if not b[0].startswith('two keys K')][:3]: print('\n view',b[1],b[5],'after',b[2],'\n want',b[3],'\n got ',b[4])
