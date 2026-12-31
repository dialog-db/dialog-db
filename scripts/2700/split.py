# split.py <profile>...: the busy time of an opening, each sample counted once, by the innermost rule below that a frame of its stack meets first
import json,sys,re,collections as C
R=[('commits: rules read, decoded, checked',lambda f:f('mint_link') and f('rules::error::judge')),
('commits: the rest',lambda f:f('mint_link')),
('rules asked for by reads: decoded, compiled, checked',lambda f:f('rules::error::judge')),
('views: compiled from their form',lambda f:f('kept::compiled') or f('from_branch::keep')),
('planning',lambda f:f('planner::') or f('DeductiveRule.*::planned') or f('plan_within')),
('views: the question of the page checked',lambda f:f('names::check_on') and f('check_as')),
('views: the rest of the check',lambda f:f('names::check_on')),
('settling, drawing and answering',lambda f:f('settle') or f('leveled') or f('drawn_view')),
('the browser: program, collecting garbage',lambda f:f(r'^\(garbage') ),
('everything else',lambda f:True)]
tot=[]; 
for a in sys.argv[1:]:
    d=json.load(open(a)); p=d['profile']; N={n['id']:n for n in p['nodes']}; par={c:n['id'] for n in p['nodes'] for c in n.get('children',[])}
    memo={}
    def cat(n):
        if n in memo: return memo[n]
        st=[]; m=n
        while m is not None: st.append(N[m]['callFrame']['functionName'] or ''); m=par.get(m)
        s='\n'.join(re.sub(r'\[[0-9a-f]{13,16}\]','',x) for x in st)
        k='idle' if st[0]in('(idle)','(program)') else next(k for k,r in R if r(lambda q:re.search(q,s,re.M)))
        memo[n]=k; return k
    c=C.Counter()
    for s,dt in zip(p['samples'],p['timeDeltas']): c[cat(s)]+=dt/1000
    tot.append((d['ms'],c))
med=lambda v:sorted(v)[len(v)//2]
print('opening',[t[0] for t in tot])
for k in [k for k,_ in R]+['idle']: print('%5.0f  (%s)  %s'%(med([c[k] for _,c in tot]),' '.join('%.0f'%c[k] for _,c in tot),k))
