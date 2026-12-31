# table.py: the budget of both, by who asks for the work. Times from the light traces, shares from the profiler's.
import sys; sys.argv=['x']
import glob
from samples import *
from budget import budget
CAT=[('commits',r'TransactionCommit|invoke::publish|batch::mint'),
('0.5 check',r'tonk_migration|::moving::|migrate|ProfileUpgrade|tonk_schema::upgrade'),
('library',r'ProfileLibraryCache|router::library::|prepare_profile_library|dialog_reactor::installs|install_seed|schedule_seed|library_claims'),
('Q',r'drawn_view|router::query|router::evaluate|::settle|tonk_document|subscribe|run_scheduled_polls|dialog_notation|subscription'),
('open',r'Registry|peer::open|mount|::acquire|LoadRepository|OpenBranch|PeerBuilder|open_system|router::account|router::profiles|get_repository|router::remotes|router::sync|adopt|onboarding|members|invite|router::session')]
def cat(s):
    j='\n'.join(s)
    for n,r in CAT:
        if re.search(r,j):
            if n!='Q': return n
            if re.search(r'kept::compiled|from_branch::keep',j): return 'Q views compiled'
            if re.search(r'dialog_query::rule::|RuleCache|DeductiveRule|assemble_bundle|resolve_bundle|resolve_rules|ConceptRules',j): return 'Q rules read and typed'
            if re.search(r'dialog_notation::(?!view::(leveled|mount|followed))|tonk_notation|tonk_analyzer',j): return 'Q text parsed and checked'
            return 'Q run'
    if s[-1] in('(program)','(idle)','(garbage collector)'): return 'native'
    if not re.search(r'::',j): return 'files and requests (JS)'
    return 'other wasm'
def side(V,w):
    N=namer(w); X=C.defaultdict(float); K=C.Counter(); un=C.Counter()
    for f in sorted(glob.glob(f'tb.c*.{V}.0.json')):
        for p,q,d,s in samples(f,N):
            if q=='gc' or s[-1]=='(idle)': continue
            c=cat(s); X[p,q,c]+=d; K[p,q]+=d
            if c=='other wasm': un[p,[re.sub('::<.*','',n) for n in s if '::' in n and not re.search('js_sys|wasm_bindgen',n)][:1].__str__()[:120]]+=d/6
    A=[budget(f)[1] for f in sorted(glob.glob(f'tb.l*.{V}.0.json'))]; B={k:S.mean(a[k] for a in A) for k in A[0]}
    R=C.defaultdict(lambda:[0,0])
    for (p,q,c),v in X.items(): R[p,c][q=='compile']+=B[p,q]*v/K[p,q]
    for p in('start','program','activate','page'):
        for q in('gc','pages only','nobody'): R[p,q][0]=B[p,q]
    return R,B,un
M,mb,mu=side('main1','dist-maing/worker_bg.wasm'); Q,qb,qu=side('p6','dist-n1g/worker_bg.wasm')
if __name__=='__main__':
    tm=tq=0
    for p in('start','program','activate','page'):
        print('== %s: 0.5 %d, 0.6 %d'%(p,mb[p,'total'],qb[p,'total']))
        ks=sorted({c for (x,c) in list(M)+list(Q) if x==p},key=lambda c:-(sum(M[p,c])+sum(Q[p,c])))
        for c in ks: m,q=M[p,c],Q[p,c]; tm+=sum(m); tq+=sum(q); print('  %-28s 0.5 %4d (compile %3d)   0.6 %4d (%3d)   %+d'%(c,sum(m),m[1],sum(q),q[1],sum(q)-sum(m)))
    print('sum',tm,tq); print('both phases')
    for c in sorted({c for _,c in list(M)+list(Q)}): f=lambda R:[sum(R[p,c][i] for p in('start','program','activate','page')) for i in(0,1)]; m,q=f(M),f(Q); print('  %-28s %4d (%3d) %4d (%3d) %+d'%(c,sum(m),m[1],sum(q),q[1],sum(q)-sum(m)))
    for u in(mu,qu): print([(k,round(v)) for k,v in u.most_common(9)])
