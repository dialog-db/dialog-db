# two.py A N OUT: two gathered fields, each by its own way. For each field, the sets of the program's premises
# whose join gives what is drawn in all seven states; then whether one of them is the field's own way:
# the premises that hang on a way from ?p to the field which does not go through the other field.
import sys,re,itertools,collections
src=open('gen.py').read()
i=src.index('        def join(ps):'); j=src.index('        left=list(prem); comps=[]'); J_=src[i:j]; src=src[:i]+src[j:]; src=src.replace('    def ans():\n','\n'.join(l[4:] for l in J_.split('\n'))+'\n    def ans():\n',1)
src=src.replace("    want=[ans()]\n","    import itertools\n    def part():\n        o={}\n        for k in range(1,len(prem)+1):\n            for S_ in itertools.combinations(range(len(prem)),k):\n                rows=join([prem[i] for i in S_]); o[S_]={(p,v):sorted({b[v].lstrip(':') if v in KW else b[v] for b in rows if b['?p']==p}) for p in('page:1','page:2') for v in g if all(v in b for b in rows[:1])}\n        return o\n    want=[ans()]; parts=[part()]\n",1).replace("want.append(ans())","want.append(ans()); parts.append(part())").replace("return out,want,(g,","return out,want,parts,prem,forms,KW,(g,")
exec(src.split("if __name__")[0])
from cmp0 import rd
a,n,f=int(sys.argv[1]),int(sys.argv[2]),sys.argv[3]; RD=rd(f); C=collections.Counter(); shown=collections.Counter()
def own(prem,x,y):
    P=[set(p[1:])-{None} for p in prem]; ok=set()
    def go(v,used,seen):
        if v==x: ok.update(used); return
        for i,s in enumerate(P):
            if i in used or v not in s: continue
            for w in s-seen-{v}:
                if w!=y or w==x: go(w,used+[i],seen|{w})
    for free in(False,True):
        thru=free
        def go(v,used,seen):
            if v==x: ok.update(used); return
            for i,q in enumerate(P):
                if i in used or v not in q or (y in q and not free): continue
                for w in q-seen-{v}: go(w,used+[i],seen|{w})
        go('?p',[],{'?p'})
        if ok: break
    if not ok: return None
    V=set().union(*(P[i] for i in ok)); grow=True; bad={y}
    # what hangs on it and leads to nothing of the other's
    while grow:
        grow=False
        for i,s in enumerate(P):
            if i in ok or y in s or not s&V: continue
            comp={i}; W=s-V; more=True
            while more:
                more=False
                for j,t in enumerate(P):
                    if j not in ok|comp and t&W: comp.add(j); W|=t-V; more=True
            if y in W or any(y in P[j] for j in comp): continue
            ok|=comp; V|=W; grow=True
    return tuple(sorted(ok))
for s in range(a,a+n):
    out,want,parts,prem,forms,KW,(g,w,key)=case(s,1); L=RD.get(s,[])
    if any('!!' in l or 'REFUSED' in l for l in L): C['refused']+=1; continue
    if any('LIVEDIFF' in l or 'FAILED' in l for l in L): C['LIVE']+=1; print(s,'LIVE'); continue
    got=list(zip([l[2:].split(' ; ') for l in L if l.startswith('= ')],[l[5:] for l in L if l.startswith(('view ','live '))]))
    if got==want: C['as both together']+=1; continue
    cand=[]
    for i,(v,fm) in enumerate(zip(g,forms)):
        c=[]
        for S_ in parts[0]:
            good=True
            for (rows,html),pt in zip(got,parts):
                for p in('page:1','page:2'):
                    m=[r for r in rows if p in r]
                    if not m: continue
                    z=pt[S_].get((p,v),[]); z=['"%s"'%x if v in KW else x for x in z]; fs=f':n{i} '+(str(len(z)) if fm=='count' else '#{'+' '.join(z)+'}')
                    if fs+' ' not in m[0] and fs+'}' not in m[0]: good=False
            if good: c.append(S_)
        cand.append(c)
    o=[own(prem,g[0],g[1]),own(prem,g[1],g[0])]
    k='each field its own way' if all(x in c for x,c in zip(o,cand)) else 'some set of premises, not by my rule' if all(cand) else 'NO SET EXPLAINS IT'
    C[k]+=1
    if k[0]!='e' and shown[k]<40: shown[k]+=1; print(s,k,g,' '.join(w[:-1]),'own',o,'fit',[c[:3] for c in cand],prem,got[0])
print(dict(C))
