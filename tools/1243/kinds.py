import re,sys,collections
# rows whose set of layers read differs between held and fresh, per file
def rows(s): return re.findall(r'ConceptConclusion \{ this.*?(?=", "ConceptConclusion|"\]$|"\]\s*$)',s)
def p(r):
    r=r.replace('\\"','"'); b=re.search(r'bindings: (\[.*?\]), claims',r)[1]
    return b,re.search(r'Edition\((\d+)\)',r),re.search(r'layers: Layers\((.*?)\), frame',r)[1]
for f in sys.argv[1:]:
    c=collections.Counter(); ex=[]
    for l in open(f):
        if 'STALE' not in l: continue
        h,fr=l.split(' | held ',1)[1].rstrip('\n').split(' fresh ',1)
        H,F=[{p(r)[0]:p(r) for r in rows(x)} for x in (h,fr)]
        d=[]
        for k in H.keys()&F.keys():
            e=[int(x[1][1]) if x[1] else -1 for x in (H[k],F[k])]
            d.append('held newer' if e[0]>e[1] else 'held older' if e[0]<e[1] else 'same edition')
            if H[k][2]!=F[k][2]: c['layers: '+d[-1]]+=1; ex.append((l[:110],k,H[k][2],e[0],F[k][2],e[1]))
            elif d[-1]!='same edition': c[d[-1]]+=1
    print(f,dict(c)); [print('   ',x) for x in ex[:4]]
