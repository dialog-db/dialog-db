import re,sys,collections
row=re.compile(r'"(\w+)": Entity\(([^)]*)\)')
def load(n,s):
    d=collections.defaultdict(lambda: collections.defaultdict(set)); order={}
    for l in open(f'/home/user/tools/out/pick-{n}-{s}.txt'):
        if l.startswith('ORDER'):
            m=re.match(r'ORDER (seed \d+ t\d) \["(.*?)", "(.*?)"\]',l); order[m[1]]=(m[2],m[3])
        elif l.startswith('ROW'):
            head,rest=l[4:].split(' PremiseRow',1); v=dict(row.findall(rest))
            if 'x' in v and 'v' in v:
                if '/link' in head or 'pick' in head: d[head][v['x']].add((v['v'],v.get('at')))
    return d,order
tot=collections.Counter()
for s in sys.argv[1:]:
    a,order=load('i5a',s); b,_=load('b13a',s)
    for case,(first,later) in order.items():
        L={t:{x:{v for v,_ in vs if _=='memory:'} for x,vs in b[f'{case} {t}-cold'].items()} for t in (first,later)}
        pa,pb=a[f'{case} pick-cold'],b[f'{case} pick-cold']
        for x in set(pa)|set(pb):
            va={v for v,_ in pa.get(x,())}; vb={v for v,_ in pb.get(x,())}
            f=L[first].get(x,set()); l=L[later].get(x,set())
            src=lambda vs: 'later' if vs<=l and not vs<=f else 'earlier' if vs<=f and not vs<=l else 'both' if vs<=f else 'stored'
            both='tie' if f and l and f!=l else 'one'
            tot[(both,'int '+src(va),'b13 '+src(vb),'same' if va==vb else 'other',len(vb))]+=1
for k,v in sorted(tot.items()): print(v,k)
print('---')
n=0
for s in sys.argv[1:3]:
    a,order=load('i5a',s); b,_=load('b13a',s)
    for case,(first,later) in order.items():
        F=b[f'{case} {first}-cold'];G=b[f'{case} {later}-cold']
        for x,vb in b[f'{case} pick-cold'].items():
            va=a[f'{case} pick-cold'].get(x,set())
            vb={v for v,_ in vb}; va={v for v,_ in va}
            f={v for v,l in F.get(x,()) if l=='memory:'}; g={v for v,l in G.get(x,()) if l=='memory:'}
            if f and g and f!=g and ((vb<=f and not vb<=g) or (not vb<=f and not vb<=g and va!=vb)):
                n+=1
                if n<9: print(case,first,later,'x',x.lstrip('node:0'),'int',[v[-6:] for v in va],'b13',[v[-6:] for v in vb],'first',[(v[-6:],l) for v,l in F[x]],'later',[(v[-6:],l) for v,l in G[x]])
