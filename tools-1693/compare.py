import sys,re; import generate as gen
from collections import defaultdict,Counter
a=int(sys.argv[1]); A=defaultdict(lambda:defaultdict(dict)); X=defaultdict(list); done=set()
for l in open(sys.argv[2]):
    m=re.match(r'(\d+) (ANS|LIVE|ERR|KERR|SAID|DONE) ?(.*)',l.rstrip('\n'))
    if not m: continue
    n,k,rest=int(m[1]),m[2],m[3]
    if k=='ANS': A[n][rest[0]][rest[2:].split(' => ')[0]]=rest.split(' => ',1)[1]
    elif k=='DONE': done.add(n)
    else: X[n].append((k,rest))
C=Counter(); 
vals=lambda s:frozenset(re.findall(r'"([^"\\]*)',s.replace('\\"','"'))) if 'ERR' not in s else s
def named(ans,sp,star,ren):
    o={}
    for w in '123':
        for k in gen.KEYS:
            q=gen.spell('(select (p:%s @%s ?t))'%(w,k),'R' if sp=='R' else 'E',star,ren)
            s=ans[q]; o[w,k]=s if 'ERR' in s else frozenset(re.findall(r'\\"([^"\\]*)\\"\}?\)',s))
    return o
def whole(ans,star,ren):
    inv={v:k for k,v in ren.items()}; o=defaultdict(set)
    for w in '123':
        s=ans[gen.spell('(select (p:%s @? ?t))'%w,'E',star)]
        if 'ERR' in s: return s
        for row in re.findall(r'\{\\"(.)\\" \\"([^"\\]*)\\"\}',s): o[w,inv.get(row[0],row[0])].add(row[1])
    return {k:frozenset(v) for k,v in o.items()}
for n in sorted(done):
    prog,ren,rules,star=gen.program(a+n); q='(select (?r :rule/quarantined* ?c))'
    qs={s:A[n][s][q] for s in 'ERP'}; empty={s:qs[s]=='[]' for s in 'ERP'}
    for k,r in X[n]: C[k]+=1; print(a+n,k,r[:300]) if C[k]<6 else None
    e,r,p=named(A[n]['E'],'E',star,{}),named(A[n]['R'],'R',star,{}),named(A[n]['P'],'P',star,ren)
    we={k:v for k,v in e.items() if v}; wp={k:v for k,v in p.items() if v}
    own=any((m:=re.match(r'\(deduce \(\?p @(.) ',x)) and '(?p @%s '%m[1] in x.split(') ',1)[1] for x in rules); var=any('?k' in x for x in rules)
    tag='own'*own+'var'*var+'q%d%d%d'%(not empty['E'],not empty['R'],not empty['P']); C[tag]+=1; C['rows']+=len(we)
    for name,bad in [('E/R',e!=r),('E/P',e!=p),('E/whole',we!=whole(A[n]['E'],star,{})),('P/whole',wp!=whole(A[n]['P'],star,ren))]:
        if bad: C[name+' '+tag]+=1; print(a+n,name,tag,[k for k in e if (e[k]!=r[k] if name=='E/R' else e[k]!=p[k])][:4])
print(dict(C),len(done))
