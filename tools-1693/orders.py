# mode gen: E,F: rules in one document, two orders; 0..5: relations without rule i
import sys,random,re; import generate as gen
from collections import defaultdict,Counter
def prog(seed):
    _,_,rules,star=gen.program(seed)
    r=random.Random(seed*7+1); fs=[gen.fact(r) for _ in range(9)]
    out=[]
    rules=list(dict.fromkeys(rules)); sh=rules[:]; r.shuffle(sh)
    # relations: each head of a variable key rule separately would be split; one document each as well
    books={'E':('E',rules),'F':('E',sh)}
    for i in range(len(rules)): books[str(i)]=('R',rules[:i]+rules[i+1:])
    for b,(sp,rs) in books.items():
        out.append('S%s %s'%(b,gen.claims(sp,star)))
        out.append('S%s %s'%(b,' '.join(gen.spell(x,sp,star) for x in rs)))
        for f in fs: out.append('S%s %s'%(b,gen.spell('(assert %s)'%f,sp,star)))
        out.append('S%s (claim (:rule/quarantined* entity) :dialog.rule/quarantined)'%b)
        out.append('A%s (select (?r :rule/quarantined* ?c))'%b)
        for w in '123':
            for k in gen.KEYS: out.append('A%s %s'%(b,gen.spell('(select (p:%s @%s ?t))'%(w,k),sp,star)))
    return out,books,rules
if sys.argv[1]=='gen':
    print('==\n'.join('\n'.join(prog(s)[0])+'\n' for s in range(int(sys.argv[2]),int(sys.argv[3]))),end=''); sys.exit()
a=int(sys.argv[2]); A=defaultdict(lambda:defaultdict(list)); err=set(); done=[]
for l in open(sys.argv[3]):
    m=re.match(r'(\d+) (ANS|ERR|SAID|DONE) ?(.*)',l.rstrip('\n'))
    if not m: continue
    n=int(m[1])
    if m[2]=='ANS': A[n][m[3][0]].append(m[3][2:].split(' => ',1)[1])
    elif m[2]=='DONE': done.append(n)
    else: err.add(n)
C=Counter()
v=lambda L:[x if 'ERR' in x else tuple(sorted(re.findall(r'\\"([^"\\]*)\\"\}?\)',x))) for x in L[1:]]
for n in done:
    if n in err: C['err']+=1; continue
    E,F=A[n]['E'],A[n]['F']; C['n']+=1
    if E!=F: C['order']+=1; print(a+n,'ORDER',E[0],F[0])
    q=E[0].count('(rule:')
    C['aside%d'%q]+=1
    if q==1:
        cand=[b for b in A[n] if b not in 'EF' and A[n][b][0]=='[]' and v(A[n][b])==v(E)]
        clean=[b for b in A[n] if b not in 'EF' and A[n][b][0]=='[]']
        if not cand: C['none(clean %d)'%bool(clean)]+=1; print(a+n,'NONE',clean)
print(dict(C))
