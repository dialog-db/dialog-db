import sys,re,collections
from gen import case
a,n,m=map(int,sys.argv[1:4]); B,H=sys.argv[4:6]; V=len(sys.argv)>6
def rd(f):
    o={};c=None
    for l in open(f):
        l=l.rstrip('\n')
        if l.startswith('## '): c=o[int(l[3:])]=[]
        elif c is not None and l and not l.startswith(('test ','test result')): c.append(l)
    return o
def why(l):
    s=l.split(' :: ',1)[1]; s=re.sub(r'line \d+, column \d+: ','',s); return s
def runs(L):
    """per order: (verdict, message or answers)"""
    o=[];pend=[]
    for l in L:
        if l.startswith('REFUSED'):
            if '(deduce {:when' in l[:30]: pend.append(why(l))
            else: return None
        elif l.startswith('= '):
            t=re.sub(r'\bo\d+:','o:',l[2:]); t=' ; '.join(sorted(t.split(' ; '))); o.append((tuple(pend),t)); pend=[]
        elif l.startswith('FAILED'): return None
    if m>=1: o=[(o[i][0]+o[i+1][0],o[i][1]+' / '+o[i+1][1]) for i in range(0,len(o)-1,2)]
    return o
X={};b_,h_=rd(B),rd(H); C=collections.Counter(); ex=collections.defaultdict(list); shape=lambda s: re.sub(r'\?\w+|`[^`]*`|\(.*\)|\d+','_',s)[:110]
for s in range(a,a+n):
    b,h=runs(b_.get(s,[])),runs(h_.get(s,[]))
    for nm,L in(('base',b_.get(s,[])),('head',h_.get(s,[]))):
        f=[l for l in L if l.startswith('FAILED')]
        if f: C[nm+' stopped']+=1; ex[nm+' stopped'].append((s,f[0][:400]))
    if not b or not h: C['bad case']+=1; ex['bad'].append((s,(h_.get(s) or [''])[-1][:300])); continue
    def verdict(o): return {not x[0] for x in o}
    vb,vh=verdict(b),verdict(h)
    hb='mixed' if len(vb)>1 else ('ok' if True in vb else 'refused'); hh='mixed' if len(vh)>1 else ('ok' if True in vh else 'refused')
    C[f'verdict base {hb} -> head {hh}']+=1
    if hh=='mixed': ex['HEAD MIXED'].append((s,[x[0][:1] for x in h]))
    ab={x[1] for x in b if not x[0]}; ah={x[1] for x in h if not x[0]}
    if len(ab)>1: C['base answers by order']+=1
    if len(ah)>1: C['HEAD answers by order']+=1; ex['HEAD ANSWERS BY ORDER'].append((s,sorted(ah)))
    if hh=='ok' and len(ab)==1 and len(ah)==1:
        k='same answers' if ab==ah else 'DIFFERENT ANSWERS'; C[k+(' (rows)' if any(ab) and ab!={''} else ' (none)')]+=1
        if ab!=ah: ex['DIFF'].append((s,hb,sorted(ab),sorted(ah)))
    if hh=='refused' and True in vb:
        rows=any(x for x in ab); C['newly refused, '+hb+(' with rows' if rows else ' no rows')]+=1; ex['NEWLY '+hb+(' rows' if rows else ' none')].append((s,h[0][0][0],sorted(ab)[:1]))
    if hh=='refused' and len({x[0] for x in h})>1: C['head: several messages']+=1; ex['MSG'].append((s,sorted({x[0][0] for x in h})))
print(dict(C))
for k,v in ex.items():
    print('---',k,len(v))
    for x in v[:(12 if V else 5)]: print('  ',str(x)[:700]); print('      ',str(case(x[0],m)[1])[:500])
