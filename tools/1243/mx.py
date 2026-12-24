import re,sys,collections
sys.argv=['',sys.argv[1]]
bad=collections.Counter(); ex={}; n=0
LS=[':memory',':session','memory:a']
def fin(l,said,read):
    e={'un':read,'all':'_','ses':':session'}[said]; return e=='_' or e==l
def place(ls):
    s={l for l in ls if l!=':memory'}
    return None if len(s)>1 else (s.pop() if s else ':memory')
for l in open(sys.argv[1]):
    t,a,s=l.rstrip('\n').split(' | ',2)
    w=t.split()
    if w[0]!='X': continue
    if 'STANDING' in a: bad['standing']+=1; ex.setdefault('standing',l); continue
    f,m1,m2,d=w[1:5]; nm=w[5][5:]; facts=[(int(x.split('@')[0]),x.split('@')[1]) for x in w[6].split(',')]
    F=min if f=='min' else max
    q=re.search(r'\}(?: :in (\S+?))?\)\)$',a).group(1) or ':memory'
    g='/g ' in a
    def named(r):
        if not fin(nm,m1,r): return set()
        vs=[v for v,l in facts if fin(l,m2,r)]
        return {F(vs)} if vs else set()
    have=[int(x) for x in re.findall(r':n (\d+)',s.split(' ~ ')[0])]; rep='left some' in s
    n+=1
    if q!='?l': want=named('_' if g and d=='all' else q); ok=set(have)==want and len(have)==len(want) and not rep
    elif g and d=='all':
        want=named('_'); ok=set(have)==want or (not have and rep)
    elif 'un' in (m1,m2):
        want=set()
        for r in LS: want|=named(r)
        ok=set(have)==want and not rep
    else:
        want=named('_')
        win={place([nm,l]) for v,l in facts if fin(l,m2,'_') and v in want}
        if want and win=={None}: want=set(); ok=not have and rep
        else: ok=set(have)==want and rep==(None in win)
    if not ok:
        k=(m1,m2,d,'g' if g else 'f','?l' if q=='?l' else 'named'); bad[k]+=1; ex.setdefault(k,(l[:400],want))
print(n,'checked;',sum(bad.values()),'bad')
for k,v in bad.most_common(8): print(v,k,ex[k])
