# beside.py gen FILE... : FILE.b = the view with one of its lists drawn again at the end of the page as <dl>; judge A B: the rest of the page must be as it was
import sys,re,random
import xml.etree.ElementTree as ET
from collections import Counter
def lists(t):
    out=[]
    for m in re.finditer(r'\[:[uo]l \.\.\. #\{',t):
        d=0;q=False
        for i in range(m.start(),len(t)):
            c=t[i]
            if c=='"': q=not q
            if q: continue
            d+=c in '[{('; d-=c in ']})'
            if d==0: out.append((m.start(),i+1)); break
    return out
if sys.argv[1]=='gen':
    for f in sys.argv[2:]:
        L=open(f).read().split('\n'); r=random.Random('b'+f); t=L[0]; a=lists(t)
        if not a: continue
        s,e=r.choice(a[1:] or a); i=t.index('[:main'); d=0
        for j in range(i,len(t)):
            d+=t[j] in '[{('; d-=t[j] in ']})'
            if d==0: break
        L[0]=t[:j]+' [:dl'+t[s+4:e]+t[j:]; open(f+'.b','w').write('\n'.join(L))
else:
    def pages(p,suf=''):
        R={};c=[]
        for l in open(p):
            if l.startswith('LIVE '): R[l.split()[1].removesuffix(suf)]=(c,l.split(' ',2)[2].strip()); c=[]
            elif l.startswith('  '): c.append(re.search(r'<main.*',l)[0] if '<main' in l else '')
        return R
    nf=lambda e:(e.tag,e.text or '')+tuple(sorted((nf(x) for x in e),key=str))
    A,B=pages(sys.argv[2]),pages(sys.argv[3],'.b'); C=Counter()
    for f in A:
        if f not in B: continue
        a,b=A[f],B[f]
        if 'REFUSED' in a[1] or 'REFUSED' in b[1]: C['refused '+('A' if 'REFUSED' in a[1] else 'B')]+=1; continue
        C['views']+=1
        for i,(x,y) in enumerate(zip(a[0],b[0])):
            if not x or not y: C['page only '+('beside' if y else 'alone' if x else 'none')]+=1; continue
            X,Y=ET.fromstring(x),ET.fromstring(y); [Y.remove(z) for z in list(Y) if z.tag=='dl' and z is list(Y)[-1]]
            if nf(X)!=nf(Y): C['DIFFERS']+=1; C['views differ']+=1; print(f,i,'\n ',x[:700],'\n ',y[:900]) if C['views differ']<4 else 0; break
            C['same']+=1
    print(dict(C))
