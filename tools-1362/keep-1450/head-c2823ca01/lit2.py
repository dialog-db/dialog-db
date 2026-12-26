# lit.py FILE... : FILE.t = the same view with one list drawn again beside itself, as <dl>. judge: lit.py judge OUT_ORIG OUT_TWICE
import sys,re,random
def lists(t):
    out=[]
    for m in re.finditer(r'\[:ul \.\.\. #\{',t):
        d=0; q=False
        for i in range(m.start(),len(t)):
            c=t[i]
            if c=='"': q=not q
            if q: continue
            d+=c in '[{('; d-=c in ']})'
            if d==0: out.append((m.start(),i+1)); break
    return out
if sys.argv[1]!='judge':
    for f in sys.argv[1:]:
        L=open(f).read().split('\n'); r=random.Random(f); a=lists(L[0]); inner=a[1:] or a; s,e=r.choice(inner)
        L[0]=L[0][:e]+' [:dl'+L[0][s+4:e]+L[0][e:]; open(f+'.t','w').write('\n'.join(L))
else:
    import xml.etree.ElementTree as ET
    def pages(p):
        R={};c=[]
        for l in open(p):
            if l.startswith('LIVE '): R[l.split()[1]]=(c,l.split(' ',2)[2].strip()); c=[]
            elif l.startswith('  '): c.append(re.search(r'<main.*',l)[0] if '<main' in l else l)
        return R
    def nf(e,drop): return (e.tag if e.tag!='dl' else 'ul',e.text or '')+tuple(sorted((nf(x,drop) for x in e if not(drop and x.tag=='dl')),key=str))
    def pairs(e): return all(nf(b,0)[2:]==nf(a,0)[2:] for a,b in zip(list(e),list(e)[1:]) if b.tag=='dl') and all(pairs(x) for x in e)
    A,B=pages(sys.argv[2]),pages(sys.argv[3]); n=bad=0; st={}
    for f in [f for f in A if f+".t" in B]:
        a,b=A[f],B[f+'.t']; st[a[1][:20],b[1][:20]]=st.get((a[1][:20],b[1][:20]),0)+1
        for i,(x,y) in enumerate(zip(a[0],b[0])):
            if '<main' not in x or '<main' not in y: continue
            n+=1; X,Y=ET.fromstring(x),ET.fromstring(y)
            if nf(X,1)!=nf(Y,1) or not pairs(Y):
                bad+=1; print('BAD',f,i,'lost' if nf(X,1)!=nf(Y,1) else 'copies differ'); break
        if len(a[0])!=len(b[0]): print('LENGTH',f,a[1][:200],'|',b[1][:300])
    print('pages',n,'bad',bad,st)
