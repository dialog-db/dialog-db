import sys,re,collections
from gen import case
a,n,two=map(int,sys.argv[1:4]); files=sys.argv[4:]
def rd(f):
    o={};c=None
    for l in open(f):
        l=l.rstrip('\n')
        if l.startswith('## '): c=o[int(l[3:])]=[]
        elif c is not None and l and not l.startswith(('test ','test result')): c.append(l)
    return o
X=[(f,rd(f)) for f in files]; C={f:collections.Counter() for f in files}; shown=collections.Counter(); V={}
for s in range(a,a+n):
    out,want,(g,w,key)=case(s,two)
    for f,R in X:
        L=R.get(s,[]); c=C[f]
        ref=[l for l in L if '!!' in l or 'REFUSED' in l]
        if ref: v='refused'; c['refused '+re.sub(r'\?\w+|\(app.*?\)\)|line.*?: ','',ref[0].split('::')[-1])[:90]]+=1
        elif any('LIVEDIFF' in l or 'FAILED' in l for l in L): v='LIVE'
        else:
            got=list(zip([l[2:].split(' ; ') for l in L if l.startswith('= ')],[l[5:] for l in L if l.startswith(('view ','live '))])); v='right' if got==want else 'WRONG'
            if v=='WRONG' and shown[f]<int(6): shown[f]+=1; i=next((i for i in range(len(want)) if i>=len(got) or got[i]!=want[i]),0); print(f,s,g,' '.join(w),'\n   got ',got[i] if i<len(got) else None,'\n   want',want[i])
        if v=='LIVE' and shown[f]<6: shown[f]+=1; print(f,s,'LIVE',L[-4:])
        V[f,s]=v; c[v+(' key' if key else ' no key')]+=1
for f in files: print(f,dict(C[f]))
print('together',collections.Counter(tuple(V[f,s] for f in files) for s in range(a,a+n)))
