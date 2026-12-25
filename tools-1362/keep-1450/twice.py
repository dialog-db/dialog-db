# twice.py gen CASES OUT: each view whose page holds one list, and the same with that list written twice
# twice.py judge CASES DRAWN FACTS
import sys,re,os
def split(b):
    i=b.index('(?view = [:main')+len('(?view = [:main'); j=b.rindex('])'); m=b[i:j]; out=[];d=0;s=None
    k=0
    while k<len(m):
        c=m[k]
        if c in '[({':
            if d==0: s=k
            d+=1
        elif c in '])}':
            d-=1
            if d==0: out.append(m[s:k+1])
        k+=1
    return b[:i],out,b[j:]
cs=[l.rstrip('\n').split('\t')[-1] for l in open(sys.argv[2]) if l.strip()]
pairs=[]; seen=set()
for b in cs:
    h,o,t=split(b); ls=[x for x in o if x.startswith(('[:ul','[:ol'))]
    if len(ls)!=1 or b in seen: continue
    seen.add(b); rest=[x for x in o if x not in ls]
    pairs.append((h+' '+' '.join(rest+ls)+t,h+' '+' '.join(rest+ls+ls)+t,len(rest)))
if sys.argv[1]=='gen': open(sys.argv[3],'w').write(''.join(a+'\n'+b+'\n' for a,b,_ in pairs)); print(len(pairs)); sys.exit()
g=re.findall(r'   => (.*)',open(sys.argv[3],errors='replace').read()); assert len(g)==2*len(pairs),(len(g),len(pairs))
src=open(os.path.join(os.path.dirname(os.path.abspath(__file__)),'nested.py')).read().rsplit('main()',1)[0]; N={}; exec(src,N)
F=N['readfacts'](sys.argv[4])
def missing(b):   # a value that the page alone determines is not there
    prem=[p for p in N['parse'](b) if p[1] not in('?view','unless')]; have={'?p'}; use=[]
    while True:
        for p in prem:
            if p in use: continue
            if p[2]=='=': a,b_=p[1],p[3]; new={b_} if a in have else {a} if b_ in have else None
            elif p[2]=='text/length': new={p[3]} if p[1] in have else None
            elif p[2][3:] in N['ONE'] and p[1] in have: new={p[3]}
            else: new=None
            if new and not new<=have and '_' not in new: have|=new; use.append(p); break
        else: break
    return any(not N['solve'](F,use[:i+1]) for i in range(len(use)))
ok=ref=gone=0; bad=[]
for (a,b,_),x,y in zip(pairs,g[::2],g[1::2]):
    if x.startswith('REFUSED') or y.startswith('REFUSED'): ref+=1; continue
    m=re.match(r'^<main>((?:<b>[^<]*</b>|<s>[^<]*</s>)*)(.*)</main>$',x)
    want='<main>'+m[1]+m[2]*2+'</main>' if m else x
    if want==y: ok+=1
    elif y.strip()=='' and missing(a): gone+=1
    else: bad.append((len(b),b,x,y))
import collections
c=collections.Counter(('one gone' if not x.strip() else 'one stands')+', '+('two gone' if not y.strip() else 'two stands') for _,_,x,y in bad); print(dict(c))
print(ok,'the same,',gone,'gone for a missing value,',len(bad),'WRONG,',ref,'refused')
for _,b,x,y in [t for t in sorted(bad) if t[2].strip() and t[3].strip()][:3]: print(b[:600],'\n one ',x[:300],'\n two ',y[:300])
