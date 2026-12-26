# tw.py gen N OUT  : each distinct view of c-N (order 0) with one list written again at its side, and with its variables renamed
# tw.py judge N OUT RES
import sys,re,random,collections
sys.argv.insert(1,'') if 0 else None
def lists(t):
    o=[]
    for m in re.finditer(r'\[:(?:ul|ol) \.\.\. ',t):
        d=0;q=False
        for i in range(m.start(),len(t)):
            c=t[i]
            if c=='"':q=not q
            if q: continue
            d+=c in '[{('; d-=c in ']})'
            if d==0: o.append((m.start(),i+1)); break
    return o
mode,n=sys.argv[1:3]
L=[l.rstrip('\n') for l in open(f'../c-{n}.txt')]; ids=[l.split('\t')[0] for l in open(f'../c-{n}.tsv')]
base=dict(zip(*[iter(open(f'r{n}.r1650').read().split('\n'))]*2))
cases=[]
for i,(a,t) in enumerate(zip(ids,L)):
    if not a.endswith('.0') or 'REFUSED' in base['CASE '+t]: continue
    r=random.Random(int(n)+i); s=lists(t)
    if s:
        x,y=r.choice(s); cases.append(('twice',t,t[:y]+' [:dl'+t[x+4:y]+t[y:]))
    vs=sorted(set(re.findall(r'\?v\d+|\?n\d+',t))); nw=[f'?q{k}' for k in range(len(vs))]; r.shuffle(nw); m=dict(zip(vs,nw)); cases.append(('named',t,re.sub(r'\?v\d+|\?n\d+',lambda z:m[z[0]],t)))
if mode=='gen': open(sys.argv[3],'w').write('\n'.join(c[2] for c in cases)+'\n'); print(len(cases)); sys.exit()
import xml.etree.ElementTree as ET
G=dict(zip(*[iter(open(sys.argv[4]).read().split('\n'))]*2)); C=collections.Counter()
def nf(e,drop): return (e.tag if e.tag!='ol' else 'ul',e.text or '')+tuple(sorted((nf(x,drop) for x in e if not(drop and x.tag=='dl')),key=str))
def pairs(e): return all(nf(b,0)[1:]==nf(a,0)[1:] for a,b in zip(list(e),list(e)[1:]) if b.tag=='dl') and all(pairs(x) for x in e)
for k,t,u in cases:
    a=base['CASE '+t][6:].strip(); g=G.get('CASE '+u)
    if g is None: C[k,'no answer']+=1; continue
    g=g[6:].strip()
    if g.startswith('REFUSED'): c='refused'
    elif not a or not g: c='same' if a==g else 'PAGE LOST' if a else 'page only when '+k
    else:
        A,B=ET.fromstring(a),ET.fromstring(g); c='same' if nf(A,1)==nf(B,1) and pairs(B) else 'DIFFERS'
    C[k,c]+=1
    if c not in('same','refused') and C[k,c]<3: print(c,'\n ',t,'\n ',u,'\n ',a,'\n ',g)
for a,b in sorted(C.items()): print(b,*a)
