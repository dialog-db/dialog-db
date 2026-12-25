# apart.py gen CASES OUT: each view whose page holds several lists, and the same with each of its lists alone
# apart.py judge CASES DRAWN
import sys,re,os,collections
src=open(os.path.join(os.path.dirname(os.path.abspath(__file__)),'twice.py')).read(); exec(src[src.index('def split'):src.index('cs=[')])
cs=[l.rstrip('\n').split('\t')[-1] for l in open(sys.argv[2]) if l.strip()]; sets=[]; seen=set()
for b in cs:
    h,o,t=split(b); ls=[x for x in o if x.startswith(('[:ul','[:ol'))]
    if len(ls)<2 or b in seen: continue
    seen.add(b); rest=[x for x in o if x not in ls]; mk=lambda l:h+' '+' '.join(rest+l)+t
    sets.append([mk(ls)]+[mk([l]) for l in ls])
if sys.argv[1]=='gen': open(sys.argv[3],'w').write(''.join(x+'\n' for s in sets for x in s)); print(len(sets),sum(map(len,sets))); sys.exit()
g=iter(re.findall(r'   => (.*)',open(sys.argv[3],errors='replace').read())); C=collections.Counter(); bad=[]
def cut(x):
    m=re.match(r'^<main>((?:<b>[^<]*</b>|<s>[^<]*</s>)*)(.*)</main>$',x); return m and (m[1],m[2])
for s in sets:
    d=[next(g) for _ in s]
    if d[0].startswith('REF'): C['refused together, '+('each drawn alone' if not any(x.startswith('REF') for x in d[1:]) else 'one refused alone')]+=1; continue
    if any(x.startswith('REF') for x in d[1:]): C['drawn together, one refused alone']+=1; continue
    a=cut(d[0]); p=[cut(x) for x in d[1:]]
    if a is None and any(p): k='page gone together, there with one alone'
    elif a is None: k='no page'
    elif not all(p): k='page there together, gone with one alone'
    elif a[1]==''.join(x[1] for x in p) and all(x[0]==a[0] for x in p): k='each as alone'
    else: k='rows differ'
    C[k]+=1
    if k in('page gone together, there with one alone','page there together, gone with one alone','rows differ'): bad.append((k,len(s[0]),s,d))
for k,n in sorted(C.items()): print(n,k)
for k in sorted({b[0] for b in bad}):
    for _,_,s,d in sorted([b for b in bad if b[0]==k],key=lambda b:b[1])[:int(sys.argv[4]) if len(sys.argv)>4 else 2]: print('##',k,s[0][:520],*(x[:260] or '(nothing)' for x in d),sep='\n   ')
