# draws that differ from integration and that the evaluator does not judge
import re,collections,subprocess
S='/tmp/claude-0/s/885255843343/scratchpad/'; O=S+'k/out-1450/'
src=open(S+'twice.py').read(); exec(src[src.index('def split'):src.index('cs=[')])
T=collections.Counter(); Q={}
for n,k,p in [(n,k,p) for n in ('330000-24loops','410000-31loops','20000-5') for k,p in (('tw','two'),('ap','ap'))]:
    import os
    if not os.path.exists(O+f'{p}-wh-{n}') or not os.path.exists(O+f'{p}-many11-{n}'): print('no',n,k); continue
    g=lambda b:re.findall(r'   => (.*)',open(O+f'{p}-{b}-{n}',errors='replace').read()); cs=[l.rstrip('\n') for l in open(O+f'{k}-{n}')]
    for q,x,y in zip(cs,g('wh'),g('many11')):
        if x[:3]=='REF' and y[:3]=='REF' or x==y: continue
        ls=[l for l in split(q)[1] if l.startswith(('[:ul','[:ol'))]
        if len(ls)==2 and ls[0]==ls[1]: continue
        kind='count' if '(count' in q else 'several lists' if len(ls)>1 else None
        if not kind or q in Q: continue
        Q[q]=1; T[n,kind,'refused before' if x[:3]=='REF' else 'refused now' if y[:3]=='REF' else 'drawn both, differs']+=1
for k,v in sorted(T.items()): print(v,*k)
W=S+'k/w50/tools-1362/keep-1450/unjudged.md'; out=['# The draws that differ from integration and that nothing judges','','`before` is integration af69765c8, `here` is #1450 at ee1866553. Most views are here twice, once with their premises in another order.']
done=set()
for n in ('330000-24loops','410000-31loops','20000-5'):
    first=True
    for k,p in (('tw','two'),('ap','ap')):
        if not os.path.exists(O+f'{p}-wh-{n}') or not os.path.exists(O+f'{p}-many11-{n}'): continue
        g=lambda b:re.findall(r'   => (.*)',open(O+f'{p}-{b}-{n}',errors='replace').read())
        for q,x,y in zip([l.rstrip('\n') for l in open(O+f'{k}-{n}')],g('wh'),g('many11')):
            if q in done or q not in Q or x[:3]=='REF' or y[:3]=='REF' or x==y: continue
            done.add(q)
            if first: out+=['',f'## Facts of {n}','','```clj',*open(O+'f-'+n).read().strip().splitlines(),'```']; first=False
            out+=['',f'### {len(done)}','','```clj',q.strip(),'```','',f'- before: `{x}`',f'- here: `{y}`']
open(W,'w').write('\n'.join(out)+'\n'); print(len(done),os.path.getsize(W))
