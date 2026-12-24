import re,sys
from collections import Counter
out=[];cur=None
for l in open(sys.argv[1]):
    if l.startswith('TRACED'): print(l.strip())
    elif l.startswith('BLOCK'): cur=[]; out.append((l.split(None,1)[1].strip(),cur))
    elif cur is not None and l.startswith('   '): cur.append(l)
keep=re.compile(r'(?:>|\w)::(\w+)(?:::<.*)?(?:::\{closure#\d+\})*\s*$')
for i,(d,ls) in enumerate(out,1):
    names=[]
    for l in ls:
        l=l.strip()
        # last path segment outside brackets
        depth=0;t=''
        for c in l:
            if c=='<': depth+=1
            elif c=='>': depth-=1
            elif depth<=0: t+=c
        segs=[x for x in re.split(r'::',t) if x and not x.startswith('{') and x.strip()]
        n=segs[-1] if segs else ''
        n=n.split(' ')[-1]
        if n in('','resume','execute','poll','poll_next','call','forward','node','block','map','then','call_once','perform','load','call_mut','counted','hold','rounds','cost','rules_cost','try_poll_next','poll_next_unpin','fetch','node_from'):continue
        if not names or names[-1]!=n: names.append(n)
    print(i,' < '.join(names)[:420])
