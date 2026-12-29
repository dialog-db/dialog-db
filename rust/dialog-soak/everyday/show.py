import sys,re
f,phase=sys.argv[1:3]; w=int(sys.argv[3]) if len(sys.argv)>3 else 260
on=False; first=None;last=None
for l in open(f,errors='replace'):
    if l.startswith('PHASE-START'): 
        if on: break
        on = l.strip()[12:]==phase; continue
    if on and l.startswith('T\t'):
        _,d,b,fr=l.rstrip().split('\t',3); d=int(d); first=first or d
        fr=re.sub(r'::\{\{closure\}\}|::\{closure#\d+\}|::h[0-9a-f]{16}','',fr)
        names=[]
        for x in fr.split(' < '):
            m=re.findall(r'(\w+(?:::\w+)*)$',x); y=x.split(' as ')[0].strip('<')
            t='::'.join(re.sub(r'<.*','',y).split('::')[-2:]); x=t+'.'+m[0].split('::')[-1] if m else t
            if any(k in x for k in ('Session','Volatile','ArchiveError')): continue
            if not names or names[-1]!=x: names.append(x)
        print(d-first+1,b,' | '.join(names)[:w])
