import re,sys
def vals(s): 
    s=s.replace('\\"','"'); return sorted(re.findall(r'\("\?x", Bound\((.*?)\)\)?, .*?"\?t", Bound\(Present\(Entity\((n:\d)\)',s))
def nz(v): return [(re.sub('Unsigned|Signed','',a),t) for a,t in v]
for f in sys.argv[1:]:
    n=0; ex=[]; pr=set(); pol=[]
    for l in open(f):
        if l.startswith('POLLS'): pol.append(l.split()[3])
        if 'STALE' not in l: continue
        h,fr=l.split(' | held ',1)[1].split(' fresh ',1)
        if nz(vals(h))!=nz(vals(fr)): n+=1; pr.add(l.split(' ')[0]); ex.append((l.split(' | held')[0],nz(vals(h)),nz(vals(fr))))
    print(f,'polls answering another value',n,'programs',len(pr),'maintained',pol); [print('  ',e) for e in ex[:3]]
