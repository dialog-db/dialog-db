# ren2.py TREE SEEDS NAMINGS : each query of the soak under other variable names, all else alike; naming 0 twice is the control
import re,random,subprocess,os,collections,sys
S=__import__('os').environ['S']; w=sys.argv[1]; Q=collections.defaultdict(list); s=None
for l in open(S+'/ci/p-f67-fresh'):
    if l.startswith('## seed'): s=l.split()[2]
    elif re.match(r'^q\d+ ',l): Q[s].append(l.split(' ',1)[1].strip())
T=collections.Counter(); r=random.Random(3); D=[]
def run(s,L):
    f=f'{S}/keep-1704/ren-{w}.q'; open(f,'w').write('\n'.join(L)+'\n'); t=subprocess.run([f'{S}/zy-{w}',s,'1',str(len(L))],capture_output=True,text=True,env=dict(os.environ,Q=f)).stdout; cur=None; R={}; ea=0
    for l in t.split('\n'):
        if re.match(r'^q\d+ ',l): cur=int(l.split()[0][1:]); ea=0
        elif cur is not None and ' | ' in l and ('early' in l or 'cold demand' in l):
            a,b=map(int,l.rsplit(' | ',1)[1].split())
            if 'early' in l: ea=a
            else: m=re.search(r'(\d+) rows',l); R[cur]=(m[1] if m else l[:90],ea+a)
    return R
for s in list(Q)[:int(sys.argv[2])]:
    A=[run(s,Q[s]),run(s,Q[s])]; T['control differs']+=A[0]!=A[1]
    for k in range(int(sys.argv[3])):
        L=[]
        for q in Q[s]:
            ns=sorted(set(re.findall(r'"name":"(\w+)"',q))); m=ns[:]; r.shuffle(m); M=dict(zip(ns,m)); L.append(re.sub(r'"name":"(\w+)"',lambda x:f'"name":"{M[x[1]]}"',q))
        A.append(run(s,L))
    for q in A[0]:
        v=[a[q] for a in A if q in a]; T['queries']+=1; T['rows differ']+=len({x[0] for x in v})>1; d=max(x[1] for x in v)-min(x[1] for x in v); T['trips differ']+=d>0
        if d or len({x[0] for x in v})>1: D.append((d,s,q,v))
print(w,dict(T)); [print('  ',*d) for d in sorted(D,key=str,reverse=True)[:12]]
