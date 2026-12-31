# commits.py <profile>: each run of a commit: when, how long, for whom, how much of it rules
import json,sys,re
d=json.load(open(sys.argv[1])); p=d['profile']; N={n['id']:n for n in p['nodes']}; par={c:n['id'] for n in p['nodes'] for c in n.get('children',[])}
def st(n):
    o=[]
    while n is not None: o.append(re.sub(r'\[[0-9a-f]{13,16}\]','',N[n]['callFrame']['functionName'] or '')); n=par.get(n)
    return o
memo={};t=0;runs=[]
for s,dt in zip(p['samples'],p['timeDeltas']):
    t+=dt/1000
    if s not in memo:
        q=st(s); i=[k for k,f in enumerate(q) if 'mint_link' in f]
        memo[s]=None
        if i:
            who=[m[-1] for f in q[i[-1]:] for m in [re.findall(r'(tonk_\w+(?:::\w+)+)',f)] if m]
            memo[s]=(who[0] if who else '?', any('error::judge' in f for f in q), ' < '.join(dict.fromkeys(who)))
    m=memo[s]
    if m:
        if runs and runs[-1][0]==m[0] and t-runs[-1][2]<40: r=runs[-1]; r[2]=t; r[3]+=dt/1000; r[4]+=dt/1000*m[1]
        else: runs.append([m[0],t,t,dt/1000,dt/1000*m[1],m[2]])
print(sys.argv[1],d['ms'])
for r in runs:
    if r[3]>2: print('%5.0f..%5.0f  %4.0f ms, rules %4.0f  %s'%(r[1],r[2],r[3],r[4],r[5][:230]))
