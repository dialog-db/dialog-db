import re,collections
def l(n):
    d={}
    for x in open(f'/tmp/claude-0/s/610851845494/scratchpad/sweep-{n}.log'):
        m=re.search(r'SAY merge size=(\d+) (\w+) seed=(\d+) rounds (\d+) blocks (\d+)',x)
        if m: d[(int(m[1]),m[2],int(m[3]))]=(int(m[4]),int(m[5]))
    return d
import sys
a,b=l(sys.argv[1]),l(sys.argv[2]); print(len(a),len(b))
g=collections.defaultdict(list)
for k in a:
    if k in b: g[k[:2]].append((a[k],b[k],k[2]))
for k,v in g.items():
    print(k,'rounds',sum(x[0][0] for x in v),'->',sum(x[1][0] for x in v),'max',max(x[0][0] for x in v),max(x[1][0] for x in v),'blocks',sum(x[0][1] for x in v),'->',sum(x[1][1] for x in v),'max',max(x[1][1] for x in v),'WORSE',[(s,x,y) for x,y,s in v if y[0]>x[0]], 'BL',len([1 for x,y,s in v if y[1]>x[1]]))
