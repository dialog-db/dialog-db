import re,sys,collections
def l(n):
    d={}
    for x in open(f'/tmp/claude-0/s/610851845494/scratchpad/sweep-{n}.log',errors='replace'):
        m=re.search(r'SAY (.*) (READ|WRITE|SUM) rounds (\d+) blocks (\d+) bytes (\d+)',x)
        if m: d[(m[1],m[2])]=tuple(map(int,m.groups()[2:]))
    return d
base=l(sys.argv[1])
for n in sys.argv[2:]:
    t=l(n)
    for k in ('READ','WRITE','SUM'):
        for ahead in ('true','false'):
            ks=[q for q in base if q[1]==k and q in t and 'ahead='+ahead in q[0]]
            w=[q for q in ks if t[q][0]>base[q][0]]; f=[q for q in ks if t[q][0]<base[q][0]]
            print(n,k,'ahead',ahead,len(ks),'rounds',sum(base[q][0] for q in ks),'->',sum(t[q][0] for q in ks),'more',len(w),'fewer',len(f),'worst',max([t[q][0]-base[q][0] for q in ks] or [0]),'blocks',sum(base[q][1] for q in ks),'->',sum(t[q][1] for q in ks),'more',sum(t[q][1]>base[q][1] for q in ks))
