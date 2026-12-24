import re,sys,collections
def load(f):
    names={};cost=collections.Counter();cur=None;skip=False
    for l in open(f,errors='replace'):
        l=l.rstrip('\n')
        if l.startswith('fn='):
            m=re.match(r'fn=\((\d+)\)(?: (.*))?',l)
            if m.group(2): names[m.group(1)]=m.group(2)
            cur=m.group(1)
        elif l.startswith('cfn='):
            m=re.match(r'cfn=\((\d+)\)(?: (.*))?',l)
            if m.group(2): names[m.group(1)]=m.group(2)
        elif l.startswith('calls='): skip=True
        elif re.match(r'^[+\-*\d]',l):
            if skip: skip=False; continue
            p=l.split()
            if len(p)>1 and cur: cost[cur]+=int(p[1])
    r=collections.Counter()
    for k,v in cost.items(): r[re.sub(r'(::h[0-9a-f]{16}|\[[0-9a-f]+\])','',names.get(k,k))]+=v
    return r
a,b=load(sys.argv[1]),load(sys.argv[2])
print(sum(a.values()),sum(b.values()))
d=sorted(((b[k]-a[k],a[k],b[k],k) for k in set(a)|set(b)),key=lambda t:-abs(t[0]))
for t in d[:26]: print(t[0],t[1],t[2],t[3][:170])
