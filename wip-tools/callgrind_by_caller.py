import re,sys,collections
def load(f,pat):
    names={};res=collections.defaultdict(lambda:[0,0]);cur=None;tgt=None;calls=None
    for l in open(f,errors='replace'):
        l=l.rstrip('\n')
        m=re.match(r'(c?)fn=\((\d+)\)(?: (.*))?$',l)
        if m:
            if m.group(3): names[m.group(2)]=m.group(3)
            if m.group(1): tgt=m.group(2)
            else: cur=m.group(2)
        elif l.startswith('calls='): calls=int(l[6:].split()[0])
        elif calls is not None:
            if re.search(pat,names.get(tgt,'')):
                r=res[re.sub(r'::h[0-9a-f]{16}|\[[0-9a-f]+\]','',names.get(cur,cur))]; r[0]+=calls; r[1]+=int(l.split()[1])
            calls=None
    return res
a,b=load(sys.argv[1],sys.argv[3]),load(sys.argv[2],sys.argv[3])
print([sum(x[i] for x in y.values()) for y in(a,b) for i in(0,1)])
for k in sorted(set(a)|set(b),key=lambda k:-abs(b[k][1]-a[k][1]))[:14]: print(b[k][1]-a[k][1],a[k],b[k],k[:190])
