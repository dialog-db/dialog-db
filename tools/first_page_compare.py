import re,collections
S = "./"
def rd(w):
    d=collections.defaultdict(list)
    for l in open(S+f"page-{w}.log"):
        m=re.match(r"P.(.*).trips (\d+) requests (\d+) (\d+)ms",l)
        if m:d[m[1]].append((int(m[2]),int(m[3])))
    return d
o,n=rd("old"),rd("new"); print("page cells",len(o),len(n))
for k in o:
    if sorted(o[k])!=sorted(n[k]): print(k,"old",sorted(o[k]),"new",sorted(n[k]))
for i,s in enumerate(("trips","requests")): print(s,sum(x[i] for v in o.values() for x in v),sum(x[i] for v in n.values() for x in v))
print("PAGEDONE")
