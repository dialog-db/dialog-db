import re,sys
S=""
def load(f):
    d={}
    for l in open(S+f):
        m=re.match(r"(theirs|ours)\s+own\s+(\d+) theirs\s+(\d+) (\w+)\s+cells\s+(\d+):(.*)",l)
        if m:
            for x in re.finditer(r"(demand|ahead) (\w+) (\d+) trips (\d+) blocks left (\d+)",m[6]): d[m.group(1,2,3,4,5)+x.group(1,2)]=tuple(map(int,x.group(3,4,5)))
    return d
def group(p): 
    import glob,os
    return [load(os.path.basename(f)) for f in sorted(glob.glob(S+p+"[0-9]*.out"))]
new,off,old=group("both-new"),group("both-off"),group("both-new")
print("rows",len(new[0]),"wrong",sum(v[2]!=int(k[4]) for d in new for k,v in d.items()),"runs",len(new),len(off))
for i,n in((0,"trips"),(1,"blocks")):
    for name,g in(("old",old),("new",new)):
        ds=[min(d[k][i] for d in g)-min(d[k][i] for d in off) for k in off[0]]
        print(n,name,"sum of best-best",sum(ds),"rows over",sum(x>0 for x in ds),"under",sum(x<0 for x in ds),"max",max(ds))
for k in off[0]:
    n=[d[k][0] for d in new];o=[d[k][0] for d in off]
    if min(n)>max(o) or max(n)<min(o) or min(d[k][1] for d in new)>max(d[k][1] for d in off)+1: print(" ".join(k).ljust(42),"new",n,"noread",o,"blocks",[d[k][1] for d in new],[d[k][1] for d in off])
