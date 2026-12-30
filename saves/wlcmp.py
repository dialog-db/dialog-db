"""wlcmp.py BEFORE AFTER [N]: what each phase of `zz_writes_live` costs on two commits."""
import re,sys,collections
def rd(p):
    d={}
    for l in open(p):
        m=re.match(r"ZZ seed (\d+) (\w\d)\.(\d) (\S+) ahead (\w+) rules (\d+) \| \((.*?)\) \| (.*)",l)
        if m: d[int(m[1]),m[2],int(m[3])]=(m[4],int(m[6]),tuple(map(int,m[7].split(', '))),m[8])
        elif l.startswith(('ERROR','ZZ FAILED')): print(p,l[:200].strip())
    return d
a,b=rd(sys.argv[1]),rd(sys.argv[2]); top=int(sys.argv[3]) if len(sys.argv)>3 else 12
print(len(a),len(b),'only in one',len(set(a)^set(b)),'answers differ in',sorted({k for k in a if k in b and a[k][2][0]!=b[k][2][0]})[:20])
g=collections.defaultdict(list)
for k in a:
    if k in b: w=a[k][0]; w=w+['-first','-second'][k[2]] if w=='save' else w; g[w,a[k][1]].append((b[k][2][1]-a[k][2][1],k))
for w,v in sorted(g.items()):
    s=lambda d,i:sum(d[k][2][i] for _,k in v)
    print(f"{w[0]:15} rules {w[1]:2} n {len(v):4} longer {sum(x>0 for x,_ in v):3} shorter {sum(x<0 for x,_ in v):3} worst {max(x for x,_ in v):+} trips {s(a,1)}>{s(b,1)} requests {s(a,2)}>{s(b,2)}")
for x,k in sorted(((x,k) for v in g.values() for x,k in v if x>0),key=lambda t:(-t[0],len(a[t[1]][3])))[:top]:
    print('LONGER',k,a[k][0],'rules',a[k][1],a[k][2],b[k][2],a[k][3][:170])
