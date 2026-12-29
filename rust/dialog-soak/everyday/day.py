import glob,sys,os,re
for a in ('plain','rules','layer1','layer3'):
  for m in ('demand','ahead'):
    print(a,m)
    for v in ('05','06','1300','bi-6d61c900f'):
        f=f'/tmp/ev/d-{v}-{a}.txt'
        if not os.path.exists(f): continue
        t={}
        for l in open(f,errors='replace'):
            if l.startswith('%%\t'):
                _,_,mm,p,tr,r,k=l.rstrip().split('\t')
                if mm==m and p[0] in '78':
                    x=t.setdefault(p[2:6],[[],0,0]); x[0].append([int(i) for i in tr.split(',')]); x[1]+=float(r); x[2]+=int(k)
        for p,(tr,r,k) in t.items():
            per=[sum(c[i] for c in tr) for i in range(len(tr[0]))]
            al=[y for c in tr for y in c]
            print(f"   {v:13} {p} trips/20 per tree {per}  mean {sum(al)/len(al):.2f} max {max(al)} requests {r/20:.1f} KB {k/20:.0f}  first tree: {[c[0] for c in tr]}")
