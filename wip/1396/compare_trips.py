import sys
S=''
def rd(f):
    d={}
    for l in open(S+f):
        c=l.strip().split(',')
        if c[0]=='ROW' and len(c)==11: d[tuple(c[1:6])]=tuple(map(int,c[6:]))
    return d
b=rd(sys.argv[1]); hs=[(n,rd(n)) for n in sys.argv[2:]]
print('base',len(b),[ (n,len(h)) for n,h in hs])
for n,h in hs:
    for mode in('demand','ahead'):
        for how in('concept','rule','first','ten'):
            q=[k for k in b if k in h and k[4]==mode and k[3].startswith(how)]
            if q: print(n,mode,how,len(q),'waits more',sum(h[k][3]>b[k][3] for k in q),'max',max(h[k][3]-b[k][3] for k in q),'req more',sum(h[k][2]>b[k][2] for k in q),'max',max(h[k][2]-b[k][2] for k in q),'warm sum %.2f'%(sum(h[k][4] for k in q)/sum(b[k][4] for k in q)))
for k in b:
    if any(k in h and h[k][3]>b[k][3] for n,h in hs) and k[4]=='demand': print(k,'rows',b[k][0],'base %d/%d/%.1f'%(b[k][3],b[k][2],b[k][4]/1e3),*['%d/%d/%.1f'%(h[k][3],h[k][2],h[k][4]/1e3) for n,h in hs if k in h])
