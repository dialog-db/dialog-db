import re,sys
def l(f):
    d={};fi={}
    for x in open(f):
        m=re.match(r'T (\S+) (\w+) round (\d+) trips/blocks (\d+)/(\d+) rows (\d+) full (\d+) n(\d+)',x)
        if m: d[(m[1],m[2],int(m[3]))]=tuple(map(int,m.groups()[3:]))
        elif x.startswith('T '): fi[tuple(x.split()[1:3])]=x.split('first')[1].strip()
    return d,fi
(h,hf),(b,bf)=l(sys.argv[1]),l(sys.argv[2])
for k in hf:
    ks=[x for x in h if x[:2]==k and x in b]
    print(k,'first',hf[k],'/',bf[k],'polls',len(ks),'trips h/b',sum(h[x][0] for x in ks),sum(b[x][0] for x in ks),'blocks',sum(h[x][1] for x in ks),sum(b[x][1] for x in ks),'rows',sum(h[x][2] for x in ks),sum(b[x][2] for x in ks),'n differs',sum(h[x][4]!=b[x][4] for x in ks))
    for x in ks:
        if h[x][2]>2*b[x][2]+40 or h[x][0]>b[x][0]+3 or h[x][1]>b[x][1]*2+5: print('   round',x[2],'head t/b/rows/full',h[x][:4],'base',b[x][:4])
