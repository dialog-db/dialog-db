import json,random,statistics as st,sys
random.seed(1); D=[json.load(open(p)) for p in sys.argv[2:]]; ref=sys.argv[1]
def per(d,m,n):
    a=d[m][n]; R=len(d['first'][n]); k=len(a)//R; return [st.median(a[i*k:i*k+k]) for i in range(R)]
for m in D[0]:
    out=[]
    base=[x for d in D for x in per(d,m,ref)]
    for n in D[0][m]:
        if n==ref: continue
        v=[x for d in D for x in per(d,m,n)]; r=[a/b for a,b in zip(v,base)]
        bs=sorted(st.median(random.choices(r,k=len(r))) for _ in range(4000))
        out.append('%s %+.1f%% [%+.1f, %+.1f]'%(n,100*st.median(r)-100,100*bs[100]-100,100*bs[3900]-100))
    print('%-8s %6.1f ms '%(m,st.median(base)),' | '.join(out))
