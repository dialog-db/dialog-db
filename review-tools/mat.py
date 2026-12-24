import run,collections,sys,os,glob
from concurrent.futures import ThreadPoolExecutor as T
n=int(sys.argv[1]); s=int(sys.argv[2])
def j(v): return v,run.run(v,s,n)
for v,r in T(2).map(j,sys.argv[3].split(',')):
    first={}; later=collections.Counter()
    for w in r[1]:
        if w[0] not in first: first[w[0]]=w
        elif w[1]!='end' and w[2][0]=='Pull' : later[(w[0],w[2][1]+'<-'+w[2][2])]+=1
    k=collections.Counter(('<-'.join(w[2][1:]) if w[1]!='end' else 'APART')+' '+' '.join(w[4].split(' ')[:3] if 'lost 0' in w[4] else w[4].split(' ')[:2]) for w in first.values())
    sp=collections.Counter(x[1] for x in later)
    ref=sum(' REFUSED' in open(f).read() for f in glob.glob(f'{run.W}mxd/{v}-{s}/p*/s*'))
    print(v,'programs',n,'wrong',len(first),'| pulls',{'<-'.join(a[1:]):c for a,c in sorted(r[0].items()) if a[0]=='Pull'},'| first wrong',dict(k),'| then wrong in programs',dict(sp),'| refused pushes',ref,r[4] or '',set(r[5]),flush=True)
