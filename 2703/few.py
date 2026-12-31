import sys,glob,collections
S='' # the folder of the logs, named <word>-<digit>.log
T=collections.defaultdict(lambda:[0]*6);seeds=collections.defaultdict(list);bad=[];n=set()
for f in glob.glob(S+sys.argv[1]+'-[0-9].log'):
  for l in open(f,errors='replace'):
    if l.startswith(('ZF-WRONG','ZF-ERR','ZF-LONG')) or 'panicked' in l: bad.append(l.strip()[:200])
    if not l.startswith('ZF '): continue
    k,x,y=l.rstrip().split(' | ');k=k.split();a,ab=map(int,x.split()[:2]);b,bb=map(int,y.split()[:2]);n.add(k[1])
    t=T[k[3]];t[0]+=1;t[1]+=a;t[2]+=b;t[3]+=b>a;t[4]+=b<a;t[5]=max(t[5],b-a)
    if b!=a: seeds[k[1]].append('%s %s %s %s %s %d>%d'%(k[2],k[3],k[4],k[5],k[6],a,b))
print(len(n),'spaces',bad[:12])
for o,t in T.items(): print(o,'reads %d trips %d>%d longer %d shorter %d most longer %d'%tuple(t))
for s,v in sorted(seeds.items(),key=lambda it:-len(it[1]))[:14]: print(s,len(v),v[:5])
