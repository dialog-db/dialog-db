import sys,re,glob,collections
S=sys.argv[1]+'/'
D=collections.defaultdict(list)
for f in glob.glob(S+'m-*.txt'):
    b=f.split('m-')[1][:3]
    for l in open(f):
        m=re.search(r'REPLACE (\d+) rules, (.*?) library, reads ahead (\w+), (\w+): (.*); r1',l)
        if not m: print(f,l[:200]);continue
        t={x.group(1):(int(x.group(2)),int(x.group(3))) for x in re.finditer(r'(\w[\w ]*?) (\d+) trips/(\d+) requests',m[5])}
        first=sum(v[0] for k,v in t.items() if 'note' in k or k in('migrate','upgrade'))
        req=sum(v[1] for k,v in t.items() if 'note' in k or k in('migrate','upgrade'))
        D[m[2],int(m[1]),m[3],b,m[4]].append((first,first+sum(v[0] for k,v in t.items() if 'effect' in k),req))
for k in sorted(D): v=D[k]; print(k,len(v),'to first save',sorted(collections.Counter(x[0] for x in v).items()),'to second',sorted(collections.Counter(x[1] for x in v).items()),'requests %.0f'%(sum(x[2] for x in v)/len(v)))
