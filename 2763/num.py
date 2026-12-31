import glob,re,collections
t=collections.OrderedDict(); out=[]
for f in sorted(glob.glob('/tmp/claude-0/s/610851845494/scratchpad/zn-*.log')):
    for l in open(f,errors='replace'):
        if 'WRONG' in l or 'panicked' in l or 'Error' in l: out.append(l[:200])
        if not l.startswith('ZN '): continue
        p=l.strip().split(' | '); take=re.search(r'take=(\w+)',l).group(1)
        g=lambda x:(list(map(int,x.split('[')[0].split())),eval(x[x.index('['):]))
        a,b=g(p[1]),g(p[2]); used=a[1][0]>0
        q=t.setdefault((used,take),[0]*10)
        q[0]+=1;q[1]+=a[0][0];q[2]+=b[0][0];q[3]+=b[0][0]>a[0][0];q[4]+=b[0][0]<a[0][0];q[5]+=a[0][1];q[6]+=b[0][1];q[7]+=b[0][1]>a[0][1];q[8]+=a[0][2];q[9]+=b[0][2]
        if b[0][0]>a[0][0] or b[0][1]>a[0][1]: out.append(f[-5]+' '+l.strip()[:220])
print('used,take: reads trips> longer shorter blocks> more asks>')
for k,v in t.items(): print(k,v)
print(len(out)); print('\n'.join(out[:40]))
