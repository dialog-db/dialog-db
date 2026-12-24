import re,collections
S=__import__('os').environ['S']
def load(f):
    d={}
    for l in open(f):
        if not l.startswith('C '): continue
        p=[x.strip() for x in l.split('|')]; key=tuple(p[0].split()[1:])
        for s in p[1:-1]:
            m=re.match(r'(\w+)(?: w(\d+)/(\d+) p(\d+)/(\d+) r(\d+) n(\d+)| (\d+)/(\d+))',s).groups()
            d[key+(m[0],)]=(int(m[3]),int(m[4]),int(m[5]),int(m[1]),m[6]) if m[1] else (int(m[7]),int(m[8]),0,0,'')
        if p[-1]!='SAME': print('END',key,p[-1],f[-8:])
    return d
h,b=load(S+'wh-c.txt'),load(S+'wb-c.txt')
print(len(h),len(b),'n differs',sum(h[k][4]!=b[k][4] for k in h if k in b))
for i,n in enumerate(('trips','blocks','rows','write trips')):
    ks=[k for k in h if k in b]
    print(n,'head',sum(h[k][i] for k in ks),'base',sum(b[k][i] for k in ks),'more',sum(h[k][i]>b[k][i] for k in ks),'fewer',sum(h[k][i]<b[k][i] for k in ks))
for k in h:
    if k in b and h[k][0]>b[k][0]: print('MORE TRIPS',k,'head',h[k],'base',b[k])
for k in [k for k in h if k in b and h[k][1]>b[k][1]][:25]: print('MORE BLOCKS',k,'head',h[k],'base',b[k])
print('--- sessions, polls and writes, without the first read')
ss=collections.defaultdict(lambda:[0,0,0,0])
for k in h:
    if k in b and k[-1]!='first':
        s=ss[k[:-1]]; s[0]+=h[k][0]; s[1]+=b[k][0]; s[2]+=h[k][1]; s[3]+=b[k][1]
print('sessions',len(ss),'more trips',sum(s[0]>s[1] for s in ss.values()),'fewer',sum(s[0]<s[1] for s in ss.values()), 'totals',[sum(s[i] for s in ss.values()) for i in range(4)])
for k,s in ss.items():
    if s[0]>s[1]: print('SESSION MORE',k,s)
for k in [('keyed','L','demand'),('max','L','demand'),('max','P','demand'),('win','L','demand')]:
    print(k,[(x[-1],h[x][:2],b[x][:2]) for x in h if x[:-1]==k])
