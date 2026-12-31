import re,sys
from collections import Counter
S='/tmp/claude-0/s/811115276875/scratchpad/'
def rd(f):
    d={}
    for b in re.split(r'(?m)^C1 seed ',open(S+f).read())[1:]:
        n,r=b.split(':',1); d[int(n)]=r.split('\nC1 ')[0].split('\ntest ')[0]
    return d
pre,d=sys.argv[1],sys.argv[2]
on,off=rd(f'{pre}-{d}-on.out'),rd(f'{pre}-{d}-off.out')
new=[s for s in on if s not in off or ('view on' in on[s])>('view on' in off[s])]
print('on',len(on),'off',len(off),'new',len(new),new)
print(Counter(tuple(sorted(set(re.findall(r'reads (\w+\((?:Entity\((?:rule|concept|plain|mine))?)',r.split('\n')[0])))) for r in on.values()))
for s in sorted(new,key=lambda s:len(on[s]))[:3]: print(s,on[s][:1800])
