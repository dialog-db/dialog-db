import re,sys
S='/tmp/claude-0/s/610851845494/scratchpad/'
def l(n):
    d={}
    for x in open(S+f'sweep-{n}.log'):
        m=re.search(r'SAY (review facts=40.*) rounds (\d+) blocks (\d+)(?: bytes (\d+))?',x)
        if m: d[m[1]]=(int(m[2]),int(m[3]),int(m[4]))
    return d
import os
a=l(os.environ.get('BASE','rvb'))
for n in sys.argv[1:]:
    b=l(n); ks=[k for k in a if k in b and 'ahead=true' in k]
    print('==',n,len(ks),'rounds',sum(a[k][0] for k in ks),sum(b[k][0] for k in ks),'blocks',sum(a[k][1] for k in ks),sum(b[k][1] for k in ks),'KB',sum(a[k][2] for k in ks)//1000,sum(b[k][2] for k in ks)//1000,'worse',sum(b[k][0]>a[k][0] for k in ks),'blocks more',sum(b[k][1]>a[k][1] for k in ks),max(b[k][1]-a[k][1] for k in ks))
    for k in ks:
        if b[k][0]>a[k][0]: print('  ',k,a[k],'->',b[k])
