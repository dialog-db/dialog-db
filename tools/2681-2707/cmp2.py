import re,sys
from collections import Counter
exec(open('/tmp/claude-0/s/811115276875/scratchpad/cmp.py').read().split('pre,d=')[0])
def kind(l):
    k=set()
    if 'FAILED' in l:k.add('FAILED '+l[:160])
    if 'view on' in l:k.add('view')
    if 'came BACK' in l:k.add('BACK')
    if 'is LOST' in l:k.add('LOST')
    if 'EARLIER' in l:k.add('EARLIER')
    if re.search('rule on .: reads',l):k.add('comment')
    if 'not level' in l:k.add('unlevel')
    return k
for pre in sys.argv[1:]:
  for d in '23':
    on,off=rd(f'{pre}-{d}-on.out'),rd(f'{pre}-{d}-off.out')
    K=lambda r:Counter(x for v in r.values() for x in kind(v.split('\n')[0]))
    new={s:kind(on[s].split('\n')[0])-(kind(off[s].split('\n')[0]) if s in off else set()) for s in on}
    new={s:k for s,k in new.items() if k}
    print(pre,d,'ON',dict(K(on)),'OFF',dict(K(off)),'NEW',new, 'ENDLESS',sum('NOT END' in v for v in on.values()))
    for s in sorted(new,key=lambda s:len(on[s]))[:2]: print('  >>',s,on[s][:1500])
