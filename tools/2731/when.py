import sys,re
when=None;moved=set();prev={}
for l in sys.stdin:
    if l.startswith('T   '):
        d=l[4]; r=dict(re.findall(r'\("(id:one|id:twin)", "([^"]*)"\)',l.split('READS')[1])); bad=r.get('id:one')!=r.get('id:twin')
        if bad and not prev.get(d) and first is None: first=(when,d,r)
        prev[d]=bad
        last=l
    elif l.startswith('T '):
        when=l[2:].strip()
        if when=='start': first=None
wrong=any(prev.values())
print('ends wrong' if wrong else 'ends right','| first differs at:',first)
