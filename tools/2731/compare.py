import glob,re,collections
S='/tmp/claude-0/s/811115276875/scratchpad/o1/'
r=collections.defaultdict(dict);n=collections.Counter()
for p in glob.glob(S+'*'):
    call,dev,off,f=p.split('/')[-1].split('-'); t=open(p).read()
    if re.search(r'^O1 \d+\.\.\d+ devices',t,re.M): n[call,dev,off]+=50
    else: print('BROKEN',p)
    for m in re.finditer(r'^O1 seed (\d+): (.*)$',t,re.M): r[call,dev,off][int(m[1])]=m[2]
kind=lambda w:'fail' if 'FAILED' in w else 'reads' if 'label on' in w else 'held' if 'HELD' in w else 'level'
for call in '10':
  for dev in '23':
    w,o=r[call,dev,'0'],r[call,dev,'1']
    print('call' if call=='1' else 'alone',dev,'devices of',n[call,dev,'0'],n[call,dev,'1'],'| with:',dict(collections.Counter(map(kind,w.values()))),'without:',dict(collections.Counter(map(kind,o.values()))))
    new=[s for s in w if s not in o or (kind(w[s])=='reads' and kind(o[s])!='reads')]
    print('   new',[(s,kind(w[s])) for s in sorted(new)][:60],'cured',len([s for s in o if s not in w]))
