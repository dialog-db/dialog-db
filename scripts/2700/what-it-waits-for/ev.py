import json,sys,re,collections as C
for f in sys.argv[1:]:
    d=json.load(open(f)); t0=d['t0']; ms=d['ms']; w=d['wk']
    ev=[e for e in w['ev'] if e['t']-t0<ms and '/api/' in e['u']]
    print(f,'drawn',ms,'api requests at the worker',len(ev),C.Counter(re.sub(r'.*/(\w+)(\?.*)?$',r'\1',e['u']) for e in ev))
    print('  per frame',[(x['u'][:30],sum(1 for e in ((x['f'] or {}).get('f') or []) if '/api/' in e.get('u','') and e['a']-t0<ms)) for x in d['fr']])
    # storage reads: in 20 ms buckets, busiest spans, waves
    io=sorted((o for o in w['io'] if o['k'].startswith('IDB') and o['a']-t0<ms and o['a']>w['t']['o']),key=lambda o:o['a'])
    # union of time with at least one storage read outstanding
    tot=0;end=0;waves=0
    for o in io:
        b=o.get('b') or o['a']
        if o['a']>end: waves+=1; tot+=b-o['a']; end=b
        elif b>end: tot+=b-end; end=b
    print('  storage after ready:',len(io),'reads, some outstanding for %.0f ms, in %d separate stretches'%(tot,waves), 'keys distinct',len({(o['s'],o['q']) for o in io}))
    h=C.Counter(int((o['a']-t0)//100)*100 for o in io); print('  per 100 ms',dict(sorted(h.items())))
    print('  most repeated',C.Counter((o['s'],o['q']) for o in io).most_common(5))
