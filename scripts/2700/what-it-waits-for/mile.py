import json,sys,statistics as S
def m(f):
    d=json.load(open(f)); t0=d['t0']; w=d['wk']; top=[e for e in (d['fr'][0]['f']['f'] or []) if 'u' in e]; o={}
    r=lambda x:x-t0
    o['worker ready']=r(w['t']['o'])
    def req(pred,n=0):
        L=sorted((e for e in top if pred(e)),key=lambda e:e['a']); return L[n] if len(L)>n else None
    def put(name,e):
        if e: o[name+': asked']=r(e['a']); o[name+': answered']=r(e.get('b') or (e['c'][0][0] if e['c'] else e.get('h') or e['a']))
    q=lambda s:(lambda e:s in e['u'])
    put('1 first answer of worker',req(q('meta/query')))
    put('2 page writes where it is',req(q('/transact')))
    put('3 frame of the hub: guest program',req(q('guest_bg')))
    put('4 frame: site',req(q('/api/site')))
    put('5 frame: first view',req(lambda e:'level=1' in e['u']))
    sp=lambda e:'did' in e['u'].split('/repository/')[-1][:4] and '/repository/' in e['u']
    put('6 first question of the space',req(sp))
    put('7 commit in the space',req(lambda e:sp(e) and 'transact' in e['u']))
    put('8 invite',req(q('/invite')))
    put('9 frame of the space: guest program',req(q('guest_bg'),1))
    put('A frame of the space: styles',req(q('wa-eb4fe8aa'),1))
    put('B site, second',req(q('/api/site'),1))
    L=[e for e in top if sp(e) and 'level=1' in e['u']]; put('C first view of the space',L and min(L,key=lambda e:e['a']))
    o['drawn']=d['ms']; return o
R={v:[m(f'tl-{v}-{k}.json') for k in map(int,sys.argv[1])] for v in sys.argv[2:]}
ks=[]; 
for v in R:
    for o in R[v]:
        for k in o: 
            if k not in ks: ks.append(k)
for k in sorted(ks,key=lambda k:S.median([o[k] for v in R for o in R[v] if k in o])):
    print('%-48s'%k,*['%s %6.0f'%(v,S.median([o[k] for o in R[v] if k in o])) if any(k in o for o in R[v]) else v+'      -' for v in R])
