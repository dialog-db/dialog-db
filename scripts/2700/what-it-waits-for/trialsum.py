import json,statistics as S,collections as C
g=C.defaultdict(list)
for l in open('trial.jsonl'): r=json.loads(l); g[-2 if r['on'] is None else r['on']].append(r)
name={-1:'plain start',0:'nothing taken over',1:'rules',2:'plans',4:'views',7:'rules, plans and views',-2:'(first, left out)'}
f=lambda L:'%d (%d-%d)'%(S.median(L),min(L),max(L))
for k in (-1,0,1,2,4,7):
    R=g[k]; 
    if R: print('%-24s n=%d ready to drawn %s   whole %d'%(name[k],len(R),f([r['ms']-r['replay']-r['ready'] for r in R]),S.median(r['ms']-r['replay'] for r in R)),R[0].get('st'))
