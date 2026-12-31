import json,statistics as S,collections as C
g=C.defaultdict(list)
for l in open('rep.jsonl'): r=json.loads(l); g[r['V'],r['on']].append(r)
f=lambda L:'%d (%d-%d)'%(S.median(L),min(L),max(L))
for k in sorted(g): R=g[k]; print('%-6s warm %-5s n=%d drawn %s  of it the warming %d  drawn less it %s  ready %d  after %d  n %s %s'%(k[0],k[1],len(R),f([r['ms'] for r in R]),S.median(r['replay'] for r in R),f([r['ms']-r['replay'] for r in R]),S.median(r['ready'] for r in R),S.median(r['ms']-r['replay']-r['ready'] for r in R),R[0]['n'],R[0].get('st')))
