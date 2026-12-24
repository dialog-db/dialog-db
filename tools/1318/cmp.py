import sys,os
S='/tmp/claude-0/s/859081668780/scratchpad'
def rd(d):
    r={}
    for l in open(f'{S}/ks-{d}.log'):
        if l.startswith('KEYS '):
            p=l.split(); r[tuple(p[1:5])]=(int(p[5]),int(p[6]))
    return r
D={d:rd(d) for d in ['k-base','k-seq','both','keys'] if os.path.exists(f'{S}/ks-{d}.log')}
for shape in ['one','many','wide']:
  for a in ['false','true']:
    print(f'## {shape} ahead={a}  trips/requests by layout: '+' | '.join(D))
    for n in dict.fromkeys(k[3] for k in D['keys']):
      print(f'{n:18}',' | '.join(' '.join('%d/%d'%D[d].get((shape,a,str(l),n),(-1,-1)) for l in range(4)) for d in D))
for x in D:
  if x=='keys' or not D[x]: continue
  t=[k for k in D[x] if D['keys'][k][0]>D[x][k][0]]; q=[k for k in D[x] if D['keys'][k][1]>D[x][k][1]]
  lt=[k for k in D[x] if D['keys'][k][0]<D[x][k][0]]
  print(x,'n',len(D[x]),'dearer trips',len(t),'requests',len(q),'cheaper trips',len(lt)); [print('  ',k,D[x][k],D['keys'][k]) for k in (t+[z for z in q if z not in t])[:30]]
