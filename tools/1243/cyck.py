import collections
K='/SCRATCH/gen/'; d=collections.defaultdict(dict); st=op=n=bad=rows=rep=0
sw=lambda l:l.replace(':h/',':g/').replace('demo.h/','demo.g/').replace(':c/',':d/')
for l in open(K+'cyc.out'):
    a=l.rstrip('\n').split(' | ',2)
    if 'STANDING' in l: st+=1; st<4 and print(l[:500]); continue
    if a[1]=='OPEN': op+=1; op<3 and print(l); continue
    d[a[0]][a[1]]=a[2]
for k,q in d.items():
    for s,x in q.items():
        if ':g/' in s or ':d/' in s: continue
        n+=1; rows+=x.count('(n:'); rep+='left something' in x
        if sorted(sw(x))!=sorted(q[sw(s)]): bad+=1; bad<4 and print(k,s,x[:300],'\n   ',q[sw(s)][:300])
print('n',n,'rows',rows,'reported',rep,'differ',bad,'stale',st,'open',op)
