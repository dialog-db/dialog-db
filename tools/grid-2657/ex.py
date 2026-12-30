import json,sys
d=sys.argv[1]; late={l.split('\t')[0]:l.rstrip('\n').split('\t') for l in open(f'{d}/new.txt')}
w=json.load(open(f'{d}/{sys.argv[2]}.wrong.json')); seen={}
for k,ids in w.items():
    for i in ids:
        _,_,_,s,o=late[i]; es=[x for x in o.split()+s.split() if ':e:' in x or ':l:' in x]
        if len(es)!=1: continue
        x=es[0]; W=x[0]
        when='0.6 '+x[2] if x in s.split() else ('0.5 sent' if W+':s' in o.split()[o.split().index(x):] else '0.5 unsent')
        seen.setdefault((x[4:],when),[]).append((len(o.split())+len(s.split()),o,s,i))
for k in sorted(seen): r=min(seen[k]); print(f'{k[0]:14} {k[1]:10} {len(seen[k]):4}  0.5.1 [{r[1]}] 0.6 [{r[2]}]  #{r[3]}')
