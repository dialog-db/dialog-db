import re,collections,sys
d=collections.defaultdict(dict)
for l in open('/SCRATCH/gen/'+sys.argv[1]):
    a=l.rstrip('\n').split(' | ',2)
    if len(a)<3: d[a[0]]['err']=l; continue
    d[a[0]][a[1]]=a[2]
c=collections.Counter(); bad=[]
pairs=[('h','i','j'),('h','k','l'),('c','f','g'),('c','g','h')]
for t,q in d.items():
    if 'OPEN' in q or 'err' in q: c['open']+=1; bad.append((t,'open',str(q)[:300])); continue
    for ns,a,b in pairs:
        for s in q:
            if f':{ns}/{a}' in s:
                s2=s.replace(f':{ns}/{a}',f':{ns}/{b}')
                rows=lambda x: sorted(re.findall(r'"((?:[^"\\]|\\.)*)"',x.split('] ~ ')[0]))
                x=rows(q[s].replace(f':{ns}/{a}',f':{ns}/{b}')); y=rows(q[s2])
                rx='left some' in q[s]; ry='left some' in q[s2]
                kind='free' if '?l' in s else 'other'
                c[ns,a,kind,'n']+=1
                if x!=y: c[ns,a,kind,'ROWS']+=1; bad.append((t,s,x,y))
                elif rx!=ry: c[ns,a,kind,'REPORT']+=1; bad.append((t,s,'rep',rx,ry))
for k,v in sorted(c.items(),key=str): print(k,v)
for b in bad[:int(sys.argv[2])]: print(b)
