import json,sys,re,collections
L=[json.loads(l) for f in sys.argv[2:] for l in open(f)]
c=collections.Counter(); keep=[]
for x in L:
    for i in x['differs']:
        r,f,a,b=x['rules'],x['forms'][i],x['inv'][i],x['eng'][i]
        first=r.split('(app/p ',1)[1]
        if re.search(r'\.\.\. \{:v',r) and re.sub(r'\{:v (.*)\}',r'\1',b)!=a and '[v ' in a: k='C1 map in run template'
        elif a.startswith('refused') and 'named part' in a and b.startswith('refused'): k='words'
        elif f=='(app/p {})': k='empty struct'
        elif re.match(r'\(app/p \{:',f) and not first.startswith('{'): k='named part, positional pattern'
        else: k='other'; keep.append((len(r)+len(f),x['n'],r,f,a,b))
        c[k]+=1
print(c); keep.sort()
seen=set(); n=0
for _,q,r,f,a,b in keep:
    if q in seen: continue
    seen.add(q); n+=1
    if n>int(sys.argv[1]): break
    print('#',q,r[:460]); print('   form',f[:220]); print('   inv',a[:240]); print('   eng',b[:240])
print(len({k[1] for k in keep}),'rules')
