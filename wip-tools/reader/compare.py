import json,collections,re
import os; S=os.environ['ZZ']+'/corp/'
L=lambda f:[json.loads(x) for x in open(S+f)]
C=dict((n,t) for n,t in json.load(open(S+'corpus.json')))
strip=lambda t:re.sub(r';[^\n]*','',re.sub(r'"(\\.|[^"\\])*"','""',t))
a,b=L('r8.jsonl'),L('r8b.jsonl'); print(len(a),len(b),[x[0] for x in a]==[x[0] for x in b])
g=collections.Counter(); ex=collections.defaultdict(list)
for x,y in zip(a,b):
    if x!=y:
        t=strip(C[x[0]]); w=tuple(f for f,i in zip(['name','trees','hash','said','steps','stephash','refusals'],range(7)) if x[i]!=y[i])
        k=(w,'@ or comma' if '@' in t or ',' in t else 'neither'); g[k]+=1; ex[k].append((x,y))
for k,n in g.most_common(): print(n,k)
for k in g:
    if k[1]=='neither':
        for x,y in ex[k][:12]: print(k[0],x[0],repr(C[x[0]][:160]),'\n   new',x[1],str(x[3])[:220],x[4],[m[:120] for m in x[6]][:3],'\n   old',y[1],str(y[3])[:220],y[4],[m[:120] for m in y[6]][:3])
a,b=L('r8-broken.jsonl'),L('r8b-broken.jsonl'); d=[(x,y) for x,y in zip(a,b) if x!=y]
print('broken',len(a),'with errors',sum(bool(x[5]) for x in a),'differ',len(d),'errors gone wholly',sum(not x[5] and bool(y[5]) for x,y in d),'trees differ',sum(x[4]!=y[4] for x,y in d),'first error differs',sum(x[5][:1]!=y[5][:1] for x,y in d),'no quote in text',sum("'" not in x[2] for x,y in d))
# an error of the old reader said by the new one nowhere, other than one said again at the same place
lost=[(x,y) for x,y in d if set(y[5])-set(x[5])]; print('some error no longer said',len(lost),'| new errors',sum(bool(set(x[5])-set(y[5])) for x,y in d))
for x,y in sorted([p for p in d if p[0][4]!=p[1][4]],key=lambda p:len(p[0][2]))[:6]+sorted(lost,key=lambda p:len(p[0][2]))[:6]+[p for p in d if "'" not in p[0][2]][:4]: print(repr(x[2])[:200],'\n  new',x[3],[m[:110] for m in x[5]],'\n  old',y[3],[m[:110] for m in y[5]])
