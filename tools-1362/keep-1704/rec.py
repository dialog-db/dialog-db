# rec.py gen SEED N ORDERS FILE | judge SEED N ORDERS OUT : random rules that read each other in a circle, kept live over writes, against the fixpoint
import random,sys,re,collections
mode,seed,n,orders=sys.argv[1],*map(int,sys.argv[2:5]); B=['a','b','c']; D=['p','q','r']; E=[f'e:{i}' for i in range(7)]
CL=' '.join(f'(claim (:z/{x}* entity) :app.z/{x})' for x in B)+' '+' '.join(f'(claim (:h/{x}* entity) :demo.h/{x})' for x in D)
def rules(r):
    out=[]; nd=r.choice([1,2,2,3])
    for h in D[:nd]:
        for i in range(r.choice([2,2,3])):
            k=r.choice([1,2,3,3,4]) if i else r.choice([1,1,2]); vs=['x','y','u','v','w']; body=[]
            chain=['x']+r.sample(['u','v','w'],k-1)+['y'] if r.random()<.75 else None
            for j in range(k):
                rel=r.choice(B) if i==0 else r.choice(B+D[:nd]*2)
                a,b=(chain[j],chain[j+1]) if chain else (r.choice(vs[:4]),r.choice(vs[:4]))
                if r.random()<.25: a,b=b,a
                body.append((rel,a,b))
            used={v for _,a,b in body for v in(a,b)}
            for v in 'xy':
                if v not in used: body.append((r.choice(B),v,r.choice(sorted(used))))
            if i and r.random()<.35: body.append((r.choice(B),r.choice('xy'),r.choice('xyu')))
            neg=[]
            if r.random()<.2: us=sorted({v for _,a,b in body for v in(a,b)}); neg.append((r.choice(B),r.choice(us),r.choice(us)))
            out.append((h,body,neg))
    return nd,out
rel=lambda x:(':z/' if x in B else ':h/')+x+'*'
def write(R,r):
    out=[]
    for h,body,neg in R:
        P=[f'(?{a} {rel(x)} ?{b})' for x,a,b in body]+[f'(unless (?{a} {rel(x)} ?{b}))' for x,a,b in neg]; r.shuffle(P); out.append(f'(deduce (?x {rel(h)} ?y) {" ".join(P)})')
    r.shuffle(out); return ' '.join(out)
def fix(R,F,nd):
    T={x:set() for x in D}; 
    for x in B: T[x]={(a,b) for y,a,b in F if y==x}
    go=True
    while go:
        go=False
        for h,body,neg in R:
            envs=[{}]
            for x,a,b in body:
                nx=[]
                for e in envs:
                    for s,o in T[x]:
                        if e.get(a,s)!=s: continue
                        f=dict(e); f[a]=s
                        if f.get(b,o)!=o: continue
                        f[b]=o; nx.append(f)
                envs=[dict(t) for t in {tuple(sorted(e.items())) for e in nx}]
            for e in envs:
                if any((e[a],e[b]) in T[x] for x,a,b in neg): continue
                if (e['x'],e['y']) not in T[h]: T[h].add((e['x'],e['y'])); go=True
    return T
def case(i):
    r=random.Random(seed*1000+i); nd,R=rules(r); F=set()
    for x in B:
        for _ in range(r.randint(3,8)): F.add((x,r.choice(E),r.choice(E)))
    W=[sorted(F)]; steps=[(' '.join(f'(assert ({a} {rel(x)} {b}))' for x,a,b in sorted(F)),set(F))]
    for _ in range(8):
        d=[]
        for _ in range(r.choice([1,1,2,4])):
            if r.random()<.5 and F: f=r.choice(sorted(F)); F.discard(f); d.append(('retract',f))
            else: f=(r.choice(B),r.choice(E),r.choice(E)); F.add(f); d.append(('assert',f))
        last={}
        for op,f in d: last[f]=op
        steps.append((' '.join(f'({op} ({a} {rel(x)} {b}))' for (x,a,b),op in last.items()),set(F)))
    return nd,R,steps
if mode=='gen':
    with open(sys.argv[5],'w') as o:
        for i in range(n):
            nd,R,steps=case(i)
            for k in range(orders):
                o.write(f'# {i}.{k}\nD {CL}\nD {write(R,random.Random(i*7+k))}\n'+''.join(f'K (select (?x {rel(x)} ?y))\n' for x in D[:nd])+''.join(f'W {w}\n' for w,_ in steps))
else:
    c=collections.Counter(); reads=collections.defaultdict(list); cur=None; res={}
    for l in open(sys.argv[5],errors='replace'):
        if l.startswith('# '): cur=l[2:].strip(); res[cur]=[]
        elif cur and (re.match(r'\d+ reads',l) or l.startswith(('REFUSED','H '))): res[cur].append(l.rstrip())
    for i in range(n):
        nd,R,steps=case(i); TT=[fix(R,F,nd) for _,F in steps]
        for k in range(orders):
            L=res.get(f'{i}.{k}')
            if L is None: c['missing']+=1; continue
            if any(l.startswith('REFUSED') for l in L): c['refused']+=1; c['  '+re.sub(r'[?:]\S+|\(.*\)','#',L[-1])[:110]]+=1; continue
            j=0; tot=0; first=0
            for si,T in enumerate(TT):
                for d in range(nd):
                    if j+1>=len(L): c['short']+=1; break
                    m=re.match(r'\d+ reads (\d+) err (.*?) held (\d+) rows ?(.*)',L[j]); h=L[j+1]; j+=2
                    want={f'({a} {rel(D[d])} {b})' for a,b in T[D[d]]}; got=set(re.findall(r'\([^()]*\)',m[4])); hp=set(re.findall(r'e:\d',h))
                    if m[2]!='None': c['ERR']+=1; print(i,k,si,L[j-2][:300])
                    c['anew '+('right' if got==want else 'WRONG')]+=1
                    held={(a,b) for a,b in re.findall(r'(e:\d) \S*?(e:\d)',h)}
                    ok=held==T[D[d]]; c['held '+('right' if ok else 'WRONG')]+=1
                    if (not ok or got!=want) and c['shown']<4: c['shown']+=1; print(i,k,'step',si,D[d],R,'\n want',sorted(T[D[d]]),'\n held',h[:400],'\n anew',m[4][:300])
                    if si==0: first+=int(m[1])
                    else: tot+=int(m[1])
            reads[i].append((first,tot))
    print(dict(c)); print('rows read first/after',sum(x[0] for v in reads.values() for x in v),sum(x[1] for v in reads.values() for x in v),'differ by order',sum(len(set(v))>1 for v in reads.values()),'of',len(reads))
    if len(sys.argv)>6: import json; json.dump({k:v for k,v in reads.items()},open(sys.argv[6],'w'))
