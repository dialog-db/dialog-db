# facts.py SEED [OWNERS] -> one line of facts
import random,sys
r=random.Random(int(sys.argv[1])); E=[f'e:{i}' for i in range(5)]; out=['(assert (page:1 :z/title "T"))']; H=E+['page:1','page:1']
one=set()
for rel in ['has*','to*','block*']:
    for _ in range({'has*':8,'to*':6,'block*':4}[rel]): out.append(f'(assert ({r.choice(H)} :z/{rel} {r.choice(E+["page:1"]*(r.random()<.15))}))')
for e in E+['page:1']:
    if r.random()<.8: out.append(f'(assert ({e} :z/by {r.choice(E[:int(sys.argv[2])] if len(sys.argv)>2 else E)}))')
    if r.random()<.6: out.append(f'(assert ({e} :z/inside {r.choice(H)}))')
    if r.random()<.8: out.append(f'(assert ({e} :z/name "{r.choice(["x","y","zz"])}"))')
    if r.random()<.6: out.append(f'(assert ({e} :z/note "{r.choice(["x","y","zz"])}"))')
    if r.random()<.2: out.append(f'(assert ({e} :z/hide "x"))')
    for _ in range(r.choice([0,1,2])): out.append(f'(assert ({e} :z/tag* "{r.choice(["x","y","zz"])}"))')
    for k in 'abc':
        if r.random()<.4: out.append(f'(assert ({e} :z/log {{"{k}" {r.choice(E)}}}))')
print(' '.join(dict.fromkeys(out)))
