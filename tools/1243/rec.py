import itertools
K='/SCRATCH/gen/'
L=[':memory',':session','memory:a']; out=[]
B={'reach':'(?a :n/reach* ?c)','reachall':'(?a :n/reach* ?c :in _)','reachall+ses':'(?a :n/name _ :in :session) (?a :n/reach* ?c :in _)','reachall+un':'(?a :n/name _) (?a :n/reach* ?c :in _)'}
for k,b in B.items():
  for n,e in itertools.product(L,L):
    out.append(f'''# {k} name={n} edge={e}
(claim (:n/name text) :app.n/name) (claim (:n/next* entity) :app.n/next)
(claim (:n/reach* entity) :demo.n/reach) (claim (:n/far* entity) :demo.n/far)
(deduce (?a :n/reach* ?b) (?a :n/next* ?b))
(deduce (?a :n/reach* ?c) (?a :n/next* ?b) (?b :n/reach* ?c))
(deduce (?a :n/far* ?c) {b})
!(assert (n:1 :n/name "one" :in {n})) (assert (n:1 :n/next* n:2 :in {e}))
'''+'\n'.join(f'? (select (?a :n/far* ?c{q}))' for q in('',' :in :session',' :in memory:a',' :in _',' :in ?l')))
open(K+'rec.txt','w').write('\n----\n'.join(out))
