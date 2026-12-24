import itertools,sys
D='''(claim (:n/name text) :app.n/name) (claim (:n/tag* text) :app.n/tag) (claim (:n/next* entity) :app.n/next)
(claim (:n/reach* entity) :demo.n/reach) (claim (:n/far* entity) :demo.n/far) (claim (:n/deep* entity) :demo.n/deep) (claim (:n/alone* text) :demo.n/alone)
(deduce (?a :n/reach* ?b) (?a :n/next* ?b))
(deduce (?a :n/reach* ?c) (?a :n/next* ?b) (?b :n/reach* ?c))'''
L=[':memory',':session','memory:a']
say={'un':'','all':' :in _','ses':' :in :session','mem':' :in :memory'}
READS=['',' :in :memory',' :in :session',' :in memory:a',' :in _',' :in ?l']
out=[]
# recursion: name member said m1, optional tag member said m2 (none, unless, positive), far read by deep said d
for m1 in say:
  for m2 in ['none']+[k+':'+v for k in ('pos','not') for v in ('un','all','ses')]:
    for d in ('un','all','ses'):
      for name,edge in itertools.product(L,L):
        if m2=='none': body=''; tags=[None]
        else:
          k,v=m2.split(':'); body=f' (?a :n/tag* "p"{say[v]})'
          if k=='not': body=f' (unless{body})'
          tags=[None,name,edge] if k=='not' else [name,edge]
          tags=list(dict.fromkeys(tags))
        for tag in tags:
          t=f'(assert (n:1 :n/tag* "p" :in {tag}))' if tag else ''
          p=f'''# R {m1} {m2} {d} name={name} edge={edge} tag={tag}
{D}
(deduce (?a :n/far* ?c) (?a :n/name _{say[m1]}) (?a :n/reach* ?c){body})
(deduce (?a :n/deep* ?c) (?a :n/far* ?c{say[d]}) (?a :n/name _ :in _))
(deduce (?a :n/alone* ?x) (?a :n/name ?x) (unless (?a :n/far* _)))
(assert (n:1 :n/name "one" :in {name})) (assert (n:1 :n/next* n:2 :in {edge})) {t}'''
          qs=[f'? (select (?a :n/{r}* ?c{q}))' for r in ('far','deep') for q in READS]+['? (select (?a :n/alone* ?x))']
          out.append(p+'\n'+'\n'.join(qs))
open(sys.argv[1],'w').write('\n----\n'.join(out)); print(len(out))
out=[]
F='''(claim (:p/name text) :app.p/name) (claim (:p/tag* text) :app.p/tag) (claim (:p/rank* natural) :app.p/rank)'''
folds={'count':('tag*','(count ?n)','text'),'distinct':('tag*','(distinct ?n)','text'),'max':('rank*','(max ?n)','n'),'min':('rank*','(min ?n)','n')}
for f,(rel,h,ty) in folds.items():
  for m1 in say:
    for m2 in ('un','all','ses'):
      for d in ('un','all','ses'):
       for depth in (1,2):
        v={'text':['"a"','"b"'],'n':['1','2']}[ty]
        p=f'''# F {f} {m1} {m2} {d} {depth}
{F}
(concept (?t :h/f {{:x ?x :n {h}}}) (?t :p/name ?x{say[m1]}) (?t :p/{rel} ?n{say[m2]}))
(concept (?t :h/g {{:x ?x :n ?n}}) (?t :h/f {{:x ?x :n ?n}}{say[d]}))
'''+('''(concept (?t :h/k {:x ?x :n ?n}) (?t :h/g {:x ?x :n ?n} :in _))
''' if depth==2 else '')+f'''(assert (t:1 :p/name "s" :in :session)) (assert (t:1 :p/{rel} {v[0]} :in :session))
(assert (t:2 :p/name "m")) (assert (t:2 :p/{rel} {v[0]})) (assert (t:2 :p/{rel} {v[1]} :in :session))
(assert (t:3 :p/name "a" :in memory:a)) (assert (t:3 :p/{rel} {v[0]} :in memory:a)) (assert (t:3 :p/{rel} {v[1]}))'''
        c='k' if depth==2 else 'g'
        out.append(p+'\n'+'\n'.join(f'? (select (?t :h/{r} {{:x ?x :n ?n}}{q}))' for r in (c,'f') for q in READS))
open(sys.argv[2],'w').write('\n----\n'.join(out)); print(len(out))
