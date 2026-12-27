import sys; import generate as gen
K='abcde'
rules={'one':['(deduce (?p @a ?t) (?p :r/up ?u) (?u @a ?t))','(deduce (?p @d "yes") (?p @a "open"))','(deduce (?p @b ?t) (?p :r/from ?t))'],
 'any':['(deduce (?p @a ?t) (?p :r/up ?u) (?u @a ?t))','(deduce (?p @d "yes") (?p @a "open"))','(deduce (?p @? ?t) (?p :r/key* ?k) (?p :r/from ?t))'],
 'two':['(deduce (?p @a ?t) (?p :r/up ?u) (?u @a ?t))','(deduce (?p @b ?t) (?p @a ?t))','(deduce (?p @c ?t) (?p :r/up ?u) (?u @c ?t))','(deduce (?p @c ?t) (?p @b ?t))'],
 'none':['(deduce (?p @d "yes") (?p @a "open"))']}
for n,rs in rules.items():
    c=gen.claims('E','')+' '+' '.join('(claim (:n/%s text) :app.n/%s)'%(k,k) for k in K)
    open(f'{sys.argv[1]}/r.{n}','w').write('\n'.join([c]+[gen.spell(r,sp,'') for r in rs for sp in 'ER']))
qs=[]
for k in K: qs+=[gen.spell(f'(select (p:3991 @{k} ?t))',sp,'') for sp in 'ER']
qs.append(gen.spell('(select (p:3991 @? ?t))','E',''))
open(f'{sys.argv[1]}/q.t','w').write('\n'.join(qs))
