# option under a backtick with a tied number, and patterns over a passed part.
import json
c=[]
def F(t,p,prem,fs): c.append({'rules':f"(deduce (?f :syntax/expansion* `{t}) (?f :syntax/form `{p}) {prem})",'forms':fs,'k':[t,p,prem]})
fs=['(app/p {:b 1})','(app/p {:b 1 :a 1})','(app/p {:b 1 :a 2})','(app/p {:b 1 :a (option 1)})','(app/p {:b 2 :a 1})','(app/p {:b [1] :a [1]})','(app/p {:b [1]})','(app/p {:b 1 :a 1 :c 1})','(app/p {:b 1 :a "x"})','(app/p {:b 1 :a 1.0})']
for pr in ['(?a = 1)','(1 = ?a)','(?a = ?b)','(?b = 1)','(?b = 1) (?a = ?b)','(?z = 1) (?a = ?z)','(unless (?a = 1))','(?a > 0)','(?a = 1.0)','(?a = "x")','(?a = `1)']:
  for p in ['{:b ?b :a (option ?a)}','{:b ?b :a (option ?a) ... _}','{:b ?b :a (option [?a])}','{:b ?a :a (option ?a)}','{:b ?b :a (option (integer ?a))}']:
    for t in ['(app/out ?b)','(app/out {:q (option ?a)})','(app/out ?a)']: F(t,f'(app/p {p})',pr,fs)
nf=['(app/p {:c {}})','(app/p {:c {:a 1}})','(app/p {:c {:a 2}})','(app/p {:c {:a (option 1)}})','(app/p [{} 1])','(app/p [{:a 1} 1])','(app/p (option 1))','(app/p 1)','(app/p [(option 1) 1])','(app/p #{{:a 1}})','(app/p #{{}})']
for pr in ['(?a = 1)','(?z = 1) (?a = ?z)','(unless (?a = 1))']:
  for p in ['{:c {:a (option ?a)}}','[{:a (option ?a)} ?b]','[{:a (option ?a)} ?a]','(option ?a)','[(option ?a) ?b]','[(option ?a) ... _]','#{{:a (option ?a)} ... _}','{:c (option {:a ?a})}','{:c ?c ... _}']:
    F('(app/out)',f'(app/p {p})',pr,nf)
for ty in ['float32','float64','float','integer','natural','number','signed']:
  F('(app/out ?a)',f'(app/p ?a)',f'({ty} ?a)',['(app/p 1)','(app/p 1.5)','(app/p -1)','(app/p "x")'])
  F('(app/out ?a)',f'(app/p ({ty} ?a))','',['(app/p 1)','(app/p 1.5)','(app/p (%s 3))'%ty])
json.dump(c,open('/tmp/ex/h14.json','w')); print(len(c))
