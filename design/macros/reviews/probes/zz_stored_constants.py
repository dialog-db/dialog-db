# Constants in own relations: every head against every read, nested ones too.
import json
C="(claim (:my/n* any) :my.app/n) (claim (:my/s any) :my.app/s) "
vals=['4','4.5','-3','"x"','"_"','"?a"',':k','person:a','true','[4 5]','[]','{}','[[4 5] 6]','{:a 4}','{:a [4 5]}','{:a [4 5] :b 6}','{:a {:b "x"}}','[{:a 1} 2]','#{4 5}','#{}','[#{1}]','{:a #{1 2}}','["_" 1]','[:k person:a]','[true 1.5]','{"s" 1}','[-3 4]','[4.0 5]',
 '[?x 4]','{:a [4 5] :b ?x}','{:a ?x :b {:c 4}}','[[4 5] ?x]','[?x #{1 2}]','[?x {:a 4}]',"'4","'sym","'[4 5]",'`[4 5]',"'(quote 4)","'person:a","'[sym 4]","'(a 4)",'`(a 4)','`(a ?x)','`[?x 4]','(integer ?x)','[(integer ?x) 4]']
reads=vals[:]+['?z','_','[?y ... _]','[4 ... _]','[... _]','{:a ?y}','{:a 4 ... _}','{:a ?y ... _}','{:a [4 5] :b ?r}','{:a [?q ?r] ... _}','{:a [4 5] ... _}','[[4 5] ?r]','[?r ?r]','(option ?z)','(integer ?z)','(text ?z)','[(integer ?z) 5]','#{4 ... _}','#{?y}','[?y #{1 2}]','[?y {:a 4}]']
def S(v): return f"(deduce (?f :my/n* {v}) (?f :syntax/form `(app/p ?x)))"
def D(p,t='(app/out)'): return f"(deduce (?f :syntax/expansion* `{t}) (?f :syntax/form `(app/p ?x)) {p})"
fs=['(app/p 1)','(app/p "x")','(app/p 4)']
c=[]
for i,v in enumerate(vals):
    for r in reads:
        t='(app/is ?z)' if r=='?z' else '(app/out)'
        c.append({'rules':C+S(v)+' '+D(f'(?f :my/n* {r})',t),'forms':fs,'k':[v,r]})
    c.append({'rules':C+S(v)+' '+D(f'(unless (?f :my/n* [4 5]))'),'forms':fs,'k':[v,'unless 45']})
    c.append({'rules':C+S(v)+' '+D(f'(unless (?f :my/n* {v}))') ,'forms':fs,'k':[v,'unless self']})
    for w in (['(?f :my/n* ?z) (?z = %s)','(?f :my/n* [?z ?q]) (?z = %s)','(?f :my/n* {:a ?z ... _}) (?z = %s)','(?f :my/n* ?z) (unless (?z = %s))']):
        for r in ['4','[4 5]',"'[4 5]",'"x"','{:a 4}',"4.0"]:
            c.append({'rules':C+S(v)+' '+D(w%r),'forms':fs,'k':[v,w%r]})
json.dump(c,open('/tmp/ex/h13.json','w')); print(len(c))
