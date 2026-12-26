import json
c=[]
C="(claim (:my/part* any) :my.form/part)(claim (:my/n any) :my.form/n)(claim (:my/i integer) :my.form/i)"
R=lambda c_,w:f"(deduce {{:when #{{{w}}} :assert #{{(?f {c_})}}}})"
X=lambda t,w:R(f':syntax/expansion* `{t}',w)
def P(rules,forms): c.append({'rules':C+' '.join(rules),'forms':forms})
A=['(app/a 1)','(app/a 2)','(app/a [1 2])','(app/a {:a 1})','(app/a "one")','(app/a sym)','(app/a :k)','(app/a (app/in 1))','(app/a #{1})']
part=R(':my/part* ?x','(?f :syntax/form `(app/a ?x))'); any_=X('(app/any)','(?f :syntax/form `(app/a _))')
for r in ['(?f :my/part* 1)','(?f :my/part* `1)','(?f :my/part* `(app/in ?y))','(?f :my/part* `[?y ?z])',"(?f :my/part* '1)","(?f :my/part* 'sym)","(?f :my/part* `sym)",'(?f :my/part* [?y ?z])','(?f :my/part* [1 ?z])','(?f :my/part* {:a ?z})','(?f :my/part* {:a ?z ... _})','(?f :my/part* [... ?z])','(?f :my/part* #{1 ... _})','(?f :my/part* (keyword ?z))','(?f :my/part* (list ?z))','(?f :my/part* :k)','(?f :my/part* _)','(?f :my/part* [(integer ?z) ?q])','(?f :my/part* (option ?z))','(?f :my/part* ?z) (?z = [?q ?r])','(?f :my/part* ?z) (?z = `[?q ?r])','(?f :my/part* ?z) (?z = [1 2])','(?f :my/part* ?z) (?z = "one")','(unless (?f :my/part* [1 _]))','(unless (?f :my/part* `1))','(?f :my/part* (distinct ?z))','(?f :my/part* (count ?z))',"(?f :my/part* ?z) (?z = '[1 2])","(?f :my/part* '[1 2])","(?f :my/part* `[1 2])","(?f :my/part* `{:a 1})"]:
    P([part,X('(app/is)',f'(?f :syntax/form `(app/a _)) {r}'),any_],A)
# mixed: one rule passes a part on by the relation, another says a value
P([R(':my/part* ?x','(?f :syntax/form `(app/b ?x))'),R(':my/part* 1','(?f :syntax/form `(app/a _))'),X('(app/is)','(?f :syntax/form `(app/a _)) (?f :my/part* 1)'),any_],A[:2])
P([R(':my/part* 1','(?f :syntax/form `(app/a _))'),X('(app/is)','(?f :syntax/form `(app/a _)) (?f :my/part* 1)'),any_],A[:2])
# numbers tied, in every place
V=lambda v:R(f':my/n {v}','(?f :syntax/form `(app/a 1))')+R(f':my/n 7','(?f :syntax/form `(app/a 2))')
W='(?f :syntax/form `(app/a _)) '
for v in ['4','4.0','4.5','-4','"4"',':k','[4 5]','[:foo 4]','["x" 4]','[sym 4]'.replace('sym',"'sym"),'{:a 4}','{:a 4 :b 5}','#{4}','#{4 5}','[4]','[4 4]','{:a [4]}','18446744073709551615','-9223372036854775808','1e300','{:a {:a 4}}','[[4 1]]','entity:x']:
    for r in ['(?f :my/n 4)','(?f :my/n ?x) (?x = 4)','(?f :my/n (integer ?x)) (?x = 4)','(?f :my/n (natural ?x)) (?x = 4)','(?f :my/n (float ?x)) (?x = 4)','(?f :my/n (float ?x)) (?x = 4.5)','(?f :my/n (integer ?x)) (?x = 4.5)','(?f :my/n [?x ?y]) (?x = 4)','(?f :my/n [?y (integer ?x)]) (?x = 4)','(?f :my/n [:foo (integer ?x)]) (?x = 4)','(?f :my/n ["x" ?x]) (?x = 4)',"(?f :my/n ['sym ?x]) (?x = 4)",'(?f :my/n {:a ?x}) (?x = 4)','(?f :my/n {:a (integer ?x) ... _}) (?x = 4)','(?f :my/n #{?x ... _}) (?x = 4)','(?f :my/n #{?x}) (?x = 4)','(?f :my/n [... ?x]) (?x = 4)','(?f :my/n [?x ... _]) (?x = 4)','(?f :my/n [... (integer ?x)]) (?x = 4)','(?f :my/n [?x ?x]) (?x = 4)','(?f :my/n {:a (option ?x)}) (?x = 4)','(?f :my/n ?x) (?x = ?y) (?y = 4)','(?f :my/n ?x) (?x = 4) (?x = 4.0)','(?f :my/n ?x) (?x = 4) (?x = 5)','(?f :my/n ?x) (?x > 3)','(?f :my/n ?x) (?y = 4) (?x > ?y)','(?f :my/n ?x) (?y = 4) (?z = 1) (?x = (?y + ?z))','(unless (?f :my/n (integer ?x))) (?x = 4)','(?f :my/n ?x) (?x = -4)','(?f :my/n (integer ?x)) (?x = -4)','(?f :my/n ?x) (natural ?x) (?x = 4)','(?f :my/n (number ?x)) (?x = 4)','(?f :my/n ?x) (?x = 1e300)','(?f :my/n ?x) (?x = 18446744073709551615)','(?f :my/n [[?x ?y]]) (?x = 4)','(?f :my/n {?x 4})','(?f :my/n {?k ?x}) (?x = 4)','(?f :my/n {?k (integer ?x)}) (?x = 4)','(?f :my/n (natural8 ?x)) (?x = 4)']:
        P([V(v),X('(app/is)',W+r),any_],A[:2])
for v in ['?x','[?x]','{:a ?x}','(integer ?x)','[(integer ?x) 1]','#{?x}','(distinct ?x)','(count ?x)','(sum ?x)']:
    for k in ['4','4.5','-4']:
        P([R(f':my/n {v}',f'(?f :syntax/form `(app/a _)) (?x = {k})'),X('(app/is)',W+'(?f :my/n 4)'),X('(app/isl)',W+'(?f :my/n [4])'),X('(app/isi)',W+'(?f :my/n (integer _))'),any_],A[:2])
for t in ['?x','[?x 1]','{:a ?x}','#{?x 9}']:
    P([X(f'(app/is {t})',W+'(?f :my/n ?x) (?x = 4)'),V('4'),any_],A[:2]); P([X(f'(app/is {t})',W+'(?x = 4)'),any_],A[:2])
json.dump(c,open('/tmp/ex/h8.json','w')); print(len(c))
