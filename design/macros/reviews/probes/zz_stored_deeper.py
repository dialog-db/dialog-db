# Deeper nesting, comparisons with nested constants, types over passed trees, quotes beside values.
import json
C="(claim (:my/n* any) :my.app/n) (claim (:my/m* any) :my.app/m) "
c=[]
H=["[?x [4 5]]","[?x '[4 5]]","[?x {:a 4}]","{:k ?x :v [4 5]}","[?x [[4] {:a [5]}]]","[?x [4 [?x 5]]]","{:k {:j ?x :v [4 5]}}","[?x []]","[?x {}]","[[4 5] {:a 4}]","[?x [4 'sym]]","[[4 5] 'sym ?x]","[?x '(a 4) [4 5]]","['(a 4) [4 5]]","[`(a ?x) [4 5]]","[?x `(a 4)]","[?x '4]","[?x '\"s\"]","[?x \"_\" [\"?q\"]]","[?x [person:a :k true -1.5]]","{:a 4 :b [4 5]}","'(a 4)","'(a [4 5])","`(a [4 5])","'(a '[4 5])","`4","`?x","?x","'4","'{:a (b 1)}","'[a 4]"]
R=["[_ [?y ?z]]","[_ {:a ?y}]","{:v [?y ... _] ... _}","[_ ?z]","[_ [4 5]]","[_ [4 ... _]]","[_ [[?y] ?z]]","[_ {}]","[_ []]","{:k {:v [4 5] ... _}}","[[4 5] ?z]","[[?a ?b] {:a ?y}]","[_ ?z [4 5]]","{:b [4 5] ... _}","(integer ?z)","(integer _)","(text _)","(text ?z)","(keyword _)","(list _)","(map _)","(entity _)","(any _)","(any ?z)","(boolean _)","[(integer _) _]","[_ (list _)]"]
def D(p,t='(app/is)'): return f"(deduce (?f :syntax/expansion* `{t}) (?f :syntax/form `(app/p ?x)) {p})"
fs=['(app/p 1)','(app/p "s")','(app/p [4 5])','(app/p (a 4))']
for h in H:
  s=f"(deduce (?f :my/n* {h}) (?f :syntax/form `(app/p ?x))) "
  for r in R: c.append({'rules':C+s+D(f"(?f :my/n* {r})"),'forms':fs,'k':[h,r]})
  for q in ["(?f :my/n* [_ ?z]) (?z = [4 5])","(?f :my/n* ?z) (?z = [1 [4 5]])","(?f :my/n* [_ ?z]) (?z = '[4 5])","(?f :my/n* ?z) (?z = [?q [4 5]])","(?f :my/n* ?z) (?z = [?q '[4 5]])","(?f :my/n* ?z) (unless (?z = [?_q [4 5]]))","(?f :my/n* [_ ?z]) (unless (?z = {:a 4}))","(unless (?f :my/n* [_ [4 5]]))","(?f :my/n* [?z [?w 5]]) (?w = 4)","(?f :my/n* [_ ?z]) (integer ?z)","(?f :my/n* ?z) (integer ?z)","(?f :my/n* ?z) (unless (integer ?z))","(?z = [4 5]) (?f :my/n* [_ ?z])"]:
    c.append({'rules':C+s+D(q),'forms':fs,'k':[h,q]})
  c.append({'rules':C+s+"(deduce (?f :my/m* [?z [4 5]]) (?f :my/n* ?z)) "+D("(?f :my/m* [?z ?w])","(app/is ?z ?w)"),'forms':fs,'k':[h,'relay']})
json.dump(c,open('/tmp/ex/h18.json','w')); print(len(c))
