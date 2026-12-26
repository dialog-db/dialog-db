# Constants that hold only a blank, a name that looks like a variable, or a quote.
import json
C="(claim (:my/n* any) :my.app/n) "
c=[]
fs=['(app/p 1)','(app/p _)','(app/p ?q)','(app/p [_ 1])',"(app/p '4)","(app/p (quote (quote 4)))",'(app/p {})','(app/p [])']
for h in ["'_","'[_ 1]","'?x","'[... ?x]","'(quote (quote 4))","'''4","'{:a _}","'[]","'{}","'()","'#{_}"]:
  for r in ['?z','_',"(?f :my/n* ?z) (?z = `_)","(?f :my/n* ?z) (?z = `[?q 1])",'[?y 1]','{}','[]']:
    p=r if r.startswith('(?f') else f'(?f :my/n* {r})'
    c.append({'rules':C+f"(deduce (?f :my/n* {h}) (?f :syntax/form `(app/p ?x))) (deduce (?f :syntax/expansion* `(app/is {'?z' if '?z' in r else 1})) (?f :syntax/form `(app/p ?x)) {p})",'forms':fs,'k':[h,r]})
for t in ["'(app/o _)","'(app/o ?x)","`(app/o _)","`(app/o ''4)","`(app/o '_)","'(app/o '4)","`(app/o [4 5] {:a 4})","'(app/o {:a [4 5]})","`(app/o ?x [4 5])"]:
  c.append({'rules':f"(deduce (?f :syntax/expansion* {t}) (?f :syntax/form `(app/p ?x)))",'forms':fs,'k':[t]})
for p in ["(app/p _)","(app/p '_)","(app/p '4)","(app/p ''4)","(app/p [4 5])","(app/p {:a [4 5] :b ?x})","(app/p [[4 5] ?x])","(app/p {:a {:c 4} :b ?x})"]:
  c.append({'rules':f"(deduce (?f :syntax/expansion* `(app/o)) (?f :syntax/form `{p}))",'forms':fs+['(app/p [4 5])','(app/p {:a [4 5] :b 1})','(app/p [[4 5] 1])','(app/p {:a {:c 4} :b 1})'],'k':[p]})
json.dump(c,open('h15.json','w')); print(len(c))
