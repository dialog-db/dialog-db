import subprocess,re,json,random,itertools
def sh(*a): return subprocess.run(a,capture_output=True,text=True,cwd='/home/user/dialog-db').stdout
base='18a3d2b1f'
docs=[]
files=[f for f in sh('git','ls-tree','-r','--name-only',base).split('\n') if re.search(r'\.(rs|clj|md)$',f)]
words=('(concept','(deduce','(effect','(view/','(induce')
for f in files:
    t=sh('git','show',f'{base}:{f}')
    if f.endswith('.clj'): c=[t]
    elif f.endswith('.md'): c=re.findall(r'```(?:clj|clojure|notation)[^\n]*\n(.*?)```',t,re.S)
    else:
        c=re.findall(r'r#+"(.*?)"#+',t,re.S)
        t2=re.sub(r'r#+".*?"#+','',t,flags=re.S); t2=re.sub(r'(?m)^\s*//.*$','',t2)
        for m in re.findall(r'"((?:[^"\\]|\\.)*)"',t2,re.S):
            m=re.sub(r'\\\n\s*','',m); m=m.replace('\\"','"').replace('\\n','\n').replace('\\\\','\\'); c.append(m)
    for d in c:
        if any(w in d for w in words) and len(d)<20000:
            docs.append((f,d))
            if '{{' in d: docs.append((f,d.replace('{{','{').replace('}}','}')))
g='origin/docs/guide-0.6'
for f in sh('git','ls-tree','-r','--name-only',g).split('\n'):
    if f.startswith('guide/') and f.endswith('.md'):
        t=sh('git','show',f'{g}:{f}'); bl=[b for b in re.findall(r'```[^\n]*\n(.*?)```',t,re.S) if any(w in b for w in words)]
        docs+=[('guide '+f,b) for b in bl]
        claims=re.findall(r'(?m)^\(claim .*$',t); 
        docs+=[('guide+claims '+f,'\n'.join(claims)+b) for b in bl]
C='(claim (:t/a text) :demo.t/a)(claim (:t/b* text) :demo.t/b)(claim (:t/n integer) :demo.t/n)(claim (:t/r {:x text :y (option text)}) :demo.t/r)(claim (:t/go {:x text}) :demo.t/go)(claim (:t/any any) :demo.t/any)'
r=random.Random(5)
heads=['(?p :t/r {:x ?x})','(?p :t/r {:x ?x :y ?y})','(?p :t/c {:x ?x})','(?p :demo.t/full {:x ?x})','(?p :demo.t/full* ?x)','(?p :t/new ?x)','(?p :t/a ?x)','(?p :t/a ?x :t/b* ?y)','(?p :t/c {:x (max ?n)})','(?p :t/c {:x ?x :n (min ?n)})','(?p :t/c {:x ?x :n (max ?n) :m (max ?n)})','(?p :t/c {:x ?x :n (max ?n) :m (min ?n)})','(?p :t/c {:x (max ?x ?n)})','(?p ?rel ?x)','(:t/c {:x ?x})','(p:1 :t/c {:x "c"})','?p','"text"','{:x ?x}','[?p :t/c ?x]','(?p :t/c {:x (count ?x)})','(?p :t/c* {:x (distinct ?x)})','(?p :t/c (option ?x))','(?p :t/c {:x ?h})','(?p :t/c {:html ?h})','(?p :t/c {:html ?h :x ?h})','(?p :t/c ?h)','(?p :t/c {:x ?x} :in :session)','(_ :t/c ?x)','(?p :t/c)','(?p)','()','(?x :t/c {:x ?h})','(?p :t/c {(max ?n) ?x})','(?p :t/c [?x (max ?n)])','(?p :t/c {:x ?x ... ?r})','(?p :t/go! {:x ?x})','(?p claim/one {:the :demo.t/a :of ?p :is ?x})']
prem=['(?p :t/a ?x)','(?p :t/b* ?y)','(?p :t/n ?n)','(?p :t/n ?m)','(?h = [:h1 ?x])','(?h = [:h1 ?y])','(?h = "s")','(?h = ?g)','(?g = ?h)','(?h = ?x)','(unless (?p :t/b* ?y))','(unless (?p :t/any ?h))','(?p :t/any ?h)','(?h :t/a ?x)','(?h count ?k)','(?x = ?h)','(unless (?h = ?g))','({:x ?h} = ?g)','(?p :t/a (option ?x))','(option (?p :t/a ?x))','(?p :t/b* (count ?k))','(?p :t/a ?x)','(?p :t/r {:x ?x})','(?p :t/c {:x ?x})','(assert (?p :t/b* ?x))','(retract (?p :t/a ?x))','(assert (?p :t/a ?x) :in :session)','(assert (?p :t/a ?x) (?p :t/b* ?y))','(assert)','(assert* [(?p :t/a ?x)])','(assert (?p :t/a ?x :t/n 1))','(?h = [:ul ... #{[:li ?y]}])','(?h = [:ul (?x)])','(?h = ?h)','[?p]','{:when 1}','?q','"s"','(unless)','(unless (?p :t/a ?x) (?h = [:b ?x]))','(?n > 1)']
attrs=['',':name :t/nm',':doc "d"',':description "d" :order 1',':when 1',':assert #{}',':on :t/go',':x',':description "a" :description "b"',':the :demo.t/z','@name :t/nm',':in :session',':x ?x',':name "n"']
def items(k): return ' '.join(r.choice(prem) for _ in range(k))
for w in ['concept','effect','deduce','deduce*']:
    for h in heads+['','(?p :t/go! {:x ?x})','(?p :t/go! ?x)']:
        for i in range(34):
            H=h
            if w=='deduce*' : H='['+h+r.choice(['',' '+r.choice(heads),' '+h])+']' if i%4 else h
            a=r.choice(attrs) if i%3==0 else ''
            base_p=r.choice(['(?p :t/a ?x) ','(?p :t/a ?x) (?p :t/n ?n) ','(?p :t/n ?n) ',''])
            tail='(assert (?p :t/b* ?x))' if w=='effect' and i%3 else ''
            named=' name: ?x' if i==17 else ''
            docs.append(('gen',f'{C}({w} {H} {a} {base_p}{items(i%4)} {tail}{named})'))
maps=['{:when #{(?p :t/a ?x)} :assert #{(?p :t/b* ?x)}}','{:the :demo.t/z :when #{(?p :t/a ?x)} :assert #{(?p :t/b* ?x)}}','{:the ?x :when #{(?p :t/a ?x)}}','{:the "x"}','{}','{:when #{(?p :t/a ?x)}}','{:when #{} :assert #{(?p :t/a "x")}}']
for w in ['deduce','induce','concept','effect','deduce*']:
    for m in maps:
        for e in ['',' 1',' (?p :t/a ?x)',' :name :t/x']: docs.append(('map',f'{C}({w} {m}{e})'))
# a word inside a word, in quotes, in macros, in queries
inner=['(concept (?p :t/c {:x ?x}) (?p :t/a ?x))','(deduce (?p :t/b* ?x) (?p :t/a ?x))','(effect (?p :t/go! {:x ?x}) (assert (?p :t/a ?x)))','(concept (?p :demo.t/full {:x ?x}) (?p :t/a ?x))','(concept (?p :t/c {:h ?h}) (?h = [:b ?x]) (?p :t/a ?x))','(concept (?p :t/c {:x ?x :n (max ?n)}) (?p :t/a ?x) (?p :t/n ?n))','(concept ?z)','(effect)']
for i in inner:
    for o in ["(assert (p:1 :t/any '%s))","(retract %s)","(unless %s)","(select %s)","(select ('%s syntax/analyze ?k))","(select ('%s syntax/expand ?k))","(select (`%s syntax/analyze ?k))","(deduce (?f :syntax/expansion* `%s) (?f :syntax/form `(app/m)))(app/m)","(deduce (?f :syntax/expansion* `%s) (?f :syntax/form `(app/m ?x)))(app/m ?u)","(deduce (?f :syntax/expansion* `%s) (?f :syntax/form `(app/m ?x)))(app/m \"s\")","(concept (?q :t/o {:x ?x}) %s)","(concept (?f :syntax/expansion* `%s) (?f :syntax/form `(app/m ?p)))(app/m p:1)","(deduce {:when #{(?f :syntax/form `(app/m))} :assert #{(?f :syntax/expansion* `%s)} :name :concept})(app/m)","(deduce {:when #{%s} :assert #{(?p :t/a ?x)}})","#{%s}","%s @name :t/z","%s @doc \"x\""]:
        docs.append(('wrap',C+o%i))
        docs.append(('two',C+i+'\n'+r.choice(inner)))
seen=set();out=[]
for f,d in docs:
    if d in seen: continue
    seen.add(d); out.append({'from':f,'text':d})
json.dump(out,open('/tmp/ex/docs.json','w'))
from collections import Counter
print(len(out),Counter(o['from'].split('/')[0].split(' ')[0] for o in out))
