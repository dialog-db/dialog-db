# ph4.py > ph4 : hand-made bodies for the three points: many suppliers, two lists that bound each other, and a rival at 999 or 1,000
import random,re
T=open(__import__('os').environ['S']+'/keep-1688/ph3').read().split('\n'); C=[l for l in T if l.startswith('C ')][0]
F=[]
for c in range(3):
    for i in range(600):
        F.append(f'(assert (log:{c} :l/log {{"n{1000+i}" m:{c}-{i}}})) (assert (m:{c}-{i} :m/text "t{i%30:02}"))')
        if i%3==0: F.append(f'(assert (log:{c} :l/alt {{"n{1000+i}" m:{c}-{(i*7)%600}}}))')
        if i%40==0: F.append(f'(assert (m:{c}-{i} :m/key "n{1000+(i*3)%600}"))')
        if i%50==0: F.append(f'(assert (m:{c}-{i} :m/in log:{(c+1)%3}))')
        if i%60==0: F.append(f'(assert (m:{c}-{i} :m/next* m:{c}-{(i+590)%600}))')
    F.append(f'(assert (log:{c} :l/name "log {c}")) (assert (log:{c} :l/from "n1590"))')
for p in range(4): F.append(f'(assert (page:{p} :p/log log:{p%3})) (assert (page:{p} :p/from "n{1585+p}")) (assert (page:{p} :p/to "n{1590+p}"))')
for u in range(6): F.append(f'(assert (u:{u} :u/reads* log:{u%2}))')
L='(?c :l/log {?k ?m})'; A='(?c :l/alt {?j ?n})'; X='(?m :m/text ?x)'
B={'pages and readers, any page\'s from':[L,'(?p :p/log ?c)','(?u :u/reads* ?c)','(?p :p/from ?a)','(?k >= ?a)'],
'two bind the bound':[L,'(?p :p/log ?c)','(?p :p/from ?a)','(?c :l/from ?a)','(?k >= ?a)'],
'two bind the list, one written':[L,'(page:0 :p/log ?c)','(?p :p/log ?c)','(?p :p/from ?a)','(?k >= ?a)',X],
'three bind the list, bound of one':[L,'(?p :p/log ?c)','(?c :l/name "log 1")','(?u :u/reads* ?c)','(page:1 :p/from ?a)','(?k >= ?a)'],
'bound of a page that names another list':[L,'(?p :p/log ?c)','(?q :p/log ?d)','(?q :p/from ?a)','(?k >= ?a)','(?u :u/reads* ?c)'],
'two bounds of two pages':[L,'(?p :p/log ?c)','(?p :p/from ?a)','(?q :p/log ?c)','(?q :p/to ?b)','(?k >= ?a)','(?k < ?b)'],
'lists bound each other, list written':['(log:0 :l/log {?k ?m})','(log:1 :l/alt {?j ?n})','(?k >= ?j)','(?j >= "n1580")'],
'lists bound each other both ways':[L,A,'(page:0 :p/log ?c)','(?k >= ?j)','(?j >= ?k)','(?j > "n1570")'],
'lists bound each other, free lists':[L,'(?d :l/alt {?j ?n})','(?k > ?j)','(?j >= "n1590")'],
'each bound a key of the other\'s member':[L,A,'(page:0 :p/log ?c)','(?m :m/key ?a)','(?j >= ?a)','(?n :m/key ?b)','(?k >= ?b)'],
'the same, one with a window':[L,A,'(page:0 :p/log ?c)','(page:0 :p/from ?z)','(?k >= ?z)','(?n :m/key ?b)','(?k >= ?b)','(?j >= ?k)'],
'three lists in a ring':['(log:0 :l/log {?k ?m})','(log:1 :l/log {?j ?n})','(log:2 :l/log {?i ?o})','(?k >= ?j)','(?j >= ?i)','(?i >= "n1595")'],
'rival by constant, list of a page':[L,'(page:0 :p/log ?c)','(page:0 :p/from ?a)','(?k >= ?a)',X,'(?x < "t05")'],
'rival by constant, list free':[L,'(cfg:0 :p/from ?a)','(page:0 :p/from ?a)','(?k >= ?a)',X,'(?x < "t05")'],
'rival by constant, list free 2':[L,'(page:0 :p/from ?a)','(?k >= ?a)',X,'(?x < "t05")'],
'rival few, list of any page':[L,'(?p :p/log ?c)','(?p :p/from ?a)','(?k >= ?a)','(?m :m/key ?y)','(?y < "n1100")'],
'rival few, list free':[L,'(page:0 :p/from ?a)','(?k >= ?a)','(?m :m/key ?y)','(?y < "n1100")'],
'rival few, window written':[L,'(?p :p/log ?c)','(?k >= "n1595")','(?m :m/key ?y)','(?y < "n1100")'],
'rival many next, any page':[L,'(?p :p/log ?c)','(?p :p/from ?a)','(?p :p/to ?b)','(?k >= ?a)','(?k < ?b)','(?m :m/next* ?y)'],
'list by its members':[L,'(?m :m/in ?c)','(page:0 :p/from ?a)','(?k >= ?a)'],
'window written, two name the list':[L,'(?p :p/log ?c)','(?u :u/reads* ?c)','(?k >= "n1595")',X],
}
names=open('ph4.names','w'); r=random.Random(4); R=[]
for i,(n,b) in enumerate(B.items()):
    names.write(n+'\n'); seen=set()
    for t in range(14):
        P=tuple(b if t==0 else b[::-1] if t==1 else r.sample(b,len(b)))
        if P in seen: continue
        seen.add(P); R.append(f'R (concept (?m :q/r{i*100+len(seen)-1}* {{:k ?k}}) {" ".join(P)})')
print('n4\n'+C+'\nS\nF '+' '.join(F)+'\n'+'\n'.join(R)+'\nP\n==')
