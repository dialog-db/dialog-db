# model.py BIN SEED N RETRACT PULL [WHERE] [OPEN]   (RETRACT, PULL, OPEN: 0 or 1)
# WHERE: letters a write's layer is drawn from: p primary, a b durable, s session
# OPEN=1 leaves out programs whose outcome #1356 decides
import random,sys,re,os,subprocess
BIN,SEED,N,RET,PULL=sys.argv[1],int(sys.argv[2]),int(sys.argv[3]),sys.argv[4]=='1',sys.argv[5]=='1'
WHERE=sys.argv[6] if len(sys.argv)>6 else 'ppaabs'
OWN=os.environ.get('OWN',WHERE)
ALONE=float(os.environ.get('ALONE','.7'))
OPEN=len(sys.argv)>7 and sys.argv[7]=='1'
D='''(claim (:layer/type entity) :dialog.layer/type) (claim (:t/many* text) :app.t/many) (claim (:s/b* text) :app.s/b) (claim (:s/a text) :app.s/a) (claim (:c/v* text) :app.c/v) (claim (:c/hold boolean) :app.c/hold) (claim (:o/out* text) :app.o/out) (claim (:d/link* entity) :app.d/link) (claim (:d/one text) :demo.d/one) (claim (:d/many* text) :demo.d/many) (claim (:d/tag* text) :demo.d/tag) (claim (:d/un* text) :demo.d/un)
---
(assert (memory:a :layer/type :branch)) (assert (memory:b :layer/type :branch))
---
!stack
---
'''
X=[1,2,3];V=['a','b','c'];L=' :in _'
RULES={'many':f'(deduce (?x :d/many* ?v) (?x :s/b* ?v{L}) (unless (?x :c/hold true{L})))',
 'link':f'(deduce (?y :d/many* ?v) (?x :d/link* ?y{L}) (?x :t/many* ?v{L}))',
 'tag':f'(deduce (?x :d/tag* ?v) (?x :s/b* ?v{L}))',
 'unt':f'(deduce (?x :d/un* ?v) (?x :t/many* ?v{L}) (unless (?x :d/tag* ?v)))'}
def run(text):
    open('m.in','w').write(text)
    if os.path.exists('m.out'):os.remove('m.out')
    subprocess.run([BIN],env={**os.environ,'PROBE':'m.in','PROBE_OUT':'m.out'},capture_output=True)
    return {s.split('\n')[0]:s for s in ('\n'+open('m.out').read()).split('\n## ')[1:]}
got=run(''.join(f'## {n}\n{D}{t}\n' for n,t in RULES.items()))
IDS={n:re.search(r'RULE (rule:\w+)',got[n])[1] for n in RULES}
proj=lambda F:{f[:3] for f in F}
def derive(F,rules):
    P=proj(F);o=set()
    if 'many' in rules:o|={('d/many',x,v) for r,x,v in P if r=='s/b' and ('c/hold',x,'true') not in P}
    if 'link' in rules:o|={('d/many',y,v) for r,x,v in P if r=='t/many' for q,z,y in P if q=='d/link' and z==x}
    tag={('d/tag',x,v) for r,x,v in P if r=='s/b'} if 'tag' in rules else set()
    o|=tag
    if 'unt' in rules:o|={('d/un',x,v) for r,x,v in P if r=='t/many' and ('d/tag',x,v) not in tag}
    return o|P
READS={'many':{'s/b','c/hold'},'link':{'d/link','t/many'},'tag':{'s/b'},'unt':{'t/many','d/tag'}}
HEAD={'many':'d/many','link':'d/many','tag':'d/tag','unt':'d/un'}
def moved(touched,standing,newr):
    t=set(touched)|{HEAD[r] for r in newr}
    for _ in range(3):t|={HEAD[r] for r in standing if READS[r]&t}
    return t
class Skip(Exception):pass
class Rep:
    # F: facts (relation, entity, value, layer); prev, pr: facts and rules at the last commit here
    def __init__(s):s.F=set();s.prev=None;s.pr=None;s.rules=[];s.effs=[];s.stay=False;s.sh=None
    def commit(s,A0,R0,newr,gone,newe,alone=False):
        # on the branch alone only the primary is there: the layers stay owed
        if alone:
            p=lambda F:{f for f in F if f[3]=='p'}
            F0,prev=set(s.F),set(s.F) if s.prev is None else set(s.prev)
            s.prev=None if s.prev is None else p(prev);s.F=p(F0)
            s.commit(A0,R0,newr,gone,newe)
            s.F|=F0-p(F0);s.prev|=prev-p(prev);return
        # a branch never induced on adopts its head: what it holds is no arrival
        adopt=s.prev is None
        old=set(s.F) if adopt else set(s.prev);oldr=list(s.rules) if adopt else s.pr
        lag=set() if adopt else s.F-s.prev
        cur=(s.F-R0)|A0;s.effs+=newe
        stim=set(A0)|{f for f in lag if f in cur}
        rules=[r for r in s.rules if r not in gone]+newr
        s.std=rules;s.nw=newr;s.t0={f[0] for f in A0|R0}
        F=s.rounds(cur,s.rules+newr if s.stay else rules,derive(old,oldr),stim,newe)
        # as #1356 has it: the retracted rule answers until the commit is over
        if OPEN and gone and F!=s.rounds(cur,s.rules+newr,derive(old,oldr),stim,newe):raise Skip
        s.rules=rules;s.F=F;s.prev=set(F);s.pr=list(rules)
    def rounds(s,cur,rules,before,stim,newe):
        inst={e['n'] for e in newe};mv=moved(s.t0,s.std,s.nw) if s.stay else None
        for _ in range(14):
            now=derive(cur,rules);P=proj(cur);A=set()
            for e in s.effs:
                h=e['h'];rows={r for r in now if r[0]==h}
                if mv is not None and e['n'] not in inst and h.startswith('d/') and h not in mv:continue
                if e['n'] in inst:pass
                elif h.startswith('d/'):rows-=before
                else:rows&={f[:3] for f in stim if e['l'] is None or f[3]==e['l']}
                if e['l'] is not None:rows&={f[:3] for f in cur if f[3]==e['l']}
                for _,x,k in rows:
                    cv=[v for r,y,v in P if r=='c/v' and y==x];b=e['b']
                    vs=[k] if b=='none' else cv if b=='cv' else ([k] if k in cv else [])
                    A|={(e['w'],x,v,'p') for v in vs}
            A={f for f in A if f[:3] not in P}
            if not A:return cur
            before=now;inst=set();stim=A;cur=cur|A
            if mv is not None:mv=moved({f[0] for f in A},s.std,[])
        raise Skip
T={'p':'','a':' :in memory:a','b':' :in memory:b','s':' :in :session'}
def fact(f):
    r,x,v,l=f;return f'(x:{x} :{r}{"" if r=="c/hold" else "*"} '+('true' if r=='c/hold' else f'x:{v}' if r=='d/link' else f'"{v}"')+T[l]+')'
def gen(g):
    B=[];Ex=[];M=Rep();sh=Rep();sh.stay=True;cnt=[0]
    def eff(avail):
        hs=['t/many']+(['d/many']*2 if {'many','link'}&set(avail) else [])+(['d/un']*2 if 'unt' in avail else [])
        h=g.choice(hs);l=g.choice([None,'a']) if h=='t/many' else None;cnt[0]+=1
        return dict(n=cnt[0],h=h,l=l,b=g.choice(['cv','cv','cvk','none']),w=g.choice(['o/out','o/out','o/out','t/many','s/b']))
    def etext(e):
        v='?c' if e['b']=='cv' else '?k';b={'cv':'(?x :c/v* ?c :in _)','cvk':'(?x :c/v* ?k :in _)','none':''}[e['b']]
        return f'(effect (?x :{e["h"]}* ?k{" :in memory:a" if e["l"] else L}) :name :app/e{e["n"]} {b} (assert (?x :{e["w"]}* {v})))'
    def do(R,ret,first=False,alone=False):
        A,Z=set(),set();newr=[];gone=[];newe=[]
        for _ in range(g.randint(1,3)):
            if ret and R.F and g.random()<.3:
                c=[f for f in sorted(R.F,key=str) if f[0]!='o/out']
                if c:
                    f=g.choice(c)
                    if f not in A:Z.add(f)
                continue
            r=g.choice(['s/b','t/many','c/v','c/v','d/link','c/hold']);x=g.choice(X);w='p' if alone else g.choice(WHERE if R is M else OWN)
            # a session is its stack's, and the puller opens a new one at each pull
            if r=='c/hold' or (w=='s' and R is not M):w='p'
            f=(r,x,'true' if r=='c/hold' else g.choice(X) if r=='d/link' else g.choice(V),w)
            # with pulls, no held fact is asserted again: it arrives as an assertion
            if f not in Z and not(PULL and f[:3] in proj(R.F)):A.add(f)
        if first:newr=g.sample(sorted(RULES),g.randint(2,4));newe=[eff(newr) for _ in range(g.randint(1,3))]
        elif RET and R is M and g.random()<.45:
            if R.rules and g.random()<.7:gone=[g.choice(R.rules)]
            left=[r for r in sorted(RULES) if r not in R.rules]
            if left and g.random()<.4:newr=[g.choice(left)]
        if not(A or Z or newr or gone):A={('o/out',9,f'z{len(B)}','p')}
        if os.environ.get('SETTLE') and R is not M and not alone:A|={('o/out',9,f'y{len(B)}',l) for l in 'ab'}
        R.commit(A,Z,newr,gone,newe,alone);sh.commit(A,Z,newr,gone,newe,alone)
        q=[f'(retract {IDS[r]})' for r in gone]+[etext(e) for e in newe]+[f'(assert {fact(f)})' for f in sorted(A,key=str)]+[f'(retract {fact(f)})' for f in sorted(Z,key=str)]
        g.shuffle(q);B.append(' '.join([RULES[r] for r in newr]+q))
        for r in('o/out','s/b','t/many'):
            B.append(f'(select (?x :{r}* ?v :in _))');Ex.append(tuple({(str(x),v) for q,x,v,l in Q.F if q==r and (not alone or l=='p')} for Q in (R,sh)))
    do(M,False,True)
    if not PULL:
        for _ in range(g.randint(4,8)):do(M,True)
        return B,Ex
    two=Rep();last=[set()]
    def pull():
        cur={f for f in M.F if f[3]!='s'};new=cur-last[0]
        if proj(new)&proj(two.F):raise Skip
        two.F|=new;two.rules=list(M.rules);two.effs=list(M.effs);last[0]=cur
        B.extend(['!on two','!pull','!stack'])
    pull();do(two,False)
    for _ in range(g.randint(2,4)):
        B.append('!on main')
        for _ in range(g.randint(1,2)):do(M,False)
        pull()
        if g.random()<ALONE:
            B.append('!alone')
            for _ in range(g.randint(1,3)):do(two,False,alone=True)
            B.append('!stack')
        for _ in range(g.randint(1,2)):do(two,False)
    return B,Ex
g=random.Random(SEED);P={};skipped=0
while len(P)<N:
    try:P[f'g{len(P)}']=gen(g)
    except Skip:skipped+=1
got=run(''.join(f'## {n}\n{D}'+'\n---\n'.join(b)+'\n' for n,(b,_) in P.items()))

tot=0;w=[set(),set()];rw=[0,0]
for n,(b,ex) in P.items():
    assert 'FAILED' not in got[n]
    rows=[set(re.findall(r'\(x:(\d) :\S+ \\"(\w+)\\"',l)) for l in got[n].split('\n') if l.startswith('ROWS')]
    assert len(rows)==len(ex)
    for r_,e in zip(rows,ex):
        tot+=1
        for k in (0,1):
            if r_!=e[k]: w[k].add(n);rw[k]+=1
print('answers',tot,'skipped',skipped);print('intended model: programs wrong',sorted(w[0]),'answers',rw[0]);print('with #1356: programs wrong',sorted(w[1]),'answers',rw[1])

if os.environ.get('LIST'):
    bad=[]
    for n in w[0]:
        b,ex=P[n];rows=[set(re.findall(r'\(x:(\d) :\S+ \\"(\w+)\\"',l)) for l in got[n].split('\n') if l.startswith('ROWS')]
        for k,(a,e) in enumerate(zip(rows,ex)):
            if a!=e[0]:
                sel=[i for i,t in enumerate(b) if t.startswith('(select')][k];bad.append((len(' '.join(b[:sel])),n,sel,a,e[0]));break
    print('first wrong: extra',sum(bool(x[3]-x[4]) for x in bad),'missing',sum(bool(x[4]-x[3]) for x in bad))
    for _,n,sel,a,e in sorted(bad,key=lambda x:x[0])[:int(os.environ['LIST'])]:
        b=P[n][0];print('##',n,b[sel],'got',sorted(a),'intended',sorted(e));print('\n'.join(t for t in b[:sel] if not t.startswith('(select')))
