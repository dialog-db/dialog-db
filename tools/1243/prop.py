# property: a relation R read :in ?l and a definition with the one member (R :in _) are placed alike, at two and three levels
import random,sys
K='/SCRATCH/gen/'
rnd=random.Random(7)
L=[':memory',':session','memory:a','memory:b']
CL='(claim (:n/w integer) :app.n/w) (claim (:n/v integer) :app.n/v) (claim (:n/u integer) :app.n/u) (claim (:n/z* integer) :app.n/z)\n'
def body(var, rels):
    # a random body deriving ?var
    n=rnd.choice([1,2,2,3]); src=rnd.choice(rels); ms=[f'(?t {src} ?{var} :in {rnd.choice(["_","_","_",":memory",":session"]) if src.startswith(":n/") else "_"})']
    for i in range(n-1):
        r=rnd.choice(rels); v=rnd.choice(['_','_','?q%d'%i,'?'+'abn'[i]+'x'])
        ms.append(f'(?t {r} {v} :in _)')
    rnd.shuffle(ms); return ' '.join(ms)
out=[]
N=int(sys.argv[1])
for k in range(N):
    base=[':n/w',':n/v',':n/u',':n/z*']
    star=rnd.choice(['','*']); 
    p=CL
    for r in 'ijkl': p+=f'(claim (:h/{r}{s} integer) :demo.h/{r})\n' if (s:=star) else f'(claim (:h/{r} integer) :demo.h/{r})\n'
    v=rnd.choice(['n','m','zz'])
    # many-valued source in a one-valued head is refused: use only one-valued sources then
    def mk(var,extra):
        while True:
            b=body(var,base+extra)
            if star or f':n/z* ?{var} ' not in b: return b
    p+=f'(deduce (?t :h/i{star} ?{v}) {mk(v,[])})\n'
    p+=f'(deduce (?s :h/j{star} ?y) (?s :h/i{star} ?y :in _))\n'
    p+=f'(deduce (?t :h/k{star} ?{v}) {mk(v,[f":h/i{star}"])})\n'
    p+=f'(deduce (?t :h/l{star} ?x) (?t :h/k{star} ?x :in _))\n'
    f=rnd.choice(['max','min'])
    p+=f'(concept (?t :c/f {{:n ({f} ?n)}}) (?t :h/k{star} ?n :in _) (?t {rnd.choice(base)} _ :in _))\n(concept (?t :c/g {{:n ?n}}) (?t :c/f {{:n ?n}} :in _))\n(concept (?t :c/h {{:n ?n}}) (?t :c/g {{:n ?n}} :in _))\n'
    w=[]
    for s in range(1,4):
        for r in base:
            for _ in range(2 if r.endswith('*') else 1):
                if rnd.random()<.85: w.append(f'(assert (n:{s} {r} {rnd.randint(1,9)} :in {rnd.choice(L)}))')
    rnd.shuffle(w); m=len(w)//2
    p+='!'+' '.join(w[:m])+'\n!'+' '.join(w[m:])+'\n'
    q=[]
    for a in 'ijkl':
        q+= [f'(select (?t :h/{a}{star} ?x :in {l}))' for l in ('?l',)]
        q+= [f'(select (?t :h/{a}{star} ?x{l}))' for l in ('',' :in _',' :in :session')]
    for a in 'fgh': q+=[f'(select (?t :c/{a} {{:n ?n}}{l}))' for l in(' :in ?l','',' :in _')]
    out.append(f'# P{k}\n'+p+'\n'.join('? '+x for x in q))
open(K+'prop.txt','w').write('\n----\n'.join(out))
