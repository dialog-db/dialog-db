import sys,re,itertools,subprocess,os
from gen import case,CL
S=os.environ['S']; W=sys.argv[2] if len(sys.argv)>2 else 'base'
seed=int(sys.argv[1]); out,(ps,h)=case(seed,0)
fs=[]
for l in out[1+len(CL):]:
    if l.startswith('D (assert'): fs+=re.findall(r'\(assert \(e:\d :k/[a-z]+\*? .*?\)\)(?= \(|$)',l[2:])
def go(fs,ps):
    n=len(ps); os_=list(itertools.permutations(range(n)))[:120]
    t='#case 1\n'+'\n'.join(CL)+'\n'+'\n'.join('D '+f for f in fs)+'\n'
    for i,o in enumerate(os_): t+=f'D (deduce {{:when #{{{" ".join(ps[j] for j in o)}}} :assert #{{(_ claim/many {{:the :demo.out/o{i} :of ?s :is {h}}})}}}})\nS (select (_ claim/many {{:the :demo.out/o{i} :of ?s :is ?r}}))\n'
    p=f'{S}/keep-1752/shr{seed}.txt'; open(p,'w').write(t)
    r=subprocess.run(f'cd $S/{W}/rust/dialog-notation; CASES={p} $S/zk-{W} zz1733::zz_run --exact --nocapture',shell=True,capture_output=True,text=True).stdout
    a=[re.sub(r'o\d+:','',l) for l in r.split('\n') if l.startswith('= ')]
    return ('REFUSED' not in r and len(a)==len(os_) and len(set(a))>1),os_,a
print('start',go(fs,ps)[0],len(fs))
ch=True
while ch:
    ch=False
    for L in(ps,fs):
        for x in list(L):
            L2=[y for y in L if y!=x]
            if L is ps and not any(h in y for y in L2): continue
            if go(fs,L2)[0] if L is ps else go(L2,ps)[0]: L.remove(x); ch=True
ok,o,a=go(fs,ps); print('\n'.join(fs)); print(ps,h)
for x,y in zip(o,a): print(x,y)
