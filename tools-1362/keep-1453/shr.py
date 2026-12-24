import sys,subprocess,os,re
S=__import__('os').environ['S']
def live(t,files):
    o=subprocess.run([f'{S}/zm-{t}','zz_moves::zz_live','--exact','--nocapture'],env={**os.environ,'FILES':','.join(files)},cwd=f'{S}/{t}/rust/dialog-notation',capture_output=True,text=True).stdout
    return {l.split()[1]:' '.join(l.split()[2:]) for l in o.split('\n') if l.startswith('LIVE')}
def forms(l):
    out=[];n=0;c='';q=False
    for ch in l:
        c+=ch
        if ch=='"': q=not q
        if q: continue
        n+=(ch=='(')-(ch==')')
        if ch==')' and n==0: out.append(c.strip());c=''
    return out
def save(p,f): open(f,'w').write('\n'.join(' '.join(x) for x in p)+'\n')
def bad(t,ps):
    fs=[f'{S}/shr-{os.getpid()}-{i}.txt' for i in range(len(ps))]
    for p,f in zip(ps,fs): save(p,f)
    r=live(t,fs); [os.remove(f) for f in fs]
    return [r.get(f,'').startswith('DIFFERS') for f in fs]
if __name__=='__main__':
    t,f=sys.argv[1:3]; p=[forms(l) for l in open(f).read().strip().split('\n')]
    assert bad(t,[p])[0]
    ch=True
    while ch:
        ch=False
        # drop trailing/any documents, facts
        cands=[p[:i]+p[i+1:] for i in range(len(p)-1,1,-1)]
        for i in range(0,len(cands),12):
            b=bad(t,cands[i:i+12])
            if any(b): p=cands[i+b.index(True)];ch=True;break
        if ch: continue
        F=p[1];n=max(1,len(F)//2)
        while n>=1 and not ch:
            cs=[[p[0],F[:i]+F[i+n:]]+p[2:] for i in range(0,len(F),n)]
            for i in range(0,len(cs),16):
                b=bad(t,cs[i:i+16])
                if any(b): p=cs[i+b.index(True)];ch=True;break
            n//=2
        if ch: continue
        cs=[[p[0][:i]+p[0][i+1:]]+p[1:] for i in range(len(p[0])-1)]
        b=bad(t,cs)
        if any(b): p=cs[b.index(True)];ch=True
    save(p,f+'.min'); print(open(f+'.min').read()); print(live(t,[f+'.min']))
