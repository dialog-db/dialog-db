import subprocess,sys,os,random,shutil,hashlib,collections
W=os.environ['W'].rstrip('/')+'/'
BIN={'f':(W+'flf',W+'f2'),'o':(W+'flo',W+'old'),'p':(W+'flp',W+'p1'),'g':(W+'flg',W+'f2')}
READS={'o':0,'p':0,'f':1,'g':2}
END=os.environ.get('END','f')
class R:
    def __init__(s,i,v,d): s.i,s.v,s.d=i,v,d; os.makedirs(f'{d}/r{i}'); s.start(True)
    def start(s,fresh):
        b,t=BIN[s.v]; e={**os.environ,'DIR':s.d,'ME':str(s.i),'TMPDIR':f'{s.d}/r{s.i}'}
        if fresh: e['FRESH']='1'
        s.p=subprocess.Popen([b,'fl::fl','--nocapture'],cwd=t+'/rust/dialog-repository',env=e,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=open(f'{s.d}/err{s.i}','a'),text=True)
        s.ready=s.read()
    def read(s):
        while True:
            l=s.p.stdout.readline()
            if not l: return 'DEAD'
            if '@@' in l: return l.split('@@',1)[1].strip()
    def do(s,c):
        s.p.stdin.write(c+'\n'); s.p.stdin.flush(); return s.read()
    def stop(s): s.p.stdin.close(); s.p.wait(20)
    def to(s,v): s.stop(); s.v=v; s.start(False)
def disk(p):
    h=hashlib.sha256()
    for r,ds,fs in sorted(os.walk(p)):
        for f in sorted(fs): h.update((r+f).encode()); h.update(open(os.path.join(r,f),'rb').read())
    return h.hexdigest()
def prog(seed,vers,tally,length=14):
    g=random.Random(seed); d=f'{W}fld/{seed}'; shutil.rmtree(d,ignore_errors=True); os.makedirs(d)
    rs=[]
    for i,v in enumerate(vers): rs.append(R(i,v,d))
    w=[set() for _ in rs]; c=[set() for _ in rs]; rw,rc,rl=set(),set(),0; n=0; bad=[]; log=[]
    def check(i,why):
        got=rs[i].do('look'); want=','.join(sorted(w[i]-c[i]))
        if got!=want: bad.append((seed,why,i,rs[i].v,'holds',got[:300],'should',want[:300]))
    def sync(i,cmd):
        nonlocal rl
        r=rs[i]; h=r.do('head'); dv=disk(d+'/vault'); out=r.do(cmd); log.append(f'{r.v}{i} {cmd} -> {out[:90]}'); err=out.startswith('ERR'); gated=rl>READS[r.v]
        if err:
            kind='newer' if 'format level' in out else 'signature' if 'ignature' in out else 'behind' if 'ast-forward' in out else out[:80]
            tally[(r.v,cmd,kind)]+=1
            if gated!=(kind in('newer','signature')): bad.append((seed,'unexpected refusal',log[-1]))
            if r.do('head')!=h: bad.append((seed,'head moved on a refusal',log[-1]))
            if disk(d+'/vault')!=dv: bad.append((seed,'remote written on a refusal',log[-1]))
        else:
            tally[(r.v,cmd,'ok')]+=1
            if gated and not (cmd=='push' and disk(d+'/vault')==dv): bad.append((seed,'not refused',log[-1]))
            if cmd=='pull':
                w[i].update(rw); c[i].update(rc)
            elif disk(d+'/vault')!=dv:
                rw.clear(); rw.update(w[i]); rc.clear(); rc.update(c[i]); l=r.do('level'); nl=0 if l in('none','None') else int(l.split('(')[-1].rstrip(')'))
                if nl<rl: bad.append((seed,'level fell',log[-1]))
                rl=nl
        check(i,'after '+cmd); return out
    wrote=set()
    for step in range(length):
        i=g.randrange(len(rs)); k=g.randrange(12); r=rs[i]
        if k<4 or step==0:
            new=[f'n{n+x:03}' for x in range(g.choice([1,1,3,40]))]; n+=len(new); out=r.do('put '+','.join(new)); w[i].update(new); log.append(f'{r.v}{i} put {new[0]}.. {out}'); 
            if out!='ok': bad.append((seed,'write refused',log[-1]))
            check(i,'after put')
            if r.v=='f': wrote.add(i)
        elif k==4:
            live=sorted(w[i]-c[i])
            if live: x=g.choice(live); out=r.do('off '+x); c[i].add(x); log.append(f'{r.v}{i} off {x} {out}'); check(i,'after off')
        elif k<8: sync(i,'pull')
        elif k<11: 
            if 'ast-forward' in sync(i,'push'): 
                sync(i,'pull'); sync(i,'push')
        elif r.v!=END and g.random()<.6: r.to(END); log.append(f'{i} upgraded: {r.ready}'); tally[('upgrade',r.ready)]+=1; check(i,'after the upgrade')
    for i,r in enumerate(rs):
        if r.v!=END: r.to(END); tally[('upgrade',r.ready)]+=1; check(i,'after the last upgrade')
    for _ in range(3):
        for i in range(len(rs)): sync(i,'pull'); 
        for i in range(len(rs)):
            if 'ast-forward' in sync(i,'push'): sync(i,'pull'); sync(i,'push')
    for i in range(len(rs)): sync(i,'pull')
    if len({r.do('head') for r in rs})>1: bad.append((seed,'apart at the end'))
    for r in rs: r.stop()
    if bad: open(d+'/log','w').write('\n'.join(log))
    else: shutil.rmtree(d)
    return bad
if __name__=='__main__':
    from concurrent.futures import ThreadPoolExecutor as T
    vers,s,n=sys.argv[1],int(sys.argv[2]),int(sys.argv[3]); t=collections.Counter(); 
    def one(x):
        try: return prog(x,vers,t)
        except Exception as e: return [(x,'HARNESS',repr(e))]
    b=[x for x in T(6).map(one,range(s,s+n)) if x]
    print(vers,'programs',n,'wrong',len(b)); [print('  ',k,v) for k,v in sorted(t.items(),key=str)]; [print('  ',y) for x in b[:6] for y in x[:2]]
