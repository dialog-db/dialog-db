# Values of one cell that are spelled the same, against the same program with
# values that are spelled apart: both must end alike, on every device.
# TOOLS=<dir with bin/> python3 spelled.py <new|old> <device binary> <seeds> [first seed]
#   new: two devices of this release. old: they begin on 0.5.1, then move.
#   mixed: one moves and pushes, the other saves on 0.5.1 after that, then moves.
import subprocess,os,sys,tempfile,shutil,random,re
from concurrent.futures import ThreadPoolExecutor
S=os.environ['TOOLS'].rstrip('/')+'/'
SAME={'T':'tid:a','E':'eid:a','B':'bid:a','I':'i-1','U':'u'+str(2**128-1)}
APART={'T':'tid:a','E':'eid:b','B':'bid:c','I':'i-1','U':'u'+str(2**128-2)}
KIND={'String':'T','Entity':'E','Bytes':'B','SignedInt':'I','UnsignedInt':'U','Integer':'N'}
def play(phases):
    d=tempfile.mkdtemp(dir=S,prefix='ag.');os.symlink('.',d+'/shared');out=[]
    for which,steps in phases:
        env={**os.environ,'OUT':d}
        if which=='player51c': r=subprocess.run([S+'bin/'+which,'play','--nocapture','--exact'],input='\n'.join(steps)+'\n',text=True,capture_output=True,env=env)
        else: r=subprocess.run([S+'bin/'+which,'play_natively','--nocapture','--exact'],text=True,capture_output=True,env={**env,'SCRIPT':'\n'.join(steps)})
        out.append(r.stdout)
        if r.returncode: out[-1]+='\nERROR exit '+' '.join((r.stdout[-700:]+r.stderr[-500:]).split())
    shutil.rmtree(d);return out
def program(seed,mode,dev):
    r=random.Random(f'{mode}{seed}'); fam=r.choice(['TEB','TEB','IU']); n=[0]
    def noise(w,k):
        out=[]
        for _ in range(k): n[0]+=1; out.append(f'add {w} app.n/n{n[0]%7} id:n{n[0]} tx{n[0]}')
        return out
    def writes(w,k):
        out=noise(w,r.choice([0,0,3,12,20]))
        for _ in range(k):
            verb=r.choice(['cut','cut','cut','add']); vs=r.sample(fam,r.choice([1,1,2]))
            out.append(f'{verb} {w} '+' '.join(f'app.c/v id:{r.choice("xy")} @{v}' for v in vs)); out+=noise(w,r.choice([0,0,1,12]))
        return out
    start=['add a '+' '.join(f'app.c/v id:{x} @{v}' for x in 'xy' for v in fam),'push a','pull b']
    end=['push a','pull b','push b','pull a','cell a app.c/v','cell b app.c/v']
    P=[]
    if mode=='new':
        s=['vault','new a','new b']+start
        for _ in range(r.choice([1,2])): s+=writes('a',r.randint(0,2))+writes('b',r.randint(0,2))+r.choice([['push a','pull b','push b','pull a'],['push b','pull a','push a','pull b']])
        s+=writes('a',1)+writes('b',1)+end; P=[(dev,s)]
    elif mode=='mixed':
        s=start+writes('a',r.randint(0,1))+writes('b',r.randint(0,1))+r.choice([[],['push a'],['push a','pull b']])+['close a','close b']
        moved=['pull a','migrate a']+writes('a',r.randint(1,2))+['push a']
        last=r.choice([['pull b','migrate b'],['migrate b','pull b'],['migrate b']+writes('b',1)+['pull b']])
        P=[('player51c',s),(dev,moved),('player51c',writes('b',2)+['close b']),(dev,writes('a',r.randint(0,1))+last+writes('b',1)+['push b','pull a']+writes('a',1)+end)]
    else:
        s=start+writes('a',r.randint(0,2))+writes('b',r.randint(0,2))
        if r.random()<.5: s+=r.choice([['push a'],['push b'],['push a','pull b']])
        s+=['close a','close b']; m=[]
        first,second=r.choice(['ab','ba'])
        m+=r.choice([[f'pull {first}'],[f'migrate {first}',f'pull {first}']])+[f'migrate {first}']+writes(first,r.randint(0,2))+[f'push {first}']
        m+=r.choice([[f'pull {second}'],[f'migrate {second}',f'pull {second}'],[f'migrate {second}']+writes(second,1)+[f'pull {second}']])+[f'migrate {second}']+writes(second,1)
        m+=[f'push {second}',f'pull {first}']+writes('a',1)+end; P=[('player51c',s),(dev,m)]
    return P
def ended(P,names):
    out=play([(w,[re.sub('@(.)',lambda m:names[m[1]],x) for x in s]) for w,s in P])
    text='\n'.join(out); err=[l[:260] for l in text.splitlines() if 'ERROR' in l]
    cells=[l for l in out[-1].splitlines() if l.startswith('cell ')]
    return [sorted(re.findall(r'(id:[xy])=(\w+)',l.split(': ',1)[1])) for l in cells],err
def one(seed):
    P=program(seed,mode,dev); same,e1=ended(P,SAME); apart,e2=ended(P,APART)
    return seed,same,apart,e1+e2,P
if __name__=='__main__':
    mode,dev,seeds=sys.argv[1],sys.argv[2],int(sys.argv[3]); first=int(sys.argv[4]) if len(sys.argv)>4 else 0
    wrong=lost=back=split=errs=0
    with ThreadPoolExecutor(4) as pool:
        for seed,same,apart,err,P in pool.map(one,range(first,first+seeds)):
            if err: errs+=1; print('ERR',seed,err[:2])
            if len(same)!=2 or len(apart)!=2: continue
            if apart[0]!=apart[1]: print('oracle differs',seed)
            if same!=apart:
                wrong+=1; split+=same[0]!=same[1]
                gone=[x for d in (0,1) for x in apart[d] if x not in same[d]]; more=[x for d in (0,1) for x in same[d] if x not in apart[d]]
                lost+=bool(gone); back+=bool(more)
                print('WRONG',seed,'gone',gone,'more',more)
    print(mode,dev,seeds,'programs:',wrong,'wrong;',lost,'lose a value,',back,'keep a retracted one,',split,'leave the devices apart;',errs,'with an error')
