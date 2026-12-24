import subprocess,sys,os,re,collections,shutil,json
W=os.environ['W'].rstrip('/')+'/'
def run(vers,seed,n,env={}):
    d=f'{W}mxd/{"".join(vers)}-{seed}'; shutil.rmtree(d,ignore_errors=True); os.makedirs(d); ps=[]
    for i,v in enumerate(vers):
        t={'n':'k1','o':'old','p':'p1'}[v]
        ps.append(subprocess.Popen([W+{'n':'mxnew','o':'mxold','p':'mxp'}[v],'mx::replica','--nocapture'],cwd=f'{W}{t}/rust/dialog-repository',env={**os.environ,**env,'ME':str(i),'REPS':str(len(vers)),'SEED':str(seed),'PROGRAMS':str(n),'DIR':d},stdout=open(f'{d}/log{i}','w'),stderr=subprocess.STDOUT))
    bad=None
    try:
        for p in ps: p.wait(timeout=500)
    except subprocess.TimeoutExpired: bad='TIMEOUT'
    for p in ps:
        if p.poll() is None: p.kill()
    pulls=collections.Counter(); wrong=[]; apart=0; done=0
    for q in range(seed,seed+n):
        ok=True; s=0; last={}
        while os.path.exists(f'{d}/p{q}/s{s}'):
            step,res=open(f'{d}/p{q}/s{s}').read().split('\n',1); m=re.match(r'(\w+)\((\d+)(?:, (\d+)\))?',step); me=int(m[2])
            k=(m[1],vers[me],vers[int(m[3])] if m[1]=='Pull' else '-'); pulls[k]+=1
            if not res.startswith('ok'): wrong.append((q,s,k,step[:70],res[:230])); ok=False
            else: last[me]=res
            s+=1
        if ok and s:
            done+=1
            if len(set(last.values()))>1: apart+=1; wrong.append((q,'end','APART','',''))
    return pulls,wrong,done,apart,bad,[p.returncode for p in ps]
if __name__=='__main__':
    a=sys.argv; r=run(a[1],int(a[2]),int(a[3])); print(a[1],'complete',r[2],'apart',r[3],r[4],r[5]); print({'/'.join(k):v for k,v in r[0].items() if k[0]=='Pull'}); [print(' ',w) for w in r[1][:int(a[4]) if len(a)>4 else 8]]
