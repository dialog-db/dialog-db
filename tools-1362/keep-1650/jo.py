import re,os,sys,subprocess,collections
S=__import__('os').environ['S']
def run(seed,drop,w='base'):
    e=dict(os.environ,Q=S+'/keep-1650/qr',SHOW='999999'); e.pop('DROP',None)
    if drop is not None: e['DROP']=drop
    t=subprocess.run([f'{S}/zy-{w}',str(seed),'1','11'],capture_output=True,text=True,env=e,timeout=900).stdout
    R={};cur=None;q=None;H=t.split('\n')[0]
    for l in t.split('\n'):
        if re.match(r'^q\d+ ',l): q=int(l.split()[0][1:])
        elif 'cold demand' in l: cur=R.setdefault(q,[])
        elif l.startswith('   ') and not l.startswith('      '): cur=None
        elif cur is not None: cur.append(dict(re.findall(r'"(\w+)": \w+\("?([^")]*)"?\)',l)))
    return H,R
def j(A,B): return {tuple(sorted({**a,**b}.items())) for a in A for b in B if a['x']==b['x']}
if __name__=='__main__':
    w=sys.argv[1]
    for seed in map(int,sys.argv[2].split(',')):
        for drop in sys.argv[3:]:
            drop=None if drop=='-' else drop; H,R=run(seed,drop,w); o=[]
            for q,(A,B) in {0:(5,6),1:(5,7),3:(9,8),4:(10,6)}.items():
                if q in R and A in R and B in R:
                    W=j(R[A],R[B]); g={tuple(sorted(r.items())) for r in R[q]}; o.append(f'{len(g)}/{len(W)}'+(f'+{len(g-W)}' if g-W else ''))
            print(H[3:75],'| drop',drop,'|',' '.join(o),flush=True)
