import subprocess,glob,os
K='/SCRATCH/gen/'
B=max([f for f in glob.glob('/CHECKOUT/target/debug/build/dialog-notation/*/out/zz_gen*') if os.access(f,os.X_OK) and not f.endswith('.d')],key=os.path.getmtime)
def stale(lines):
    open(K+'sh.txt','w').write('\n'.join(lines)+'\n'); open(K+'sh.out','w').close()
    subprocess.run([B,'zz_gen','--nocapture'],env={**os.environ,'ZZ_IN':K+'sh.txt','ZZ_OUT':K+'sh.out'},capture_output=True)
    return 'STANDING' in open(K+'sh.out').read()
P=[p for p in open(K+'cyc.txt').read().split('\n----\n') if p.startswith('# 100\n')][0].strip().split('\n')
P=[l for l in P if ':g/' not in l and ':d/' not in l or l.startswith('(claim')]
assert stale(P)
ch=True
while ch:
    ch=False
    for i in range(1,len(P)):
        Q=P[:i]+P[i+1:]
        if any(l[0]=='?' for l in Q) and stale(Q): P=Q; ch=True; break
stale(P); print('\n'.join(P)); print(open(K+'sh.out').read())
