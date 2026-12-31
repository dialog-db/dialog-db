import sys,struct,collections,re,os
sys.argv=['x','/home/user/out/new/named.wasm','/home/user/out/used']
import leave as L
from concurrent.futures import ThreadPoolExecutor
os.makedirs('/home/user/out/used',exist_ok=True)
D='/home/user/bench/prof/'; M=['1-drawn','2-quiet','3-space','4-notebook','5-issue','6-reopened']
N=len(L.f); prev=set(); sets=[]
for m in M:
    b=open(D+m+'.prof','rb').read(); v=struct.unpack('<%dI'%((len(b)-8)//4),b[8:]); assert len(v)==N,(len(v),N)
    prev=prev|{i for i,x in enumerate(v) if x}; sets.append(set(prev))
def crate(n):
    for c in re.findall(r'\b([a-z][a-z0-9_]*)::',n):
        if c not in ('core','alloc','std','futures_util','async_stream','hashbrown','serde','serde_core','dialog_common','dialog_capability') : return c
    return 'std and helpers'
if __name__=='__main__':
    allf=set(range(N)); sz=lambda s:sum(L.f[i][2] for i in s)
    J=[('whole',set())]+[(m,allf-s) for m,s in zip(M,sets)]+[('data only',allf)]
    with ThreadPoolExecutor(4) as x: r=list(x.map(lambda j:L.pack(*j),J))
    for (n,s),(a,b) in zip(J,r): print('%-12s functions %6d raw %6.2f sent %.3f'%(n,N-len(s),a/1e6,b/1e6))
    C=[collections.Counter() for _ in range(3)]
    for i in range(N):
        c=crate(L.f[i][0]); l=L.f[i][2]; C[0][c]+=l; C[1][c]+=l*(i in sets[0]); C[2][c]+=l*(i in sets[-1])
    for c,l in C[0].most_common(26): print('%-24s all %6.2f drawn %5.2f after all %5.2f'%(c,l/1e6,C[1][c]/1e6,C[2][c]/1e6))
