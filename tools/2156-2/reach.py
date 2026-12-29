"""reach.py <binary> <list of tests> <out>: runs each test in a process of its
own and notes which guards it reaches (ZZ_HITS); 3 at a time."""
import subprocess,sys,os,tempfile
from concurrent.futures import ThreadPoolExecutor
b,l,out=sys.argv[1:4]
tests=[t for t in open(l).read().split() if 'zz_' not in t]
def one(t):
    f=tempfile.mktemp(dir=os.path.dirname(out))
    try: p=subprocess.run([b,'--exact',t],env=dict(os.environ,ZZ_HITS=f,RUST_MIN_STACK='16777216'),stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=300); ok=p.returncode==0
    except subprocess.TimeoutExpired: ok=None
    h=sorted({int(x) for x in open(f).read().split()}) if os.path.exists(f) else []
    if os.path.exists(f): os.remove(f)
    return t,ok,h
with ThreadPoolExecutor(3) as e, open(out,'w') as o:
    for t,ok,h in e.map(one,tests): o.write(f"{t}\t{ok}\t{' '.join(map(str,h))}\n"); o.flush()
