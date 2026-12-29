"""reached.py <binary> <reach file> <guards…>: with each guard out, runs every
test that reaches it, each in its own process, until one fails."""
import subprocess,sys,os
from concurrent.futures import ThreadPoolExecutor
b,r=sys.argv[1:3]; rows=[l.rstrip('\n').split('\t') for l in open(r)]
def run(t,n):
    try: return subprocess.run([b,'--exact',t],env=dict(os.environ,ZZ_OUT=str(n),RUST_MIN_STACK='16777216'),stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=300).returncode
    except subprocess.TimeoutExpired: return 'hangs'
for n in sys.argv[3:]:
    ts=[t for t,ok,h in rows if ok=='True' and n in h.split()]
    held=None
    with ThreadPoolExecutor(3) as e:
        for i in range(0,len(ts),9):
            for t,c in zip(ts[i:i+9],e.map(lambda t:run(t,n),ts[i:i+9])):
                if c!=0: held=t; break
            if held: break
    print(n,'HELD by '+held if held else f'SURVIVED {len(ts)} tests that reach it',flush=True)
