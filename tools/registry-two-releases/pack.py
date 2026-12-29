import json,os
S='/tmp/claude-0/s/632662052882/scratchpad/'
A='123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
def dec(s):
    n=0
    for c in s: n=n*58+A.index(c)
    return n.to_bytes(32,'big')
def cb(b): return b''.join(bytes([x]) if x<24 else bytes([0x18,x]) for x in b)
t=json.load(open(S+'turns.json'))
for s in t['steps']:
    o,n=s.pop('at').split('/'); b=S+'reg/turn%s.at/%02d-before/'%(o,int(n)+1)
    head=open(b+'memory/branch/meta/revision','rb').read()
    r=[f for f in os.listdir(b+'archive/index') if cb(dec(f)) in head]
    assert len(r)==1,(r,head[:200])
    s['after']='blake3#'+r[0]; print(s['step'],r[0])
json.dump(t,open(S+'turns.json','w'))
