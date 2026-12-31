# cov.py <in.wasm> <out.wasm>: each function marks its own byte in a second memory, exported as `cov`, when it is called
import sys
def leb(b,i):
    r=s=0
    while True:
        x=b[i]; i+=1; r|=(x&127)<<s; s+=7
        if x<128: return r,i
def enc(n):
    o=bytearray()
    while True:
        x=n&127; n>>=7
        if n: o.append(x|128)
        else: o.append(x); return bytes(o)
def sle(n):
    o=bytearray()
    while True:
        x=n&127; n>>=7
        if n==0 and not x&64: o.append(x); return bytes(o)
        o.append(x|128)
b=open(sys.argv[1],'rb').read(); out=bytearray(b[:8]); i=8; count=0
def body(k,f):
    n,j=leb(f,0)
    for _ in range(n):
        _,j=leb(f,j); t=f[j]; j+=1
        if t in (0x63,0x64): _,j=leb(f,j)
    ins=b'\x41'+sle(k)+b'\x41\x01'+b'\x3a'+b'\x40'+b'\x01'+b'\x00'   # i32.const k; i32.const 1; i32.store8 align=0|0x40 memory=1 offset=0
    return f[:j]+ins+f[j:]
while i<len(b):
    t=b[i]; n,i=leb(b,i+1); s=b[i:i+n]; i+=n
    if t==5: c,j=leb(s,0); assert c==1; s=enc(2)+s[j:]+b'\x00'+enc(2)
    if t==7: c,j=leb(s,0); s=enc(c+1)+s[j:]+b'\x03cov\x02\x01'
    if t==10:
        c,j=leb(s,0); o=bytearray(enc(c)); count=c
        for k in range(c): m,j=leb(s,j); f=body(k,s[j:j+m]); j+=m; o+=enc(len(f))+f
        s=bytes(o)
    out+=bytes([t])+enc(len(s))+s
open(sys.argv[2],'wb').write(out); print(count,'functions')
