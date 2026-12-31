# strip.py <in> <out>: a wasm without its custom sections (names)
import sys
b=open(sys.argv[1],'rb').read(); o=bytearray(b[:8]); i=8
while i<len(b):
    s=i; k=b[i]; i+=1; n=sh=0
    while True:
        x=b[i]; i+=1; n|=(x&127)<<sh; sh+=7
        if x<128: break
    i+=n
    if k!=0: o+=b[s:i]
open(sys.argv[2],'wb').write(o); print(len(b),'->',len(o))
