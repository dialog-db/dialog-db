"""Sections, functions and names of a wasm file."""
import sys,re,collections
def leb(b,i):
    r=s=0
    while True:
        c=b[i];i+=1;r|=(c&127)<<s;s+=7
        if c<128:return r,i
def load(path):
    b=open(path,'rb').read();i=8;secs=[];names={};bodies=[];nimp=0
    while i<len(b):
        sid=b[i];n,j=leb(b,i+1);end=j+n;nm=''
        if sid==0:
            l,k=leb(b,j);nm=b[k:k+l].decode();k+=l
            if nm=='name':
                while k<end:
                    t=b[k];m,k=leb(b,k+1);e=k+m
                    if t==1:
                        c,k=leb(b,k)
                        for _ in range(c):
                            x,k=leb(b,k);l,k=leb(b,k);names[x]=b[k:k+l].decode('utf8','replace');k+=l
                    k=e
        elif sid==2:
            c,k=leb(b,j)
            for _ in range(c):
                l,k=leb(b,k);k+=l;l,k=leb(b,k);k+=l
                kind=b[k];k+=1
                if kind==0: _,k=leb(b,k);nimp+=1
                elif kind==1:
                    k+=1;f=b[k];k+=1;_,k=leb(b,k)
                    if f&1:_,k=leb(b,k)
                elif kind==2:
                    f=b[k];k+=1;_,k=leb(b,k)
                    if f&1:_,k=leb(b,k)
                elif kind==3:k+=2
        elif sid==10:
            c,k=leb(b,j)
            for _ in range(c):
                l,m=leb(b,k);bodies.append((k,m+l-k));k=m+l
        secs.append((sid,nm,i,end-i));i=end
    return b,secs,[(names.get(nimp+q,'?%d'%q),o,l) for q,(o,l) in enumerate(bodies)]
