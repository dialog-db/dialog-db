"""Turns .clj files into a probe script: a form a line. one.py NAME FILE… [-- PROBE-LINES-FILE]"""
import sys
def forms(t):
    out=[];d=0;i=0;cur='';q=False
    while i<len(t):
        c=t[i]
        if q:
            if c=='\\': cur+=t[i:i+2]; i+=2; continue
            cur+= '\\n' if c=='\n' else c
            if c=='"': q=False
        elif c==';':
            while i<len(t) and t[i]!='\n': i+=1
            continue
        elif c=='"': q=True; cur+=c
        elif c in '([{': d+=1; cur+=c
        elif c in ')]}':
            d-=1; cur+=c
            if d==0: out.append(' '.join(cur.split()) if '"' not in cur else cur.strip()); cur=''
        elif c=='\n': cur+=' '
        else: cur+=c
        i+=1
    assert d==0 and not cur.strip(),(d,cur[:80]); return out
a=sys.argv[2:]; tail=''
if '--' in a: k=a.index('--'); tail=open(a[k+1]).read(); a=a[:k]
print('#',sys.argv[1])
for f in a:
    print('+',' '.join(forms(open(f).read())))
print(tail,end='')
