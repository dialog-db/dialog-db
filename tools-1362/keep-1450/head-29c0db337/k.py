import sys,re
s=open('w3.py').read()
# judge without which key of an entity is shown
s=s.replace("w=want(v,f); c['right' if g==w","w=want(v,f); mk=lambda t:tuple(mk(x) for x in t) if isinstance(t,tuple) else ('*' if t in tuple('cdefg') else t); so=lambda t:(t[0],tuple(sorted((so(x) for x in t[1]),key=str))) if t[0]=='ul' else t[:2]+tuple(so(x) for x in t[2:]); w,g=so(mk(w)),so(mk(g)); c['right' if g==w")
open('w3k.py','w').write(s)
