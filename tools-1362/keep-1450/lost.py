# lost.py CASES BASE HERE [SHOW]: what the base draws and here does not. An empty list holds nothing; pages and rows are counted.
import sys,re,collections
cs=[l.rstrip('\n').split('\t')[-1] for l in open(sys.argv[1]) if l.strip()]
g=lambda f:re.findall(r'   => (.*)',open(f,errors='replace').read()); a,b=g(sys.argv[2]),g(sys.argv[3]); assert len(cs)==len(a)==len(b),(len(cs),len(a),len(b))
def tree(h):
    st=[('root',[])]
    for m in re.finditer(r'<(/?)(\w+)>|([^<]+)',h):
        if m[3] is not None: st[-1][1].append(m[3])
        elif m[1]: n=st.pop(); st[-1][1].append((n[0],tuple(n[1])))
        else: st.append((m[2],[]))
    return tuple(st[0][1])
def rows(t):   # each row as the path of what is shown to it
    out=collections.Counter()
    def go(n,path,li):
        if isinstance(n,str): return
        shown=tuple(''.join(c for c in x[1] if isinstance(c,str)) for x in n[1] if not isinstance(x,str) and x[0]=='b')
        if n[0]=='li': path=path+(li,shown); out[path]+=1
        k=0
        for x in n[1]:
            if not isinstance(x,str) and x[0] in('ul','ol','li'):
                go(x,path,k if n[0]!='ul' and n[0]!='ol' else li); k+=1
    for n in t: go(n,(),0)
    return out
C=collections.Counter(); ex=collections.defaultdict(list)
for q,x,y in zip(cs,a,b):
    rx,ry=x.startswith('REF'),y.startswith('REF')
    if rx or ry: k='both refused' if rx and ry else 'refused before, drawn here' if rx else 'DRAWN BEFORE, REFUSED HERE'
    elif x==y: k='same'
    elif x.strip() and not y.strip(): k='PAGE LOST, '+('it held rows' if rows(tree(x)) else 'its lists were empty')
    elif not x.strip(): k='page new'
    else:
        p,r=rows(tree(x)),rows(tree(y)); l=set(p)-set(r)
        k='ROWS LOST' if l else 'fewer of the same row' if any(p[z]>r[z] for z in p) else 'rows new'
    C[k]+=1; ex[k].append((len(q),q,x,y))
for k,n in sorted(C.items()): print(n,k)
for k in ex:
    if k.isupper() or 'LOST' in k or 'BEFORE' in k:
        for _,q,x,y in sorted(ex[k])[:int(sys.argv[4]) if len(sys.argv)>4 else 2]: print('##',k,q[:600],'before '+x[:300],'here   '+(y[:300] or '(nothing)'),sep='\n   ')
