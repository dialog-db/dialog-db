# compare.py HERE BEFORE: the pages of two runs of zy_views over the same seeds, by kind of difference.
# "loses": a row BEFORE has and HERE has not. "gains": the other way round.
import sys
from collections import Counter
def rows(h):
    out=Counter(); pos=[0]
    def el(path,line):
        pos[0]=h.index('>',pos[0])+1; line=list(line); d=0; empt=[]
        while True:
            r=h[pos[0]:pos[0]+6]
            if r.startswith('</'): pos[0]=h.index('>',pos[0])+1; break
            if r.startswith('<b>'): e=h.index('</b>',pos[0]); line.append(h[pos[0]+3:e]); pos[0]=e+4
            else:
                pos[0]+=5; p=f'{path}/{d}'; n=0
                while not h.startswith('</div>',pos[0]): el(p,line); n+=1
                pos[0]+=6; d+=1; empt.append(n==0)
        out[path,tuple(line),any(empt)]+=1
    while pos[0]<len(h): el('',[])
    return out
def load(name):
    d={}
    for l in open(name):
        if l.startswith('Y ') and l.endswith('\n'): p=l.rstrip('\n').split(' | '); d[p[0].split()[1]]=p
    return d
b=load(sys.argv[1]); a=load(sys.argv[2]); C=Counter(); ex=[]
for k in a:
    if k not in b: continue
    if 'REFUSED' in a[k][0] or 'REFUSED' in b[k][0]: continue
    if a[k][2]==b[k][2]: C['same page']+=1; continue
    x,y=rows(a[k][2]),rows(b[k][2]); X={(p,l) for p,l,_ in x}; Y={(p,l) for p,l,_ in y}
    lost=X-Y; new=Y-X; em={(p,l) for p,l,e in x if e}
    kind=('loses' if lost else '')+(' gains' if new else '') or 'same rows, other repeats or insides'
    if lost and lost<=em: kind+=' (each lost had an empty list)'
    C[kind]+=1
    if lost: ex.append((len(a[k][1]),k,a[k][1],a[k][2][:300],b[k][2][:300],sorted(lost)[:4]))
print(C); 
for e in sorted(ex)[:8]: print(*e[1:],sep='\n   ')
