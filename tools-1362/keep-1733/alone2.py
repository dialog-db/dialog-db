# alone2.py IN PAIR ALONE: values of a field on rows both have, concepts and views apart
import sys,re,collections
src=open('alone.py').read(); g=src[src.index('    def rd(p)'):src.index('    P,A=rd')]; v=src[src.index('    def vals'):src.index("    for c in cases(sys.argv[2]):\n        i=c[0]")]
exec('import re\n'+src[src.index('def cases'):src.index('def fields')]+'\n'.join(l[4:] for l in (g+v).split('\n')))
P,A=rd(sys.argv[2]),rd(sys.argv[3]); C=collections.Counter(); sh=collections.Counter()
bad=lambda L:any('!!' in l or 'REFUSED' in l or 'FAILED' in l or 'LIVEDIFF' in l for l in L)
def pg(L): return [re.findall(r'<b>(.*?)</b>',l) for l in L if l.startswith(('view ','live '))]
for c in cases(sys.argv[1]):
    i=c[0]; L=P[i]
    if bad(L) or bad(A[i+'0']) or bad(A[i+'1']): C['refused']+=1; continue
    C['cases']+=1; con=[l for l in c if l.startswith('D (concept')][0][14:300]; cv=vw=0; ex=''
    for k in (0,1):
        for s,(x,y) in enumerate(zip(vals(L,k,1),vals(A[i+str(k)],k,0))):
            for r in x:
                if r in y and x[r]!=y[r] and not cv: cv=1; ex=f'state {s} {r} n{k} beside {x[r]} alone {y[r]}'
        for s,(x,y) in enumerate(zip(pg(L),pg(A[i+str(k)]))):
            if x and y and x[k]!=y[0] and not vw: vw=1; ev=f'state {s} n{k} beside {x} alone {y}'
    C['concept differs']+=cv; C['view differs']+=vw; C['both']+=cv and vw
    if cv and not vw and sh['c']<5: sh['c']+=1; print('CONCEPT ONLY',i,con,'\n   ',ex)
    if vw and sh['v']<8: sh['v']+=1; print('VIEW',i,con,'\n   ',ev)
print(dict(C))
