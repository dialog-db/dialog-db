# alone.py gen IN OUT: each case with its first field alone (id+0) and its second alone (id+1); judge IN PAIR ALONE: is a field beside the other what it is alone
import sys,re,collections
def cases(p): return [c.split('\n') for c in open(p).read().split('#case ')[1:] if ' :n1 ' in c]
def fields(l):
    m=re.search(r'\{:n0 (\(count .*?\)|.*?) :n1 (.*?)\}\) ',l); return m
if sys.argv[1]=='gen':
    o=open(sys.argv[3],'w')
    for c in cases(sys.argv[2]):
        for k in (0,1):
            o.write(f'#case {c[0]}{k}\n')
            for l in c[1:]:
                if l.startswith('D (concept'):
                    m=fields(l); l=l[:m.start()]+'{:n%d %s}) '%(k,m[k+1])+l[m.end():]
                elif l.startswith('S '): l='S (select (?p :z/c {:n%d ?n%d}))'%(k,k)
                elif l.startswith('D (view/html'):
                    b=re.search(r'\[:p (\[:b .*?\]) (\[:b .*?\])\]\)',l); l=l[:b.start()]+'[:p '+b[k+1]+'])'+l[b.end():]
                o.write(l+'\n')
else:
    def rd(p):
        R={};c=None
        for l in open(p):
            l=l.rstrip('\n')
            if l.startswith('## '): c=R[l[3:]]=[]
            elif c is not None and l and not l.startswith('test '): c.append(l)
        return R
    P,A=rd(sys.argv[3]),rd(sys.argv[4]); C=collections.Counter(); sh=0
    def vals(L,k,pair):
        out=[]
        for l in L:
            if not l.startswith('= '): continue
            s={}
            for x in l[2:].split(' ; '):
                m=re.search(r'\((\S+) :z/c \{:n0 (.*) :n1 (.*)\}\)$',x) if pair else re.search(r'\((\S+) :z/c \{:n%d (.*)\}\)$'%k,x)
                if m: s[m[1]]=m[2+k] if pair else m[2]
                elif x.strip(): s[x]=None
            out.append(s)
        return out
    for c in cases(sys.argv[2]):
        i=c[0]; L=P[i]; bad=lambda L:any('!!' in l or 'REFUSED' in l or 'FAILED' in l or 'LIVEDIFF' in l for l in L)
        if bad(L): C['pair refused or live']+=1; continue
        r=[]
        for k in(0,1):
            a=A[i+str(k)]
            if bad(a): r.append('alone refused'); continue
            r.append('same' if vals(L,k,1)==vals(a,k,0) else 'DIFFERS')
        C[tuple(sorted(r))]+=1
        if 'DIFFERS' in r and sh<14:
            k=r.index('DIFFERS'); sh+=1; con=[l for l in c if l.startswith('D (concept')][0]; x,y=vals(L,k,1),vals(A[i+str(k)],k,0); s=next(j for j in range(len(x)) if x[j]!=y[j])
            print(i,'n%d'%k,con[14:330],'\n   beside',x[s],'alone',y[s])
    print(dict(C))
