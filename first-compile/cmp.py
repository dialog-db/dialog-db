import sys,re,collections
A=[l.rstrip('\n').split('\t') for l in open(sys.argv[1])];B=[l.rstrip('\n').split('\t') for l in open(sys.argv[2])]
def n(s):
    s=re.sub(r'#\d+','#N',s); 
    return s
c=collections.Counter();shown=0
for a,b in zip(A,B):
    if a[1]==b[1]: c['same '+a[1].split()[0]]+=1; continue
    if n(a[1])==n(b[1]): c['same but numbers']+=1; continue
    k=(' '.join(a[1].split()[:2]) if a[1][:2]!='ok' else 'ok',' '.join(b[1].split()[:2]) if b[1][:2]!='ok' else 'ok')
    c[k]+=1
    if c[k]<3: print(k,'\n  OLD',a[1][:600],'\n  NEW',b[1][:600],'\n ',b[2][:800])
for k in c.most_common(): print(k)
