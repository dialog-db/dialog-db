import sys,re,collections
A,B=[open(f).read().split('\n') for f in sys.argv[1:3]]; hole=len(sys.argv)>3; c=collections.Counter(); T=collections.Counter(); show=0; q=s=''; worst=[]
print('lines',len(A),len(B))
for a,b in zip(A,B):
    if a.startswith('##'): s=a
    if a.startswith('q'): q=a; assert a==b,(a[:80],b[:80])
    if ' | ' in a and ' | ' in b:
        x,m=a.rsplit(' | ',1); y,n=b.rsplit(' | ',1); m=list(map(int,m.split())); n=list(map(int,n.split())); k=' '.join(x.split()[:2])
        if hole and 'ERR' in x and 'ERR' in y: c['both fail']+=1; continue
        c['same' if x==y else 'DIFFERENT']+=1; c['rows>0']+= ' 0 rows' not in x
        T[k,'trips',(m[0]>n[0])-(m[0]<n[0])]+=1; T[k,'blocks',(m[1]>n[1])-(m[1]<n[1])]+=1; T[k,'sum trips new']+=m[0]; T[k,'sum trips old']+=n[0]; T[k,'sum blocks new']+=m[1]; T[k,'sum blocks old']+=n[1]
        if (m[0]>n[0] or m[1]>n[1]): worst.append((m[0]-n[0],m[1]-n[1],s,q,k,m,n))
        if x!=y and show<6: show+=1; print(s,'\n',q,'\n  new',a,'\n  old',b)
    else:
        c['same line' if a==b else 'DIFFERENT line']+=1
        if 'live' in a and a[8].isdigit() and a[8]!='0' and ('+0' not in a or '-0' not in a) and 'none' not in a: c['live changes']+=1
        if a!=b and show<6: show+=1; print(s,'\n',q,'\n  new',a,'\n  old',b)
print(dict(c)); [print(k,v) for k,v in sorted(T.items(),key=str)]
worst.sort(key=lambda w:(-w[0],-w[1])); print('dearer',len(worst)); [print(*w) for w in worst[:6]]
