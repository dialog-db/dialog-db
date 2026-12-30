import collections
def load(n):
    d={}
    for l in open('/home/user/tools/out/2178-'+n+'.txt'):
        if 'OPT ' in l:
            p=l[l.index('OPT ')+4:].strip().split('|'); d[tuple(p[:6])]=p[6:]
    return d
B,F,T={},{},{}
for i in range(0,48,4):
    B|=load(f'r{i}-base'); F|=load(f'r{i}-fix'); T|=load(f't2-r{i}-fix')
def say(name,X):
    c=collections.Counter(); 
    for k in B: c[max(-1,int(X[k][2])-int(B[k][2]))]+=1
    print(name,'reads',len(B),len(X),'rows differ',sum(X[k][:2]!=B[k][:2] for k in B),'fewer/same/more',dict(c),'trips',sum(int(B[k][2]) for k in B),'->',sum(int(X[k][2]) for k in B),'blocks',sum(int(B[k][3]) for k in B),'->',sum(int(X[k][3]) for k in B),'most blocks more',max(int(X[k][3])-int(B[k][3]) for k in B))
    for k in B:
        if int(X[k][2])>int(B[k][2]) and X is T: print('  ','|'.join(k),B[k],X[k])
say('head',F); say('try',T)
print('longer than the head with the try',collections.Counter(int(T[k][2])-int(F[k][2]) for k in B))
print('blocks try-head',max(int(T[k][3])-int(F[k][3]) for k in B))
print('empty',sum(B[k][0]=='0' for k in B))
for what,f in (('3 layers',lambda k:k[2]=='3'),('1 layer',lambda k:k[2]=='1'),('tonk 1+12',lambda k:k[5].count('?')==12),('one required',lambda k:len([x for x in k[5].split() if '?' not in x])==1),('300',lambda k:k[1]=='300'),('1500',lambda k:k[1]=='1500'),('2000',lambda k:k[1]=='2000'),('5000',lambda k:k[1]=='5000')):
    K=[k for k in B if f(k)]
    print(what,len(K),'longer at head',sum(int(F[k][2])>int(B[k][2]) for k in K),'trips',sum(int(B[k][2]) for k in K),'->',sum(int(F[k][2]) for k in K))
