import sys,collections
def load(w):
    d={}
    for l in open(f'/home/user/tools/out/2178-{sys.argv[1]}-{w}.txt'):
        if 'OPT ' in l:
            p=l[l.index('OPT ')+4:].strip().split('|'); d[tuple(p[:6])]=p[6:]
    return d
f,b=load('fix'),load('base'); k=[x for x in b if x in f]
print('reads',len(k),'of',len(b),len(f),'rows differ',sum(f[x][:2]!=b[x][:2] for x in k),'empty',sum(b[x][0]=='0' for x in k))
t=collections.Counter(int(f[x][2])-int(b[x][2]) for x in k); print('trips fewer',sum(v for a,v in t.items() if a<0),'same',t[0],'more',{a:v for a,v in t.items() if a>0})
print('sum trips',sum(int(b[x][2]) for x in k),'->',sum(int(f[x][2]) for x in k),'blocks',sum(int(b[x][3]) for x in k),'->',sum(int(f[x][3]) for x in k))
for x in k:
    if int(f[x][2])>int(b[x][2]): print('  ','|'.join(x),'rows',b[x][0],'trips',b[x][2],'->',f[x][2],'blocks',b[x][3],'->',f[x][3])
