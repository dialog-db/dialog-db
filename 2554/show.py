import sys
def rd(p):
    ps=[];
    for l in open(p):
        if l.startswith('RUN ----'): ps.append([])
        elif l.startswith('RUN ') or 'panicked' in l or l.startswith('TOOK'): ps[-1].append(l[4:].rstrip())
    return ps
a,b=rd(sys.argv[1]+'-fix.txt'),rd(sys.argv[1]+'-base.txt'); n=open(sys.argv[2]).read().split('\n')
for k,(x,y) in enumerate(zip(a,b)):
    print('##',n[k])
    X=[x[i:i+2] for i in range(2,len(x),2)]; Y=[y[i:i+2] for i in range(2,len(y),2)]
    for p,q in zip(X,Y):
        if p==q: print('  ',p[0][:150],'\n       both',p[1].strip()[:260] if len(p)>1 else '')
        else: print('  ',p[0][:150],'\n       HERE',p[-1].strip()[:420],'\n       WAS ',q[-1].strip()[:420])
