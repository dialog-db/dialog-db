import sys
def rd(f):
    ps=[];
    for l in open(f):
        if not l.startswith('RUN'): continue
        l=l.rstrip()
        if l=='RUN ----': ps.append([])
        else: ps[-1].append(l[4:])
    return ps
a,b=(rd(f'{sys.argv[1]}-{w}.txt') for w in('base','fix'))
print(len(a),len(b))
for i,(x,y) in enumerate(zip(a,b)):
    print('=====',i,'DIFF' if x!=y else 'same')
    if x==y and '-a' not in sys.argv: continue
    for j in range(0,len(y)-1,2):
        if y[j].startswith('(concept :l/at') or y[j+1].strip()=='-> []' and x[j+1:j+2]==y[j+1:j+2]: continue
        print(' ',y[j][:170]); 
        if x[j+1:j+2]==y[j+1:j+2]: print('      both',y[j+1].strip()[:260])
        else: print('      BASE',(x[j+1] if j+1<len(x) else '-').strip()[:260]); print('      HEAD',y[j+1].strip()[:260])
