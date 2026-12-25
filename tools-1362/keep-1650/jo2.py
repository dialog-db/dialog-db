import sys,collections,jo
T=collections.defaultdict(collections.Counter)
for s in range(int(sys.argv[1]),int(sys.argv[1])+int(sys.argv[2])):
    X={}
    for w in('head','base'):
        try: H,R=jo.run(s,None,w)
        except Exception as e: print(s,w,'ERR',type(e).__name__); continue
        X[w]=R
        if len(R)<11: T[w]['incomplete']+=1; continue
        T[w]['stores']+=1; bad=0; r='"a"' in H or '"t"' in H; T[w]['stores with a rule']+=r
        for q,(A,B) in {0:(5,6),1:(5,7),2:(5,8),3:(9,8),4:(10,6)}.items():
            W=jo.j(R[A],R[B]); g={tuple(sorted(x.items())) for x in R[q]}; m=len(W-g); e=len(g-W); bad|=m>0; T[w]['joins']+=1; T[w]['want']+=len(W); T[w]['missing']+=m; T[w]['extra']+=e; T[w]['twice']+=len(R[q])-len(g)
            if w=='head' and (m or e): print('  ',H[3:70],'q',q,'missing',m,'extra',e)
        T[w]['stores that lose']+=bad; T[w]['lose, no rule']+=bad and not r
    if len(X)==2:
        for q in range(5,11):
            k=lambda R: sorted(map(str,R.get(q,[]))); T['both']['plain reads differ']+=k(X['base'])!=k(X['head'])
for w in T: print(w,dict(T[w]))
