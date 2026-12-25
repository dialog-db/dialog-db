import json,sys
for p in sys.argv[1:]:
    a=json.load(open(p)); q=e=r=0; empty=[]; err=[]
    for n,c in a.items():
        for i,_ in enumerate(c['ask']):
            q+=1; got=[s[i] for s in c['answers']]
            if any(isinstance(g,dict) for g in got): err.append((n,i,next(g['error'] for g in got if isinstance(g,dict))[:140]))
            elif not any(got): empty.append((n,sorted(x['the'] if isinstance(x['the'],str) else str(x['the']) for x in c['ask'][i]['with'].values())))
            r+=sum(len(g) for g in got if isinstance(g,list))
    print(p,len(a),'cases',q,'queries',r,'rows;',len(empty),'never answer;',len(err),'errors',err[:4]); print('   ',[f"{n}:{'+'.join(x)}" for n,x in empty][:60])
