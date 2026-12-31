from table import *
def rows(R,B):
    g=lambda *c:[sum(R[p,k][i] for p in('activate','page') for k in c) for i in(0,1)]
    o=[('start of the browser, worker script and program loaded',[B['start','total']+B['program','total'],0])]
    for n,c in (('profile and spaces opened',['open']),('looking for what 0.5 left',['0.5 check']),('library',['library']),('commits at the start, with the rules they read',['commits']),('queries: text parsed and checked',['Q text parsed and checked']),('queries: views compiled',['Q views compiled']),('queries: rules read and typed',['Q rules read and typed']),('queries: planned, run, sent',['Q run']),('files and requests passed on',['files and requests (JS)']),('memory cleaned up',['gc']),('only the page works',['pages only']),('nobody works: disk, network, timers',['nobody']),('unexplained',['other wasm','native'])): o.append((n,g(*c)))
    return o
a,b=rows(M,mb),rows(Q,qb); f=lambda x:'%.2f'%(x/1000)
for (n,m),(_,q) in zip(a,b): print('|',n,'|',f(sum(m)),'|',f(sum(q)),'|','%+.2f'%((sum(q)-sum(m))/1000),'|',f(q[1]),'|')
print(sum(sum(m) for _,m in a),sum(sum(m) for _,m in b)); print('first calls',sum(mb[p,'compile'] for p in('start','program','activate','page')),sum(qb[p,'compile'] for p in('start','program','activate','page')))
for V,w,B in(('main1','dist-maing',mb),('p6','dist-n1g',qb)):
    N=namer(w+'/worker_bg.wasm'); X=C.Counter(); per=[]
    for fn in sorted(glob.glob(f'tb.c*.{V}.0.json')):
        Y=C.Counter(); K=C.Counter()
        for p,q,d,s in samples(fn,N):
            if q=='gc' or s[-1]=='(idle)': continue
            K[p,q]+=d; j='\n'.join(s); 
            t='typed' if re.search(r'dialog_query::rule::|DeductiveRule>::|InductiveRule>::|RuleCache>|rules::error::judge',j) else 'x'
            Y[p,q,t,cat(s)]+=d
        Z=C.Counter()
        for (p,q,t,c),v in Y.items(): Z['typed' if t=='typed' else 'x']+=B[p,q]*v/K[p,q]; Z[c]+=B[p,q]*v/K[p,q]; Z['typed',c]+=(t=='typed')*B[p,q]*v/K[p,q]
        per.append(Z)
    print(V,{k:(round(S.mean(z[k] for z in per)),round(min(z[k] for z in per)),round(max(z[k] for z in per))) for k in ['typed',('typed','commits'),('typed','Q views compiled'),('typed','Q rules read and typed'),('typed','open'),'Q text parsed and checked','Q views compiled','Q rules read and typed','commits','library','open']})
    print('profiled drawn',S.median(json.load(open(x))['ms'] for x in glob.glob(f'tb.c*.{V}.0.json')))
