# budget.py <named wasm> <trace>...: every millisecond from the click to the page drawn, in one row each
import json,sys,re,collections as C,statistics as S
from size import load
def names(f): return [re.sub(r'\[[0-9a-f]{13,16}\]','',n) for _,n in load(f)]
def union(I):
    out=[]
    for a,b in sorted(I):
        if out and a<=out[-1][1]: out[-1][1]=max(out[-1][1],b)
        else: out.append([a,b])
    return out
def clip(I,a,b): return [[max(x,a),min(y,b)] for x,y in I if y>a and x<b]
def minus(A,B):
    out=[];B=union(B);j=0
    for a,b in union(A):
        for x,y in B:
            if y<=a: continue
            if x>=b: break
            if x>a: out.append([a,x])
            a=max(a,y)
            if a>=b: break
        if a<b: out.append([a,b])
    return out
def inter(A,B): return minus(A,minus(A,B))
L=lambda I:sum(b-a for a,b in I)/1000
def read(f):
    d=json.load(open(f)); E=d['ev']; T={(e['pid'],e['tid']):e['args']['name'] for e in E if e['name']=='thread_name'}
    ts={e['args']['data']['message']:e['ts'] for e in E if e['name']=='TimeStamp'}; a=ts['CLICK']; b=a+d['ms']*1000
    by=C.defaultdict(list)
    for e in E:
        if e['ph']=='X' and e.get('dur',0)>0: by[e['pid'],e['tid']].append(e)
    sw=[k for k,v in T.items() if v=='ServiceWorker thread' and by[k]]; assert len(sw)==1,sw; sw=sw[0]
    mains=[k for k,v in T.items() if v=='CrRendererMain' and by[k]]
    m={k:a+(d['t'][k]-d['t0'])*1000 for k in('a','i','o')}
    return d,E,T,a,b,by,sw,mains,m
SKIP={'v8.compileModule'}
def budget(f):
    d,E,T,a,b,by,sw,mains,m=read(f)
    W=by[sw]; iv=lambda p:union([[e['ts'],e['ts']+e['dur']] for e in W if p(e['name'])])
    busy=clip(iv(lambda n:True),a,b); lazy=clip(iv(lambda n:n=='wasm.CompileLazy'),a,b); gc=minus(clip(iv(lambda n:n.startswith('V8.GC')),a,b),lazy)
    run=minus(minus(busy,lazy),gc)
    page=clip(union([[e['ts'],e['ts']+e['dur']] for k in mains for e in by[k]]),a,b)
    R=C.OrderedDict(); ph=[('start',a,m['a']),('program',m['a'],m['i']),('activate',m['i'],m['o']),('page',m['o'],b)]
    for n,x,y in ph:
        c=lambda I:clip(I,x,y); rest=minus([[x,y]],c(busy)); pg=inter(rest,c(page))
        R[n,'compile']=L(c(lazy)); R[n,'gc']=L(c(gc)); R[n,'run']=L(c(run)); R[n,'pages only']=L(pg); R[n,'nobody']=L(minus(rest,pg)); R[n,'total']=(y-x)/1000
    return d['ms'],R
if __name__=='__main__':
    A=[budget(f) for f in sys.argv[2:]]; print('drawn',S.median(x[0] for x in A))
    for n in('start','program','activate','page'): print('%-9s'%n,' '.join('%s %4d'%(k,S.mean(x[1][n,k] for x in A)) for k in('total','compile','gc','run','pages only','nobody')))
