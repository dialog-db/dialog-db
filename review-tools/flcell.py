import sys,itertools
import flrun; from flrun import *; from concurrent.futures import ThreadPoolExecutor as T
BIN['n']=(W+'fln',W+'k1'); BIN['o']=(W+'flo',W+'old'); BIN['p']=(W+'flp',W+'p1')
batches=['=r,-r','=b,-b','=r,-r,=b,-b','=r,=g','=r,=g,-g','=r,=b,-b']; others=[None,'+r','-r','+b','-b']; stood=['+b','+r,+b','+r,+b,+g']
def one(a):
    k,(vers,st,ba,how,ot)=a; d=f'{W}fld/cell{k}'; shutil.rmtree(d,ignore_errors=True); os.makedirs(d); x,y=R(0,vers[0],d),R(1,vers[1],d); out=[]
    try:
        for r,c in((x,'do '+st),(x,'push'),(y,'pull'),(x,how+' '+ba)): out.append(r.do(c))
        want=set(filter(None,x.do('cell').split(',')))
        if ot: out.append(y.do('do '+ot)); (want.add if ot[0]=='+' else want.discard)(ot[1])
        for r in(x,y,x,y): 
            q=r.do('pull'); out.append(q); q=r.do('push'); 
            if 'ast-forward' in q: r.do('pull'); q=r.do('push')
            out.append(q)
        x.do('pull'); g=[set(filter(None,r.do('cell').split(','))) for r in(x,y)]
    finally: x.stop(); y.stop(); shutil.rmtree(d,ignore_errors=True)
    err=[o for o in out if o.startswith(('ERR','DEAD'))]; back=any(h-want for h in g); lost=any(want-h for h in g)
    return vers,'error' if err else 'back' if back else 'lost' if lost else 'apart' if g[0]!=g[1] else 'right',(st,ba,how,ot,sorted(want),[sorted(h) for h in g],err[:1])
if __name__=='__main__':
    c=collections.Counter(); ex={}
    jobs=list(enumerate(itertools.product(sys.argv[1].split(','),stood,batches,['do','passes'],others)))
    for v,k,e in T(6).map(one,jobs): c[(v,k)]+=1; ex.setdefault((v,k),[]).append(e)
    for k in sorted(c): print(*k,c[k]); [print('    ',e) for e in ex[k][:3] if k[1]!='right']
