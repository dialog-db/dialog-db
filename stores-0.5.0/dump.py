"""dump.py STORE.csv OUT.json NAME…: every fact the entities behind the names reach, as the 0.5.0 store holds them.
STORE.csv is `tonk export`. Records and bytes are base58 there; a record that is CBOR is decoded beside it."""
import csv,sys,json,struct
csv.field_size_limit(10**9)
A='123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
def b58(s):
    n=0
    for c in s: n=n*58+A.index(c)
    b=n.to_bytes((n.bit_length()+7)//8,'big'); return b'\0'*(len(s)-len(s.lstrip('1')))+b
def cbor(b):
    p=0
    def rd(n):
        nonlocal p
        if p+n>len(b): raise ValueError('short')
        r=b[p:p+n]; p+=n; return r
    def item():
        h=rd(1)[0]; m,a=h>>5,h&31
        if m==7:
            if a in(20,21): return a==21
            if a in(22,23): return None
            if a==27: return struct.unpack('>d',rd(8))[0]
            raise ValueError(a)
        v=a if a<24 else int.from_bytes(rd({24:1,25:2,26:4,27:8}[a]),'big')
        if m==0: return v
        if m==1: return -1-v
        if m==2: return {'bytes':rd(v).hex()}
        if m==3: return rd(v).decode()
        if m==4: return [item() for _ in range(v)]
        if m==5: return {str(item()):item() for _ in range(v)}
        return {'tag':v,'value':item()}
    r=item()
    if p!=len(b): raise ValueError('rest')
    return r
R=list(csv.reader(open(sys.argv[1],newline='')))[1:]
by={}; names={}; named={}
for the,of,as_,is_,_ in R:
    if the=='db.name/referent': names[of.removeprefix('id:')]=is_; named.setdefault(is_,[]).append(of.removeprefix('id:'))
    else: by.setdefault(of,[]).append((the,as_,is_))
out={}
def add(e,deep=True):
    if e in out or e not in by: return
    o=out[e]={'names':sorted(named.get(e,[])),'facts':[]}
    for t,a,i in sorted(by[e]):
        f={'the':t,'as':a,'is':i}
        if a in('record','bytes'):
            try: f['decoded']=cbor(b58(i))
            except Exception as x: f['decoded']=None; f['error']=repr(x)
        o['facts'].append(f)
        if a=='entity' and not t.startswith('db.meta/'): add(i)
if __name__=='__main__':
    for n in sys.argv[3:]:
        e=names.get(n) or (n if n in by else "id:"+n); assert e in by,n; add(e)
    json.dump(out,open(sys.argv[2],'w'),indent=1,ensure_ascii=False); print(len(out),'entities',sum(len(v['facts']) for v in out.values()),'facts')
