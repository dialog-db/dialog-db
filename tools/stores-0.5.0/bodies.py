"""Reads rule bodies (dag-cbor, one after another, a newline after each) and
says which constructs of 0.5's grammar each uses."""
import struct, sys, json, collections
def item(b,i):
    h=b[i]; m,a=h>>5,h&31; i+=1
    if m==7:
        if a==20: return False,i
        if a==21: return True,i
        if a==22: return None,i
        if a==27: return struct.unpack('>d',b[i:i+8])[0],i+8
        raise ValueError(h)
    if a<24: n=a
    else:
        w=1<<(a-24); n=int.from_bytes(b[i:i+w],'big'); i+=w
    if m==0: return n,i
    if m==1: return -1-n,i
    if m==2: return b[i:i+n],i+n
    if m==3: return b[i:i+n].decode(),i+n
    if m==4:
        o=[]
        for _ in range(n): v,i=item(b,i); o.append(v)
        return o,i
    if m==5:
        o={}
        for _ in range(n): k,i=item(b,i); v,i=item(b,i); o[k]=v
        return o,i
    raise ValueError(h)
def bodies(path):
    b=open(path,'rb').read(); i=0
    while i<len(b):
        v,j=item(b,i); yield b[i:j],v; i=j+1
def isvar(t): return isinstance(t,dict) and '?' in t
def attr(d,where,out):
    the=d['the']
    out.add(f'{where} attribute '+('chain' if isinstance(the,list) else 'relation variable' if isvar(the) else 'collection' if not isinstance(the,str) or '[' in the or '{' in the else 'relation'))
    a=d.get('as'); out.add(f'{where} as '+('listed values' if isinstance(a,list) else json.dumps(a,default=str)[:40] if not isinstance(a,dict) else 'type '+','.join(sorted(a))))
    out.add(f'{where} pick '+str(d.get('pick') or d.get('cardinality') or 'none'))
    if d.get('optional'): out.add(f'{where} optional field')
    if 'in' in d: out.add(f'{where} layer '+('variable' if isvar(d['in']) else 'constant'))
    for k in d:
        if k not in('the','as','pick','cardinality','optional','in','description'): out.add(f'{where} attribute key {k}')
def concept(d,where,out):
    w=d['with']; out.add(f'{where} concept of '+('one field' if len(w)==1 else 'several fields'))
    for k in d:
        if k not in('with','description'): out.add(f'{where} concept key {k}')
    for f in w.values(): attr(f,where,out)
def term(t,slot,out):
    if isvar(t):
        v=t['?']; out.add(f'{slot} '+('blank' if not v.get('name') else 'variable')+(' typed' if 'type' in v else ''))
    else: out.add(f'{slot} constant '+(','.join(t) if isinstance(t,dict) else type(t).__name__))
def premise(p,where,out):
    a=p.get('assert'); w=p.get('where',{})
    if isinstance(a,str):
        out.add(f'{where} {a}')
        for k,t in w.items(): term(t,f'{where} {a} {k}',out)
    elif 'with' in a:
        out.add(f'{where} concept premise'); concept(a,where,out)
        named=[k for k in a['with'] if k in w]
        if len(named)<len(a['with']): out.add(f'{where} concept premise leaving a field out')
        term(w.get('this',{'?':{}}),f'{where} subject',out)
        for k,t in w.items():
            if k!='this': term(t,f'{where} field',out)
    else:
        out.add(f'{where} attribute premise'); attr(a,where,out)
        for k,t in w.items(): term(t,f'{where} attribute premise {k}',out)
def kinds(v):
    out=set(); f=v.get('format') if 'rule' in v else 0; r=v.get('rule',v); out.add(f'format {f}')
    for k,n in(('deduce','head'),('assert!','assert! head'),('retract!','retract! head')):
        if r.get(k): out.add(n); concept(r[k],n,out)
    for p in r.get('when',[]): premise(p,'when',out)
    for p in r.get('unless',[]): premise(p,'unless',out)
    for s in r.get('reduce',{}).values(): out.add('fold '+json.dumps(s.get('apply'))+(' of variable' if isvar(s.get('of')) else ' of constant'))
    for k in r:
        if k not in('deduce','assert!','retract!','when','unless','reduce','description'): out.add('rule key '+k)
    return out
if __name__=='__main__':
    seen={}
    for path in sys.argv[1:]:
        for b,v in bodies(path): seen.setdefault(b,v)
    c=collections.Counter()
    for v in seen.values(): c.update(kinds(v))
    print(len(seen),'distinct bodies;',len(c),'constructs')
    for k,n in sorted(c.items()): print(f'{n:5} {k}')
