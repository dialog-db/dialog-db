"""Compares the rows the YAML gave with those of the notation."""
import re,json,sys,collections
import cmp as c
def parse(s):
    toks=re.findall(r'"(?:[^"\\]|\\.)*"|[(){}\[\]]|[^\s(){}\[\]]+',s); i=0
    def go():
        nonlocal i
        t=toks[i]; i+=1
        if t in '([{':
            r=[]
            while toks[i] not in ')]}': r.append(go())
            i+=1
            return {r[k][1:]:r[k+1] for k in range(0,len(r),2)} if t=='{' else r
        if t[0]=='"': return json.loads(t)
        if t in('true','false'): return t=='true'
        try: return float(t)
        except ValueError: return t[1:]+':' if False else t
    return go()
def norm(v): 
    if isinstance(v,(int,float)) and not isinstance(v,bool): return float(v)
    if isinstance(v,str) and v.startswith(':'): v=v[1:].replace('xyz.tonk/','tonk:')
    return v
cur=None; port=collections.defaultdict(list)
for l in open(sys.argv[1]):
    m=re.match(r'  \(select \(\?t :(\S+) \?r\)\)',l)
    if m: cur=m.group(1)
    elif l.startswith('    => ERR'): print('ERR',cur,l[:300])
    elif l.startswith('    => ') and cur: port[cur]=[parse(x) for x in json.loads(l[7:])]; cur=None
Y=json.load(open('yaml-out/rows.json')); same=diff=0; rows=0
for key,(h,rec) in c.HEADOF.items():
    if Y.get(key) is None: print('not asked',key); continue
    names=[f[0] for f in c.index[key][1]]
    y=collections.Counter(json.dumps({k:norm(v) for k,v in r.items() if v is not None},sort_keys=True) for r in Y[key])
    p=collections.Counter()
    for e,_,v in port[h]:
        r={'this':norm(e)}; r.update({k:norm(x) for k,x in v.items()} if rec else {names[0]:norm(v)}); p[json.dumps(r,sort_keys=True)]+=1
    rows+=sum(y.values())
    if y==p: same+=1
    else:
        diff+=1; print('DIFF',key,h,sum(y.values()),sum(p.values()))
        for r in list((y-p))[:5]: print('   yaml',r[:260])
        for r in list((p-y))[:5]: print('   port',r[:260])
print('same',same,'diff',diff,'yaml rows',rows)
