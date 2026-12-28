import json,sys,collections
n=w=0;c=collections.Counter();ref=collections.Counter();err=collections.Counter();tot=[0,0];wr=[]
for f in sys.argv[1:]:
    for l in open(f):
        d=json.loads(l)
        if 'refused' in d: ref[d['refused'][:110]]+=1; continue
        n+=1; tot[0]+=d['read']; tot[1]+=d['fresh'] or 0
        c['rows' if d['rows'] else 'empty']+=1
        if d['error']: err[d['error'][:110]]+=1
        if d['wrong']: w+=1; wr.append(d)
print(n,'polls; wrong',w,dict(c),'rows read kept/fresh',tot); print(ref.most_common(6)); print(err.most_common(5))
cases={}
for d in wr: cases.setdefault(d['case'].rsplit('/',1)[0],d)
print(len(cases),'cases wrong'); 
for d in list(cases.values())[:6]: print(json.dumps(d)[:1800])
