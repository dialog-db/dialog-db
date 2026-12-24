import re,sys,collections
def load(p):
    d={}
    for l in open(p):
        t,a,s=l.rstrip('\n').split(' | ',2); d[t,a]=s
    return d
H=load(sys.argv[1]); B=load(sys.argv[2])
def L(q):
    m=re.search(r' :in (\S+)\)+$',q); 
    return m.group(1).rstrip(')') if m else ':memory'
def fin(layer,said,read):  # is a fact in `layer` seen by a member said so, read in `read`
    eff={'un':read,'all':'_','ses':':session','mem':':memory'}[said]
    return eff=='_' or eff==layer
def far(r,read):
    m1,m2,name,edge,tag=r
    ok=fin(name,m1,read)
    if m2!='none':
        k,v=m2.split(':'); has=tag is not None and fin(tag,v,read)
        ok=ok and (has if k=='pos' else not has)
    return ok
bad=collections.Counter(); ex={}; diff=collections.Counter(); dex={}
n=0
for (t,a),s in H.items():
    w=t.split()
    b=B.get((t,a))
    if w[0]=='R':
        m1,m2,d=w[1:4]; kv=dict(x.split('=') for x in w[4:]); r=(m1,m2,kv['name'],kv['edge'],None if kv['tag']=='None' else kv['tag'])
        q=L(a)
        rows=s.split(' ~ ')[0]!='[]'
        if q=='?l': key=None
        elif ':n/far' in a: key=far(r,q)
        elif ':n/deep' in a: key=far(r,{'un':q,'all':'_','ses':':session'}[d])
        else: key=kv['name']==':memory' and not far(r,':memory')
        if 'ERR' in s: k=('ERR',s[:90]); bad[k]+=1; ex.setdefault(k,(t,a,s))
        elif key is not None:
            n+=1
            if rows!=key: k=(m1,m2,a.split()[2],q); bad[k]+=1; ex.setdefault(k,(t,a,s,b))
        if b!=s:
            k=('R',a.split()[2],'?l' if q=='?l' else 'named', 'uses all' if 'all' in (m1,m2.split(':')[-1],d) else 'no all','reported' if 'left some' in s else ''); diff[k]+=1; dex.setdefault(k,(t,a,s,b))
    elif w[0]=='F':
        f,m1,m2,d,dep=w[1:]; q=L(a)
        facts={'t:1':('s',':session',[(1,':session')]),'t:2':('m',':memory',[(1,':memory'),(2,':session')]),'t:3':('a','memory:a',[(1,'memory:a'),(2,':memory')])}
        if 'ERR' in s or q=='?l':
            if 'ERR' in s: k=('ERR',s[:110],q); bad[k]+=1; ex.setdefault(k,(t,a,s,b))
        else:
            inner = q
            if '/f ' not in a:
                if dep=='2': inner='_'
                inner={'un':inner,'all':'_','ses':':session'}[d]
            want=set()
            for x,(nm,nl,vs) in facts.items():
                got=[v for v,l in vs if fin(l,m2,inner)]
                if fin(nl,m1,inner) and got: want.add((x,{'count':len(got),'distinct':len(got),'max':max(got),'min':min(got)}[f]))
            have=set()
            for x,v in re.findall(r'\((t:\d) :h/\w (.*?)\)["\]]',s.split(' ~ ')[0]):
                m=re.search(r':n (#\{.*?\}|\d+)',v).group(1)
                have.add((x, len(re.findall(r'[ab]',m)) if m[0]=='#' else int(m)))
            n+=1
            if want!=have: k=(f,m1,m2,d,dep,a.split()[2],q); bad[k]+=1; ex.setdefault(k,(t,a,s,b,want))
        if b!=s:
            k=('F',f,'uses all' if 'all' in (m1,m2,d) or dep=='2' else 'no all','?l' if q=='?l' else 'named'); diff[k]+=1; dex.setdefault(k,(t,a,s,b))
print('compared',n,'model mismatches',sum(bad.values()))
for k,v in bad.most_common(12): print(v,k,'\n   ',ex[k])
print('head != base'); 
for k,v in diff.most_common(20): print(v,k,'\n   ',[x if len(x)<230 else x[:230] for x in dex[k]])
print('=== residual'); c=collections.Counter()
for (t,a),s in H.items():
    w=t.split()
    if w[0]!='R': continue
    m1,m2,d=w[1:4]; kv=dict(x.split('=') for x in w[4:]); r=(m1,m2,kv['name'],kv['edge'],None if kv['tag']=='None' else kv['tag']); q=L(a)
    if q=='?l': continue
    key=far(r,q) if '/far' in a else far(r,{'un':q,'all':'_','ses':':session'}[d]) if '/deep' in a else kv['name']==':memory' and not far(r,':memory')
    if (s.split(' ~ ')[0]!='[]')!=key:
        fixed=m1 in('ses','mem') and m2 in('none','pos:ses','not:ses'); b=B[t,a]
        c['every member fixed' if fixed else 'OTHER', 'head rows == base rows' if b.split(' ~ ')[0]==s.split(' ~ ')[0] else 'base '+b[:40]]+=1
print(c)
