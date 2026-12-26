import random,json,sys
seed,N,mode=int(sys.argv[1]),int(sys.argv[2]),sys.argv[3]; r=random.Random(seed)
S=lambda k,x:(k,x)
consts=['1','2','"a"','"b"',':x/k',':k','e:1','true','sym','1.0']
class G:
    def __init__(s): s.n=0; s.vars={}  # name->kind one/run
    def new(s,kind): 
        v='?'+'abcdefghijklmnop'[s.n]; s.n+=1; s.vars[v]=kind; return v
def pat(g,d,run=False):
    k=r.random()
    ones=[v for v,q in g.vars.items() if q==('run' if run else 'one')]
    if k<.12 and ones: return ('var',r.choice(ones))
    if k<.42 or d<=0: return ('var',g.new('run' if run else 'one')) if g.n<9 else ('blank',)
    if k<.48: return ('blank',)
    if k<.60: return ('const',r.choice(consts))
    if k<.72: return seq('list',g,d,run)
    if k<.82: return setp(g,d,run) if mode=='sets' else mapp(g,d,run)
    if k<.94: return mapp(g,d,run) if mode!='sets' else setp(g,d,run)
    return seq('call',g,d,run)
def seq(kind,g,d,run):
    pre=[pat(g,d-1,run) for _ in range(r.choice([0,1,1,2]))]; post=[pat(g,d-1,run) for _ in range(r.choice([0,0,0,1]))]
    rest=None
    if r.random()<.5: rest=restp(g,d,run)
    return (kind,pre,rest,post if rest else [])
def restp(g,d,run):
    k=r.random()
    if k<.5 or run: return ('var',g.new('run')) if g.n<9 and not run else ('blank',)
    if k<.6: return ('blank',)
    return pat(g,d-1,True)
def setp(g,d,run):
    cs=[('const',c) for c in r.sample(consts[:9],r.choice([0,0,1]))]
    rests=[restp(g,d,run) for _ in range(r.choice([1,1,1,2]))]
    return ('set',cs,rests)
def mapp(g,d,run):
    ks=r.sample(['a','b','c'],r.choice([1,2,2]))
    es=[(k,r.random()<.3 and not run,pat(g,d-1,run)) for k in ks]
    rest=None
    if r.random()<.35 and not run: rest=('blank',) if run or r.random()<.5 or g.n>8 else ('var',g.new('one'))
    return ('map',es,rest)
def show(p):
    t=p[0]
    if t=='var' or t=='const': return p[1]
    if t=='blank': return '_'
    if t in('list','call'):
        parts=[show(x) for x in p[1]]+([ '... '+show(p[2])] if p[2] else [])+[show(x) for x in p[3]]
        return ('[' if t=='list' else '(app/in ')+' '.join(parts)+(']' if t=='list' else ')')
    if t=='set': return '#{'+' '.join([show(x) for x in p[1]]+['... '+show(x) for x in p[2]])+'}'
    if t=='map': return '{'+' '.join(f':{k} '+(f'(option {show(x)})' if o else show(x)) for k,o,x in p[1])+(' ... '+show(p[2]) if p[2] else '')+'}'
def val(d=2):
    k=r.random()
    if k<.6 or d<=0: return r.choice(consts)
    if k<.7: return '['+' '.join(val(d-1) for _ in range(r.randint(0,3)))+']'
    if k<.8 and mode=='sets': return '#{'+' '.join(dict.fromkeys(val(d-1) for _ in range(r.randint(0,3))))+'}'
    if k<.9 and mode!='sets': return '{'+' '.join(f':{x} {val(d-1)}' for x in r.sample('abc',r.randint(1,3)))+'}'
    return '(app/in '+' '.join(val(d-1) for _ in range(r.randint(0,2)))+')'
def inst(p,env,mut):
    if r.random()<mut: return val()
    t=p[0]
    if t=='var': 
        if p[1] in env and r.random()<.85: return env[p[1]]
        env[p[1]]=val(); return env[p[1]]
    if t=='blank': return val()
    if t=='const':
        c=p[1]; return {'1':'1.0','1.0':'1'}.get(c,c) if r.random()<.1 else c
    many=lambda q:[inst(q,dict(env),mut) for _ in range(r.choice([0,1,2,3]))]
    if t in('list','call'):
        xs=[inst(x,env,mut) for x in p[1]]+(many(p[2]) if p[2] else [])+[inst(x,env,mut) for x in p[3]]
        return ('[' if t=='list' else '(app/in ')+' '.join(xs)+(']' if t=='list' else ')')
    if t=='set':
        xs=[inst(x,env,mut) for x in p[1]]+[y for q in p[2] for y in many(q)]; xs=list(dict.fromkeys(xs)); r.shuffle(xs); return '#{'+' '.join(xs)+'}'
    if t=='map':
        es=[f':{k} {inst(x,env,mut)}' for k,o,x in p[1] if not(o and r.random()<.5)]
        if p[2] and r.random()<.6: es.append(':z '+val())
        if r.random()<.05: es.append(':y 1')
        r.shuffle(es); return '{'+' '.join(es)+'}'
def case():
    g=G(); named=r.random()<.5
    top=mapp(g,2,False) if named else seq('call',g,2,False)
    def head(s): return '(app/p '+(s if named else s[len('(app/in '):-1])+')'
    pattern=head(show(top)); ones=[v for v,k in g.vars.items() if k=='one']; runs=[v for v,k in g.vars.items() if k=='run']
    prem=[]
    for _ in range(r.choice([0,0,0,1,1,2])):
        k=r.random()
        if k<.3 and ones: q=f"({r.choice(['keyword','text','list','set','map','variable','application'])} {r.choice(ones)})"
        elif k<.45 and ones: q=f'({r.choice(ones)} = {r.choice(consts+ones)})'
        elif k<.6 and runs: 
            q=f'({r.choice(runs)} collection/member {r.choice(["_",*ones,r.choice(consts),"?m"])})'
        elif k<.7: q=f'(?f :syntax/form `(app/p {r.choice(["{:a _ ... _}","{:b (option _) ... _}"] if named else ["... _","_",":k ... _","1 ... _"])}))'
        elif k<.8 and ones: q=f'({r.choice(ones)} = [... ?m])'
        else: continue
        prem.append(f'(unless {q})' if r.random()<.45 else q)
    if any('?m' in p and not p.startswith('(unless') for p in prem) : (runs if any('[... ?m]' in p for p in prem) else ones).append('?m')
    outs=[]
    for v in ones: outs.append(r.choice([v,v,f'[{v}]',f'{{:v {v}}}',v,f'#{{{v}}}']))
    for v in runs: outs.append(r.choice([f'[... {v}]',f'[... {v}]',f'#{{... {v}}}',f'#{{... [1 {v}]}}',f'[... [{v} 2]]',f'(app/in ... {v})',f'[0 ... {v} 9]']))
    r.shuffle(outs); outs=outs[:r.randint(1,4)]
    t='(app/out '+' '.join(outs)+')' if outs else '(app/out)'
    opts=[v for v in ones if '(option '+v+')' in pattern]
    if opts:
        body=' '.join(f':o/{v[1:]} (option {v})' if v in opts else f':o/{v[1:]} {v}' for v in ones if v!='?m' and r.random()<.8)+''.join(f' :o/{v[1:]} [... {v}]' for v in runs if v!='?m' and r.random()<.5)
        t=f'(assert (x:1 :o/n 1 {body}))' if r.random()<.8 else f'(assert (x:1 :o/n 1) (x:2 {body}))'
    extra=''
    if r.random()<.25: extra=" (deduce (?f :syntax/expansion* `(app/other)) (?f :syntax/form `(app/p ... _)) (unless (?f :syntax/expansion* `(app/out ... _))))"
    rule=f"(deduce (?f :syntax/expansion* `{t}) (?f :syntax/form `{pattern}){''.join(' '+p for p in prem)}){extra}"
    forms=[head(inst(top,{},m)) if inst else 0 for m in [0,0,0,0,.08,.08,.2,.2]]
    good=[]
    for f in forms:
        if ('(app/p {' in f)==named or not named: good.append(f)
    return {'rules':rule,'forms':list(dict.fromkeys(good)) or ['(app/p 1)']}
json.dump([case() for _ in range(N)],open(f'/tmp/ex/fz{seed}.json','w'))
