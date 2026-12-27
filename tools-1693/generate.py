import random,sys,re
KEYS='abcde'
def spell(form,sp,star,ren=None):
    ren=ren or {}
    if '@?' in form and sp=='R':
        return ' '.join(spell(form.replace('@?','@'+k).replace('?k','"%s"'%k),sp,star) for k in KEYS)
    def f(m):
        k,v=m.group(1),m.group(2)
        if sp=='R': return ':n/%s%s%s'%(k,star,v)
        if k=='?': return ':k/s%s {?k%s}'%(star,v)
        return ':k/s%s {"%s"%s}'%(star,ren.get(k,k),v)
    return re.sub(r'@([a-e?])((?: [^() ]+))',f,form)
def claims(sp,star):
    own='(claim (:k/s%s {text text}) :app.ks)'%star if sp=='E' else ' '.join('(claim (:n/%s%s text) :app.n/%s)'%(k,star,k) for k in KEYS)
    return own+' (claim (:r/up entity) :app.r/up) (claim (:r/from text) :app.r/from) (claim (:r/key* text) :app.r/key) (claim (:r/flag* text) :app.r/flag)'
def rule(r,var,neg,star):
    k=lambda:r.choice(KEYS)
    a,b,c=k(),k(),k()
    v=r.choice(['"x"','"y"'])
    pick=r.random()
    if var and pick<.3:
        return r.choice([
          ('@? ?t',['(?p :r/key* ?k)','(?p :r/from ?t)']),
          ('@? ?t',['(?p :r/up ?u)','(?u @? ?t)']) if star else ('@? "x"',['(?p :r/key* ?k)','(?p @%s _)'%a]),
          ('@? ?t',['(?p :r/key* ?k)','(?p @%s ?t)'%a]),
          ('@%s ?t'%a,['(?p :r/key* ?k)','(?p @? ?t)']) if star else ('@%s "y"'%a,['(?p :r/key* ?k)','(?p @? "x")']),
          ('@%s ?t'%a,['(?p :r/up ?u)','(?u :r/key* ?k)','(?u @? ?t)']) if star else ('@%s "x"'%a,['(?p :r/up ?u)','(?u :r/key* ?k)','(?u @? "y")']),
        ])
    if neg and pick<.5:
        f=r.choice('fg')
        return r.choice([(':r/flag* "%s"'%f,['(?p @%s _)'%b]),(':r/flag* "%s"'%f,['(?p @%s %s)'%(b,v)]),
          ('@%s ?t'%a,['(?p @%s ?t)'%b,'(unless (?p :r/flag* "%s"))'%f]),
          ('@%s "z"'%a,['(?p :r/from _)','(unless (?p :r/flag* "%s"))'%f])])
    return r.choice([
      ('@%s ?t'%a,['(?p :r/up ?u)','(?u @%s ?t)'%a]),
      ('@%s ?t'%a,['(?p :r/up ?u)','(?u @%s ?t)'%b]),
      ('@%s ?t'%a,['(?p @%s ?t)'%b]),
      ('@%s ?t'%a,['(?p @%s ?t)'%b,'(?p @%s ?s)'%c]),
      ('@%s ?t'%a,['(?p @%s ?t)'%b,'(?p @%s ?t)'%c]),
      ('@%s "x"'%a,['(?p @%s %s)'%(b,v)]),
      ('@%s ?t'%a,['(?p :r/from ?t)']),
    ])
def fact(r):
    p='p:%d'%r.randint(1,3)
    return r.choice(['(%s @%s "%s")'%(p,r.choice(KEYS),r.choice('xyw'))]*4+['(%s :r/up p:%d)'%(p,r.randint(1,3))]*2+['(%s :r/from "%s")'%(p,r.choice('xy')),'(%s :r/key* "%s")'%(p,r.choice(KEYS))])
def text(ru,order=None):
    h,b=ru; b=order or b
    return '(deduce (?p %s) %s)'%(h,' '.join(b))
def program(seed):
    r=random.Random(seed); star=r.choice(['','','*'])
    var=seed%2==0; neg=seed%3==0
    rules=[rule(r,var,neg,star) for _ in range(r.randint(2,6))]
    steps=[('r',x) for x in rules]; r.shuffle(steps)
    facts=[]
    for _ in range(r.randint(5,10)):
        f=fact(r); steps.insert(r.randint(0,len(steps)),('f',f)); 
    # retract some asserted afterwards
    fs=[s for s in steps if s[0]=='f']
    for s in r.sample(fs,min(2,len(fs))):
        steps.insert(r.randint(steps.index(s)+1,len(steps)),('d',s[1]))
    out=['SE '+claims('E',star),'SR '+claims('R',star),'SP '+claims('E',star)]
    out.append('KE '+spell('(select (?p @? ?t))','E',star))
    for k in 'abc': out.append('KE '+spell('(select (?p @%s ?t))'%k,'E',star))
    ren=dict(zip(KEYS,r.sample(KEYS,5)))
    for kind,s in steps:
        d={'r':lambda:text(s),'f':lambda:'(assert %s)'%s,'d':lambda:'(retract %s)'%s}[kind]()
        for sp in 'ER': out.append('S%s %s'%(sp,spell(d,sp,star)))
    # P: rules first in another order, premises shuffled, keys renamed
    p=[t for t in rules if 1]; p=[x for k,x in steps if k=='r']
    def rk(s): 
        if ':r/key*' in s and '"' in s: return re.sub(r':r/key\* "(.)"',lambda m:':r/key* "%s"'%ren[m.group(1)],s)
        return s
    for ru in p:
        b=ru[1][:]; r.shuffle(b); b.sort(key=lambda x:x.startswith('(unless') and r.random()<.0)
        out.append('SP '+spell(text(ru,b),'E',star,ren))
    for kind,s in steps:
        if kind!='r': out.append('SP '+rk(spell('(%s %s)'%('assert' if kind=='f' else 'retract',s),'E',star,ren)))
    for sp in 'ERP':
        out.append('S%s (claim (:rule/quarantined* entity) :dialog.rule/quarantined)'%sp)
        out.append('A%s (select (?r :rule/quarantined* ?c))'%sp)
    for w in '123':
        for k in KEYS:
            q='(select (p:%s @%s ?t))'%(w,k)
            out+= ['A%s %s'%(sp,spell(q,sp,star)) for sp in 'ER']
            out.append('AP '+spell(q,'E',star,ren))
        out.append('AE '+spell('(select (p:%s @? ?t))'%w,'E',star)); out.append('AP '+spell('(select (p:%s @? ?t))'%w,'E',star))
    return out,ren,[text(x) for x in rules],star
if __name__=='__main__':
    a,b=int(sys.argv[1]),int(sys.argv[2])
    print('==\n'.join('\n'.join(program(s)[0])+'\n' for s in range(a,b)),end='')
