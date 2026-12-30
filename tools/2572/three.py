# Three devices hold one form; each edits one field of it at once, saving the
# whole form or the field alone, and may save again between the syncs. Every
# edit must be read by its type on every device at the end.
# python3 three.py <binary> [seeds] ; TOOLS=<dir with bin/>
import subprocess,os,sys,tempfile,shutil,random,itertools
from concurrent.futures import ThreadPoolExecutor
S=os.environ['TOOLS'].rstrip('/')+'/'
def run(b,s,off):
    d=tempfile.mkdtemp(dir=S,prefix='ag.')
    env={**os.environ,'OUT':d,'SCRIPT':'\n'.join(s)}
    if off: env['ZZ_OFF']='1'
    r=subprocess.run([S+'bin/'+b,'play_natively','--nocapture','--exact'],text=True,capture_output=True,env=env);shutil.rmtree(d)
    return r.stdout
def program(seed):
    r=random.Random(seed)
    fields=[['ta','u3','ee:1'],['tb','u3','ee:1'],['ta','u9'],['tz','ee:1']][seed%4]
    new={'t':r.choice(['tb2','tzz','t0']),'u':r.choice(['u5','u1']),'e':r.choice(['ee:0','ee:7'])}
    who='abc'; edits=dict(zip(who,r.sample(fields,len(fields))))
    how={w:r.choice(['form','put']) for w in who}
    def save(w,vals): 
        if how[w]=='form': return f'form {w} p/x e:1 '+' '.join(vals)
        return f'put {w} '+' '.join('p/x e:1 '+v for v in vals)
    s=['vault','new a',save('a',fields),'push a','new b','pull b','new c','pull c']
    order=list(who); r.shuffle(order); want={}; mine={}
    for w in order:
        f=edits.get(w)
        vals=[new[x[0]] if x==f else x for x in fields]
        mine[w]=vals
        if f: want[f[0]]=new[f[0]]
        s.append(save(w,vals if (whole:=r.random()<.65) or not f else [new[f[0]]]))
        if r.random()<.3: s.append(save(w,vals))
    for _ in range(2):
        r.shuffle(order)
        for w in order: 
            s+=[f'pull {w}',f'push {w}']
    if r.random()<.6:
        # All agree by now. One edits a field, another saves the form as it is.
        for w in who: s.append(f'pull {w}')
        now=[want.get(x[0],x) for x in fields]
        x,y,z=r.sample(who,3); f=r.choice(fields); v={'t':'tnew','u':'u4','e':'ee:4'}[f[0]]
        two=[save(x,now),f'put {y} p/x e:1 {v}']; r.shuffle(two); s+=two
        if r.random()<.5: s.append(save(z,now))
        want[f[0]]=v
        for _ in range(2):
            r.shuffle(order)
            for w in order: s+=[f'pull {w}',f'push {w}']
    for w in who: s+=[f'pull {w}',f'any {w} p/x']
    return s,want
def wrong(out,want):
    bad=[l for l in out.splitlines() if 'ERROR' in l or 'panic' in l]
    names={'t':('text','String("%s"'),'u':('integer','SignedInt(%s'),'e':('entity','Entity("%s"')}
    seen=[l for l in out.splitlines() if l.startswith('any')]
    if len(seen)!=3: bad.append('reads %d'%len(seen))
    for l in seen:
        for k,v in want.items():
            n,f=names[k]
            l=l.replace('Some(','').replace(')','').replace('(','(')
            part=l.split(n+' ',1)
            if len(part)<2 or not part[1].startswith(f%v[1:]): bad.append(f'lost {v}: {l}')
    anys={l.split(': ',1)[1] for l in seen}
    if len(anys)>1: bad.append('apart '+str(anys))
    return bad
b,off,n=sys.argv[1],sys.argv[2]=='off',int(sys.argv[3])
def one(seed):
    s,w=program(seed); return seed,s,w,wrong(run(b,s,off),w)
k=0
with ThreadPoolExecutor(4) as p:
    for seed,s,w,bad in p.map(one,range(n)):
        if bad:
            k+=1
            if k<=3: print(seed,w,'; '.join(s)); print('   ','\n    '.join(x[:300] for x in bad))
print(b,'integration' if off else '',n,'programs,',k,'wrong')
