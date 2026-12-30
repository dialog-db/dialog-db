import subprocess,os,tempfile,shutil,sys,itertools
S=os.environ['TOOLS'].rstrip('/')+'/'
def old(d,steps,b='player51'):
    r=subprocess.run([S+'bin/'+b,'play','--nocapture','--exact'],input='\n'.join(steps)+'\n',text=True,capture_output=True,env={**os.environ,'OUT':d},timeout=200)
    out=[l[5:] for l in r.stdout.splitlines() if l.startswith('SHOW')]
    if r.returncode: out.append('FAILED '+' '.join((r.stdout+r.stderr).split())[-400:])
    return out
def new(d,steps,off=False):
    env={**os.environ,'OUT':d,'SCRIPT':'\n'.join(steps)}
    if off: env['ZZ_OFF']='1'
    r=subprocess.run([S+'bin/dev-again','play_natively','--nocapture','--exact'],text=True,capture_output=True,env=env,timeout=200)
    out=[]
    for l in r.stdout.splitlines():
        if l.startswith('any '): out.append(l[4:].replace(':','',1))
        elif 'ERROR' in l or 'panicked' in l: out.append(l)
    if r.returncode: out.append('FAILED '+(r.stdout+r.stderr)[-300:])
    return out
def fresh():
    d=tempfile.mkdtemp(dir=S,prefix='ag.');os.symlink('.',d+'/shared');return d
def seq(who,ops): return [f'{o} {who} p/x e:1 {v}' if o in('put','add') else o for o,v in ops]
C={
 '2 t 2':[('put','u2'),('put','tt'),('put','u2')],
 'a 3 a':[('put','ta'),('put','u3'),('put','ta')],
 'e t e':[('put','ee:9'),('put','tt'),('put','ee:9')],
 '4.3 4 w 4':[('add','f4.3'),('add','i4'),('add','tw'),('put','i4')],
}
for a,b in(('f4.0','i4'),('i4','f4.0')):
    for c in(a,b): C[f'{a} {b} w {c}']=[('add',a),('add',b),('add','tw'),('put',c)]
if __name__=='__main__':
    for n,ops in C.items():
        print('==',n)
        for name,f in(('0.5.0',lambda d,s:old(d,s,'player50')),('0.5.1',old),('before',lambda d,s:new(d,['vault','new a']+s,True)),('#2572',lambda d,s:new(d,['vault','new a']+s))):
            d=fresh(); print(f'  {name:7}',f(d,seq('a',ops)+['any a p/x'])); shutil.rmtree(d)
