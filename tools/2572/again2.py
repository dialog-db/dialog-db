import subprocess,os,tempfile,shutil
S=os.environ['TOOLS'].rstrip('/')+'/'
def run(b,s,off=False):
    d=tempfile.mkdtemp(dir=S,prefix='ag.')
    env={**os.environ,'OUT':d,'SCRIPT':'\n'.join(s)}
    if off: env['ZZ_OFF']='1'
    r=subprocess.run([S+'bin/'+b,'play_natively','--nocapture','--exact'],text=True,capture_output=True,env=env);shutil.rmtree(d)
    out=[];last=None
    for l in r.stdout.splitlines():
        if 'ERROR' in l or 'panic' in l: out.append(l)
        if l.startswith('head'): out.append('same' if l==last else 'NEW'); last=l
        if l.startswith('any'): out.append(l.split(': ',1)[1].replace('Some(','').replace(')',''))
    return out
V=(('integration','dev-again-1',True),('13ce9ecc','dev-again-1',False),('b94f16c9','dev-again',False))
def show(name,s):
    print('##',name)
    for n,b,o in V: print(f'  {n:12}','\n               '.join(run(b,s,o)))
for f in ('tb ee:1','ta ee:1','ta u3','tz u3'):
    show('same form four times: '+f,['vault','new a']+[f'form a p/x e:1 {f}','head a','any a p/x']*4)
sync=['push a','pull b','push b','pull a','any a p/x','any b p/x']
for one,edit,other,name in(('ta u3','tz u3','u5','a edits the text, b the number'),('ta u3','tb u3','u5','same, other text'),('ta u3','ta u7','tnew','a edits the number, b the text'),('ta ee:1','tz ee:1','ee:5','a edits the text, b the entity'),('ta ee:1','tb ee:1','ee:7','same, others')):
    show(name,['vault','new a',f'form a p/x e:1 {one}','push a','new b','pull b',f'form b p/x e:1 {other}',f'form a p/x e:1 {edit}','any a p/x']+sync)
    show(name+' (b saves the whole form)',['vault','new a',f'form a p/x e:1 {one}','push a','new b','pull b',f'form b p/x e:1 '+' '.join(other if x[0]==other[0] else x for x in one.split()),f'form a p/x e:1 {edit}']+sync)
