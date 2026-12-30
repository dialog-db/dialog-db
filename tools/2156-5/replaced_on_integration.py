import subprocess,os,tempfile,shutil
S=os.environ['TOOLS'].rstrip('/')+'/'
base="write a app.user/name user:bob Bob; push a; pull b; rules b labels; push b; pull a; write a plain/note id:a ran; push a; pull b; write a app.user/title user:ann Dr; "
C={'another source':"drop b labels; rules b titled; push b; pull a",'two pulls':"drop b labels; push b; pull a; rules b titled; push b; pull a",'added':"rules b titled; push b; pull a"}
for n,s in C.items():
  for order in('a','b a'):
    d=tempfile.mkdtemp(dir=S,prefix='ag.');os.symlink('.',d+'/shared')
    r=subprocess.run([S+'bin/player50','play','--nocapture','--exact'],input='\n'.join(x.strip() for x in (base+s).split(';'))+'\n',text=True,capture_output=True,env={**os.environ,'OUT':d})
    if 'ERROR' in r.stdout: print(r.stdout)
    steps=[]
    for w in order.split(): steps+=[f'pull {w}',f'migrate {w}',f'write {w} app.user/note id:{w} x',f'show {w}',f'push {w}']
    r=subprocess.run([S+'bin/dev-int','play_natively','--nocapture','--exact'],text=True,capture_output=True,env={**os.environ,'OUT':d,'SCRIPT':'\n'.join(steps)})
    print('integration',n,'| moves:',order); [print('   ',l[:260]) for l in r.stdout.splitlines() if l.startswith('show') or 'ERROR' in l or 'panic' in l]
    shutil.rmtree(d)
