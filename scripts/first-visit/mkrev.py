# mkrev.py NAME now|kept [tag]: a dist with 054e37567's worker script, plain or patched, stamped by its own script
import sys,shutil,subprocess,os
name,kind=sys.argv[1:3]; tag=sys.argv[3] if len(sys.argv)>3 else ''
D='/home/user/dist/'+name; O='/home/user/out/new'; T='/home/user/tonk-rev'
shutil.rmtree(D,ignore_errors=True); shutil.copytree('/home/user/dist/base',D)
def src(p): return open(f'{T}/{p}').read() if kind=='kept' else subprocess.check_output(['git','-C',T,'show','054e37567:'+p],text=True)
s=src('rust/tonk-ui/assets/service_worker.js')
def sub(a,b):
    global s; assert s.count(a)==1,(a,s.count(a)); s=s.replace(a,b)
# only what tells the test where a start came from
sub('            await init({ module_or_path });\n','            const t0 = performance.now(); await init({ module_or_path }); log(`BOOT ${cacheName.slice(0,12)} ${Math.round(performance.now()-t0)}`);\n')
if kind=='kept': sub('            await init({ module_or_path: kept });\n','            const t0 = performance.now(); await init({ module_or_path: kept }); log(`BOOT http ${Math.round(performance.now()-t0)}`);\n')
sub('    await init({ module_or_path: bytes });\n','    await init({ module_or_path: bytes }); log("BOOT network");\n')
open(D+'/service_worker.js','w').write(s); open(D+'/_headers','w').write(src('rust/tonk-ui/assets/_headers'))
shutil.copy(O+'/worker.js',D+'/worker.js'); shutil.copytree(O+'/snippets',D+'/snippets',dirs_exist_ok=True)
w=open(O+'/ship.wasm','rb').read()
if tag: n=tag.encode(); w+=bytes([0,1+len(n)+0,len(n)])+n   # a custom section: other bytes, same code
open(D+'/worker_bg.wasm','wb').write(w)
open('/tmp/stamp.sh','w').write(src('rust/tonk-ui/scripts/stamp-service-worker.sh'))
print(name,subprocess.check_output(['sh','/tmp/stamp.sh',D],text=True)[:110])
