import sys,re,shutil,os,subprocess
name,after,first,second=sys.argv[1:5]   # after: 'never' or ms after start
D='/home/user/dist/'+name; O='/home/user/out/new'
shutil.rmtree(D,ignore_errors=True); shutil.copytree('/home/user/dist/base',D)
shutil.copy(first,D+'/worker_bg.wasm'); shutil.copy(second,D+'/worker_late.wasm'); shutil.copytree(O+'/snippets',D+'/snippets',dirs_exist_ok=True)
s=open(O+'/worker.js').read()
s=s.replace('wasm = instance.exports;','wasm = instance.exports; __late.begin();',1)
n=s.count('        "./worker_bg.js": import0,'); assert n==1
s=s.replace('        "./worker_bg.js": import0,','        "./worker_bg.js": import0,\n        "placeholder.deferred": __late.missing,',1)
hook='''
const __late = { state: 'none', asked: [], missing: new Proxy({}, { get: (_, at) => (...args) => {
   if (__late.state !== 'here') { __late.asked.push([at, Math.round(performance.now())]); throw new Error('not here yet: ' + at); }
   return wasm[__late.table].get(Number(at))(...args); } }),
  begin() { const after = %s; if (after === null) return; setTimeout(async () => { const t = performance.now(); const m = await WebAssembly.compileStreaming(fetch('/worker_late.wasm')); const c = performance.now();
     await WebAssembly.instantiate(m, { primary: wasm }); __late.state = 'here'; __late.took = [t, c, performance.now()].map(Math.round); }, after); } };
__late.table = 'hdb';
self.addEventListener('fetch', (e) => { if (!e.request.url.endsWith('/__late')) return; e.stopImmediatePropagation(); e.respondWith(new Response(JSON.stringify({ state: __late.state, took: __late.took, asked: __late.asked.slice(0, 40), n: __late.asked.length }))); });
''' % ('null' if after=='never' else after)
last=[m.end() for m in re.finditer(r'^import [^\n]*;\n',s,re.M)]; j=last[-1] if last else 0
open(D+'/worker.js','w').write(s[:j]+hook+s[j:])
print(subprocess.check_output(['sh','/home/user/tonk-new/rust/tonk-ui/scripts/stamp-service-worker.sh',D],text=True)[:60])
