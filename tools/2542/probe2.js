const {chromium}=require('playwright');const http=require('http');
(async()=>{const s=http.createServer((q,r)=>{r.setHeader('content-type','text/html');r.end('<p>')}).listen(0);
await new Promise(r=>s.once('listening',r));
const b=await chromium.launch();const ctx=await b.newContext();const url='http://localhost:'+s.address().port;
const p=await ctx.newPage(),q=await ctx.newPage();await p.goto(url);await q.goto(url);
await p.evaluate(async()=>{const root=await navigator.storage.getDirectory();const h=await root.getFileHandle('x',{create:true});const w=await h.createWritable();await w.write(new Uint8Array(100));await w.close()});
const writer=(pg)=>pg.evaluate(async()=>{const root=await navigator.storage.getDirectory();const h=await root.getFileHandle('x');let n=0;const end=Date.now()+15000;const errs={};while(Date.now()<end){n++;try{const w=await h.createWritable();await w.write(new Uint8Array(100+n%50));await w.close()}catch(e){errs[e.name]=(errs[e.name]||0)+1}}return [n,errs]});
const reader=(pg)=>pg.evaluate(async()=>{const root=await navigator.storage.getDirectory();const t={},runs={};const end=Date.now()+14000;const c=k=>t[k]=(t[k]||0)+1;let bad=0;
 while(Date.now()<end){let at='handle';try{const h=await root.getFileHandle('x');at='getFile';const f=await h.getFile();at='buffer';const u=await f.arrayBuffer();c(u.byteLength>=100?'ok':'short '+u.byteLength);if(bad)runs[bad]=(runs[bad]||0)+1;bad=0}catch(e){c(at+' '+e.name);bad++}}return [t,'failures in a row',runs]});
for(const [n,r] of [['other tab',q],['same tab',p]]){const [w,o]=await Promise.all([writer(p),reader(r)]);console.log(n,'writes',JSON.stringify(w),'reads',JSON.stringify(o))}
await b.close();s.close()})()
