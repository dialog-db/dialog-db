// Counts, by the step that fails, what a reader meets while writers replace one file without a pause.
// node absent.js [seconds]
const {chromium}=require('playwright');const http=require('http');const secs=+(process.argv[2]||30);
const lib=`
const dir=async()=>(await (await navigator.storage.getDirectory()).getDirectoryHandle('memory',{create:true}));
async function put(size){const h=await (await dir()).getFileHandle('cell',{create:true});const w=await h.createWritable();await w.write(new Uint8Array(size));await w.close()}
async function write(ms,size){let n=0;const e={},end=Date.now()+ms;while(Date.now()<end){try{await put(size+n%50);n++}catch(x){e[x.name]=(e[x.name]||0)+1}}return {writes:n,refused:e}}
async function read(ms,size){const t={},rows={};let bad=0;const end=Date.now()+ms;const c=k=>t[k]=(t[k]||0)+1;while(Date.now()<end){let at='getDirectoryHandle';try{const root=await navigator.storage.getDirectory();const d=await root.getDirectoryHandle('memory');at='getFileHandle';const h=await d.getFileHandle('cell');c('getFileHandle ok');at='getFile';const f=await h.getFile();c('getFile ok');if(f.size<size)c('SHORT '+f.size);at='contents';const b=await f.arrayBuffer();c(b.byteLength<size?'SHORT read':'contents ok');if(bad)rows[bad]=(rows[bad]||0)+1;bad=0}catch(x){bad++;c(at+' '+x.name)}}t.inARow=rows;return t}
`;
const work=lib+`onmessage=async({data:[f,ms,size]})=>postMessage(await ({write,read})[f](ms,size))`;
(async()=>{const s=http.createServer((q,r)=>{if(q.url=='/w.js'){r.setHeader('content-type','text/javascript');r.end(work)}else{r.setHeader('content-type','text/html');r.end('<script>'+lib+'</script>')}}).listen(0);await new Promise(r=>s.once('listening',r));
const b=await chromium.launch();const ctx=await b.newContext();const page=async()=>{const p=await ctx.newPage();await p.goto('http://localhost:'+s.address().port);return p};
const p=await page(),q=await page();console.log(b.version());
const run=(pg,where,f,ms,size)=>pg.evaluate(([where,f,ms,size])=>where=='main'?({write,read})[f](ms,size):new Promise(r=>{const w=new Worker('/w.js');w.onmessage=e=>{r(e.data);w.terminate()};w.postMessage([f,ms,size])}),[where,f,ms,size]);
for(const [size,writers] of [[200,3],[1000000,1],[1000000,3]])for(const w of ['worker'])for(const r of ['main']){
 await p.evaluate(n=>put(n),size);
 const all=await Promise.all([run(q,r,'read',secs*1000-500,size),...Array.from({length:writers},()=>run(p,w,'write',secs*1000,size))]);
 console.log(`${size} bytes, ${writers} writer(s) in ${w}, reader in another tab's ${r}: ${JSON.stringify(all[0])} | ${JSON.stringify(all.slice(1))}`)}
await b.close();s.close()})()
