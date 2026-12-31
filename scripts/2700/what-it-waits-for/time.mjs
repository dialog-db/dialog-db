// time.mjs <V> <port> <n>: reopenings with every request of the page and every storage access of the worker, on one clock -> tl-<V>-<k>.json
import fs from 'fs'; import { chromium } from 'playwright';
const [,,V,PORT,NN]=process.argv; const link=fs.readFileSync(`s-${V}/invite`,'utf8'); const dir=`time-${V}`; fs.rmSync(dir,{recursive:true,force:true});
const rows=async page=>{ let n=0; for (const f of page.frames()) { try { n+=await f.evaluate(()=>{const all=[];const walk=r=>{for(const e of r.querySelectorAll('*')){if(e.localName==='b'&&/^Note \d+$/.test(e.textContent))all.push(e);if(e.shadowRoot)walk(e.shadowRoot)}};walk(document);return all.length}); } catch {} } return n; };
const drawn=async(page,t0)=>{ for(;;){ if(await rows(page)>=30) return Date.now()-t0; if(Date.now()-t0>60000) return -1; await new Promise(r=>setTimeout(r,15)); } };
const open=()=>chromium.launchPersistentContext(dir,{channel:'chromium',headless:true});
let c=await open(); c.pages()[0].goto(link).catch(()=>{}); await drawn(c.pages()[0],Date.now()); await c.pages()[0].waitForTimeout(9000); const url=c.pages()[0].url().split('?')[0]; await c.close();
c=await open(); c.pages()[0].goto(url).catch(()=>{}); await drawn(c.pages()[0],Date.now()); await c.pages()[0].waitForTimeout(4000); await c.close();
for(let k=0;k<+NN;k++){ c=await open();
 await c.addInitScript(()=>{ const now=()=>performance.timeOrigin+performance.now(); const L=globalThis.__f=[]; const F=globalThis.fetch.bind(globalThis); globalThis.fetch=(i,o)=>{ const e={u:String(i?.url??i),m:(o?.method??i?.method??'GET'),a:now(),c:[]}; L.push(e); const r=F(i,o); r.then(x=>{e.h=now(); try{ const y=x.clone(); const rd=y.body?.getReader(); const go=()=>rd.read().then(z=>{ if(z.done){e.b=now();return} if(e.c.length<40)e.c.push([now(),z.value.length]); go(); },()=>{}); if(rd) go(); }catch{} },()=>{}); return r; };
  addEventListener('message',m=>{ L.push({msg:(typeof m.data==='object'&&m.data?(m.data.type??m.data.kind??Object.keys(m.data).join()):String(m.data)).toString().slice(0,60),a:now()}); }); });
 const p=c.pages()[0]; const t0=Date.now(); p.goto(url,{waitUntil:'commit'}).catch(()=>{}); const ms=await drawn(p,t0); const w=c.serviceWorkers()[0]; const wk=await w.evaluate(()=>({t:self.__t,io:self.__io,ev:self.__ev})); const fr=[]; for(const f of p.frames()){ try{ fr.push({u:f.url(),f:await f.evaluate(()=>({f:globalThis.__f,o:performance.timeOrigin,res:performance.getEntriesByType('resource').map(r=>[r.name,r.startTime,r.workerStart,r.responseStart,r.responseEnd])}))}); }catch{} }
 fs.writeFileSync(`tl-${V}-${k}.json`,JSON.stringify({t0,ms,wk,fr})); console.log(V,k,ms,'io',wk.io.length,'ev',wk.ev.length); await p.waitForTimeout(3000); await c.close(); }
fs.rmSync(dir,{recursive:true,force:true});
