// keep.mjs <V> <port> <rounds> <out>: reopenings by turns, 0 as now, 1 compiled views kept, 2 no look for 0.5, 3 both
import fs from 'fs'; import { chromium } from 'playwright';
const [,,V,PORT,NN,OUT]=process.argv; const link=fs.readFileSync(`s-${V}/invite`,'utf8'); const dir=`keep-${V}`; fs.rmSync(dir,{recursive:true,force:true});
const rows=async page=>{ let n=0; for (const f of page.frames()) { try { n+=await f.evaluate(()=>{const all=[];const walk=r=>{for(const e of r.querySelectorAll('*')){if(e.localName==='b'&&/^Note \d+$/.test(e.textContent))all.push(e);if(e.shadowRoot)walk(e.shadowRoot)}};walk(document);return all.length}); } catch {} } return n; };
const drawn=async(page,t0)=>{ for(;;){ if(await rows(page)>=30) return Date.now()-t0; if(Date.now()-t0>60000) return -1; await new Promise(r=>setTimeout(r,15)); } };
const open=()=>chromium.launchPersistentContext(dir,{channel:'chromium',headless:true});
const ask=(p,q)=>p.evaluate(q=>fetch('/__trial?'+q).then(r=>r.json()),q);
let c=await open(); c.pages()[0].goto(link).catch(()=>{}); await drawn(c.pages()[0],Date.now()); await c.pages()[0].waitForTimeout(9000); const url=c.pages()[0].url().split('?')[0]; await c.close();
c=await open(); c.pages()[0].goto(url).catch(()=>{}); await drawn(c.pages()[0],Date.now()); await c.pages()[0].waitForTimeout(4000); console.log(JSON.stringify(await ask(c.pages()[0],'dump&mode=0'))); await c.close();
const M=[0,1,2,3]; let next=0;
for(let k=0;k<M.length*+NN+1;k++){ c=await open(); const p=c.pages()[0]; const t0=Date.now(); p.goto(url,{waitUntil:'commit'}).catch(()=>{}); const ms=await drawn(p,t0); await p.waitForTimeout(2500);
 const r=Math.floor(k/M.length), at=(k+r)%M.length; next=M[at]; const t=await ask(p,'mode='+next); if(k||1) fs.appendFileSync(OUT,JSON.stringify({V,k,ms,mode:t.mode,ready:t.o-t0,boot:t.a-t0,wasm:t.i-t0,read:t.k1-t.k0,load:t.k2-t.k1,after:ms-(t.o-t0),counts:t.counts,loaded:t.loaded,bytes:t.bytes})+'\n'); await c.close(); }
fs.rmSync(dir,{recursive:true,force:true});
