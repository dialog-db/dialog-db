// rep.mjs <V> <port> <n>: reopenings by turns without and with the reads of the opening before answered once before the page is let in
import fs from 'fs'; import { chromium } from 'playwright';
const [,,V,PORT,NN]=process.argv; const link=fs.readFileSync(`s-${V}/invite`,'utf8'); const dir=`rep-${V}`; fs.rmSync(dir,{recursive:true,force:true});
const rows=async page=>{ let n=0; for (const f of page.frames()) { try { n+=await f.evaluate(()=>{const all=[];const walk=r=>{for(const e of r.querySelectorAll('*')){if(e.localName==='b'&&/^Note \d+$/.test(e.textContent))all.push(e);if(e.shadowRoot)walk(e.shadowRoot)}};walk(document);return all.length}); } catch {} } return n; };
const drawn=async(page,t0)=>{ for(;;){ if(await rows(page)>=30) return Date.now()-t0; if(Date.now()-t0>60000) return -1; await new Promise(r=>setTimeout(r,15)); } };
const open=()=>chromium.launchPersistentContext(dir,{channel:'chromium',headless:true});
const set=(w,on)=>w.evaluate(async on=>{ const c=await caches.open('replay-trial'); if(on) await c.put('/replay-list',new Response(JSON.stringify(self.__last??self.__rec))); else await c.delete('/replay-list'); return self.__rec.length; },on);
let c=await open(); c.pages()[0].goto(link).catch(()=>{}); await drawn(c.pages()[0],Date.now()); await c.pages()[0].waitForTimeout(9000); const url=c.pages()[0].url().split('?')[0]; await c.close();
c=await open(); c.pages()[0].goto(url).catch(()=>{}); await drawn(c.pages()[0],Date.now()); await c.pages()[0].waitForTimeout(4000); await c.close();
let next=false;
for(let k=0;k<2*+NN;k++){ c=await open(); const on=next; const p=c.pages()[0]; const t0=Date.now(); p.goto(url,{waitUntil:'commit'}).catch(()=>{}); const ms=await drawn(p,t0); const w=c.serviceWorkers()[0]; const t=await w.evaluate(()=>self.__t); fs.appendFileSync('rep.jsonl',JSON.stringify({V,on,ms,ready:t.o-t0,replay:t.r-t.o,n:t.n,st:t.st})+'\n'); await p.waitForTimeout(2500); next=!on; await set(w,next); await c.close(); }
fs.rmSync(dir,{recursive:true,force:true});
