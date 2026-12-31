// covrun.mjs <V> <port>: what the worker has called when it is ready, when the page is drawn at a reopening, and 20 s after -> cov-<V>.json
import fs from 'fs'; import { chromium } from 'playwright';
const [,,V,PORT]=process.argv; const link=fs.readFileSync(`s-${V}/invite`,'utf8'); const dir=`cov-${V}-${process.argv[4]}`; fs.rmSync(dir,{recursive:true,force:true});
const rows=async page=>{ let n=0; for (const f of page.frames()) { try { n+=await f.evaluate(()=>{const all=[];const walk=r=>{for(const e of r.querySelectorAll('*')){if(e.localName==='b'&&/^Note \d+$/.test(e.textContent))all.push(e);if(e.shadowRoot)walk(e.shadowRoot)}};walk(document);return all.length}); } catch {} } return n; };
const drawn=async(page,t0)=>{ for(;;){ if(await rows(page)>=30) return Date.now()-t0; if(Date.now()-t0>90000) return -1; await new Promise(r=>setTimeout(r,15)); } };
const open=()=>chromium.launchPersistentContext(dir,{channel:'chromium',headless:true});
const snap=(w,which)=>w.evaluate(which=>{const u=which?self.__c0:new Uint8Array(self.__cov.buffer);const o=[];for(let i=0;i<u.length;i++)if(u[i])o.push(i);return o},which);
let c=await open(); c.pages()[0].goto(link).catch(()=>{}); await drawn(c.pages()[0],Date.now()); await c.pages()[0].waitForTimeout(9000); const url=c.pages()[0].url().split('?')[0]; await c.close();
c=await open(); c.pages()[0].goto(url).catch(()=>{}); await drawn(c.pages()[0],Date.now()); await c.pages()[0].waitForTimeout(4000); await c.pages()[0].evaluate(m=>fetch('/__trial?dump&mode='+m).then(r=>r.json()),process.argv[4]); await c.close();
const out=[]; for(let k=0;k<3;k++){ c=await open(); const p=c.pages()[0]; const t0=Date.now(); p.goto(url,{waitUntil:'commit'}).catch(()=>{}); const ms=await drawn(p,t0); const w=c.serviceWorkers()[0]; const d=await snap(w,0); const r=await snap(w,1); await p.waitForTimeout(15000); const l=await snap(w,0); out.push({ms,ready:r,drawn:d,later:l}); console.log(V,k,ms,r.length,d.length,l.length); await c.close(); }
fs.writeFileSync(`cov-${V}-${process.argv[4]}.json`,JSON.stringify(out)); fs.rmSync(dir,{recursive:true,force:true});
