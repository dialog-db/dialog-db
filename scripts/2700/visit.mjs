// visit.mjs <main|new> <port> <runs> : a new profile opens the link, closes, opens the space again (4 times), reloads (4 times)
import fs from 'fs'; import { chromium } from 'playwright';
const [,,V,PORT,RUNS,OUT]=process.argv; const origin=`http://localhost:${PORT}`; const did=fs.readFileSync(`s-${V}/did`,'utf8'), link=fs.readFileSync(`s-${V}/invite`,'utf8');
const rows=async page=>{ let n=0; for (const f of page.frames()) { try { n+=await f.evaluate(()=>{const all=[];const walk=r=>{for(const e of r.querySelectorAll('*')){if(e.localName==='b'&&/^Note \d+$/.test(e.textContent))all.push(e);if(e.shadowRoot)walk(e.shadowRoot)}};walk(document);return all.length}); } catch {} } return n; };
const drawn=async(page,t0)=>{ const end=Date.now()+60000; for(;;){ if(await rows(page)>=30) return Date.now()-t0; if(Date.now()>end) return -1; await new Promise(r=>setTimeout(r,15)); } };
const reqs=(a,b)=>fs.readFileSync(`s-${V}/requests.jsonl`,'utf8').trim().split('\n').filter(Boolean).map(l=>JSON.parse(l)).filter(r=>r.t0>=a&&r.t0<=b);
const marks=async ctx=>{ for(const w of ctx.serviceWorkers()) { try { const t=await w.evaluate(()=>self.__t); if(t) return t; } catch {} } return null; };
const trips=rs=>{ rs=[...rs].sort((x,y)=>x.t1-y.t1); let n=0,e=-1; for(const r of rs) if(r.t0>=e){n++;e=r.t1} return n; };
const open=dir=>chromium.launchPersistentContext(dir,{channel:'chromium',headless:true});
const log=(kind,run,t0,ms,m)=>{ const rs=reqs(t0,t0+ms); const srv=rs.filter(r=>/ucan|object|block|\/@/.test(r.path)); const o={V,kind,run,ms,boot:m?Math.round(m.o-m.a):null,init:m?Math.round(m.i-m.a):null,bootEnd:m?Math.round(m.o-t0):null,n:rs.length,trips:trips(rs),kb:Math.round(rs.reduce((s,r)=>s+(r.bytes??r.resp_bytes??0),0)/1024),srvN:srv.length,srvTrips:trips(srv)}; console.log(JSON.stringify(o)); fs.appendFileSync(OUT,JSON.stringify(o)+'\n'); };
for(let run=0;run<+RUNS;run++){ const dir=`prof-${V}-${run}`; fs.rmSync(dir,{recursive:true,force:true});
  let c=await open(dir); let p=c.pages()[0]??await c.newPage(); let t0=Date.now(); p.goto(link,{waitUntil:'commit'}).catch(()=>{}); let ms=await drawn(p,t0); let m=await marks(c); await new Promise(r=>setTimeout(r,300)); log('first',run,t0,ms,m);
  if(run==0||ms<0) await p.screenshot({path:`s-${V}/first.png`}); if(ms<0) {console.log(p.url());await c.close();continue}
  await p.waitForTimeout(12000); await c.close();
  for(let k=0;k<4;k++){ c=await open(dir); p=c.pages()[0]??await c.newPage(); t0=Date.now(); p.goto(`${origin}/space/${did}`,{waitUntil:'commit'}).catch(()=>{}); ms=await drawn(p,t0); m=await marks(c); await new Promise(r=>setTimeout(r,300)); log(k?'again':'second',run,t0,ms,m);
    if(k<2) for(let j=0;j<2;j++){ await p.waitForTimeout(2500); t0=Date.now(); p.reload({waitUntil:'commit'}).catch(()=>{}); await p.waitForEvent('framenavigated').catch(()=>{}); ms=await drawn(p,t0); await new Promise(r=>setTimeout(r,300)); log('warm',run,t0,ms,null); }
    await p.waitForTimeout(3000); await c.close(); }
  fs.rmSync(dir,{recursive:true,force:true}); }
