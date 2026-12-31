// trace.mjs <V> <port> <n> <out prefix> [plain]: reopen the browser n times with chromium's trace on; "plain" without
import fs from 'fs'; import { chromium } from 'playwright';
const [,,V,PORT,NN,OUT,PLAIN0]=process.argv; const PLAIN=PLAIN0==='plain'; const CATS=['devtools.timeline','disabled-by-default-devtools.timeline','v8.execute','v8.wasm','blink.user_timing','ServiceWorker','__metadata',...(PLAIN0==='cpu'?['disabled-by-default-v8.cpu_profiler']:[])]; const link=fs.readFileSync(`s-${V}/invite`,'utf8'); const dir=`trace-${V}`; const dbg=9500+(+PORT%100);
const rows=async page=>{ let n=0; for (const f of page.frames()) { try { n+=await f.evaluate(()=>{const all=[];const walk=r=>{for(const e of r.querySelectorAll('*')){if(e.localName==='b'&&/^Note \d+$/.test(e.textContent))all.push(e);if(e.shadowRoot)walk(e.shadowRoot)}};walk(document);return all.length}); } catch {} } return n; };
const drawn=async(page,t0)=>{ for(;;){ if(await rows(page)>=30) return Date.now()-t0; if(Date.now()-t0>60000) return -1; await new Promise(r=>setTimeout(r,15)); } };
const open=()=>chromium.launchPersistentContext(dir,{channel:'chromium',headless:true,args:[`--remote-debugging-port=${dbg}`]});
if(!fs.existsSync(`${dir}/url`)){ fs.rmSync(dir,{recursive:true,force:true}); let c=await open(); c.pages()[0].goto(link).catch(()=>{}); await drawn(c.pages()[0],Date.now()); await c.pages()[0].waitForTimeout(9000); const url=c.pages()[0].url().split('?')[0]; await c.close(); c=await open(); c.pages()[0].goto(url).catch(()=>{}); await drawn(c.pages()[0],Date.now()); await c.pages()[0].waitForTimeout(4000); await c.close(); fs.writeFileSync(`${dir}/url`,url); }
const url=fs.readFileSync(`${dir}/url`,'utf8');
for(let k=0;k<+NN;k++){ const c=await open(); const p=c.pages()[0]; let ws,ev=[],done,id=0; const wait=new Map();
 if(!PLAIN){ const v=await (await fetch(`http://127.0.0.1:${dbg}/json/version`)).json(); ws=new WebSocket(v.webSocketDebuggerUrl); await new Promise(r=>ws.onopen=r); const end=new Promise(r=>done=r);
  ws.onmessage=m=>{const d=JSON.parse(m.data); if(d.id) wait.get(d.id)?.(d); else if(d.method==='Tracing.dataCollected') ev.push(...d.params.value); else if(d.method==='Tracing.tracingComplete') done();};
  var send=(method,params={})=>new Promise(r=>{wait.set(++id,r);ws.send(JSON.stringify({id,method,params}))}); var fin=end;
  const r=await send('Tracing.start',{transferMode:'ReportEvents',traceConfig:{recordMode:'recordAsMuchAsPossible',traceBufferSizeInKb:400000,includedCategories:CATS,excludedCategories:['*']}}); if(r.error) console.log(r.error); }
 const t0=Date.now(); await p.evaluate(()=>console.timeStamp('CLICK')).catch(()=>{}); p.goto(url,{waitUntil:'commit'}).catch(()=>{}); const ms=await drawn(p,t0); const t=await c.serviceWorkers()[0]?.evaluate(()=>self.__t).catch(()=>null);
 if(!PLAIN){ await p.evaluate(()=>{for(const f of [0]) console.timeStamp('DRAWN')}).catch(()=>{}); await new Promise(r=>setTimeout(r,100)); await send('Tracing.end'); await fin; ws.close(); fs.writeFileSync(`${OUT}.${V}.${k}.json`,JSON.stringify({ms,t0,t,ev})); }
 else fs.appendFileSync(OUT,JSON.stringify({V,ms,ready:t?.o-t0,t0,t})+'\n');
 console.log(V,k,ms,t?Math.round(t.o-t0):'-',ev.length); await p.waitForTimeout(PLAIN?2500:1000); await c.close(); }
