// keepff.mjs <V> <port> <rounds> <out>: keep.mjs in Firefox. Run in the folder with s-<V>
import fs from 'fs'; import { createRequire } from 'module'; const puppeteer=createRequire('./ff/d/')('puppeteer-core');
const [,,V,PORT,NN,OUT]=process.argv; const link=fs.readFileSync(`s-${V}/invite`,'utf8'); const dir=process.cwd()+`/keepff-${V}`; fs.rmSync(dir,{recursive:true,force:true}); fs.mkdirSync(dir);
const open=()=>puppeteer.launch({browser:'firefox',executablePath:'./ff/firefox/firefox',headless:true,userDataDir:dir,protocol:'webDriverBiDi'});
const rows=async page=>{ let n=0; for(const f of page.frames()){ try{ n+=await Promise.race([f.evaluate(()=>{const all=[];const walk=r=>{for(const e of r.querySelectorAll('*')){if(e.localName==='b'&&/^Note \d+$/.test(e.textContent))all.push(e);if(e.shadowRoot)walk(e.shadowRoot)}};walk(document);return all.length}),new Promise(r=>setTimeout(()=>r(0),2000))]);}catch{} } return n; };
const wait=ms=>new Promise(r=>setTimeout(r,ms));
const drawn=async(page,t0)=>{ for(;;){ if(await rows(page)>=30) return Date.now()-t0; if(Date.now()-t0>90000) return -1; await wait(20); } };
const ask=(p,q)=>p.evaluate(q=>fetch('/__trial?'+q).then(r=>r.json()).catch(e=>({e:String(e)})),q);
const visit=async(at,ms,q)=>{ const b=await open(); try { const p=(await b.pages())[0]??await b.newPage(); const t0=Date.now(); p.goto(at,{waitUntil:'domcontentloaded'}).catch(()=>{}); const d=await drawn(p,t0); await wait(ms); return {t0,ms:d,url:p.url(),t:q?await ask(p,q):null}; } finally { await b.close(); await wait(700); } };
let v=await visit(link,9000); console.log('join',v.ms,v.url.slice(0,60)); const url=v.url.split('?')[0]; v=await visit(url,5000,'dump&mode=0'); console.log('second',v.ms,JSON.stringify(v.t));
const M=[0,1,2,3]; let next=0;
for(let k=0;k<M.length*+NN+1;k++){ const r=Math.floor(k/M.length), at=(k+r)%M.length; const nx=M[at]; const {t0,ms,t}=await visit(url,2500,'mode='+nx); fs.appendFileSync(OUT,JSON.stringify({V,k,ms,mode:t.mode,ready:t.o-t0,boot:t.a-t0,wasm:t.i-t0,read:t.k1-t.k0,load:t.k2-t.k1,after:ms-(t.o-t0),counts:t.counts,loaded:t.loaded,bytes:t.bytes})+'\n'); }
fs.rmSync(dir,{recursive:true,force:true});
