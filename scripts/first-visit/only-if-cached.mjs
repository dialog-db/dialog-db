// a service worker that fetches a named file as the patch does, and asks for it with only-if-cached
import http from 'node:http'; const body = Buffer.alloc(9e6, 7); const log = (...a) => console.log(new Date().toISOString().slice(14, 23), ...a);
const sw = `self.oninstall=e=>e.waitUntil(skipWaiting()); self.onactivate=e=>e.waitUntil(clients.claim());
const ask=async(u,o)=>{const t=performance.now();try{const r=await fetch(u,o);const b=await r.arrayBuffer();return r.status+' '+(r.headers.get('content-type'))+' '+b.byteLength+' n'+r.headers.get('x-n')+' '+Math.round(performance.now()-t)+'ms'}catch(e){return 'error '+e+' '+Math.round(performance.now()-t)+'ms'}};
const only={cache:'only-if-cached',mode:'same-origin'};
self.onmessage=e=>e.waitUntil((async()=>{const o={};o.before=await ask('/w-aaaa.wasm',only);o.never=await ask('/w-never'+Date.now()+'.wasm',only);if(e.data)o.reload=await ask('/w-aaaa.wasm',{cache:'reload'});o.after=await ask('/w-aaaa.wasm',only);await fetch('/report',{method:'POST',body:JSON.stringify(o)})})());`;
let n = 0; http.createServer((q, s) => { const p = q.url.split('?')[0]; if (p === '/report') { let b = ''; q.on('data', (d) => b += d); q.on('end', () => { log('REPORT', b); s.end(); }); return; }
  if (p.startsWith('/w-')) { log('  network', p, q.headers['cache-control'] ?? '-'); s.writeHead(200, { 'content-type': 'application/wasm', 'cache-control': 'public, max-age=31536000, immutable', vary: 'Accept-Encoding', etag: '"' + p + '"', 'content-length': body.length, 'x-n': ++n }); return s.end(body); }
  if (p === '/sw.js') { s.writeHead(200, { 'content-type': 'text/javascript', 'cache-control': 'no-store' }); return s.end(sw); }
  log('PAGE', q.url); s.writeHead(200, { 'content-type': 'text/html', 'cache-control': 'no-store' }); s.end(`<script>navigator.serviceWorker.register('/sw.js');navigator.serviceWorker.ready.then(r=>setTimeout(()=>r.active.postMessage(${/first/.test(q.url)}),500))</script>`); }).listen(9130);
