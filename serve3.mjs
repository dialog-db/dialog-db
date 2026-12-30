import http from 'node:http'; import fs from 'node:fs'; import path from 'node:path'; import {fileURLToPath} from 'node:url';
const dir=path.dirname(fileURLToPath(import.meta.url)), root=path.join(dir,process.argv[2]);
const origin=new URL(/ACCESS_SERVICE_URL=(\S+)/.exec(fs.readFileSync(path.join(dir,'access.log'),'utf8'))[1]);
const types={'.js':'text/javascript','.mjs':'text/javascript','.wasm':'application/wasm','.css':'text/css','.html':'text/html','.json':'application/json','.svg':'image/svg+xml','.woff2':'font/woff2','.webp':'image/webp','.clj':'text/plain'};
http.createServer((q,r)=>{ const p=decodeURIComponent(new URL(q.url,'http://x').pathname);
 if(/^\/(ucan\/|@|customer\/|\.well-known\/(tonk|did\.json))/.test(p)){ const h={...q.headers,host:origin.host};
  const u=http.request({host:origin.hostname,port:origin.port,path:q.url,method:q.method,headers:h},a=>{r.writeHead(a.statusCode,a.headers);a.pipe(r)});
  u.on('error',e=>{r.writeHead(502);r.end(String(e))}); q.pipe(u); return }
 let f=path.join(root,p); if(p!=='/'&&fs.existsSync(path.join(f,'index.html'))) f=path.join(f,'index.html'); if(!f.startsWith(root)||!fs.existsSync(f)||fs.statSync(f).isDirectory()){ if(path.extname(p)&&!p.startsWith("/library/")){console.log('404',p);r.writeHead(404);return r.end()} f=path.join(root,'index.html') }
 r.writeHead(200,{'content-type':types[path.extname(f)]||'application/octet-stream','cache-control':'no-cache'}); fs.createReadStream(f).pipe(r);
}).listen(+process.argv[3],'127.0.0.1',()=>console.log('up'));
