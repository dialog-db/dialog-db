const {chromium}=require('playwright');const http=require('http');
(async()=>{const s=http.createServer((q,r)=>{r.setHeader('content-type','text/html');r.end('<p>')}).listen(0);
await new Promise(r=>s.once('listening',r));
const b=await chromium.launch();const p=await b.newPage();await p.goto('http://localhost:'+s.address().port);
console.log(b.version());
const out=await p.evaluate(async()=>{
 const root=await navigator.storage.getDirectory();const say=[];
 const put=async(h,n,c)=>{const w=await h.createWritable();await w.write(new Uint8Array(n).fill(c));await w.close()};
 const look=u=>{const k={};for(const x of u)k[x]=(k[x]||0)+1;return u.length+':'+JSON.stringify(k)};
 const tally=async(name,f,n=20)=>{const t={};for(let i=0;i<n;i++){let r;try{r=await f(i)}catch(e){r=e.name+': '+e.message.slice(0,60)}t[r]=(t[r]||0)+1}say.push(name+' '+JSON.stringify(t))};
 let id=0;const fresh=async(n)=>{const h=await root.getFileHandle('f'+id++,{create:true});await put(h,n,1);return h};
 for(const [a,b] of [[100,100],[100,50],[100,300],[3e6,3e6],[3e6,1e6],[1e6,3e6],[100,0]]){
  for(const wait of [0,1500]){const n=wait?2:15;
  await tally(`buffer ${a}->${b} wait ${wait}`,async()=>{const h=await fresh(a);await new Promise(r=>setTimeout(r,wait));const f=await h.getFile();await put(h,b,2);return look(new Uint8Array(await f.arrayBuffer()))},n);
  await tally(`stream ${a}->${b} wait ${wait}`,async()=>{const h=await fresh(a);await new Promise(r=>setTimeout(r,wait));const f=await h.getFile();const s=f.stream().getReader();await put(h,b,2);const all=[];let part=0;for(;;){let x;try{x=await s.read()}catch(e){return e.name+' after '+part}if(x.done)break;part++;all.push(...(x.value.length>1e5?[x.value[0]]:x.value))}return part+' '+look(all)},n);}}
 await tally('concurrent',async(i)=>{const h=await fresh(100);let r;const w=(async()=>{for(let k=0;k<5;k++)await put(h,100+50*k,2+k)})();const o=[];for(let k=0;k<20;k++){try{o.push(look(new Uint8Array(await(await h.getFile()).arrayBuffer())))}catch(e){o.push(e.name)}}await w;return [...new Set(o)].join(' | ')},8);
 await tally('removed',async()=>{const h=await fresh(100);const f=await h.getFile();await root.removeEntry(h.name);return look(new Uint8Array(await f.arrayBuffer()))},5);
 await tally('removed getFile',async()=>{const h=await fresh(100);await root.removeEntry(h.name);await h.getFile();return 'ok'},5);
 await tally('stream late',async()=>{const h=await fresh(8e6);const f=await h.getFile();const s=f.stream().getReader();const x=await s.read();await put(h,8e6,2);let n=x.value.length,seen=new Set(x.value);for(;;){let y;try{y=await s.read()}catch(e){return e.name+' after '+n+' '+[...seen]}if(y.done)break;n+=y.value.length;y.value.forEach(v=>seen.add(v))}return n+' '+[...seen]},4);
 return say});
console.log(out.join('\n'));await b.close();s.close()})()
