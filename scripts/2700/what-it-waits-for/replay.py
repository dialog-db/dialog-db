import sys
p=sys.argv[1]; t=open(p).read()
o='''workerHealth.state = "ok"; self.__t.o=performance.timeOrigin+performance.now();
                workerHealth.error = null;
                return worker;'''
assert t.count(o)==1
t=t.replace(o,'''workerHealth.state = "ok"; self.__t.o=performance.timeOrigin+performance.now();
                workerHealth.error = null;
                return self.__replay(worker);''')
pre='''
self.__rec=[];
self.addEventListener("fetch",e=>{const u=new URL(e.request.url);if(!/^\\/api\\/repository\\/.*\\/(query|view)$/.test(u.pathname))return;const r=e.request.clone();const o={u:u.pathname+u.search,m:r.method,h:[...r.headers],id:e.clientId};self.__rec.push(o);r.text().then(b=>{o.b=b})});
self.__replay=async worker=>{const now=()=>performance.timeOrigin+performance.now();const c=await caches.open("replay-trial");const x=await c.match("/replay-list");self.__t.n=0;
if(x){const L=await x.json();const st={};self.__t.o=now();
await Promise.all(L.map(async q=>{try{const r=await worker.onfetch({request:new Request(q.u,{method:q.m,headers:q.h,body:q.m==="POST"?q.b:undefined}),clientId:"",resultingClientId:"",waitUntil(){},respondWith(){}});st[r.status]=(st[r.status]??0)+1;if(r.body){const d=r.body.getReader();await Promise.race([d.read(),new Promise(k=>setTimeout(k,3000))]);d.cancel().catch(()=>{})}}catch(e){st[String(e).slice(0,80)]=1}}));
self.__t.n=L.length;self.__t.st=st}
self.__t.r=now();return worker};
'''
i=t.index('\n')+1; open(p,'w').write(t[:i]+pre+t[i:])
