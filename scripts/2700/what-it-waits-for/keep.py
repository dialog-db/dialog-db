# keep.py <dist>: at a start, takes over compiled views and leaves out the look for 0.5, as the page's /__trial?mode= says
import sys
p=sys.argv[1]+'/service_worker.js'; t=open(p).read()
a='import init, { activate } from "./worker.js";'; assert t.count(a)==1
t=t.replace(a,'import init, { activate, trial_dump, trial_load, trial_counts, trial_skip } from "./worker.js";\n'+'''self.__t={};
self.__keep=async()=>{const now=()=>performance.timeOrigin+performance.now();const T=self.__t;T.k0=now();const c=await caches.open("trial-keep");const m=await c.match("/mode");T.mode=m?+await m.text():0;
const f=(T.mode&1)?await c.match("/forms"):null;if(T.mode&1){const b=new Uint8Array(await f.arrayBuffer());T.k1=now();T.bytes=b.length;T.loaded=trial_load(b);}else T.k1=now();trial_skip(!!(T.mode&2));T.k2=now();};
self.addEventListener("fetch",e=>{const u=new URL(e.request.url);if(u.pathname!=="/__trial")return;e.stopImmediatePropagation();
e.respondWith((async()=>{const T={...self.__t,counts:[...trial_counts()]};const c=await caches.open("trial-keep");if(u.searchParams.has("dump")){const b=trial_dump();await c.put("/forms",new Response(b));T.dumped=b.length;}
if(u.searchParams.has("mode"))await c.put("/mode",new Response(u.searchParams.get("mode")));return Response.json(T);})());});''',1)
a='.then(() => { self.__t.i=performance.timeOrigin+performance.now(); return activate(BUILD_ID, ASSET_PATHS); })'; assert t.count(a)==1
t=t.replace(a,'.then(async () => { self.__t.i=performance.timeOrigin+performance.now(); await self.__keep(); return activate(BUILD_ID, ASSET_PATHS); })',1)
t=t.replace('self.__t={a:performance','self.__t={...self.__t,a:performance',1)
open(p,'w').write(t)
