import sys
p=sys.argv[1]; t=open(p).read()
pre='''
self.__io=[];self.__ev=[];{const now=()=>performance.timeOrigin+performance.now();
const wrap=(P,ms)=>{for(const m of ms){const f=P.prototype[m];if(!f)continue;P.prototype[m]=function(...a){const o={k:P.name+"."+m,s:this.name||this.objectStoreNames?.[0]||"",q:String(a[0]?.byteLength??a[0]).slice(0,60),a:now()};self.__io.push(o);const r=f.apply(this,a);const e=()=>{o.b=now()};if(r?.then)r.then(e,e);else if(r?.addEventListener){r.addEventListener("success",e);r.addEventListener("error",e);}return r;}}};
wrap(IDBObjectStore,["get","getAll","getKey","getAllKeys","count","openCursor","openKeyCursor","put","add","delete"]);wrap(IDBIndex,["get","getAll","openCursor"]);wrap(IDBFactory,["open"]);wrap(Cache,["match","put"]);wrap(CacheStorage,["match","open"]);
self.addEventListener("fetch",e=>{self.__ev.push({t:now(),m:e.request.method,u:e.request.url,d:e.request.destination})});
const wi=WebAssembly;for(const m of ["compile","instantiate","compileStreaming","instantiateStreaming"]){const f=wi[m];if(f)wi[m]=function(...a){const o={k:"WebAssembly."+m,s:"",q:"",a:now()};self.__io.push(o);const r=f.apply(wi,a);r.then(()=>{o.b=now()},()=>{});return r}}}
'''
i=t.index('\n')+1; assert t.startswith('import'); open(p,'w').write(t[:i]+pre+t[i:])
