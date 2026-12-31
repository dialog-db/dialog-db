# mark.py <service_worker.js>: notes when the worker starts, has its program and serves (visit.mjs reads it)
import sys
p=sys.argv[1]; t=open(p).read()
for a,b in ((' workerHealth.state = "initializing";',' workerHealth.state = "initializing"; self.__t={a:performance.timeOrigin+performance.now()};'),
 ('.then(() => activate(BUILD_ID, ASSET_PATHS))','.then(() => { self.__t.i=performance.timeOrigin+performance.now(); return activate(BUILD_ID, ASSET_PATHS); })'),
 (' workerHealth.state = "ok";',' workerHealth.state = "ok"; self.__t.o=performance.timeOrigin+performance.now();')):
    assert t.count(a)==1,a; t=t.replace(a,b,1)
open(p,'w').write(t)
