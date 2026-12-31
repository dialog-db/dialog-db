# covdist.sh <dist> <tonk checkout> <out>: the same build whose worker marks each function that is called
: "${P:?the folder that holds run and the binaries}"; rm -rf $3; cp -a $1 $3; python3 cov.py $1/worker_bg.wasm $3/worker_bg.wasm
cp $2/rust/tonk-ui/assets/service_worker.js $3/service_worker.js 2>/dev/null || cp $2/rust/tonk-ui/service_worker.js $3/service_worker.js
python3 - $3/worker.js <<'X'
import sys,re
p=sys.argv[1]; s=open(p).read(); n=s.count('wasm = instance.exports;'); assert n==1,n
open(p,'w').write(s.replace('wasm = instance.exports;','wasm = instance.exports; self.__cov = wasm.cov;'))
X
sh $2/rust/tonk-ui/scripts/stamp-service-worker.sh $3 | tail -1; python3 mark.py $3/service_worker.js
sed -i 's/self.__t.o=performance.timeOrigin+performance.now();/self.__t.o=performance.timeOrigin+performance.now(); self.__c0=new Uint8Array(self.__cov.buffer).slice();/' $3/service_worker.js
