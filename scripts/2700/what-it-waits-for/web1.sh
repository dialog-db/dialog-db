# web1.sh <dist> <checkout>: stamp, mark and pack a build whose wasm was changed
: "${P:?the folder that holds run and the binaries}"; cp $2/rust/tonk-ui/assets/service_worker.js $1/service_worker.js; sh $2/rust/tonk-ui/scripts/stamp-service-worker.sh $1 | tail -1; python3 mark.py $1/service_worker.js
node -e "const z=require('zlib'),fs=require('fs'),r=fs.readFileSync('$1/worker_bg.wasm'),o='packed/'+require('crypto').createHash('sha1').update(r).digest('hex')+'.br';if(!fs.existsSync(o))fs.writeFileSync(o,z.brotliCompressSync(r,{params:{[z.constants.BROTLI_PARAM_QUALITY]:9}}))"
