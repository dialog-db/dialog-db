import {brotliCompressSync as b,constants as c} from 'node:zlib';import {readFileSync as r,readdirSync as l} from 'node:fs';
const n=d=>b(d,{params:{[c.BROTLI_PARAM_QUALITY]:11,[c.BROTLI_PARAM_LGWIN]:24}}).length, dir=process.argv[2]; let w=r('dist-p6/worker_bg.wasm'),raw=0,all=[];
for(const f of l(dir).filter(f=>/facts$/.test(f))){const d=r(dir+'/'+f);const i=w.indexOf(d);if(i<0){console.log(f,d.length,'not whole in the worker');continue}raw+=d.length;all.push(d);w=Buffer.concat([w.subarray(0,i),w.subarray(i+d.length)])}
console.log('facts',raw,'alone',n(Buffer.concat(all)),'worker without',w.length,n(w));
