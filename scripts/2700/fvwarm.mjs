// each file encoded once before anything is timed
import { readdirSync, statSync } from 'node:fs'; import http from 'node:http'; import { join } from 'node:path';
const walk = (d, r = '') => readdirSync(d).flatMap((f) => statSync(join(d, f)).isDirectory() ? walk(join(d, f), r + '/' + f) : [r + '/' + f]);
for (const [p, d] of [[9003, 'main'], [9013, "new"]]) for (const f of walk(`dist-${d}`)) if (/\.wasm$/.test(f)) await new Promise((r) => http.get({ port: p, path: encodeURI(f) }, (a) => { console.error(d, f, a.headers['content-encoding'], a.headers['content-length']); a.resume(); a.on('end', r); }).setTimeout(0));
