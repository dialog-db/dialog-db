// Both releases at one address, so that one device can be updated while another
// stays. A device is a browser with `--user-agent=Device-<name>`:
// GET /__set?device=B&release=6 updates it, GET /__set?device=B&apart=1 keeps
// it from every service.
import http from 'node:http'; import fs from 'node:fs'; import path from 'node:path'; import { fileURLToPath } from 'node:url';
const dir = path.dirname(fileURLToPath(import.meta.url));
const roots = { 5: path.join(dir, process.argv[2]), 6: path.join(dir, process.argv[3]) };
const origin = new URL(/ACCESS_SERVICE_URL=(\S+)/.exec(fs.readFileSync(path.join(dir, 'access.log'), 'utf8'))[1]);
const types = { '.js': 'text/javascript', '.mjs': 'text/javascript', '.wasm': 'application/wasm', '.css': 'text/css', '.html': 'text/html', '.json': 'application/json', '.svg': 'image/svg+xml', '.woff2': 'font/woff2' };
const devices = {};
http.createServer((q, r) => {
  const asked = new URL(q.url, 'http://x');
  if (asked.pathname === '/__set') {
    const { device, ...what } = Object.fromEntries(asked.searchParams);
    devices[device] = { ...devices[device], ...what }; console.log(JSON.stringify(devices)); r.end('ok'); return;
  }
  const is = devices[/Device-(\w+)/.exec(q.headers['user-agent'])?.[1]] || {};
  const p = decodeURIComponent(new URL(q.url, 'http://x').pathname);
  if (process.env.LOG) console.log(q.method, p.slice(0, 60), JSON.stringify(is), q.headers['sec-fetch-dest']);
  if (/^\/(ucan\/|@|customer\/|\.well-known\/(tonk|did\.json))/.test(p)) {
    if (is.apart === '1') { console.log('kept apart', q.method, p.slice(0, 40)); r.writeHead(503); r.end(); return; }
    const u = http.request({ host: origin.hostname, port: origin.port, path: q.url, method: q.method, headers: { ...q.headers, host: origin.host } }, (a) => { r.writeHead(a.statusCode, a.headers); a.pipe(r); });
    u.on('error', (e) => { r.writeHead(502); r.end(String(e)); }); q.pipe(u); return;
  }
  const root = roots[is.release === '6' ? 6 : 5];
  let f = path.join(root, p);
  if (p !== '/' && fs.existsSync(path.join(f, 'index.html'))) f = path.join(f, 'index.html');
  if (!f.startsWith(root) || !fs.existsSync(f) || fs.statSync(f).isDirectory()) {
    if (path.extname(p) && !p.startsWith('/library/')) { r.writeHead(404); r.end(); return; }
    f = path.join(root, 'index.html');
  }
  r.writeHead(200, { 'content-type': types[path.extname(f)] || 'application/octet-stream', 'cache-control': 'no-cache' });
  fs.createReadStream(f).pipe(r);
}).listen(+process.argv[4], '127.0.0.1', () => console.log('up'));
