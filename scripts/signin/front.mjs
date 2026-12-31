// front.mjs PORT ACCESS_URL_FILE NAME=PORT…: one address, several releases. A device says which it is by `Device/X` in its user agent;
// `/__set?device=X&release=NAME` chooses, and `/__up?on=0` puts the service out of reach (its connection is dropped).
import http from 'node:http'; import { readFileSync, appendFileSync } from 'node:fs';
const [port, access, log, ...rest] = process.argv.slice(2); const at = Object.fromEntries(rest.map((r) => r.split('='))); const on = {}; let up = true;
http.createServer((q, s) => {
  const u = new URL(q.url, 'http://x'); if (u.pathname === '/__set') { on[u.searchParams.get('device')] = u.searchParams.get('release'); return s.end(JSON.stringify(on)); } if (u.pathname === '/__up') { up = u.searchParams.get('on') !== '0'; return s.end(String(up)); }
  const who = /Device\/(\w+)/.exec(q.headers['user-agent'] ?? '')?.[1] ?? '?'; const service = /^\/(ucan|@|customer|_test|\.well-known\/(tonk|did\.json))/.test(u.pathname);
  if (service) { if (!up) { appendFileSync(log, `${Date.now()} ${who} DOWN ${q.method} ${u.pathname}\n`); return q.socket.destroy(); } }
  const to = service ? new URL(readFileSync(access, 'utf8').trim()) : { hostname: '127.0.0.1', port: at[on[who]] ?? Object.values(at)[0] };
  const r = http.request({ host: to.hostname, port: to.port, path: q.url, method: q.method, headers: q.headers }, (a) => { if (service) appendFileSync(log, `${Date.now()} ${who} ${a.statusCode} ${q.method} ${u.pathname}\n`); s.writeHead(a.statusCode, a.headers); a.pipe(s); }); r.on('error', () => { s.writeHead(502); s.end(); }); q.pipe(r);
}).listen(+port);
