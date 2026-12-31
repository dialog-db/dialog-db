// fwd.mjs PORT URLFILE DOWNFILE: the service's address, kept over restarts; out of reach while DOWNFILE exists
import net from 'node:net'; import { readFileSync, existsSync } from 'node:fs'; const [p, u, d] = process.argv.slice(2);
net.createServer((c) => { if (existsSync(d)) return c.destroy(); const t = net.connect(new URL(readFileSync(u, 'utf8').trim()).port, '127.0.0.1'); c.pipe(t); t.pipe(c); c.on('error', () => t.destroy()); t.on('error', () => c.destroy()); }).listen(+p, '127.0.0.1');
