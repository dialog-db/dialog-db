// firstvisit.mjs BASE STATE: a new person's first visit, in parts.
process.env.PW_EXPERIMENTAL_SERVICE_WORKER_NETWORK_EVENTS = '1';
const { open, stands } = await import('./lib.mjs'); import { rmSync } from 'node:fs';
const [base, state] = process.argv.slice(2); rmSync(state, { recursive: true, force: true });
const { context, page } = await open({ base, state }); const t0 = Date.now(), at = () => (Date.now() - t0) / 1000; const done = { program: 0, library: 0, other: 0 }, n = { program: 0, library: 0, other: 0 }; let bytes = 0; const late = [];
context.on('requestfinished', async (r) => { const u = r.url(); if (!u.startsWith(base) || u.includes('/api/')) return; const p = u.slice(base.length); const now = at(); const kind = /\.wasm|worker\.js|service_worker|\/ui-|guest\//.test(p) ? 'program' : /\/library\//.test(p) ? 'library' : 'other'; const s = await r.sizes().catch(() => null); if (!drawn) { n[kind]++; done[kind] = now; bytes += s?.responseBodySize ?? 0; if (process.env.V) console.log(now.toFixed(2), p.slice(0, 90), s?.responseBodySize); } });
let drawn, live; const ph = [];
await context.exposeBinding('noteAt', (_, x) => { ph.push([x, at()]); }); await page.addInitScript(() => { if (window !== top) return; const say = (x) => window.noteAt(x); let v; Object.defineProperty(window, 'posthog', { configurable: true, get: () => v, set: (x) => { v = x; say('script'); const i = x.init, c = x.capture; x.init = function (...a) { say('init'); return i.apply(this, a); }; x.capture = function (n, p, o) { say('capture ' + n + ' ' + (p?.stage ?? '') + ' ' + (o?.timestamp ? ((Date.now() - o.timestamp) / 1000).toFixed(1) : '-')); return c.apply(this, arguments); }; } }); });
await page.goto(base, { waitUntil: 'commit' });
while (at() < 200) { const s = (await stands(page)).flatMap((f) => f.texts).join(' '); if (/Connect an agent/.test(s) && /add an account/.test(s)) { drawn = at(); break; } await page.waitForTimeout(100); }
await page.frameLocator('tonk-site > iframe').locator('hub-bar:defined [data-account-trigger][href="/account"]').waitFor({ timeout: 60000 }).then(() => { live = at(); }, () => {});
if (process.env.STAY) await page.waitForTimeout(+process.env.STAY); console.log(JSON.stringify({ ph, base, program: done.program, library: done.library, drawn, live, requests: n, MB: +(bytes / 1e6).toFixed(2) })); await context.close();
