process.env.PW_EXPERIMENTAL_SERVICE_WORKER_NETWORK_EVENTS = '1';
const { open, stands } = await import('./lib.mjs'); import { rmSync } from 'node:fs'; const [base] = process.argv.slice(2); const st = '/tmp/tonk-st-net'; rmSync(st, { recursive: true, force: true }); const { context, page } = await open({ base, state: st });
page.on('websocket', (w) => console.log('SOCKET', w.url())); context.on('request', (r) => { const p = r.url().replace(base, ''); if (/well-known|ucan|customer|^\/@|^http/.test(p) && !/^blob|^data/.test(p)) console.log(r.method(), p.slice(0, 120)); });
await page.goto(base); await page.waitForTimeout(12000); console.log('done'); await context.close();
