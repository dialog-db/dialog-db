import { open } from './lib.mjs'; import { rmSync } from 'node:fs'; import { execSync } from 'node:child_process';
const [base, state] = process.argv.slice(2); rmSync(state, { recursive: true, force: true }); const t = await open({ base, state }); const { page } = t; const cdp = await t.context.newCDPSession(page); await cdp.send('ServiceWorker.enable');
const files = () => execSync(`find "${state}/Default/Code Cache/wasm" -type f -printf "%s\\n" 2>/dev/null | awk '{s+=$1;n++} $1>1e6{b++} END{print s/1e6" MB in "b+0" large files"}'`).toString().trim();
await page.goto(base); await page.waitForTimeout(16000); console.log('first visit', files());
for (let i = 1; i <= 5; i++) { await cdp.send('ServiceWorker.stopAllWorkers'); await page.waitForTimeout(700); await page.reload(); await page.waitForTimeout(8000); const h = await page.evaluate(() => fetch('/api/health').then((r) => r.json())); console.log('restart', i, files(), h.log.map((l) => l.message).filter((l) => /BOOT/.test(l)).map((l) => l.slice(-12)).join()); }
await t.context.close();
