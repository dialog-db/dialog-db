import puppeteer from 'puppeteer-core'; import { rmSync, mkdirSync, existsSync } from 'node:fs'; import { execSync } from 'node:child_process';
const [base, prof, port] = process.argv.slice(2); rmSync(prof, { recursive: true, force: true }); mkdirSync(prof, { recursive: true });
const start = () => puppeteer.launch({ browser: 'firefox', executablePath: '/home/user/br/ff/firefox/firefox', headless: true, userDataDir: prof, protocol: 'webDriverBiDi', extraPrefsFirefox: { 'browser.cache.disk.enable': true, 'browser.cache.disk.smart_size.enabled': true, 'dom.serviceWorkers.testing.enabled': false } });
const du = (p) => { try { return Math.round(+execSync(`du -sk ${prof}/${p} | cut -f1`) / 1e3); } catch { return 0; } };
const run = async (what, ms = 9000) => { const b = await start(); try { const page = await b.newPage(); const t0 = Date.now(); let h; await page.goto(base, { waitUntil: 'domcontentloaded', timeout: 30000 }).catch((e) => console.log(what, 'goto', String(e).slice(0, 80)));
  for (let i = 0; i < 150; i++) { h = await page.evaluate(() => fetch('/api/health').then((r) => r.json())).catch(() => null); if (h?.worker === 'ok' || h?.worker === 'failed') break; await new Promise((r) => setTimeout(r, 100)); }
  const at = Date.now() - t0; await new Promise((r) => setTimeout(r, ms)); console.log(what, h?.worker, at, 'ms', JSON.stringify((h?.log ?? []).map((l) => l.message).filter((l) => /BOOT|did not start|missing|damaged|failed/.test(l)).map((l) => l.replace('[Tonk Service Worker] ', '').slice(0, 140))), 'http cache', du('cache2'), 'MB'); } finally { await b.close(); await new Promise((r) => setTimeout(r, 1500)); } };
const server = (sig) => execSync(`pkill -${sig} -f "webs.mjs ${port}" || true`);
await run('first', 22000); await run('second'); await run('third'); await run('fourth');
rmSync(prof + '/cache2', { recursive: true, force: true }); await run('http cache emptied'); await run('after that');
server('KILL'); await run('server gone, http cache emptied before'); 
