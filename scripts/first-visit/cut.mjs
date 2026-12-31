// prof.mjs BASE DIR: which functions of the worker have run by each moment of a first visit
import { open, settle } from './lib.mjs'; import { writeFileSync, mkdirSync, rmSync } from 'node:fs';
const [base, dir] = process.argv.slice(2); rmSync(dir, { recursive: true, force: true }); mkdirSync(dir, { recursive: true });
const t = await open({ base, state: `${dir}/state` }); const { page } = t; const f = page.frameLocator('tonk-site > iframe');
const mark = async (name) => { const b = await page.evaluate(async () => { const r = await fetch('/__late'); return await r.text(); }); const j = JSON.parse(b); console.log(name, j.state, j.took, 'asked for what is not here', j.n, JSON.stringify(j.asked.slice(0, 6)), page.url().replace(/did[^/]*/, 'DID')); await page.screenshot({ path: `${dir}/${name}.png` }); };
const ev = (body) => page.evaluate(async (body) => { const k = (await (await fetch('/api/profile')).json()).space[0].key; const r = await fetch(`/api/repository/${encodeURIComponent(k)}/branch/main/evaluate`, { method: 'POST', body }); return `${r.status} ${(await r.text()).slice(0, 80)}`; }, body);
await page.goto(base); await f.locator('hub-bar:defined [data-account-trigger][href="/account"]').waitFor({ timeout: 90000 }); await mark('1-drawn');
await settle(page); await mark('2-quiet');
await f.locator('button', { hasText: 'troubleshooting' }).first().click(); await f.getByText('can I use tonk without an agent?').first().click(); await f.locator('button', { hasText: 'make a space' }).first().click();
await f.locator('input[name=name]').locator('visible=true').first().fill('First'); await f.locator('button', { hasText: 'make space' }).locator('visible=true').first().click(); await page.waitForTimeout(12000); await mark('3-space');
console.log(await ev(`(assert (install:1 :library/install! {:component tonk:library/notebook :time ${Date.now()}.5}))`)); await page.waitForTimeout(8000); await mark('4-notebook');
console.log(await ev(`(assert (install:2 :library/install! {:component tonk:library/issue :time ${Date.now()}.5}))`)); await page.waitForTimeout(5000);
console.log(await ev('(assert (i:n1 :tonk/issue {:title "One" :description "D" :type bug:. :priority low:. :status open:.}))'));
const k = await page.evaluate(async () => (await (await fetch('/api/profile')).json()).space[0].key);
await page.goto(`${base}/space/${k}/i:n1@issue`); await settle(page); await mark('5-issue');
await page.goto(`${base}/space/${k}`); await settle(page); await mark('6-reopened');
await t.context.close();
