// prof.mjs BASE DIR: which functions of the worker have run by each moment of a first visit
import { open, settle } from './lib.mjs'; import { writeFileSync, mkdirSync, rmSync } from 'node:fs';
const [base, dir] = process.argv.slice(2); rmSync(dir, { recursive: true, force: true }); mkdirSync(dir, { recursive: true });
const t = await open({ base, state: `${dir}/state` }); const { page } = t; const f = page.frameLocator('tonk-site > iframe');
const mark = async (name) => { const b = await page.evaluate(async () => { const r = await fetch('/__prof'); return Array.from(new Uint8Array(await r.arrayBuffer())); }); writeFileSync(`${dir}/${name}.prof`, Buffer.from(b)); console.log(name, b.length, page.url().replace(/did[^/]*/, 'DID')); await page.screenshot({ path: `${dir}/${name}.png` }); };
const ev = (body) => page.evaluate(async (body) => { const k = (await (await fetch('/api/profile')).json()).space[0].key; const r = await fetch(`/api/repository/${encodeURIComponent(k)}/branch/main/evaluate`, { method: 'POST', body }); return `${r.status} ${(await r.text()).slice(0, 80)}`; }, body);
await page.goto(base); await f.locator('hub-bar:defined [data-account-trigger][href="/account"]').waitFor({ timeout: 90000 }); await mark('1-drawn');
await settle(page); await mark('2-quiet');
await f.locator('button', { hasText: 'troubleshooting' }).first().click(); await f.getByText('can I use tonk without an agent?').first().click(); await f.locator('button', { hasText: 'make a space' }).first().click();
await f.locator('input[name=name]').locator('visible=true').first().fill('First'); await f.locator('button', { hasText: 'make space' }).locator('visible=true').first().click(); await page.waitForTimeout(12000); await mark('3-space');
console.log(await ev(`(assert (install:1 :library/install! {:component tonk:library/notebook :time ${Date.now()}.5}))`)); await page.waitForTimeout(8000); await mark('4-notebook');
console.log(await ev(`(assert (install:2 :library/install! {:component tonk:library/issue :time ${Date.now()}.5}))`)); await page.waitForTimeout(5000);
console.log(await ev('(assert (i:n1 :tonk/issue {:title "One" :description "D" :type bug:. :priority low:. :status open:.}))'));
for (let b = 0; b < 4; b++) console.log(await ev(Array.from({ length: 100 }, (_, i) => `(assert (i:n${b * 100 + i} :tonk/issue {:title "Issue ${i}" :description "D" :type bug:. :priority low:. :status open:.}))`).join('\n')));
console.log(await ev('(assert (i:n7 :issue/status fixed:.))'), await ev('(select (?i :tonk/issue _))'), await ev('(select (i:n9 :tonk/issue _))')); await mark('5a-batch');
const k = await page.evaluate(async () => (await (await fetch('/api/profile')).json()).space[0].key);
await page.goto(`${base}/space/${k}/i:n1@issue`); await settle(page); await mark('5-issue');
await page.goto(`${base}/space/${k}`); await settle(page); await mark('6-reopened');
await t.context.close();
