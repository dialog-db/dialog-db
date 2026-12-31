// space.mjs BASE DIR: a new person makes one space and installs the notebook; the browser's state is DIR/state
import { open, settle } from './lib.mjs';
const [base, dir] = process.argv.slice(2); const t = await open({ base, state: `${dir}/state` }); const { page } = t;
await page.goto(base); await settle(page); const f = page.frameLocator('tonk-site > iframe');
await f.locator('button', { hasText: 'troubleshooting' }).first().click(); await f.getByText('can I use tonk without an agent?').first().click(); await f.locator('button', { hasText: 'make a space' }).first().click();
await f.locator('input[name=name]').locator('visible=true').first().fill('First'); await f.locator('button', { hasText: 'make space' }).locator('visible=true').first().click();
await page.waitForTimeout(12000);
// 0.6 reads its own notation, and today's tonk its YAML: whichever is taken.
console.log('installed', await page.evaluate(async () => { const { key } = (await (await fetch('/api/profile')).json()).space[0]; const of = 'tonk:library/notebook', at = Date.now();
  const say = async (body) => { const r = await fetch(`/api/repository/${encodeURIComponent(key)}/branch/main/evaluate`, { method: 'POST', body }); return `${r.status} ${r.ok ? '' : (await r.text()).slice(0, 120)}`; };
  const now = await say(`(assert (install:1 :library/install! {:component ${of} :time ${at}.5}))`); return now.startsWith('200') ? now : say(`library/install!:\n  component: ${of}\n  time: ${at}.5\n`); }));
await page.waitForTimeout(15000);
console.log(page.url().replace(/did.*/, 'DID'), (await page.evaluate(async () => (await (await fetch('/api/profile')).json()).space?.length ?? 0)), 'space'); await t.context.close();
