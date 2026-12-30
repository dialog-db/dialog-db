// space.mjs BASE DIR: a new person makes one space; the browser's state is DIR/state
import { open, settle } from './lib.mjs';
const [base, dir] = process.argv.slice(2); const t = await open({ base, state: `${dir}/state` }); const { page } = t;
await page.goto(base); await settle(page); const f = page.frameLocator('tonk-site > iframe');
await f.locator('button', { hasText: 'troubleshooting' }).first().click(); await f.getByText('can I use tonk without an agent?').first().click(); await f.locator('button', { hasText: 'make a space' }).first().click();
await f.locator('input[name=name]').locator('visible=true').first().fill('First'); await f.locator('button', { hasText: 'make space' }).locator('visible=true').first().click();
await page.waitForTimeout(12000); console.log(page.url().replace(/did.*/, 'DID'), (await page.evaluate(async () => (await (await fetch('/api/profile')).json()).space?.length ?? 0)), 'space'); await t.context.close();
