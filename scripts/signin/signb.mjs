// a further device signs in: signb.mjs BASE NAME SECS
import { device, watch } from './dev.mjs'; const [base, name, secs = 40] = process.argv.slice(2); const d = await device(name); const { page } = d; const g = page.frameLocator('tonk-site > iframe');
page.on('console', (m) => { const s = m.text(); if (/fail|error|refus|trial|earlier/i.test(s) && !/integrity|font/.test(s)) console.log('  LOG', s.slice(0, 330)); });
await page.goto(base); await g.locator('hub-bar:defined [data-account-trigger][href="/account"]').waitFor({ timeout: 90000 }); await g.locator('[data-account-trigger]').click();
const f = page.locator('#tonk-register-email'); await f.waitFor({ timeout: 30000 }); await f.fill('e2e-both@hosted-agent.test'); const act = page.locator('#tonk-register-action:not([hidden]):not([disabled])'); await act.waitFor({ timeout: 30000 }); console.log('button:', await act.textContent()); await page.screenshot({ path: `/tmp/tonk-sign/${name}-form.png` });
console.log('click at', Date.now()); await act.click(); await watch(page, `${name}-signed`, +secs); await d.close();
