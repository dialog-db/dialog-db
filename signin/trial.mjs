// An account made with 0.5 signs in at a trial build of 0.6: nothing is taken
// in or sent, the notice says so, the worker starts after a reload, and
// "sign out" there leaves an empty tonk that works.
import { device, watch, text, evaluate, R } from './dev.mjs'; import { signUp, createSpace, syncedSpaces } from './person.mjs'; import { inbox } from './inbox.mjs'; import { readFileSync } from 'node:fs';
const [base, access] = process.argv.slice(2); const say = (...w) => console.log(...w);
const set = (d, r) => fetch(`${base}/__set?device=${d}&release=${r}`);
await set('A', 5); await set('B', 6); await set('C', 6);
const a = await device('A'); const mail = inbox({ run: 'both', base: access });
await signUp(a.page, { origin: base, address: mail.address, inbox: mail }); await a.keep(); await createSpace(a.page, { origin: base, name: 'Garden' }); say('A', await syncedSpaces(a.page, ['Garden']));
await a.page.waitForTimeout(6000);
const root = (await a.page.evaluate(async () => (await (await fetch('/api/account')).text()))).match(/did:key:\w+/)?.[0]; say('account', root);
const log = () => readFileSync(process.env.ACCESS_LOG ?? '../access.log', 'utf8').split('\n'); const puts = (from) => log().slice(from).filter((l) => /ACCESS_UCAN/.test(l) && /PUT /.test(l)).map((l) => l.match(/PUT \S+/)[0].replace(/^PUT \/test-bucket\//, '').replace(/did:key:\w+/, (d) => d === root ? '{ACCOUNT}' : d));
await a.close();
const from = log().length;
const b = await device('B'); const { page } = b; const g = page.frameLocator('tonk-site > iframe');
page.on('console', (m) => { const s = m.text(); if (/fail|error|refus|trial|earlier/i.test(s) && !/integrity|font|decode|OTS/.test(s)) say('  LOG', s.slice(0, 260)); });
await page.goto(base); await g.locator('hub-bar:defined [data-account-trigger][href="/account"]').waitFor({ timeout: 90000 }); await g.locator('[data-account-trigger]').click();
const f = page.locator('#tonk-register-email'); await f.waitFor({ timeout: 30000 }); await f.fill(mail.address); const act = page.locator('#tonk-register-action:not([hidden]):not([disabled])'); await act.waitFor({ timeout: 30000 }); say('button:', await act.textContent()); await act.click();
await watch(page, 'b-signed', 30);
const health = () => page.evaluate(async () => { const j = await (await fetch('/api/health')).json(); return JSON.stringify({ worker: j.worker, error: j.error }); }).catch(String);
const convert = async () => { for (const fr of page.frames()) if (await fr.getByText(/Convert/).locator('visible=true').count().catch(() => 0)) return true; return false; };
say('health', await health(), 'convert button:', await convert());
await page.goto(base); say('-- reload'); await watch(page, 'b-reload', 15); say('health', await health(), 'convert button:', await convert());
const out = page.locator('[data-update-sign-out]'); say('sign-out button', await out.isVisible().catch(() => false));
say('sent by B before signing out', JSON.stringify(puts(from)));
if (await out.isVisible().catch(() => false)) { await out.click(); await watch(page, 'b-out', 20); say('health', await health(), 'button gone:', !(await out.isVisible().catch(() => false))); }
await page.goto(base); say('-- reload'); await watch(page, 'b-out-reload', 12);
say('account', (await page.evaluate(async () => (await (await fetch('/api/account')).text()))).slice(0, 200));
await createSpace(page, { origin: base, name: 'Trial' }).then(() => say('B makes a space'), (e) => say('B makes no space', String(e).slice(0, 300)));
await watch(page, 'b-space', 8); say('sent by B', JSON.stringify(puts(from))); await b.close();
const again = await device('A'); await again.page.goto(base); await watch(again.page, 'a-after', 15); say('A', await syncedSpaces(again.page, ['Garden'])); await again.close();
