// a new person signs up; is the hub drawn, then and after a reload?
import { device, watch, text } from './devn.mjs'; import { signUp } from './person.mjs'; import { inbox } from './inbox.mjs';
const [base, access, run] = process.argv.slice(2); const a = await device('N'); const { page } = a; const mail = inbox({ run, base: access }); const t0 = Date.now(); const at = () => ((Date.now() - t0) / 1000).toFixed(1);
page.on('console', (m) => { if (/hydrat|take|adopt|fail|error/i.test(m.text()) && !/integrity|font|decode|OTS/i.test(m.text())) console.log(at(), 'LOG', m.text().slice(0, 220)); });
await signUp(page, { origin: base, address: mail.address, inbox: mail }).then(() => console.log(at(), 'signUp says done'), (e) => console.log(at(), 'signUp threw', String(e).slice(0, 300)));
await watch(page, 'after', 30); const st = () => page.evaluate(async () => { const j = await (await fetch('/api/profile')).json(); return JSON.stringify({ accountState: j.accountState ?? j.account_state, keys: Object.keys(j), spaces: j.space?.length }); }).catch((e) => String(e).slice(0, 200)); console.log(at(), await st());
await page.goto(base); await watch(page, 'reload', 20); console.log(at(), await st()); console.log('HUB', /new space/.test(await text(page))); await a.close();
