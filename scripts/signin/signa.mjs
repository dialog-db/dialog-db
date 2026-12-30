// device A: the account, a space, three issues; today's tonk
import { device, watch, evaluate, R } from './dev.mjs'; import { signUp, createSpace, syncedSpaces } from './person.mjs'; import { inbox } from './inbox.mjs'; import { readFileSync } from 'node:fs';
const [base, access] = process.argv.slice(2); const a = await device('A'); const mail = inbox({ run: 'both', base: access });
await signUp(a.page, { origin: base, address: mail.address, inbox: mail }); console.log('signed up'); await a.keep(); await createSpace(a.page, { origin: base, name: 'Garden' }); console.log(await syncedSpaces(a.page, ['Garden']));
for (const n of ['issue', 'notebook']) { console.log(n, (await evaluate(a.page, `library/install!:\n  component: tonk:library/${n}\n  time: ${Date.now()}.5\n`)).slice(0, 4)); await a.page.waitForTimeout(8000); }
console.log((await evaluate(a.page, readFileSync('./issues.yaml', 'utf8'))).slice(0, 4)); await a.page.goto(base); await watch(a.page, 'a-hub', 15); await a.close();
