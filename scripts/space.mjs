import { open, settle, stands, sent, frameWith } from './lib.mjs'; import { say } from './say.mjs';
const [base, out] = process.argv.slice(2);
const t = await open({ base, state: `${out}/state` }); const { page } = t;
await page.goto(base); await settle(page);
const click = async (name) => { for (const f of page.frames()) { const b = f.getByRole('button', { name, exact: true }).filter({ visible: true }); if (await b.count().catch(() => 0)) { await b.first().click(); return true; } } console.log('no button', name); };
await click('new space'); await settle(page, { first: 1500, quiet: 2000 });
await page.screenshot({ path: `${out}/new.png` }); say(await stands(page)); await sent(page);
for (const f of page.frames()) { const i = f.getByPlaceholder('space name').or(f.getByLabel('space name', { exact: true })).filter({ visible: true }); if (await i.count().catch(() => 0)) { await i.first().fill('Community garden'); console.log('typed', await click('make space')); break; } }
await settle(page, { first: 6000 }); console.log(page.url());
console.log((await sent(page)).filter((s) => /transact|evaluate/.test(s.url)).map((s) => s.url + ' ' + s.body.slice(0, 700)).join('\n'));
await page.screenshot({ path: `${out}/made.png` }); say(await stands(page));
console.log(t.errors.slice(0, 8).join('\n')); await t.context.close();
