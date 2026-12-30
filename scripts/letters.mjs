// letters.mjs BASE STATE PAUSE: a new notebook, its title, Enter, PAUSE ms, a first row; what stands after a reload
import { open, settle, stands } from './lib.mjs';
const [base, state, pause] = process.argv.slice(2); const t = await open({ base, state }); const { page } = t;
await page.goto(base); await settle(page); const key = await page.evaluate(async () => (await (await fetch('/api/profile')).json()).space[0].key);
await page.goto(`${base}/space/${key}/notebook`); await settle(page);
let h; for (let i = 0; i < 20 && !h; i++) { await stands(page); for (const f of page.frames()) { h ??= (await f.evaluateHandle(() => (window.__controls ?? []).find((e) => e.localName === 'div') ?? null).catch(() => null))?.asElement(); } if (!h) await page.waitForTimeout(500); }
await h.click(); await page.keyboard.type('Harvest', { delay: 60 }); await page.waitForTimeout(1500); await page.keyboard.press('Enter'); await page.waitForTimeout(+pause); await page.keyboard.type('First row', { delay: 60 }); await page.waitForTimeout(3500);
const url = page.url().replace(base, '').replace(key, '{S}').slice(0, 24); await page.reload(); await settle(page); await page.waitForTimeout(2500);
console.log(base.slice(-4), pause, url, JSON.stringify((await stands(page)).at(-1).texts.slice(0, 5))); await t.context.close();
