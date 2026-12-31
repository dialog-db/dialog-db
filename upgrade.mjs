// A browser that used the old version at this address, then finds the new one
// there: `node upgrade.mjs trial|release`, with serveboth.mjs serving.
import { device, say, browser, origin, plain } from './mvlib.mjs';
import fs from 'node:fs';
import { chromium } from 'playwright';
const kind = process.argv[2];
const one = await chromium.launch({ args: ['--user-agent=Device-A'] });
const set = (value) => fetch(`${origin}/__set?device=A&release=${value}`);
await set('5');
const a = await device('A', true, one);
await a.page.goto(origin); await a.page.waitForTimeout(5000);
await a.ev('profile:tonk', 'space/create!:\n  name: "Shed"\n  open: "true"\n');
await a.page.waitForURL(/\/space\/did/, { timeout: 40000 }); await a.page.waitForTimeout(8000);
const key = decodeURIComponent(a.page.url()).split('/space/')[1].split('/')[0];
await a.ev(key, fs.readFileSync('docs/notes.yaml', 'utf8'));
const memo = `${origin}/space/${key}/id:memo-one@memo`;
await a.page.goto(memo); await a.page.waitForTimeout(8000);
const type = async (text) => { const input = await a.find('input'); if (!input) return say('no input'); await input.fill(text); await input.press('Tab'); await a.page.waitForTimeout(3000); };
await type('Typed on the old one');
const see = async (what) => { say(what, plain(JSON.stringify(await a.texts())).slice(0, 700)); await a.page.screenshot({ path: `up-${kind}-${what.replace(/\W+/g, '-')}.png` }); };
await see('old');
await set('6');
for (let i = 1; i <= 4; i++) { await a.page.goto(memo); await a.page.waitForTimeout(i === 1 ? 25000 : 9000); await see('visit ' + i); }
if (kind === 'trial') {
  await set('5');
  for (let i = 1; i <= 3; i++) { await a.page.goto(memo); await a.page.waitForTimeout(12000); await see('old again ' + i); }
} else {
  await type('Typed on the new one'); await a.page.reload(); await a.page.waitForTimeout(9000); await see('typed and reloaded');
  await a.page.goto(origin); await a.page.waitForTimeout(8000); await see('home');
}
await one.close(); await browser.close();
