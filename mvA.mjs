// tonk 0.5: an account, spaces kept at the local service, and a link to each.
import fs from 'node:fs';
import { device, say, browser, origin, plain } from './mvlib.mjs';
const a = await device('A');
const out = {};
const spaces = [
  ['Garden', ['prose-editor', 'table'], ['garden.yaml', 'notes.yaml']],
  ['Pots', ['prose-editor'], ['notes.yaml']],
  ['Board', ['issue', 'tasks'], ['notes.yaml']],
  ['Album', [], ['upload.yaml']],
];
for (const [name, parts, docs] of spaces) {
  await a.page.goto(origin);
  await a.page.waitForTimeout(5000);
  await a.ev('profile:tonk', `space/create!:\n  name: "${name}"\n  open: "true"\n`);
  await a.page.waitForURL(/\/space\/did/, { timeout: 40000 }).catch((e) => say('no url', String(e).slice(0, 80)));
  await a.page.waitForTimeout(8000);
  const key = decodeURIComponent(a.page.url()).split('/space/')[1]?.split('/')[0];
  if (!key) { say(name, 'was not made'); continue; }
  for (const p of parts) { await a.ev(key, `library/install!:\n  component: tonk:library/${p}\n  time: 1\n`); await a.page.waitForTimeout(5000); }
  for (const d of docs) await a.ev(key, fs.readFileSync('docs/' + d, 'utf8'));
  await a.page.waitForTimeout(3000);
  await a.page.goto(origin + '/space/' + key);
  await a.page.waitForTimeout(7000);
  await a.page.screenshot({ path: `mv-${name}-05.png` });
  say('sync', plain(await a.api('POST', `/api/repository/${key}/branch/main/sync`)).slice(0, 120));
  const inv = await a.api('POST', `/api/repository/${key}/invite`, '{}', { 'content-type': 'application/json' });
  let url;
  try { const j = JSON.parse(inv.slice(4)); url = j.url || j.invite?.url || j.link; } catch {}
  out[name] = { key, url };
  say(name, 'invite', inv.slice(0, 4), !!url, 'draws', plain(JSON.stringify(await a.texts())).slice(0, 500));
}
fs.writeFileSync('mv.json', JSON.stringify(out));
await browser.close();
