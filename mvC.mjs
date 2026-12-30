// tonk 0.6 in a fresh profile: which frame holds the button that works, and
// what a moved space draws and keeps.
import fs from 'node:fs';
import { device, say, browser, origin, plain, short } from './mvlib.mjs';
const want = process.argv[2].split(',');
const press = process.argv[3] || 'top';
const all = JSON.parse(fs.readFileSync('mv.json', 'utf8'));
const b = await device('B');
const J = { 'content-type': 'application/json' };
const see = async (what, file) => { say(what, plain(JSON.stringify(await b.texts())).slice(0, 700)); await b.page.screenshot({ path: file }); };
const open = async (key, path = '') => { await b.page.goto(origin + '/space/' + key + path); await b.page.waitForTimeout(8000); };
b.page.on('request', (r) => { if (/\/move\//.test(r.url())) say('  request', r.method(), plain(r.url())); });
for (const name of want) {
  const { key, url } = all[name];
  const { key: k0 } = all[name]; const byLink = process.argv[4] === 'link';
  if (byLink) { say('=====', name, 'follows', plain(url).slice(0, 60)); await b.page.goto(url.replace(new URL(url).origin, origin)); await b.page.waitForTimeout(6000); await see('the link', `mv-${name}-link.png`); const go = await b.find('button', /join|open/i); if (go) { say('presses', await go.textContent()); await go.click(); } for (let i = 0; i < 40 && !(await b.find('button', /Convert/)); i++) await b.page.waitForTimeout(500); await b.page.waitForTimeout(3000); say('at', plain(b.page.url())); await see('held', `mv-${name}-held.png`); say('head', short(await b.ev(key, '(assert (id:x :app.memo/none "x"))'))); }
  else { say('=====', name, 'join', plain(await b.api('POST', '/api/profile/join', JSON.stringify({ url }), J)).slice(0, 160)); await open(key); }
  const holds = [];
  for (const f of b.page.frames()) for (const e of await f.$$('button')) if (/Convert/.test(await e.textContent())) holds.push({ main: f === b.page.mainFrame(), visible: await e.isVisible(), box: await e.boundingBox(), e });
  say('buttons', JSON.stringify(holds.map(({ e, ...rest }) => rest)));
  const vis = holds.filter((h) => h.visible && h.box); const which = press === 'seen' ? vis.find((h) => h.box.y < 700) : vis.find((h) => h.box.y >= 700);
  if (which) await which.e.click({ timeout: 4000 }).then(() => say('pressed', press), (e) => say('press failed', String(e).split('\n').slice(0, 6).join(' ')));
  await b.page.waitForTimeout(12000);
  await see('after the press', `mv-${name}-c1.png`);
  if (press === 'top' && await b.find('button', /Convert/)) say('asked by hand', (await b.api('POST', `/api/repository/${key}/branch/main/move/convert`)).slice(0, 100));
  await open(key);
  await see('home', `mv-${name}-c2.png`);
  if (name === 'Album') {
    await open(key, '/id:card/1@card');
    await see('card', 'mv-Album-card.png');
    for (const [n, file] of [[1, 'red.png'], [2, 'blue.png']]) {
      const up = await b.find('tonk-upload');
      if (!up) { say('no upload field'); break; }
      const input = await up.evaluateHandle((e) => (e.shadowRoot || e).querySelector('input[type=file]'));
      if (!input.asElement()) { say('no file input', await up.evaluate((e) => (e.shadowRoot || e).innerHTML.slice(0, 200))); break; }
      await input.asElement().setInputFiles(file);
      await b.page.waitForTimeout(5000);
      await b.ev(key, '(select (?c :card/picture ?p))', '?transact=false');
      await see('uploaded ' + n, `mv-Album-up${n}.png`);
    }
  } else {
    await open(key, '/id:memo-one@memo');
    await see('memo', `mv-${name}-memo.png`);
    const input = await b.find('input');
    if (input) { await input.fill('Typed after the move'); await input.press('Tab'); await b.page.waitForTimeout(3000); }
    else say('no input');
    await b.page.reload(); await b.page.waitForTimeout(8000);
    await see('memo after a reload', `mv-${name}-memo2.png`);
    if (name === 'Board') for (const path of ['/console/tasks', '/issue']) { await open(key, path); await see(path, `mv-Board${path.replace(/\W/g, '_')}.png`); }
  }
}
await browser.close();
