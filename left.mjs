// After the move: does the picture stay for a second device, and what was left.
import fs from 'node:fs';
import { device, say, browser, origin, plain } from './mvlib.mjs';
const { Album } = JSON.parse(fs.readFileSync('mv.json', 'utf8'));
const b = await device('D');
say('join', plain(await b.api('POST', '/api/profile/join', JSON.stringify({ url: Album.url }), { 'content-type': 'application/json' })).slice(0, 90));
await b.page.goto(origin + '/space/' + Album.key + '/id:card/1@card'); await b.page.waitForTimeout(12000);
await b.page.screenshot({ path: 'mv-Album-D.png' });
for (const f of b.page.frames()) for (const i of await f.$$('img')) say('img', JSON.stringify(await i.evaluate((e) => ({ w: e.naturalWidth, src: e.src.slice(0, 60) }))));
say('left', plain(await b.ev(Album.key, '(select (?x :migration/kept* ?why))', '?transact=false')).slice(0, 600));
await browser.close();
