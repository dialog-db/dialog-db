// What 0.5 draws at /issue and the tasks page of the Board space, to compare.
import fs from 'node:fs';
import { device, say, browser, origin, plain } from './mvlib.mjs';
const { Board } = JSON.parse(fs.readFileSync('mv.json', 'utf8'));
const b = await device('C');
const J = { 'content-type': 'application/json' };
say('join', plain(await b.api('POST', '/api/profile/join', JSON.stringify({ url: Board.url }), J)).slice(0, 160));
for (const path of ['', '/issue', '/task', '/console/tasks', '/tonk:tasks/console']) {
  await b.page.goto(origin + '/space/' + Board.key + path); await b.page.waitForTimeout(9000);
  say(path || '/', plain(JSON.stringify(await b.texts())).slice(0, 300));
}
await browser.close();
