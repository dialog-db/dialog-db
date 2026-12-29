// node closed.js <first ms> <last ms> <step ms> <races of two tabs>: a page that migrates is closed after so
// many ms; the next one migrates. Then two tabs migrate one store at once.
const { start } = require('./play.js'); const path = require('path');
const made = `vault
new a
rules a labels later alias
write a app.user/name user:ann Ann app.user/name user:bob Bob
write a app.out/label user:ann Edited
view a id:view alias`;
const after = `needs a
migrate a
needs a
write a app.user/name user:dan Dan
show a`;
const [first, last, step, races] = process.argv.slice(2).map(Number);
(async () => {
  const web = await start(path.join(__dirname, 'site'));
  const ends = new Map(), count = (said) => ends.set(said, (ends.get(said) || 0) + 1);
  await web.turn('old', 'whole', made); let before = Date.now(); await web.turn('new', 'whole', 'migrate a'); console.log(`a whole turn takes ${Date.now() - before} ms`);
  const whole = (await web.turn('new', 'whole', after)).split('\n').filter(l => !/^(needs|migrate)/.test(l)).join('\n');
  let landed = 0, waits = 0, under = 0;
  for (let at = first; at <= last; at += step) {
    await web.turn('old', `k${at}`, made);
    const ended = await web.turn('new', `k${at}`, 'migrate a', at);
    const said = await web.turn('new', `k${at}`, after);
    if (ended) under++; said.startsWith('needs a: true') ? waits++ : landed++;
    const end = said.split('\n').filter(l => !/^(needs|migrate)/.test(l)).join('\n');
    if (end !== whole || /ERROR/.test(said) || !/migrate a: .*\nneeds a: false/.test(said)) console.log(`closed after ${at} ms:\n${said}`);
    count(end === whole ? 'as the whole one' : 'another');
  }
  console.log(`closed: ${JSON.stringify([...ends])}; still due after ${waits}, landed after ${landed}, of which the page had finished ${under}`);
  const tabs = new Map();
  for (let i = 0; i < races; i++) {
    await web.turn('old', `t${i}`, made);
    const both = await Promise.all(['Dan', 'Eve'].map(who => web.turn('new', `t${i}`, `migrate a\nneeds a\nwrite a app.user/name user:${who.toLowerCase()} ${who}`)));
    const said = await web.turn('new', `t${i}`, 'needs a\nmigrate a\nneeds a\nshow a');
    const key = both.map(s => s.replace(/ERROR.*Version mismatch.*/g, 'refused, another tab wrote')).map((s, i) => s.trim().split('\n').map(l => l.replace(/.*: /, '')).join('; ').replace(/^/, ['Dan', 'Eve'][i] + ': ')).join(' | ') + '\n  then ' + said.trim().split('\n').map(l => l.replace(/^show a: .*/, l => ['Dan', 'Eve'].map(who => who + ' ' + (l.split('=' + who).length - 1)).join(', ') + ', Ann ' + (l.includes('label user:ann=Edited') ? 'Edited' : 'LOST'))).join('; ');
    tabs.set(key, (tabs.get(key) || 0) + 1);
  }
  for (const [said, n] of tabs) console.log(`== two tabs, ${n} times\n${said}`);
  await web.stop();
})().catch(error => { console.error(error); process.exit(1); });
