// rel2.mjs PORT LINK STATE FIRST SECOND THIRD: each release met by an old tab and by a tab opened after it
import { readFileSync } from 'node:fs';
let s = readFileSync(new URL('./rel.mjs', import.meta.url), 'utf8'); s = s.slice(0, s.indexOf("let v = put('rnow')"));
const body = `const names = process.argv.slice(5); let v = put(names[0]); let p = await start(1); await p[0].waitForTimeout(16000); await show('1 ' + names[0], v, p); let k = 1;
for (const n of names.slice(1)) { v = put(n); p = [p[0]]; const q = await t.context.newPage(); await q.goto(base); p.push(q); for (let i = 0; i < 60; i++) { await q.waitForTimeout(1000); const s = await say(q); if (s.worker === v.build && s.state === 'ok') { console.log('taken over after', i + 1, 's'); break; } } await q.waitForTimeout(3000); await show(++k + ' ' + n, v, p); await t.context.close(); p = await start(2); await show('  opened again', v, p); await p[0].waitForTimeout(14000); await p[1].close(); }
await t.context.close();`;
const { writeFileSync } = await import('node:fs'); writeFileSync(new URL('./rel3.mjs', import.meta.url), s + body);
