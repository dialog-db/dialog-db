// bench.mjs ROUNDS NAME=PORT ...: reads and writes in a space of 2,000 issues, the builds by turns.
// Prepare first with prep.mjs. One fresh browser per build and round.
import { open } from './lib.mjs';
const [rounds, ...given] = process.argv.slice(2); const builds = given.map((g) => g.split('=')); const got = {};
const work = async ([k, from]) => {
  const say = async (body) => { const t = performance.now(); const r = await fetch(`/api/repository/${encodeURIComponent(k)}/branch/main/evaluate`, { method: 'POST', body }); const s = await r.text(); if (!r.ok) throw new Error(s.slice(0, 300)); return { ms: performance.now() - t, rows: (s.match(/"relation"/g) ?? []).length }; };
  const issue = (i) => `(assert (i:n${i} :tonk/issue {:title "Issue ${i} about something in the house" :description "What was seen, where and when, number ${i}" :type bug:. :priority low:. :status open:.}))`;
  const out = {}; const times = async (name, n, f) => { const a = []; for (let i = 0; i < n; i++) a.push((await say(f(i))).ms); out[name] = a; };
  out.first = [(await say('(select (?i :tonk/issue _))')).ms];
  await times('all', 5, () => '(select (?i :tonk/issue _))');
  await times('one', 15, (i) => `(select (i:n${100 + i * 7} :tonk/issue _))`);
  await times('new', 10, (i) => issue(from + i));
  await times('hundred', 4, (b) => Array.from({ length: 100 }, (_, i) => issue(from + 100 + b * 100 + i)).join('\n'));
  await times('change', 10, (i) => `(assert (i:n${(from + i * 13) % 2000} :issue/status fixed:.))`);
  return out; };
for (let r = 0; r < +rounds; r++) for (let j = 0; j < builds.length; j++) { const [name, port] = builds[(j + r) % builds.length];
  const base = `http://localhost:${port}`; const t = await open({ base, state: `/home/user/bench/${name}/state` }); const { page } = t; await page.goto(base); await page.waitForTimeout(3500);
  const k = await page.evaluate(async () => (await (await fetch('/api/profile')).json()).space[0].key);
  const o = await page.evaluate(work, [k, 10000 + (+(process.env.FROM ?? 0) + r) * 1000]); await t.context.close(); for (const [m, a] of Object.entries(o)) ((got[m] ??= {})[name] ??= []).push(...a); }
const med = (a) => { const s = [...a].sort((x, y) => x - y); return s[s.length >> 1]; }; const low = (a) => { const s = [...a].sort((x, y) => x - y); return s[s.length >> 2]; };
const b0 = builds[0][0]; for (const m of Object.keys(got)) console.log(m.padEnd(9), builds.map(([n]) => `${n} ${med(got[m][n]).toFixed(1)} (q1 ${low(got[m][n]).toFixed(1)}, ${(100 * med(got[m][n]) / med(got[m][b0]) - 100).toFixed(0)}%) n=${got[m][n].length}`).join(' | '));
if (process.env.OUT) (await import('node:fs')).writeFileSync(process.env.OUT, JSON.stringify(got));
