// prep.mjs NAME PORT: 2,000 issues in the space space.mjs made
import { open } from './lib.mjs'; const [name, port] = process.argv.slice(2); const base = `http://localhost:${port}`;
const t = await open({ base, state: `/home/user/bench/${name}/state` }); const { page } = t; await page.goto(base); await page.waitForTimeout(4000);
const out = await page.evaluate(async () => { const k = (await (await fetch('/api/profile')).json()).space[0].key;
  const say = async (body) => { const t = performance.now(); const r = await fetch(`/api/repository/${encodeURIComponent(k)}/branch/main/evaluate`, { method: 'POST', body }); const s = await r.text(); if (!r.ok) throw new Error(s.slice(0, 300)); return Math.round(performance.now() - t); };
  const issue = (i) => `(assert (i:n${i} :tonk/issue {:title "Issue ${i} about something in the house" :description "What was seen, where and when, number ${i}" :type ${['bug', 'task', 'feature'][i % 3]}:. :priority ${['low', 'high', 'backlog'][i % 3]}:. :status ${['open', 'progress', 'fixed'][i % 3]}:.}))`;
  const a = [await say(`(assert (install:2 :library/install! {:component tonk:library/issue :time ${Date.now()}.5}))`)]; await new Promise((r) => setTimeout(r, 8000));
  for (let b = 0; b < 20; b++) a.push(await say(Array.from({ length: 100 }, (_, i) => issue(b * 100 + i)).join('\n'))); return a; });
console.log(name, 'install', out[0], '100 issues', out.slice(1).join(' '), 'sum', out.slice(1).reduce((a, b) => a + b)); await page.waitForTimeout(2000); await t.context.close();
