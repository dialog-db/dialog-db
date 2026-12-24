// Where the slowest steps' time goes: `node p95.mjs [rows] [name]`
import { createRequire } from "node:module";
import { writeFileSync } from "node:fs";
import { serve } from "./serve.mjs";
const { chromium } = createRequire(import.meta.url)("playwright");
const rows = Number(process.argv[2] || 10000), out = process.argv[3];
const server = await serve();
const browser = await chromium.launch({ ignoreDefaultArgs: ["--hide-scrollbars"] });
const page = await browser.newPage({ viewport: { width: 700, height: 900 } });
page.on("pageerror", (e) => console.log("PAGE ERROR", e.message));
await page.goto(`http://127.0.0.1:${server.address().port}/chat.html?rows=${rows}`);
await page.waitForFunction(() => window.list || window.failures, null, { timeout: 100000 });
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
await page.mouse.move(300, 400);
await wait(2000);
await page.evaluate(() => steps.splice(0));
const all = [];
const run = async (name, act) => {
  await browser.startTracing(page, { categories: ["blink.user_timing", "devtools.timeline", "v8", "disabled-by-default-v8.gc", "disabled-by-default-v8.compile", "disabled-by-default-devtools.timeline"] });
  await act(); await wait(400);
  const trace = JSON.parse((await browser.stopTracing()).toString()).traceEvents;
  const steps = await page.evaluate(() => window.steps.splice(0));
  const marks = trace.filter((e) => e.name === "step" && e.cat?.includes("user_timing") && e.ph === "b").sort((a, b) => a.ts - b.ts);
  if (marks.length !== steps.length) console.log(name, "marks", marks.length, "steps", steps.length);
  const pid = marks[0]?.pid;
  const spans = trace.filter((e) => e.ph === "X" && e.pid === pid && e.dur);
  const within = (names, from, to, tid) => {
    // The union of the spans, so nested ones count once.
    const cut = spans.filter((e) => names.test(e.name) && (!tid || e.tid === tid) && e.ts < to && e.ts + e.dur > from).map((e) => [Math.max(from, e.ts), Math.min(to, e.ts + e.dur)]).sort((a, b) => a[0] - b[0]);
    let sum = 0, end = 0;
    for (const [a, b] of cut) { sum += Math.max(0, b - Math.max(a, end)); end = Math.max(end, b); }
    return sum / 1000;
  };
  marks.forEach((m, i) => {
    const s = steps[i]; if (!s) return;
    const to = m.ts + (s.whole - s.wait) * 1000;
    all.push({ name, i, ...s, own: s.ask + s.apply, frame: s.whole - s.wait - s.ask - s.apply,
      gc: within(/^(MinorGC|MajorGC|V8\.GC(Scavenger|FinalizeMC|IncrementalMarking|MarkCompactor).*)$/, m.ts, to, m.tid),
      style: within(/^(UpdateLayoutTree|Layout|PrePaint|Paint|Layerize|Commit)$/, m.ts, to, m.tid),
      compiled: within(/compile|Compile/, m.ts, to) });
  });
};
const wheel = (by, n, every) => async () => { for (let i = 0; i < n; i++) { await page.mouse.wheel(0, by); await wait(every); } };
await run("first wheel up", wheel(-300, 150, 60));
await run("wheel down", wheel(300, 100, 60));
await run("wheel up", wheel(-300, 300, 60));
await run("wheel down 2", wheel(300, 200, 60));
await run("wheel with posts", async () => { for (let i = 0; i < 150; i++) { await page.mouse.wheel(0, -300); if (i % 5 === 0) page.evaluate(() => void ask({ post: true })); await wait(60); } });
await run("far jumps", async () => { for (let i = 0; i < 60; i++) { await page.evaluate((to) => list.show(to), 100 + (i * 7919) % (rows - 300)); await wait(120); } });
if (out) writeFileSync(out, JSON.stringify(all));
const at = (v, p) => { v = [...v].sort((a, b) => a - b); return v[Math.floor((v.length - 1) * p)]; };
for (const name of [...new Set(all.map((s) => s.name))]) for (const kind of ["fired", "post"]) {
  const s = all.filter((x) => x.name === name && x.kind === kind); if (!s.length) continue;
  const slow = [...s].sort((a, b) => b.own - a.own).slice(0, Math.max(1, Math.round(s.length / 10)));
  const mean = (v, k) => (v.reduce((n, x) => n + (x[k] || 0), 0) / v.length).toFixed(1);
  console.log(name, kind, `n=${s.length} own ${at(s.map((x) => x.own), .5).toFixed(1)}/${at(s.map((x) => x.own), .95).toFixed(1)} whole ${at(s.map((x) => x.whole), .5).toFixed(1)}/${at(s.map((x) => x.whole), .95).toFixed(1)}`);
  for (const [w, v] of [["  all ", s], ["  slow", slow]]) console.log(w, ...["wait", "check", "commit", "query", "draw", "ask", "apply", "frame", "style", "gc", "compiled", "ops"].map((k) => `${k} ${mean(v, k)}`));
}
console.log("heap", all[0]?.heap, all.at(-1)?.heap);
await browser.close(); server.close();
