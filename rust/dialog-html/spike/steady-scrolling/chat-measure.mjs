// The checks of #1352 over the real query: `node chat-measure.mjs [rows] [worker]`
import { createRequire } from "node:module";
import { serve } from "./serve.mjs";
const { chromium } = createRequire(import.meta.url)("playwright");
const rows = Number(process.argv[2] || 10000);
const worker = process.argv[3] === "worker";
const server = await serve();
const browser = await chromium.launch({
  ignoreDefaultArgs: ["--hide-scrollbars"],
  args: ["--disable-features=OverlayScrollbar"],
});
const page = await browser.newPage({ viewport: { width: 700, height: 900 } });
page.on("pageerror", (error) => console.log("PAGE ERROR", error.message));
await page.goto(`http://127.0.0.1:${server.address().port}/chat.html?rows=${rows}${worker ? "&worker=1" : ""}`);
await page.addScriptTag({ path: new URL("probe.js", import.meta.url).pathname });
await page.waitForFunction(() => window.list || window.failures, null, { timeout: 100000 });
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const spread = (values) => {
  const sorted = values.filter((v) => v !== undefined).sort((a, b) => a - b);
  const at = (part) => sorted[Math.floor((sorted.length - 1) * part)]?.toFixed(1);
  return `${at(0.5)}/${at(0.95)}`;
};
const take = () => page.evaluate(() => steps.splice(0));
const say = (name, steps) => console.log(name, `n=${steps.length}`, ...["whole", "wait", "ask", "check", "commit", "query", "draw", "apply"].map((k) => `${k} ${spread(steps.map((s) => s[k]))}`), "(median/p95 ms)");
console.log(`rows ${rows}${worker ? " in a worker" : " on the page's thread"}, opened in ${Math.round(await page.evaluate(() => opened))} ms`, await page.evaluate(() => window.failures || ""));
await page.mouse.move(300, 400);
await wait(1800);
await take();
const view = () => page.evaluate(() => probe.view());
// By the wheel, away from the end and back: the reader's text against the
// notch, each compared once the step it asked for was drawn.
const wheel = async (by, notches, every) => {
  const off = []; let blank = 0, ends = 0;
  for (let i = 0; i < notches; i++) {
    const a = await view();
    await page.mouse.wheel(0, by);
    await wait(every);
    const b = await view();
    if (!b.seen.length) { blank += 1; continue; }
    if (by < 0 ? a.at < -by : a.at + a.high + by > a.tall) { ends += 1; continue; }
    const was = new Map(a.drawn);
    const moved = b.seen.filter(([n]) => was.has(n)).map(([n, [top]]) => Math.abs(top - was.get(n) + by));
    if (moved.length) off.push(Math.min(...moved));
  }
  return { compared: off.length, over1px: off.filter((d) => d > 1).length, worst: Math.round(Math.max(0, ...off) * 100) / 100, blank, ends };
};
console.log("wheel up, 300px a notch", JSON.stringify(await wheel(-300, 60, 60)));
say("  steps", await take());
console.log("wheel down", JSON.stringify(await wheel(300, 40, 60)));
say("  steps", await take());
// Fast: a notch a frame, watched frame by frame.
await page.evaluate(() => probe.start());
for (let i = 0; i < 80; i++) { await page.mouse.wheel(0, -300); await wait(16); }
await wait(500);
const fast = await page.evaluate(() => { const f = probe.frames, r = probe.stop(); const t = f.slice(1).map((x, i) => x.t - f[i].t).sort((a, b) => a - b); return { frames: r.frames, blank: r.blank, partlyBlank: r.gap, frameMs: Math.round(t[t.length >> 1]), slowestFrameMs: Math.round(t.at(-1)) }; });
console.log("fast wheel, 300px every 16ms", JSON.stringify(fast));
say("  steps", await take());
const jump = async (name, act) => {
  const ms = await page.evaluate(async ([act, want]) => {
    const t = performance.now();
    if (act === "top") list.scrollTop = 0; else if (act === "end") list.scrollTop = list.scrollHeight; else list.show(want);
    for (;;) { const { seen } = await probe.view(); const first = act === "top" ? "n1000000" : act === "end" ? `n${1000000 + want - 1}` : `n${1000000 + want}`; if (seen.some(([k]) => k === first)) return performance.now() - t; if (performance.now() - t > 4000) return JSON.stringify(seen[0]); }
  }, act);
  console.log(name, typeof ms === "number" ? `${ms.toFixed(0)} ms` : ms);
};
await jump("jump to the first row", ["top", rows]);
await wait(300);
const first = (await view()).seen[0]; console.log("  first row at", JSON.stringify(first));
await jump("jump to the middle", ["show", rows / 2]);
await wait(300);
await jump("jump to the end", ["end", rows]);
await wait(1700);
await take();
// The thumb, from the end to the start.
const box = await page.evaluate(() => { const r = list.getBoundingClientRect(); return { x: r.left + 1 + list.clientWidth + 7, top: r.top + 1, high: list.clientHeight }; });
const y = (at) => box.top + 25.5 + at * (box.high - 51);
await page.mouse.move(box.x, y(1)); await page.mouse.down();
await page.evaluate(() => probe.start());
for (let i = 0; i <= 60; i++) { await page.mouse.move(box.x, y(1 - i / 60) - (i === 60 ? 40 : 0)); await wait(16); }
await wait(400);
const drag = await page.evaluate(() => { const r = probe.stop(); return { frames: r.frames, blank: r.blank, partlyBlank: r.gap }; });
await page.mouse.up(); await page.mouse.move(300, 400); await wait(200);
console.log("drag from the end to the start in 1 s", JSON.stringify({ ...drag, row: (await view()).seen[0] }));
say("  steps", await take());
// A post while the reader is at the end, and while not.
await page.evaluate(() => { list.scrollTop = list.scrollHeight; });
await wait(1800); await take();
for (let i = 0; i < 5; i++) { await page.evaluate(() => ask({ post: true })); }
await wait(300);
const at = await view(); const last = at.seen.at(-1);
console.log("5 posts at the end: last row", last[0], "gap", (at.high - last[1][0] - last[1][1]).toFixed(1));
say("  steps", await take());
await page.mouse.wheel(0, -700); await wait(400); await take();
const a = await view();
for (let i = 0; i < 5; i++) { await page.evaluate(() => ask({ post: true })); }
await wait(300);
const b = await view(); const was = new Map(a.seen);
// The row that held best, as in `measure.mjs`: a picture in view that
// loads pushes the rows under it.
console.log("5 posts while away: moved", Math.min(...b.seen.filter(([n]) => was.has(n)).map(([n, [top]]) => Math.abs(top - was.get(n)[0]))));
console.log("failures", JSON.stringify(await page.evaluate(() => window.failures || [])));
await browser.close(); server.close();
