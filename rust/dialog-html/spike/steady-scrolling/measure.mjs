// The checks of #1352 over the made-up list. `node measure.mjs [name…]`
import { createRequire } from "node:module";
import { serve } from "./serve.mjs";
const { chromium } = createRequire(import.meta.url)("playwright");
const server = await serve();
const base = `http://127.0.0.1:${server.address().port}/`;
const browser = await chromium.launch({
  ignoreDefaultArgs: ["--hide-scrollbars"],
  args: ["--disable-features=OverlayScrollbar"],
});
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const round = (n) => Math.round(n * 100) / 100;
export async function open(query = "") {
  const page = await browser.newPage({ viewport: { width: 700, height: 900 } });
  page.on("pageerror", (error) => console.log("PAGE ERROR", error.message));
  await page.goto(base + query);
  await page.addScriptTag({ path: new URL("probe.js", import.meta.url).pathname });
  await page.waitForFunction(() => document.querySelector("steady-scroll")?.children.length);
  await page.mouse.move(300, 400);
  await wait(300);
  return page;
}
const view = (page) => page.evaluate(() => probe.view());
const frame = (page) => page.evaluate(() => new Promise((d) => requestAnimationFrame(() => setTimeout(d))));
const stats = (page) => page.evaluate(() => ({ ...list.stats, average: list.average }));
// How far the reader's text moved between two views, `by` apart by the
// wheel: of the rows in both views, the one that kept its place best. A
// picture in view that loads pushes the rows under it, whatever holds
// still, and must not push those above it.
function shift(a, b, by = 0) {
  const was = new Map(a.seen);
  const moved = b.seen.filter(([n]) => was.has(n)).map(([n, [top]]) => top - was.get(n)[0]);
  return moved.length ? moved.sort((x, y) => Math.abs(x + by) - Math.abs(y + by))[0] : null;
}
// Notches of the wheel; each notch's rows compared before and after.
async function wheel(page, by, notches, pause) {
  const off = [];
  let ends = 0, unseen = 0;
  for (let i = 0; i < notches; i++) {
    const a = await view(page);
    await page.mouse.wheel(0, by);
    await frame(page); await frame(page);
    if (pause) await wait(pause);
    const b = await view(page);
    // A notch the list's end cuts short moves by less, and is no measure.
    if (by < 0 ? a.at < -by || b.at <= 0 : a.at + a.high + by > a.tall || b.at + b.high >= b.tall - 1) { ends += 1; continue; }
    const moved = shift(a, b, by);
    if (moved === null) unseen += 1;
    else off.push(Math.abs(moved + by));
  }
  return { notches, ends, unseen, worst: round(Math.max(0, ...off)), over1px: off.filter((d) => d > 1).length, compared: off.length };
}
const checks = {
  // One long scroll, as a touchpad makes it, with a step in every frame: the row nearest the
  // middle, frame by frame, against the way it was asked to go.
  async glide(query = "") {
    const out = {};
    for (const [name, start, y] of [["up", 5000, 9000], ["down", 5000, -9000], ["nearTheTop", 120, 5000]]) {
      const page = await open(`?start=${start}${query}`);
      const client = await page.context().newCDPSession(page);
      await wait(1500);
      await page.evaluate(() => { probe.start(); });
      await client.send("Input.synthesizeScrollGesture", { x: 300, y: 400, yDistance: y, speed: 3000, gestureSourceType: "mouse" });
      await wait(300);
      const frames = await page.evaluate(() => { const f = probe.frames.length, r = probe.stop(); return { frames: f, moved: r.moved, blank: r.blank }; });
      const { writes } = await stats(page);
      out[name] = { asked: y, moved: round(frames.moved), frames: frames.frames, blank: frames.blank, writes };
      await page.close();
    }
    return out;
  },
  async wheel(query = "") {
    const page = await open("?follow" + query);
    const up = await wheel(page, -300, 200, 0);
    const down = await wheel(page, 300, 200, 0);
    const s = await stats(page);
    await page.close();
    return { up, down, writes: s.writes, written: Math.round(s.written), average: round(s.average), msPerSettle: round(s.spent / s.settles) };
  },
  // To the first row and on through it: what the wheel does at the start.
  async top(query = "") {
    const page = await open("?start=300" + query);
    const up = await wheel(page, -400, 90, 0);
    const v = await view(page);
    await page.close();
    return { up, first: v.seen[0], at: v.at };
  },
  // Nothing is touched, and pictures above the reader load.
  async grow(query = "") {
    const page = await open("?start=5000" + query);
    await page.evaluate(() => list.show(5012));
    await wait(1800);
    await page.evaluate(() => { probe.start(); });
    const a = await view(page);
    // The rows above grow by hand, as a late picture makes them.
    const grown = await page.evaluate(async () => {
      let by = 0;
      for (const n of [5001, 5003, 5006, 5009]) {
        const row = [...list.children].find((r) => r.dataset.n == n);
        if (!row) continue;
        const h = row.getBoundingClientRect().height;
        row.style.height = `${h + 173.4}px`; by += 173.4;
        await new Promise((d) => setTimeout(d, 60));
      }
      return by;
    });
    await wait(200);
    const b = await view(page);
    const frames = await page.evaluate(() => probe.stop());
    await page.close();
    const worst = Math.max(...frames.unsaid.map(Math.abs));
    return { grown, moved: round(shift(a, b)), worstFrame: round(Math.abs(frames.moved)), frames: frames.frames, worstUnsaid: round(worst) };
  },
  // The window moves while pictures load, and nobody scrolls.
  async slide(query = "") {
    const page = await open("?start=5000" + query);
    await page.evaluate(() => list.show(5020));
    await wait(100);
    const a = await view(page);
    await page.evaluate(() => probe.start());
    for (const [from, to] of [[4990, 5060], [4970, 5050], [4950, 5040], [5010, 5080], [4900, 5040]]) {
      await page.evaluate(([f, t]) => draw(f, t), [from, to]);
      await wait(400);
    }
    await wait(1500);
    const b = await view(page);
    const frames = await page.evaluate(() => {
      const f = probe.frames; let worst = 0;
      for (let i = 1; i < f.length; i++) {
        const kept = [...f[0].seen].find(([n, [top]]) => top >= 0 && f[i].seen.has(n));
        if (kept) worst = Math.max(worst, Math.abs(f[i].seen.get(kept[0])[0] - kept[1][0]));
      }
      probe.on = false;
      return { worst, frames: f.length };
    });
    await page.close();
    return { moved: round(shift(a, b)), worstInAnyFrame: round(frames.worst), frames: frames.frames };
  },
  // The thumb is dragged: from the end to the start, slowly in places,
  // held still with the button down, and let go.
  async drag(query = "") {
    const page = await open("?follow" + query);
    const box = await page.evaluate(() => {
      const r = list.getBoundingClientRect();
      return { x: r.left + list.clientLeft + list.clientWidth + 7, top: r.top + 1, high: list.clientHeight, bar: r.width - list.clientWidth };
    });
    // Two arrows and a thumb of 17px: the thumb's middle, for a fraction.
    const way = box.high - 51;
    const y = (at) => box.top + 25.5 + at * way;
    const pos = () => page.evaluate(async () => { const v = await probe.view(); return { p: v.at / (v.tall - v.high), first: Number(v.seen[0]?.[0]) }; });
    await page.mouse.move(box.x, y(1));
    await page.mouse.down();
    const track = [];
    await page.evaluate(() => { list.stats.asked = 0; probe.start(); });
    let far = 0;
    const p1 = (await pos()).p - 1;
    for (let i = 0; i <= 60; i++) {
      const p = 1 - (0.7 * i) / 60;
      await page.mouse.move(box.x, y(p));
      await frame(page);
      const { p: q } = await pos();
      far = Math.max(far, Math.abs(q - p - p1));
    }
    const fast = await page.evaluate(() => { const r = probe.stop(); return { frames: r.frames, blank: r.blank, gap: r.gap }; });
    // Held still, button down, while pictures load.
    await wait(300);
    const held = await pos();
    await page.evaluate(() => probe.start());
    await wait(2000);
    const still = await page.evaluate(() => { const r = probe.stop(); return { moved: Math.round(r.moved * 100) / 100, worst: Math.max(...r.unsaid.map(Math.abs)), tallChanged: r.thumb }; });
    const after = await pos();
    // A pixel at a time.
    let slow = 0;
    const p0 = 0.3, px = [];
    for (let i = 1; i <= 20; i++) {
      await page.mouse.move(box.x, y(p0) - i);
      await frame(page);
      const { p: q } = await pos();
      px.push(round((q - p1 - (p0 - i / way)) * way));
      slow = Math.max(slow, Math.abs(px.at(-1)));
    }
    await page.evaluate(() => probe.start());
    const loose = await pos();
    const u = await view(page);
    await page.mouse.up();
    await wait(400);
    const w = await view(page);
    const let_ = await pos();
    // Again to the very top.
    await page.mouse.move(box.x, y(let_.p));
    await page.mouse.down();
    for (let i = 0; i <= 30; i++) { await page.mouse.move(box.x, y(let_.p * (1 - i / 30)) - (i === 30 ? 60 : 0)); await frame(page); }
    await wait(150);
    const top = await view(page);
    await page.mouse.up();
    await wait(200);
    const topAfter = await view(page);
    await page.close();
    return {
      bar: box.bar, thumbOffPointerPx: round(far * way), fast,
      held: { ...still, rowBefore: held.first, rowAfter: after.first, thumbMovedPx: round((after.p - held.p) * box.high) },
      slowOffPx: slow,
      release: { rowMoved: round(shift(u, w)), thumbMovedPx: round((let_.p - loose.p) * box.high) },
      top: { row: top.seen[0], at: top.at, rowAfter: topAfter.seen[0] },
    };
  },
  // To the first row by one write of the scroll position, by the Home
  // key, and back by End.
  async jump(query = "") {
    const page = await open("?follow" + query);
    const time = async (act, want) => page.evaluate(async ([act, want]) => {
      const t = performance.now();
      if (act === "zero") list.scrollTop = 0;
      if (act === "end") list.scrollTop = list.scrollHeight;
      if (act === "show") list.show(want);
      for (;;) {
        const { seen } = await probe.view();
        if (seen.some(([n]) => Number(n) === want)) return Math.round(performance.now() - t);
        if (performance.now() - t > 5000) return "never: " + JSON.stringify(seen[0]);
      }
    }, [act, want]);
    const zero = await time("zero", 0);
    const first = (await view(page)).seen[0];
    const end = await time("end", 9999);
    const showed = await time("show", 4321);
    await wait(300);
    const at = (await view(page)).seen[0];
    await page.evaluate(() => { list.tabIndex = 0; list.focus(); });
    await page.keyboard.press("Home");
    await wait(1500);
    const home = (await view(page)).seen[0];
    await page.keyboard.press("End");
    await wait(2500);
    const last = await view(page);
    await page.close();
    return { zeroMs: zero, first, endMs: end, showMs: showed, showRow: at, home, end: last.seen.at(-1), endGap: round(last.high - last.seen.at(-1)[1][0] - last.seen.at(-1)[1][1]) };
  },
  // A row arrives at the end.
  async arrive(query = "") {
    const page = await open("?follow" + query);
    await wait(1800);
    await page.evaluate(() => { probe.start(); });
    for (let i = 0; i < 5; i++) { await page.evaluate(() => post()); await wait(80); }
    await wait(300);
    const at = await view(page);
    const last = at.seen.at(-1);
    const gone = await page.evaluate(() => { const r = probe.stop(); return { gap: r.gap, blank: r.blank }; });
    // Away from the end.
    await page.mouse.wheel(0, -500);
    await wait(300);
    const a = await view(page);
    for (let i = 0; i < 5; i++) { await page.evaluate(() => post()); await wait(80); }
    await wait(300);
    const b = await view(page);
    await page.close();
    return { atEnd: { last: last[0], gap: round(at.high - last[1][0] - last[1][1]), ...gone }, away: { moved: round(shift(a, b)), last: b.seen.at(-1)[0] } };
  },
};
const only = process.argv.slice(2);
const query = process.env.QUERY || "";
const names = only.length ? only : Object.keys(checks);
await Promise.all(names.map(async (name) => {
  try { console.log(name + query, JSON.stringify(await checks[name](query))); }
  catch (error) { console.log(name + query, "FAILED", error.stack.split("\n").slice(0, 4).join("\n")); }
}));
await browser.close();
server.close();
