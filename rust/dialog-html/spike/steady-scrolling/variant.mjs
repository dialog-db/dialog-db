// node variant.mjs rounds name... : each build in turn, warm, its step by parts; name+w is in a worker
import { createRequire } from "node:module"; import { serve } from "./serve.mjs"; import { rmSync, symlinkSync, writeFileSync } from "node:fs";
const { chromium } = createRequire(import.meta.url)("playwright");
const S = process.env.BUILDS, pkg = process.env.PKG;
const rounds = Number(process.argv[2]), names = process.argv.slice(3), all = {};
const server = await serve();
const q = (v, p) => { v = [...v].sort((a, b) => a - b); return v[Math.floor((v.length - 1) * p)]; };
for (let r = 0; r < rounds; r++) for (const name of names) {
  const worker = name.endsWith("+w");
  rmSync(pkg, { recursive: true, force: true }); symlinkSync(`${S}/v-${name.replace("+w", "")}`, pkg);
  const browser = await chromium.launch({ ignoreDefaultArgs: ["--hide-scrollbars"] }); const page = await browser.newPage({ viewport: { width: 700, height: 900 } });
  await page.goto(`http://127.0.0.1:${server.address().port}/chat.html?rows=10000${worker ? "&worker=1" : ""}`);
  await page.waitForFunction(() => window.list || window.failures, null, { timeout: 100000 });
  await page.addScriptTag({ path: new URL("probe.js", import.meta.url).pathname });
  await page.mouse.move(300, 400); await page.waitForTimeout(1500);
  const wheel = async (by, n, ms) => { for (let i = 0; i < n; i++) { await page.mouse.wheel(0, by); await page.waitForTimeout(ms); } };
  await wheel(-300, 70, 50); await page.waitForTimeout(300); await page.evaluate(() => { steps.splice(0); list.stats.spent = 0; list.stats.settles = 0; });
  await wheel(-300, 150, 60); await page.waitForTimeout(300);
  const a = (all[name] ??= { steps: [], settle: [], late: [], frames: 0, blank: 0, gap: 0, seen: 0 });
  const [steps, stats] = await page.evaluate(() => [steps.splice(0), { ...list.stats }]);
  a.steps.push(...steps); a.settle.push(stats.spent / steps.length); a.settles = stats.settles / steps.length;
  // A steady scroll, 60 px a frame: how long frames take, and what is blank.
  await page.evaluate(() => { window.gaps = []; let was; const on = (t) => { if (was) gaps.push(t - was); was = t; window.stopGaps || requestAnimationFrame(on); }; requestAnimationFrame(on);
    let left = 480; const go = () => { list.scrollTop -= 60; if (--left) requestAnimationFrame(go); else window.over = true; }; requestAnimationFrame(go); });
  await page.waitForFunction(() => window.over, null, { timeout: 60000 });
  a.late.push(...await page.evaluate(() => { window.stopGaps = true; return gaps; }));
  await page.evaluate(() => { window.over = false; probe.start(); let left = 240; const go = () => { list.scrollTop -= 60; if (--left) requestAnimationFrame(go); else window.over = true; }; requestAnimationFrame(go); });
  await page.waitForFunction(() => window.over, null, { timeout: 60000 });
  const seen = await page.evaluate(() => { const r = probe.stop(); return { frames: r.frames, blank: r.blank, gap: r.gap }; });
  a.seen += seen.frames; a.blank += seen.blank; a.gap += seen.gap;
  const f = await page.evaluate(() => window.failures); if (f) console.log(name, "FAILURES", f);
  await browser.close();
}
for (const name of names) { const a = all[name]; const m = (k) => q(a.steps.map((s) => s[k] || 0), .5).toFixed(1);
  const own = a.steps.map((s) => s.ask + s.apply), frame = a.steps.map((s) => s.whole - s.wait - s.ask - s.apply);
  console.log(name.padEnd(9), `n=${a.steps.length} own ${q(own, .5).toFixed(1)}/${q(own, .95).toFixed(1)} check ${m("check")} commit ${m("commit")} query ${m("query")} draw ${m("draw")} ask ${m("ask")} apply ${m("apply")} frame ${q(frame, .5).toFixed(1)} | box ${q(a.settle, .5).toFixed(1)} a step in ${a.settles.toFixed(1)} settles | steady: late frames ${(100 * a.late.filter((g) => g > 25).length / a.late.length).toFixed(1)}% worst ${Math.max(...a.late).toFixed(0)} blank ${a.blank} partly ${a.gap} of ${a.seen}`); }
writeFileSync(`${S}/variants-${Date.now()}.json`, JSON.stringify(all)); server.close();
