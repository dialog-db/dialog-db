import { createRequire } from "node:module"; import { serve } from "./serve.mjs"; import { rmSync, symlinkSync } from "node:fs";
const { chromium } = createRequire(import.meta.url)("playwright"); const S = process.env.BUILDS, pkg = process.env.PKG; const server = await serve();
for (const [name, block] of [["s", 0], ["s", 30], ["o3-wopt", 0], ["s+w", 0], ["o3-wopt+w", 0]]) {
  rmSync(pkg, { recursive: true, force: true }); symlinkSync(`${S}/v-${name.replace("+w", "")}`, pkg);
  const browser = await chromium.launch(); const page = await browser.newPage({ viewport: { width: 700, height: 900 } });
  await page.goto(`http://127.0.0.1:${server.address().port}/chat.html?rows=10000${name.endsWith("+w") ? "&worker=1" : ""}`); await page.waitForFunction(() => window.list, null, { timeout: 100000 });
  await page.mouse.move(300, 400); await page.waitForTimeout(1500);
  for (let i = 0; i < 70; i++) { await page.mouse.wheel(0, -300); await page.waitForTimeout(50); }
  for (const px of [60, 150]) {
    const r = await page.evaluate(async ([block, px]) => {
      steps.splice(0); const at = list.scrollTop, gaps = [], long = []; const seen = new PerformanceObserver((l) => l.getEntries().forEach((e) => long.push(e.duration))); try { seen.observe({ entryTypes: ["longtask"] }); } catch {}
      let was; for (let i = 0; i < 600; i++) { const t = await new Promise((d) => requestAnimationFrame(d)); const now = performance.now(); if (was) gaps.push([t - was[0], now - was[1]]); was = [t, now];
        const n = steps.length; list.scrollTop -= px; if (block && i % 20 === 0) { const e = performance.now() + block; while (performance.now() < e); } }
      const moves = steps.length; const f = (k) => gaps.map((g) => g[k]).sort((a, b) => a - b); const [v, r] = [f(0), f(1)]; const at_ = (x, p) => +x[Math.floor((x.length - 1) * p)].toFixed(1);
      return { px: Math.round(at - list.scrollTop), moves, vsyncOver25: v.filter((x) => x > 25).length, realOver25: r.filter((x) => x > 25).length, real: [at_(r, .5), at_(r, .95), at_(r, 1)], own: steps.map((s) => +(s.ask + s.apply).toFixed(0)).sort((a, b) => a - b).filter((_, i, a) => i === a.length >> 1 || i === a.length - 1) };
    }, [block, px]);
    console.log(name, block ? `+${block}ms block every 20th frame` : "", `${px}px a frame`, JSON.stringify(r));
  }
  await browser.close();
}
server.close();
