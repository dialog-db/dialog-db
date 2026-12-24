import { createRequire } from "node:module"; import { serve } from "./serve.mjs";
const { chromium } = createRequire(import.meta.url)("playwright");
const server = await serve(); const browser = await chromium.launch(); const page = await browser.newPage({ viewport: { width: 700, height: 900 } });
await page.goto(`http://127.0.0.1:${server.address().port}/chat.html?rows=10000`); await page.waitForFunction(() => window.list, null, { timeout: 100000 });
await page.mouse.move(300, 400); await page.waitForTimeout(2000);
await browser.startTracing(page, { categories: ["blink.user_timing","devtools.timeline", "v8", "v8.wasm", "disabled-by-default-v8.gc", "disabled-by-default-v8.wasm.detailed", "disabled-by-default-v8.compile"] });
for (let i = 0; i < 100; i++) { await page.mouse.wheel(0, -300); await page.waitForTimeout(60); }
const t = JSON.parse((await browser.stopTracing()).toString()).traceEvents; const n = {};
for (const e of t) if (/GC|gc|wasm|Wasm/.test(e.name + e.cat)) { const k = e.name + " " + e.ph; n[k] ??= [0, 0]; n[k][0]++; n[k][1] += (e.dur || 0) / 1000; }
console.log(Object.entries(n).sort((a, b) => b[1][1] - a[1][1]).slice(0, 25).map(([k, v]) => `${k} n=${v[0]} ${v[1].toFixed(1)}ms`).join("\n"));
await browser.close(); server.close();
