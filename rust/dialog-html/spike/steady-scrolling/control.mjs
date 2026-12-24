import { createRequire } from "node:module";
const { chromium } = createRequire(import.meta.url)("playwright");
const browser = await chromium.launch(); const page = await browser.newPage();
const took = await page.evaluate(async () => {
  const mem = new Uint32Array(1 << 20); let x = 1;
  const work = (n) => { for (let i = 0; i < n; i++) { x = (x * 1664525 + 1013904223) >>> 0; mem[x & 0xfffff] += x; } };
  work(3e7); let t = performance.now(); work(1e7); const n = Math.round(1e7 * 8 / (performance.now() - t));
  const out = []; for (let i = 0; i < 300; i++) { await new Promise((d) => setTimeout(d, 60)); t = performance.now(); work(n); out.push(performance.now() - t); }
  return out;
});
took.sort((a, b) => a - b); console.log("control, one fixed loop: median", took[150].toFixed(1), "p95", took[285].toFixed(1), "max", took[299].toFixed(1), browser.version());
await browser.close();
