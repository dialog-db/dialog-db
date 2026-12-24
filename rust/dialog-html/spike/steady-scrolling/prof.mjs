import { createRequire } from "node:module"; import { serve } from "./serve.mjs";
const { chromium } = createRequire(import.meta.url)("playwright");
const server = await serve(); const browser = await chromium.launch(); const page = await browser.newPage({ viewport: { width: 700, height: 900 } });
await page.goto(`http://127.0.0.1:${server.address().port}/chat.html?rows=10000`); await page.waitForFunction(() => window.list, null, { timeout: 100000 });
await page.mouse.move(300, 400); await page.waitForTimeout(2000);
for (let i = 0; i < 80; i++) { await page.mouse.wheel(0, -300); await page.waitForTimeout(60); }
await page.evaluate(() => steps.splice(0));
const cdp = await page.context().newCDPSession(page); await cdp.send("Profiler.enable"); await cdp.send("Profiler.setSamplingInterval", { interval: 200 }); await cdp.send("Profiler.start");
for (let i = 0; i < 200; i++) { await page.mouse.wheel(0, -300); await page.waitForTimeout(60); }
const { profile } = await cdp.send("Profiler.stop"); const n = await page.evaluate(() => steps.length);
const by = new Map(profile.nodes.map((x) => [x.id, x])); const parent = new Map(); for (const x of profile.nodes) for (const c of x.children || []) parent.set(c, x.id);
const crate = {}, fn = {}, incl = {};
profile.samples.forEach((id, i) => { const ms = profile.timeDeltas[i] / 1000 / n; const f = by.get(id).callFrame; const name = f.functionName || "(anon)";
  if (/^\((idle|program|root)\)$/.test(name)) return;
  const wasm = f.url.startsWith("wasm:"); const key = wasm ? (name.match(/^<*&?(?:mut )?(?:dyn )?\[?([a-z_0-9]+)/)?.[1] ?? "wasm?") : "js " + f.url.split("/").pop().split("?")[0];
  crate[key] = (crate[key] || 0) + ms; fn[name.slice(0, 130)] = (fn[name.slice(0, 130)] || 0) + ms;
  const seen = new Set(); for (let at = id; at; at = parent.get(at)) { const g = by.get(at).callFrame.functionName; if (g && !seen.has(g)) { seen.add(g); incl[g] = (incl[g] || 0) + ms; } } });
const top = (o, k) => Object.entries(o).sort((a, b) => b[1] - a[1]).slice(0, k).map(([a, b]) => `${b.toFixed(2)} ${a}`).join("\n");
console.log("steps", n, "\nSELF by crate, ms a step\n" + top(crate, 32) + "\nSELF by function\n" + top(fn, 45) + "\nINCLUSIVE\n" + top(Object.fromEntries(Object.entries(incl).filter(([k]) => /dialog|Chat|settle|apply/.test(k)).map(([k, v]) => [k.slice(0, 170), v])), 70));
await browser.close(); server.close();
