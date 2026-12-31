// The real glue, started twice as startWorkerWasm does: a first instance whose start fails, then the stored copy.
import { open } from './lib.mjs'; import { rmSync } from 'node:fs';
const [base, state] = process.argv.slice(2); rmSync(state, { recursive: true, force: true }); const t = await open({ base, state }); const { page } = t;
await page.goto(base + '/fonts/none.txt'); await page.waitForTimeout(500);
console.log(await page.evaluate(async () => { const m = await import('/worker.js'); const w = [...await (await fetch('/api/x').catch(() => ({ text: () => '' }))).text()].length; const url = window.__wasm ?? '/worker_bg.wasm'; const out = [];
  const real = WebAssembly.instantiateStreaming; let calls = 0; WebAssembly.instantiateStreaming = async (r, i) => { calls++; const got = await real(r, i); if (calls === 1) { const x = {}; for (const k of Object.keys(got.instance.exports)) x[k] = got.instance.exports[k]; x.__wbindgen_start = () => { throw new WebAssembly.RuntimeError('start failed'); }; return { module: got.module, instance: { exports: x } }; } return got; };
  try { await m.default({ module_or_path: await fetch(url) }); out.push('first ok'); } catch (e) { out.push('first: ' + e.message); }
  try { await m.default({ module_or_path: await fetch(url) }); out.push('second: resolved, instances made ' + calls); } catch (e) { out.push('second: ' + e.message); } return out; }));
await t.context.close();
