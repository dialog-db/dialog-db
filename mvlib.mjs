import { chromium } from 'playwright';
import fs from 'node:fs';
export const origin = 'http://localhost:8080';
const acc = /ACCESS_SERVICE_URL=(\S+)/.exec(fs.readFileSync('access.log', 'utf8'))[1];
export const browser = await chromium.launch();
const t0 = Date.now();
export const say = (...a) => console.log(((Date.now() - t0) / 1000).toFixed(1), ...a);
export const plain = (t) => t.replace(/#[^" ]*/g, '#…').replace(/did:key:\w+/g, 'did…');
export const short = (a) => {
  try {
    const j = JSON.parse(a.slice(4));
    if (j.matches_after) return a.slice(0, 4) + JSON.stringify(j.matches_after.map((m) => m.results.map((r) => r.text))).slice(0, 600);
  } catch {}
  return plain(a).slice(0, 350);
};
// What the frame shows, shadow roots included.
const shown = () => {
  const out = [];
  const walk = (n) => {
    if (n.nodeType === 3) { const t = n.textContent.trim(); if (t) out.push(t); return; }
    if (n.nodeType === 1) {
      if (/^(STYLE|SCRIPT|TEMPLATE)$/.test(n.tagName)) return;
      const s = getComputedStyle(n);
      if (s.display === 'none' || s.visibility === 'hidden') return;
      if (n.tagName === 'INPUT') out.push('[' + n.value + ']');
      if (n.tagName === 'IMG') out.push('<img ' + n.naturalWidth + '>');
    }
    if (n.shadowRoot) walk(n.shadowRoot);
    for (const c of n.childNodes) walk(c);
  };
  walk(document.body);
  return out.join(' ').slice(0, 700);
};
export async function device(name, account = true, own = browser) {
  const ctx = await own.newContext({ viewport: { width: 1100, height: 700 } });
  const page = await ctx.newPage();
  const seen = new Set();
  ctx.on('console', (m) => {
    const t = plain(m.text());
    if (/fail|error|refus|declin|panic|migrat|upgrad|convert|no command/i.test(t) && !/trunk\/ws|status of 404|Load site/.test(t) && !seen.has(t)) { seen.add(t); say('   ·', name, t.slice(0, 320)); }
  });
  await page.goto(origin);
  await page.waitForTimeout(15000);
  const api = (m, p, b, h) => page.evaluate(async ([m, p, b, h]) => { const r = await fetch(p, { method: m, body: b, headers: h || {} }); return r.status + ' ' + (await r.text()); }, [m, p, b, h]).catch(String);
  const ev = async (repo, d, q = '') => { const a = await api('POST', `/api/repository/${repo}/branch/main/evaluate${q}`, d, { 'content-type': 'text/plain' }); say(name, JSON.stringify(d.slice(0, 90)), '->', short(a)); return a; };
  const texts = async () => { const o = []; for (const f of page.frames()) { const t = await f.evaluate(shown).catch((e) => '?' + String(e).slice(0, 60)); if (t) o.push(t); } return o; };
  const find = async (sel, words) => { for (const f of page.frames()) for (const e of await f.$$(sel).catch(() => [])) if ((!words || words.test(await e.textContent())) && await e.isVisible()) return e; };
  if (account) {
    const c = await ctx.newCDPSession(page);
    await c.send('WebAuthn.enable');
    await c.send('WebAuthn.addVirtualAuthenticator', { options: { protocol: 'ctap2', transport: 'internal', hasResidentKey: true, hasUserVerification: true, isUserVerified: true, hasPrf: true, automaticPresenceSimulation: true } });
    const type = (noun, value) => page.evaluate(([noun, value]) => {
      for (const row of document.querySelectorAll('#tonk-register .fabb-field')) {
        const k = row.querySelector('.k')?.textContent.trim(), i = row.querySelector('input');
        if (k !== noun || !i) continue;
        i.focus(); i.value = value; i.dispatchEvent(new Event('input', { bubbles: true })); i.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true }));
        return;
      }
    }, [noun, value]);
    const click = () => page.evaluate(() => { const a = document.querySelector('#tonk-register-action'); if (a && !a.hidden) a.click(); });
    await page.evaluate(() => navigator.serviceWorker.dispatchEvent(new MessageEvent('message', { data: { type: 'link-account', space: 'x' } })));
    await page.waitForTimeout(2000);
    const mail = `${name.toLowerCase()}${Date.now()}@example.test`;
    await type('email address', mail); await page.waitForTimeout(4000); await click(); await page.waitForTimeout(2500);
    await type('display name', 'Person ' + name); await page.waitForTimeout(2500); await click(); await page.waitForTimeout(12000);
    const link = (await (await fetch(acc + '/_test/emails')).json()).find((m) => m[0] === mail)?.[1];
    if (!link) say(name, 'no mail');
    else {
      const tab = await ctx.newPage();
      await tab.goto(link.replace(acc, origin)); await tab.click('#activate-accept');
      await tab.waitForSelector('#activate-done', { state: 'visible', timeout: 20000 }).then(() => say(name, 'activated'), (e) => say(name, 'activation: ' + String(e).slice(0, 200)));
      await tab.close(); await page.waitForTimeout(8000);
    }
  }
  return { ctx, page, api, ev, texts, find };
}
