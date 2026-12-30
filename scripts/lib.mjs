// Opens tonk in a browser of its own and says what stands on a page. Used alike
// on today's application and on the 0.6 one, so nothing here names a concept.
import { chromium } from 'playwright';
import { createHash } from 'node:crypto';

const guard = { on: false };
export async function open({ base, state, scale = 1, width = 1280, height = 900 }) {
  const context = await chromium.launchPersistentContext(state, {
    channel: 'chromium', headless: true, args: ['--no-sandbox', `--force-device-scale-factor=${scale}`, `--window-size=${width},${height}`], viewport: null,
  });
  // What the page sends to the worker, and in dry mode nothing of it arrives.
  await context.exposeBinding('__isDry', () => guard.on);
  await context.addInitScript(() => {
    if (window.__sent) return;
    window.__sent = [];
    const real = window.fetch.bind(window);
    window.fetch = async (input, init) => {
      const url = String(input?.url ?? input);
      const method = (init?.method ?? input?.method ?? 'GET').toUpperCase();
      if (method !== 'GET' && !/\/(query|view)(\?|$)/.test(url)) {
        let body = init?.body ?? (input?.clone ? await input.clone().text().catch(() => '') : '');
        if (typeof body !== 'string') body = body instanceof Uint8Array ? new TextDecoder().decode(body) : String(body);
        window.__sent.push({ method, url: url.replace(location.origin, ''), body: body.slice(0, 4000) });
        if (await window.__isDry()) return new Response('{}', { status: 200, headers: { 'content-type': 'application/json' } });
      }
      return real(input, init);
    };
  });
  const page = context.pages()[0] ?? await context.newPage();
  const cdp = await context.newCDPSession(page);
  await cdp.send('WebAuthn.enable');
  await cdp.send('WebAuthn.addVirtualAuthenticator', { options: { protocol: 'ctap2', ctap2Version: 'ctap2_1', transport: 'internal', hasResidentKey: true, hasUserVerification: true, isUserVerified: true, hasPrf: true, automaticPresenceSimulation: true } });
  const errors = [];
  page.on('console', (m) => { if (m.type() === 'error') errors.push(m.text().slice(0, 400)); });
  page.on('pageerror', (e) => errors.push(String(e).slice(0, 400)));
  return { context, page, errors, base };
}

// What stands in one frame, shadow roots included: texts seen, and controls.
const look = () => {
  const seen = (el) => {
    const r = el.getBoundingClientRect(); const s = getComputedStyle(el);
    return r.width > 0 && r.height > 0 && s.visibility !== 'hidden' && s.display !== 'none' && +s.opacity > 0;
  };
  const texts = [], controls = []; window.__controls = [];
  const CONTROL = 'a[href],button,input,select,textarea,summary,[contenteditable=""],[contenteditable="true"],[role=button],[role=menuitem],[role=tab],[role=switch]';
  const walk = (node, inside) => {
    if (node.nodeType === 3) {
      const text = node.textContent.replace(/\s+/g, ' ').trim();
      if (text && node.parentElement && seen(node.parentElement)) texts.push(text);
      return;
    }
    if (node.nodeType !== 1 && node.nodeType !== 11) return;
    if (node.nodeType === 1) {
      if (['SCRIPT', 'STYLE', 'TEMPLATE', 'NOSCRIPT'].includes(node.tagName)) return;
      if (['IMG', 'VIDEO', 'AUDIO', 'CANVAS'].includes(node.tagName) && seen(node)) texts.push(`[${node.localName} ${node.naturalWidth ?? node.width ?? 0}x${node.naturalHeight ?? node.height ?? 0} ${node.alt ?? ''}]`.replace(' ]', ']'));
      if (node.matches(CONTROL) && seen(node)) {
        const name = (node.getAttribute('aria-label') || node.innerText || node.placeholder || node.title || node.name || '').replace(/\s+/g, ' ').trim().slice(0, 80);
        controls.push({ tag: node.tagName.toLowerCase(), type: node.getAttribute('type') || '', name, href: node.getAttribute('href') || '', disabled: !!node.disabled, value: 'value' in node && node.tagName !== 'BUTTON' ? String(node.value).slice(0, 60) : '' });
        window.__controls.push(node);
      }
      if (node.shadowRoot) for (const c of node.shadowRoot.childNodes) walk(c, true);
    }
    for (const c of node.childNodes) walk(c, inside);
  };
  walk(document.body, false);
  const undefinedTags = [...new Set([...document.querySelectorAll('*')].map((e) => e.localName).filter((n) => n.includes('-') && !customElements.get(n)))];
  const callouts = [...document.querySelectorAll('wa-callout')].filter(seen).map((e) => e.innerText.replace(/\s+/g, ' ').slice(0, 300));
  return { texts, controls, undefinedTags, callouts };
};

// Frames in the order of the page, without those of nothing.
export async function stands(page) {
  const out = [];
  for (const frame of page.frames()) {
    const told = await Promise.race([frame.evaluate(look).catch(() => null), new Promise((r) => setTimeout(() => r(null), 5000))]);
    if (told && (told.texts.length || told.controls.length)) out.push(told);
  }
  return out;
}

// Wait until what stands is the same for `quiet` ms.
export async function settle(page, { quiet = 4000, limit = 60000, first = 3000 } = {}) {
  const start = Date.now(); await page.waitForTimeout(first);
  let last = '', since = Date.now();
  while (Date.now() - start < limit) {
    const now = createHash('sha1').update(JSON.stringify(await stands(page))).digest('hex');
    if (now !== last) { last = now; since = Date.now(); }
    else if (Date.now() - since >= quiet) return Date.now() - start;
    await page.waitForTimeout(700);
  }
  return -1;
}

export async function sent(page, take = true) {
  const all = [];
  for (const frame of page.frames()) all.push(...await frame.evaluate((t) => { const s = window.__sent ?? []; if (t) window.__sent = []; return s; }, take).catch(() => []));
  return all;
}
export function dry(page, on) { guard.on = on; }
export async function frameWith(page, predicate, arg, tries = 30) {
  for (let i = 0; i < tries; i++) {
    for (const frame of page.frames()) if (await frame.evaluate(predicate, arg).catch(() => false)) return frame;
    await page.waitForTimeout(1000);
  }
  throw new Error('no frame matched');
}
