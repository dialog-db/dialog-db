// node play.js <dir>: 0.5.0 (<dir>/old) and the release under review
// (<dir>/new) by turns in one browser profile, on one origin. Each turn is a
// page of its own. Prints what each step answered, as JSON lines.
const { chromium } = require('playwright');
const http = require('http'), fs = require('fs'), path = require('path'), os = require('os');
const dir = process.argv[2];
const kinds = { '.js': 'text/javascript', '.wasm': 'application/wasm', '.html': 'text/html' };
exports.start = async (at) => {
  const server = http.createServer((ask, answer) => {
    const url = ask.url.split('?')[0];
    if (url === '/') { answer.writeHead(200, { 'content-type': 'text/html' }); return answer.end('<!doctype html><title>device</title>'); }
    const file = path.join(at, path.normalize(url));
    if (!fs.existsSync(file)) { answer.writeHead(404); return answer.end(); }
    answer.writeHead(200, { 'content-type': kinds[path.extname(file)] || 'application/octet-stream' });
    fs.createReadStream(file).pipe(answer);
  });
  await new Promise(done => server.listen(0, '127.0.0.1', done));
  const origin = `http://127.0.0.1:${server.address().port}`;
  const profile = fs.mkdtempSync(path.join(os.tmpdir(), 'device-'));
  const context = await chromium.launchPersistentContext(profile, { headless: true });
  // One turn: a page loads one release, plays, and is closed. `killed`: closed
  // so many ms after it began.
  const turn = async (release, out, script, killed) => {
    const page = await context.newPage();
    page.on('pageerror', error => console.error('page:', String(error).slice(0, 400)));
    page.on('console', said => { if (said.type() === 'error') console.error('console:', said.text().slice(0, 600)); });
    await page.goto(origin + '/');
    await page.evaluate(async release => {
      const module = await import(`/${release}/wbg-test.js`);
      await module.default(`/${release}/wbg-test_bg.wasm`);
      window.device = module;
    }, release);
    const play = page.evaluate(([out, script]) => window.device.play_in_page(out, script), [out, script]);
    if (killed === undefined) { const said = await play; await page.close(); return said; }
    const ended = await Promise.race([play.then(said => said, () => null), new Promise(done => setTimeout(done, killed, null))]);
    await page.close();
    play.catch(() => {});
    return ended;
  };
  return { turn, origin, context, stop: async () => { await context.close(); server.close(); fs.rmSync(profile, { recursive: true }); } };
};
