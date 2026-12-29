// node same.js: plays the story in the browser and, where OLD and NEW name the
// native binaries, natively, and compares what each step answered.
const { start } = require('./play.js'); const { execFileSync } = require('child_process');
const fs = require('fs'), os = require('os'), path = require('path');
const plain = said => said.replace(/^(head \w+: )(.*)$/gm, '$1$2');
(async () => {
  const web = await start(path.join(__dirname, 'site'));
  const said = [];
  for (const [release, script] of require('./story.js')) { const s = await web.turn(release, 'web', script); said.push(s); console.log(`== ${release}, in the browser\n${s}`); }
  const page = await web.context.newPage(); await page.goto(web.origin);
  console.log('databases:', JSON.stringify((await page.evaluate(() => indexedDB.databases())).map(d => `${d.name} v${d.version}`)));
  await web.stop();
  if (!process.env.OLD) return;
  const out = fs.mkdtempSync(path.join(os.tmpdir(), 'native-')); let differs = 0;
  require('./story.js').forEach(([release, script], at) => {
    const s = execFileSync(process.env[release.toUpperCase()], ['--exact', 'play_natively', '--nocapture', '--test-threads', '1'], { env: { ...process.env, OUT: out, SCRIPT: script, RUST_MIN_STACK: '134217728' } }).toString();
    const lines = s => s.split('\n').filter(l => /^(vault|\w+ [ab]\b.*):/.test(l) && !l.startsWith('head ')).map(l => l.replace(/did:key:\w+/g, 'did'));
    const [w, n] = [lines(said[at]), lines(s)];
    for (let i = 0; i < Math.max(w.length, n.length); i++) if (w[i] !== n[i]) { differs++; console.log(`turn ${at} differs\n  browser: ${w[i]}\n  native:  ${n[i]}`); }
    console.log(`turn ${at}: ${w.length} answers compared`);
  });
  console.log(`${differs} differ`); fs.rmSync(out, { recursive: true });
})().catch(error => { console.error(error); process.exit(1); });
