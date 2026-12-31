import fs from 'fs';
const [,, V, PORT] = process.argv; const origin = `http://localhost:${PORT}`;
const { launch, signUp, createSpace, syncedSpaces } = await import(V.startsWith('main')?'./browser.main.mjs':'./browser.mjs');
const { inbox } = await import('./inbox.mjs');
const base = fs.readFileSync(`s-${V}/access.url`,'utf8').trim();
const b = await launch(); const { page } = b;
page.on('pageerror', e=>console.log('pageerror', String(e).slice(0,200)));
try {
  const me = inbox({ base, run: crypto.randomUUID() });
  await signUp(page, { origin, address: me.address, inbox: me }); console.log(V,'signed up');
  await createSpace(page, { origin, name: 'Perf' });
  const did = (await syncedSpaces(page, ['Perf'])).Perf; console.log(did);
  const n=[...Array(30)].map((_,i)=>i+1);
  const text = V.startsWith('main')
   ? `attribute!: &note-title\n  description: "The title"\n  the: xyz.tonk.note/title\n  as: text\nattribute!: &note-body\n  description: "The body"\n  the: xyz.tonk.note/body\n  as: text\nconcept!: &note\n  description: "A perf note"\n  with:\n    title: note-title\n    body: note-body\n`
   : `(concept :note/title :the xyz.tonk.note/title :as text)\n(concept :note/body :the xyz.tonk.note/body :as text)\n(concept :tonk/note :the xyz.tonk/note :as {:title text :body text} @description "A perf note")\n(rule (deduce (?this :tonk/note {:title ?title :body ?body})) (?this :note/title ?title) (?this :note/body ?body))\n`;
  const rows = V.startsWith('main') ? n.map(i=>`note!: &note-${i}\n  title: "Note ${i}"\n  body: "Body of perf note ${i}."\n`).join('')
   : n.map(i=>`(assert (id:note-${i} :note/title "Note ${i}" :note/body "Body of perf note ${i}."))`).join('\n');
  const post=(path,body,type)=>page.evaluate(async([path,body,type])=>{const r=await fetch(path,{method:'POST',headers:{'content-type':type},body});return [r.status,(await r.text())]},[path,body,type]);
  const key=encodeURIComponent(did);
  for (const t of (V.startsWith('main')?[text+rows,fs.readFileSync('v-main.txt','utf8')]:[text,rows,fs.readFileSync('v-new.txt','utf8')])) { const r=await post(`/api/repository/${key}/branch/main/evaluate`,t,V.startsWith('main')?'application/yaml':'text/plain'); console.log('eval',r[0],JSON.stringify(JSON.parse(r[1]).diagnostics||JSON.parse(r[1]).said||Object.keys(JSON.parse(r[1])))); }
  const u=await post(`/api/repository/${key}/branch/main/sync/push`,'{}','application/json'); console.log('push',u[0],u[1].slice(0,200));
  const i=await post(`/api/repository/${key}/invite`,JSON.stringify({baseUrl:origin+'/join'}),'application/json'); console.log('invite',i[0],i[1].slice(0,100));
  fs.writeFileSync(`s-${V}/invite`,JSON.parse(i[1]).url); fs.writeFileSync(`s-${V}/did`,did);
  
  await page.goto(`${origin}/space/${did}`); await page.waitForTimeout(6000); await page.screenshot({path:`s-${V}/home.png`});
} catch(e) { console.log('ERR',String(e).slice(0,900)); await page.screenshot({path:`s-${V}/err.png`}); }
await b.close();
