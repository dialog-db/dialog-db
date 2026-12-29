// Runs <tree-inspector> and the detail pane of <vc-history> in a browser with rows
// as the page binds them, and prints what each sends: rows.cjs TONKS_LIBRARY
const { chromium } = require('playwright'); const fs = require('fs');
const path = require('path');
const P=path.join(__dirname,'../../library/'), L=path.join(path.resolve(process.argv[2]),'/');
const src=(d,n)=>{ for (const r of [P,L]) if (fs.existsSync(`${r}${d}/${n}.js`)) return fs.readFileSync(`${r}${d}/${n}.js`,'utf8'); throw n; };
const names=fs.readdirSync(L+'tree-inspector').filter(f=>f.endsWith('.js')).map(f=>f.slice(0,-3));
(async()=>{ const b=await chromium.launch(); const p=await b.newPage(); const said=[]; p.on('console',m=>said.push(m.text())); p.on('pageerror',e=>said.push('ERR '+e.message));
await p.setContent('<body></body>');
await p.addScriptTag({content:`
const M={${names.map(n=>`${JSON.stringify(n)}: (${src('tree-inspector',n).replace(/^(\s*\/\/.*\n)*/,'').trim().replace(/;$/,'')})`).join(',\n')}};
class T extends HTMLElement{ static observedAttributes=['selected','branch','base'];
 connectedCallback(){M.connected(this)} disconnectedCallback(){M.disconnected(this)} attributeChangedCallback(n){ M['attribute-changed'](this,n)} }
for(const n of Object.keys(M)) if(!['connected','disconnected','attribute-changed'].includes(n)) T.prototype[n]=function(...a){return M[n](this,...a)};
customElements.define('tree-inspector',T);
window.sent=[]; window.data={};
document.addEventListener('tonk-query',e=>{ const w=e.detail.query.predicate.with; const the=Object.values(w)[0].the; e.preventDefault(); e.detail.result=Promise.resolve(window.data[the]??[]);});
window.the=new Set(); document.addEventListener('tonk-query',e=>the.add(Object.entries(e.detail.query.predicate.with).map(([k,v])=>k+'='+v.the).join(',')),true);
// A handler on a row, as the page binds it: the row's values, the event's time.
window.row=(cls,ds,kinds)=>{const i=document.createElement('i'); i.className=cls; Object.assign(i.dataset,ds); for(const k of kinds) i.addEventListener(k,e=>sent.push([k,{...ds},typeof e.detail?.time, Object.keys(e.detail ?? {}).join()])); return i;};
`});
const out=await p.evaluate(async()=>{ const wait=ms=>new Promise(r=>setTimeout(r,ms));
 const R='node:root',C='node:child',A='asset:v';
 const D=window.data; const f=(id,fields)=>({this:id,fields});
 document.body.innerHTML='<tree-inspector branch="main" selected="'+R+'"><div hidden></div></tree-inspector>'; const el=document.querySelector('tree-inspector'); await wait(300);
 const log=[]; log.push(['before the row', JSON.stringify(sent)]);
 el.firstChild.append(row('tree-root-row',{root:'node:other'},['tree-explore'])); await wait(50); log.push(['another row', JSON.stringify(sent)]);
 el.firstChild.append(row('tree-root-row',{root:R},['tree-explore'])); await wait(100); log.push(['its row came', JSON.stringify(sent)]); sent.length=0;
 el.firstChild.append(row('tree-node-row',{exploration:R,node:C},['tree-open','tree-close'])); el.firstChild.append(row('tree-node-row',{exploration:'node:other',node:C},['tree-open','tree-close']));
 const concepts=el.concepts(); log.push(['concepts',Object.keys(concepts).join()]);
 // draw from rows
 const by=(n,rows)=>{D[Object.values(concepts[n])[0][0]]=rows;};
 const node=(k)=>({kind:k,size:100,count:2,scale:1,novelty:0});
 by('exploration',[f(R,{started:1})]); by('opened',[f(R,{open:R})]); by('node',[f(R,node('index')),f(C,node('segment'))]); by('span',[f('span:1',{parent:R,at:0,child:C,separator:'part:x/0',scale:1,novelty:0,rank:1})]); by('held',[f(R,{local:true}),f(C,{local:true})]);
 await el.refresh(); await wait(200);
 const rows=[...el.__tree.shadow.querySelectorAll('.row')].map(r=>r.dataset.node); log.push(['outline',rows.join()]);
 [...el.__tree.shadow.querySelectorAll('.row')].find(r=>r.dataset.node===C)?.click(); await wait(100); log.push(['click child',JSON.stringify(sent)]); sent.length=0;
 [...el.__tree.shadow.querySelectorAll('.row')].find(r=>r.dataset.node===R)?.querySelector('.dot').click(); await wait(100); log.push(['close root, no row',JSON.stringify(sent), [...el.__tree.pending].join('|')]);
 el.firstChild.append(row('tree-node-row',{exploration:R,node:R},['tree-open','tree-close'])); await wait(100); log.push(['row of root came',JSON.stringify(sent)]); sent.length=0;
 el.send('tree-open',{exploration:R,node:A}); el.__tree.pending.set(A,'open'); await wait(50); log.push(['no row ever',JSON.stringify(sent),[...el.__tree.pending].join('|')]);
 return log; });
out.forEach(l=>console.log(l.join('  ')));
// version control
await p.addScriptTag({content:`window.D=(${src('version-control','detail').trim()});`});
console.log(JSON.stringify(await p.evaluate(()=>{ sent.length=0; const h=document.createElement('vc-history'); document.body.replaceChildren(h); h.__drafts=new Map(); 
 h.append(row('vc-revision-row',{revision:'r:1'},['vc-comment']),row('vc-revision-row',{revision:'r:2'},['vc-comment']),row('vc-comment-row',{comment:'c:1',revision:'r:2'},['vc-uncomment']));
 const c={id:'c:1',revision:'r:2',body:'hi',time:1,author:'p:1'}; const model=new Proxy({profile:'p:1',comments:[c]},{get:(t,k)=>k in t?t[k]:new Map([['r:2',[c]]])});
 let pane; try{ pane=D(h,model,{id:'r:2',edition:1,parents:[],children:[],comments:[c],heads:[],issuer:'a',authority:'b'},{base:'/',name:String,short:String}); }catch(e){return 'ERR '+e.stack}
 h.append(pane); const w=pane.querySelector('.vc-withdraw'); w?.click(); const t=pane.querySelector('textarea'); t.value='words'; t.dispatchEvent(new Event('input')); pane.querySelector('form').requestSubmit(); return [!!w,sent,t.value]; })));
console.log(said); await b.close(); })();
