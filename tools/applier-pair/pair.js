// `node pair.js <seed> <runs> [script]`, with Playwright, inside a checkout that has both commits.
// old applier (batch-11) and new one, each in a page of its own, same ops, same person, same script
const { chromium } = require('playwright'); const { execSync } = require('child_process');
const src=(r)=>execSync(`git show ${r}:rust/dialog-html/src/applier.js`).toString();
const seed0=+process.argv[2]||1, runs=+process.argv[3]||300, SCRIPT=process.argv[4]==='script';
let s=seed0; const rnd=()=>{s=(s*1103515245+12345)&0x7fffffff;return s/0x7fffffff}; const pick=a=>a[Math.floor(rnd()*a.length)];
const KINDS={
 div:{class:['a','b',null],title:['x','y',null],hidden:['',null]},
 details:{open:['',null],class:['a','b']},
 form:{class:['a','b'],title:['x',null]},
 input:{value:['m','n','',null],title:['x','y'],disabled:['',null],class:['a','b']},
 check:{type:['checkbox'],checked:['',null],title:['x','y'],value:['v','w']},
 radio:{type:['radio'],name:['g'],checked:['',null],value:['v','w'],title:['x','y']},
 num:{type:['number','text'],value:['1','2','z'],title:['x','y']},
 range:{type:['range'],value:['1','9'],max:['5','10'],title:['x','y']},
 textarea:{value:['m','n',null],title:['x','y'],rows:['2','3']},
 select:{value:['p','q',null],title:['x','y']},
 choice:{title:['x','y'],class:['a','b']},
 li:{value:['1','2'],class:['a','b']}, 'x-field':{value:['m','n',null],class:['a','b']},
 svg:{class:['a','b'],width:['5','6',null]},
};
const tag=k=>({check:'input',radio:'input',num:'input',range:'input',choice:'select'}[k]||k);
const val=k=>Object.entries(KINDS[k]).map(([n,v])=>[n,pick(v)]);
let bid=0;
const node=(k,at,ev)=>({Element:{tag:tag(k),namespace:k==='svg'?'Svg':'Html',attributes:at,events:ev?[{binding:bid++,kind:'change',reads:[{Target:'Value'}],posts:true,prevent_default:false,stop_propagation:false,command:'c'+ev}]:[]}});
const evts={rows:0};
(async()=>{
 const b=await chromium.launch(); const pages=[];
 for(const r of ['d906884cc','000f322b4']){const p=await b.newPage(); await p.setContent('<div id=r></div><button id=away></button>');
  await p.evaluate(async code=>{const m=await import(URL.createObjectURL(new Blob([code],{type:'text/javascript'})));
   window.start=()=>{const root=document.getElementById('r');root.replaceChildren();window.waits=[];
     window.ap=m.mount(root,()=>new Promise(d=>window.waits.push(d)));};
   window.els=()=>[...document.querySelectorAll('#r *')];
   window.snap=()=>els().map(e=>({t:e.tagName,a:Object.fromEntries([...e.attributes].map(a=>[a.name,a.value])),v:e.value===undefined?null:String(e.value),c:e.checked??null,s:e.selected??null,f:document.activeElement===e}));
  },src(r)); pages.push(p);}
 let bad=0,steps=0,differ=0,wrote=0; const kinds={};
 for(let run=0;run<runs;run++){
  bid=0; const all=(f,x)=>Promise.all(pages.map(p=>p.evaluate(f,x)));
  await all(()=>start());
  // the model: rows with key, kind, attrs, options
  let rows=[],key=0,ids=new Map(),next=0,said=new Map(),page=new Map();
  const mk=()=>{const k=pick(Object.keys(KINDS));return{key:'r'+key++,k,at:val(k),ev:rnd()<.6?1+Math.floor(rnd()*3):0,opts:['select','choice'].includes(k)?['p','q','r'].map(v=>[['value',v],['selected',k==='choice'?pick(['',null]):null]]):null}};
  const draw=(r,ops)=>{r.id=next++;ops.push({Create:{id:r.id,node:node(r.k,r.at,r.ev),row:r.key}});
    if(r.opts)r.oid=r.opts.map(o=>{const id=next++;ops.push({Create:{id,node:{Element:{tag:'option',namespace:'Html',attributes:o,events:[]}}}},{Place:{id,parent:r.id,before:null}});return id});
    ops.push({Place:{id:r.id,parent:null,before:null}});};
  const whole=()=>{next=0;bid=0;const ops=[{Begin:{version:5}}];rows.forEach(r=>draw(r,ops));return ops};
  for(let i=0;i<5;i++)rows.push(mk());
  // expected attributes: key/name -> what page should hold
  const exp=new Map(); const say=(r,again)=>{const l=[[r.key,r.at],...(r.opts||[]).map((o,i)=>[r.key+'/'+i,o])];for(const[k,at]of l){const had=q=>said.get(k+' '+q[0]);if(again===true&&at.every(q=>said.has(k+' '+q[0])&&had(q)===q[1]))continue;const fresh=again===true&&at.some(q=>['type','name'].includes(q[0])&&had(q)!==q[1]);for(const[n,v]of at){const q=k+' '+n;const ctl=/^(input|textarea|select|option)$/.test(k.includes('/')?'option':tag(r.k))&&['value','checked','selected'].includes(n);
     if(fresh||!said.has(q)||said.get(q)!==v||ctl)exp.set(q,v);said.set(q,v);}}};
  await all(o=>ap.apply(o),whole()); rows.forEach(say);
  const log=[];
  for(let st=0;st<25;st++){steps++;
   const a=rnd(); let act;
   const at=()=>Math.floor(rnd()*rows.length);
   if(a<.35){const i=at(),r=rows[i];const j=Math.floor(rnd()*r.at.length);r.at=r.at.map((x,q)=>q===j||rnd()<.15?[x[0],pick(KINDS[r.k][x[0]])]:x);
     act={ops:[{Set:{id:r.id,node:node(r.k,r.at,r.ev)}}]};say(r);}
   else if(a<.45){const n=1+Math.floor(rnd()*2);for(let q=0;q<n;q++){const r=rows[at()];r.at=val(r.k);if(r.opts)r.opts=r.opts.map(o=>rnd()<.3?[o[0],['selected',r.k==='choice'?pick(['',null]):null]]:o)}
     const gone=rnd()<.3?rows.splice(at(),1):[];if(rnd()<.3)rows.splice(at(),0,mk()); if(rnd()<.2)rows.reverse();
     act={ops:whole()};rows.forEach(r=>say(r,true));}
   else if(a<.65){const i=at();act={type:i,text:pick(['typed','m','7','q']),focus:rnd()<.5}}
   else if(a<.75){act={fire:at()}}
   else if(a<.88){act={settle:pick([true,true,false])};}
   else if(a<.92){act={blur:1}}
   else if(SCRIPT){const i=at(),r=rows[i];const n=pick(r.at)[0];const v=pick(['scripted',null]);if(['type','name'].includes(n))continue;act={script:i,n,v};exp.set(r.key+' '+n,v)}
   else {const r=rows[at()];act={ops:[{Set:{id:r.id,node:node(r.k,r.at,r.ev)}}]};say(r)}
   log.push(act);
   const errs=await all(async x=>{const top=()=>[...document.getElementById('r').children];try{
     if(x.ops)ap.apply(x.ops);
     else if('type' in x){const e=top()[x.type];if(x.focus)e.focus();if(e.type==='checkbox'||e.type==='radio')e.checked=!e.checked;else if('value'in e&&e.tagName!=='LI')e.value=x.text;}
     else if('fire' in x)top()[x.fire].dispatchEvent(new Event('change',{bubbles:true}));
     else if('settle' in x){const d=waits.shift();if(d)d(x.settle)}
     else if(x.blur)document.activeElement.blur();
     else if('script' in x){const e=top()[x.script];if(x.v===null)e.removeAttribute(x.n);else e.setAttribute(x.n,x.v)}
     await new Promise(r=>requestAnimationFrame(()=>setTimeout(r,0)));}catch(e){return String(e)}return null},act);
   const [o,n]=await all(()=>snap());
   if(errs[0]||errs[1]){console.log('ERR',errs);bad++;break}
   if(!SCRIPT&&JSON.stringify(o)!==JSON.stringify(n)){const i=o.findIndex((x,i)=>JSON.stringify(x)!==JSON.stringify(n[i]));console.log('DIFF run',run,'step',st,JSON.stringify(o[i]),JSON.stringify(n[i]),JSON.stringify(log.slice(-3)));bad++;break}
   if(SCRIPT){ if(JSON.stringify(o)!==JSON.stringify(n))differ++;
     // properties and focus must be as before where no script touched what a control holds; attributes as the model
     let q=0;let wrong=null;for(const r of rows){const e=n[q++];const chk=(k,at,e)=>{for(const[nm]of at){const w=exp.get(k+' '+nm);const g=nm in e.a?e.a[nm]:null;if(w!==g)wrong=[k,r.k,nm,'want',w,'got',g]}};chk(r.key,r.at,e);if(r.opts)r.opts.forEach((p,i)=>chk(r.key+'/'+i,p,n[q++]))}
     const pv=o.findIndex((x,i)=>x.v!==n[i].v||x.c!==n[i].c||x.s!==n[i].s||x.f!==n[i].f);
     if(pv>=0&&!wrong){kinds[o[pv].t+' '+(o[pv].a.type||'')]=(kinds[o[pv].t+' '+(o[pv].a.type||'')]||0)+1; if(process.env.V&&o[pv].t==='INPUT'&&!o[pv].a.type&&wrote++<6)console.log('PROP',run,st,JSON.stringify(o[pv]),JSON.stringify(n[pv]),JSON.stringify(log.slice(-4)))}
     if(wrong){console.log('MODEL run',run,'step',st,wrong,JSON.stringify(log.slice(-2)));bad++;break}}
  }}
 console.log({seed0,runs,steps,bad,differ,kinds}); await b.close();
})();
