import { open } from './lib.mjs'; import { rmSync } from 'node:fs';
const [base,out]=process.argv.slice(2); const st=`${out}/state-try`;
for(let i=0;i<3;i++){ rmSync(st,{recursive:true,force:true}); const t=await open({base,state:st}); const {page}=t; const t0=Date.now(); await page.goto(base); const f=page.frameLocator('tonk-site > iframe');
await f.locator('[data-account-trigger]').filter({hasText:'add an account'}).waitFor({timeout:60000}); const a=Date.now()-t0;
await f.locator('hub-bar:defined [data-account-trigger][href="/account"]').waitFor({timeout:60000}); console.log(base,'text',a,'ready',Date.now()-t0); 
const n=Date.now(); await page.goto(base); await f.locator('[data-account-trigger]').filter({hasText:'add an account'}).waitFor({timeout:60000}); const b=Date.now()-n; await f.locator('hub-bar:defined [data-account-trigger][href="/account"]').waitFor({timeout:60000}); console.log('  second visit text',b,'ready',Date.now()-n); await t.context.close(); }
