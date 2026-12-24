import subprocess,sys,re
W,kind=sys.argv[1:]; S='/tmp/claude-0/s/610851845494/scratchpad/'
R=f'/home/user/{W}/rust/dialog-repository/'; B=R+'src/repository/branch/'
F='/home/user/footprint/rust/dialog-repository/'
open(R+'src/helpers.rs','w').write(open(F+'src/helpers.rs').read())
if kind=='base':
    pass
    t=subprocess.run(['git','-C','/home/user/footprint','show','3954925:rust/dialog-repository/src/repository/branch/unused_rules_tests.rs'],capture_output=True,text=True).stdout
else: t=open(B+'unused_rules_tests.rs').read()
if kind=='base':
    t=t.replace('let hint = request.selector;','let hint = request.0;').replace('.filter(|held| cache.decoded(&held.entity, &held.body))','.filter(|held| false && held.body.len() == cache_len(&cache))')
    t+='\nfn cache_len<T>(_: &T) -> usize { 0 }\n'
t=t.replace('use std::collections::BTreeSet;','#[cfg(not(target_arch = "wasm32"))]\npub(crate) mod zzp;\n#[cfg(not(target_arch = "wasm32"))]\npub(crate) mod zzr;\nmod zzw;\nuse std::collections::BTreeSet;',1)
open(B+'unused_rules_tests.rs','w').write(t)
import os; os.makedirs(B+'unused_rules_tests',exist_ok=True)
open(B+'unused_rules_tests/zzp.rs','w').write(open(S+'zzp.rs').read().replace('\nfn start<','\npub(crate) fn start<').replace('impl Clock { fn stop','impl Clock { pub(crate) fn stop').replace('struct Clock(','pub(crate) struct Clock(').replace('env.inner().reset(); DELAY','env.inner().reset(); FLIGHTS.lock().unwrap().clear(); DELAY')+'''
/// The blocks under way or arrived: when each arrives, and who waits.
static FLIGHTS: std::sync::Mutex<std::collections::BTreeMap<String, (tokio::time::Instant, usize)>> = std::sync::Mutex::new(std::collections::BTreeMap::new());
struct Waits(String);
impl Drop for Waits { fn drop(&mut self) {
    let mut all = FLIGHTS.lock().unwrap();
    if let Some((at, waits)) = all.get_mut(&self.0) {
        *waits -= 1;
        // The fetch is dropped with the last who waits for it.
        if *waits == 0 && tokio::time::Instant::now() < *at { all.remove(&self.0); }
    }
} }
pub(crate) async fn delay_for(digest: Option<&dialog_common::Blake3Hash>) {
    let Some(digest) = digest else { return delay().await };
    if DELAY.load(SeqCst) == 0 { return; }
    if std::env::var_os("ZZOLD").is_some() { return delay().await; }
    let key = digest.to_string();
    let known = { let mut all = FLIGHTS.lock().unwrap(); all.get_mut(&key).map(|(at, waits)| { *waits += 1; *at }) };
    let at = match known { Some(at) => at, None => {
        let ms = DELAY.load(SeqCst); let j = JITTER.load(SeqCst);
        let ms = if j == 0 { ms } else { 1 + hash(&format!("{j} {}", NTH.fetch_add(1, SeqCst))) % ms };
        let at = tokio::time::Instant::now() + Duration::from_millis(ms);
        FLIGHTS.lock().unwrap().insert(key.clone(), (at, 1)); at } };
    let _waits = Waits(key);
    tokio::time::sleep_until(at).await;
}
'''.replace("ZZ_","ZZ_"))
r=open(S+'review.rs').read(); i=r.index('#[dialog_common::test]\nasync fn zz_rounds()'); j=r.index('#[allow(dead_code)]\ntype Shape',i)
open(B+'unused_rules_tests/zzr.rs','w').write('use super::*;\n'+r[i:j].replace('zz_rounds','zz_review').replace('#[dialog_common::test]\nasync fn zz_review','#[tokio::test(start_paused = true)]\nasync fn zz_review').replace('let env = env.in_rounds();\n                        env.reset();','let env = Failing::new(env); let clock = zzp::start(&env);').replace('read(&env, &branch, the).await?;\n                        eprintln','read(env.inner(), &branch, the).await?;\n                        eprintln').replace('eprintln!("SAY review','let cost = clock.stop(&env); let cost: Vec<&str> = cost.split(" ").collect();\n                        eprintln!("SAY review').replace('env.rounds(), env.fetched().len(), env.fetched().iter().map(|b| b.len()).sum::<usize>()','cost[0], cost[1], cost[2]').replace('if facts == 3000 &&','if std::env::var_os("ZZF").is_some() && facts != 40 { continue; }\n                if facts == 3000 &&'))
open(B+'unused_rules_tests/zzw.rs','w').write(open(S+'zzw.rs').read())
p=R+'src/repository/branch.rs'; s=open(p).read()
s=s.replace('\nmod unused_rules_tests;','\npub(crate) mod unused_rules_tests;') if 'unused_rules_tests' in s else s.replace('#[cfg(test)]\nmod ','#[cfg(test)]\npub(crate) mod unused_rules_tests;\n#[cfg(test)]\nmod ',1)
open(p,'w').write(s)
p=R+'src/helpers.rs'; s=open(p).read()
i=s.index('impl<') if False else 0
a="let output = self.inner.execute(input).await;"; print("sites",s.count(a))
s=s.replace(a,'''#[cfg(all(test, not(target_arch = "wasm32")))]
        if name.contains("hydrate::Hydrate") || name.contains("fork::Fork") {
            crate::repository::branch::unused_rules_tests::zzp::delay_for(wanted.as_ref()).await;
        }
        '''+a,1)
open(p,'w').write(s)
p=R+'Cargo.toml'; s=open(p).read(); s=s.replace('"rt-multi-thread"','"rt-multi-thread", "test-util"').replace('[target.\'cfg(all(target_arch = "wasm32", target_os = "unknown"))\'.dev-dependencies]\n','[target.\'cfg(all(target_arch = "wasm32", target_os = "unknown"))\'.dev-dependencies]\njs-sys = { workspace = true }\n'); open(p,'w').write(s)
