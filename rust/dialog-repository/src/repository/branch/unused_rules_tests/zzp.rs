//! throwaway review probe: my own shapes, in virtual time
use super::*;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::Duration;
use futures_util::FutureExt as _;
use crate::Stack;
use crate::helpers::Fault;

const MS: u64 = 1000;
static DELAY: AtomicU64 = AtomicU64::new(0);
static JITTER: AtomicU64 = AtomicU64::new(0);
static NTH: AtomicU64 = AtomicU64::new(0);
pub(crate) async fn delay() {
    let ms = DELAY.load(SeqCst);
    if ms == 0 { return; }
    let j = JITTER.load(SeqCst);
    let ms = if j == 0 { ms } else { 1 + hash(&format!("{j} {}", NTH.fetch_add(1, SeqCst))) % ms };
    tokio::time::sleep(Duration::from_millis(ms)).await;
}
fn hash(s: &str) -> u64 { use std::hash::{Hash, Hasher}; let mut h = std::collections::hash_map::DefaultHasher::new(); s.hash(&mut h); h.finish() }
fn env_list(name: &str, or: &[usize]) -> Vec<usize> {
    std::env::var(name).ok().map(|v| v.split(',').map(|n| n.parse().unwrap()).collect()).unwrap_or(or.to_vec())
}

#[derive(Debug, Clone, Copy)]
struct U { unused: usize, layers: usize, bodies: usize, rich: bool }

fn rule(u: U, to: &str, from: &[&str]) -> Result<DeductiveRule> {
    let when: Vec<_> = from.iter().map(|f| reading(f)).collect();
    if u.bodies == 3 {
        let d: DeductiveRuleDescriptor = serde_json::from_value(json!({ "deduce": concept(to), "when": when,
            "unless": [{ "assert": concept("never/note"), "where": { "this": variable("this"), "name": format!("{to:.<5000}") } }] }))?;
        return Ok(d.compile()?);
    }
    deduce(to, serde_json::Value::Array(when))
}
fn unless(to: &str, from: &str, not: &str) -> Result<DeductiveRule> {
    let d: DeductiveRuleDescriptor = serde_json::from_value(json!({ "deduce": concept(to), "when": [reading(from)],
        "unless": [{ "assert": concept(not), "where": { "this": variable("this"), "name": variable("name") } }] }))?;
    Ok(d.compile()?)
}
const NAMES: [&str; 3] = ["memory:one", "memory:two", "memory:three"];

async fn universe(u: U) -> Result<Origin> {
    let origin = Origin::create().await?;
    let (operator, branch) = (&origin.operator, &origin.branch);
    if u.layers > 0 {
        let mut t = branch.transaction();
        for n in &NAMES[..u.layers] { t = t.assert(LayerDeclaration::new(n.parse()?, LayerType::Branch)); }
        t.commit().publish().perform(operator).await?;
    }
    let mut facts = Vec::new();
    for i in 0..40 { for the in ["plain/name", "stuff/name", "signal/name"] { facts.push(text(the, &format!("id:{i}"), &format!("{i}"))?); } }
    if u.rich { for i in 0..1500 {
        facts.push(text("big/status", &format!("big:{i}"), if i % 5 == 0 { "closed" } else { "open" })?);
        facts.push(text("big/title", &format!("big:{i}"), &format!("title {i} {:.<60}", ""))?);
    } }
    let mut written: Changes = facts.into_iter().collect();
    let mut rules = Vec::new();
    for k in 1..=3 { rules.push(rule(u, &link(k), &[&link(k - 1)])?); }
    if u.rich {
        for k in 0..12 { rules.push(rule(u, "many/name", &[["plain/name", "stuff/name", "link-1/name", "none-1/name"][k % 4]]).and_then(|r| if k < 4 { Ok(r) } else { rule(u, "many/name", &[&format!("many-{k}/name")]) })?); }
        rules.push(rule(u, "both/name", &["link-2/name", "plain/name"])?);
        rules.push(rule(u, "plain/name", &["extra/name"])?);
        rules.push(unless("without/name", "link-1/name", "nobody/name")?);
        for k in 0..6 { rules.push(rule(u, &format!("cyc-{k}/name"), &[&format!("cyc-{}/name", (k + 5) % 6)])?); }
        rules.push(rule(u, "cyc-0/name", &["stuff/name"])?);
        rules.push(rule(u, "deep-0/name", &["stuff/name"])?);
        for k in 1..20 { rules.push(rule(u, &format!("deep-{k}/name"), &[&format!("deep-{}/name", k - 1)])?); }
    }
    for (k, r) in rules.into_iter().enumerate() {
        if u.layers == 0 { r.assert(&mut written) } else { r.at(NAMES[k % u.layers].parse()?).assert(&mut written) }
    }
    for line in 0..=u.layers { for k in 0..u.unused {
        let (id, to) = (line * 1000 + k, format!("unrelated-{line}-{k}/name"));
        let r = match u.bodies {
            0 => copy(&format!("source-{line}-{k}/name"), &to)?,
            1 => deduce(&to, premises(id, Bodies::Inline))?,
            _ => deduce(&to, premises(id, Bodies::Spilled))?,
        };
        if line == 0 { r.assert(&mut written) } else { r.at(NAMES[line - 1].parse()?).assert(&mut written) }
    } }
    let stack = branch.stack().perform(operator).await?;
    stack.transaction().integrate(written).commit().publish().perform(operator).await?;
    branch.push().perform(operator).await?.context("ships")?;
    Ok(origin)
}

/// fields as (name, relation), bound as (name, value)
fn ask(fields: &[(&str, &str)], bound: &[(&str, Value)]) -> Result<ConceptQuery> {
    let mut with = serde_json::Map::new();
    let mut terms = Parameters::new();
    for (n, the) in fields { with.insert((*n).into(), json!({ "the": the, "as": "text:" })); }
    for n in std::iter::once("this").chain(fields.iter().map(|f| f.0)) {
        match bound.iter().find(|b| b.0 == n) {
            Some((_, v)) => terms.insert(n.into(), Term::Constant(v.clone())),
            None => terms.insert(n.into(), Term::var(n)),
        };
    }
    Ok(ConceptQuery { predicate: serde_json::from_value(json!({ "with": with }))?, terms })
}

enum At<'a> { B(&'a Branch), S(Stack) }
type Env<S> = Failing<Replica<S>>;
async fn opened<'a, S: PeerSpace>(u: U, env: &Env<S>, branch: &'a Branch) -> Result<At<'a>> {
    Ok(if u.layers == 0 { At::B(branch) } else { At::S(branch.stack().perform(env).await?) })
}
async fn answer<S: PeerSpace>(env: &Env<S>, at: &At<'_>, q: ConceptQuery, fields: usize) -> std::result::Result<String, String> {
    let got = match at {
        At::B(b) => b.query().select(q).perform(env).try_report().await,
        At::S(s) => s.query().select(q).perform(env).try_report().await,
    };
    let (rows, report) = got.map_err(|e| e.to_string())?;
    let mut spelled: Vec<String> = rows.iter().map(|r| ["this", "name", "a", "b"].iter().filter_map(|n| r.view(n)).map(|v| format!("{:?}", v.map(|v| format!("{v:?}")))).collect::<Vec<_>>().join("|")).collect();
    let _ = fields; spelled.sort();
    let report: Vec<String> = report.entries().iter().map(|e| format!("{e:?}")).collect();
    Ok(format!("{} rows #{:x} report {} #{:x}", rows.len(), hash(&spelled.join("\n")), report.len(), hash(&report.join("\n"))))
}
fn s(v: &str) -> Value { Value::String(v.into()) }
fn e(v: &str) -> Value { Value::Entity(v.parse().unwrap()) }
fn reads(rich: bool) -> Vec<(&'static str, ConceptQuery)> {
    let n = |the: &str| ask(&[("name", the)], &[]).unwrap();
    let b = |the: &str, f: &str, v: Value| ask(&[("name", the)], &[(f, v)]).unwrap();
    let mut all = vec![("stored", n("plain/name")), ("stored@this", b("plain/name", "this", e("id:7"))), ("stored@name", b("plain/name", "name", s("7"))),
        ("link1", n("link-1/name")), ("link3", n("link-3/name")), ("link3@this", b("link-3/name", "this", e("id:7"))), ("link3@name", b("link-3/name", "name", s("7"))),
        ("empty", n("nobody/name")), ("pair", ask(&[("a", "plain/name"), ("b", "link-1/name")], &[]).unwrap()),
        ("pair@this", ask(&[("a", "plain/name"), ("b", "link-2/name")], &[("this", e("id:7"))]).unwrap()),
        ("pairstored", ask(&[("a", "plain/name"), ("b", "signal/name")], &[]).unwrap())];
    if rich { all.extend([("many", n("many/name")), ("both", n("both/name")), ("without", n("without/name")), ("cyc", n("cyc-3/name")), ("deep", n("deep-19/name")),
        ("big", n("big/title")), ("big@this", b("big/title", "this", e("big:77"))), ("big@name", b("big/status", "name", s("closed"))),
        ("bigpair@this", ask(&[("a", "big/status"), ("b", "big/title")], &[("this", e("big:77"))]).unwrap()),
        ("bigpair@both", ask(&[("a", "big/status"), ("b", "big/title")], &[("a", s("open")), ("b", s(&format!("title 77 {:.<60}", "")))]).unwrap())]); }
    all
}

async fn cold<'a>(origin: &Origin, ahead: bool) -> Result<(Env<VolatileSpace>, crate::Repository<dialog_credentials::Credential>, Branch)> {
    let (env, repo, branch) = origin.replica(Seed::new(77).session_with_peer().await, ahead).await?;
    Ok((Failing::new(env), repo, branch))
}
pub(crate) struct Clock(tokio::time::Instant);
pub(crate) fn start<S: PeerSpace>(env: &Env<S>) -> Clock { env.inner().reset(); FLIGHTS.lock().unwrap().clear(); DELAY.store(MS, SeqCst); Clock(tokio::time::Instant::now()) }
impl Clock { pub(crate) fn stop<S: PeerSpace>(self, env: &Env<S>) -> String {
    DELAY.store(0, SeqCst);
    let ms = self.0.elapsed().as_millis() as u64;
    let got = env.inner().fetched();
    let set: BTreeSet<&Vec<u8>> = got.iter().map(|b| &**b).collect();
    format!("{} {} {}", (ms + MS / 2) / MS, set.len(), set.iter().map(|b| b.len()).sum::<usize>())
} }

const SEQ: [&str; 7] = ["poll-commit-poll", "commit-read", "read-read", "three-at-once", "same-twice", "commit", "install"];
async fn sequence<S: PeerSpace>(name: &str, u: U, env: &Env<S>, branch: &Branch, at: &At<'_>) -> Result<String> {
    let n = |the: &str| ask(&[("name", the)], &[]).unwrap();
    let go = |the: &'static str| async move { answer(env, at, n(the), 1).await.unwrap_or_else(|e| format!("ERR {e}")) };
    let put = async |c: Changes| -> Result<()> { match at {
        At::B(b) => { b.transaction().integrate(c).commit().publish().perform(env).await?; }
        At::S(s) => { s.transaction().integrate(c).commit().publish().perform(env).await?; } } Ok(()) };
    let _ = u;
    Ok(match name {
        "poll-commit-poll" => {
            let At::B(b) = at else {
                let a = go("link-3/name").await;
                put(changes(text("stuff/name", "id:new", "new")?)).await?;
                return Ok(format!("{a} {}", go("link-3/name").await));
            };
            let mut sub = b.subscribe(n("link-3/name"));
            let a = sub.poll(env).await?.map(|d| d.asserted.len());
            put(changes(text("stuff/name", "id:new", "new")?)).await?;
            let b = sub.poll(env).await?.map(|d| d.asserted.len());
            let _ = branch; format!("{a:?} {b:?}")
        }
        "commit-read" => { put(changes(text("stuff/name", "id:new", "new")?)).await?; go("link-3/name").await }
        "read-read" => format!("{} {}", go("plain/name").await, go("link-3/name").await),
        "three-at-once" => { let (a, b, c) = futures_util::join!(go("plain/name"), go("link-3/name"), go("nobody/name")); format!("{a} {b} {c}") }
        "same-twice" => { let (a, b) = futures_util::join!(go("link-3/name"), go("link-3/name")); format!("{a} {b}") }
        "commit" => { put(changes(text("stuff/name", "id:new", "new")?)).await?; "ok".into() }
        "install" => { let mut c = Changes::new(); copy("link-3/name", "fresh/name")?.assert(&mut c); put(c).await?; "ok".into() }
        _ => unreachable!(),
    })
}

#[tokio::test(start_paused = true)]
async fn zz_sweep() -> Result<()> {
    for rich in env_list("RICH", &[0, 1]) { for unused in env_list("UNUSED", &[0, 100, 200, 400]) { for layers in env_list("LAYERS", &[0, 1, 3]) { for bodies in env_list("BODIES", &[0, 1, 2, 3]) {
        let u = U { unused, layers, bodies, rich: rich == 1 };
        let origin = universe(u).await?;
        for ahead in [false, true] {
            let tag = format!("R u{unused} l{layers} b{bodies} r{rich} {}", if ahead { "ahead" } else { "demand" });
            for (name, q) in reads(u.rich) {
                let (env, _repo, branch) = cold(&origin, ahead).await?;
                let at = opened(u, &env, &branch).await?;
                let clock = start(&env);
                let got = answer(&env, &at, q.clone(), 1).await;
                let cost = clock.stop(&env);
                let clock = start(&env);
                let again = answer(&env, &at, q, 1).await;
                let warm = clock.stop(&env);
                println!("{tag} {name} | {cost} | {got:?} | warm {warm} {}", if again == got { "same" } else { "DIFFERS" });
            }
            for name in SEQ {
                let (env, _repo, branch) = cold(&origin, ahead).await?;
                let at = opened(u, &env, &branch).await?;
                let clock = start(&env);
                let got = sequence(name, u, &env, &branch, &at).await;
                let cost = clock.stop(&env);
                println!("{tag} {name} | {cost} | {} |", match got { Ok(g) => g, Err(e) => format!("ERR {e:?}") });
            }
        }
    } } } }
    Ok(())
}

fn few() -> Vec<U> { vec![U { unused: 10, layers: 0, bodies: 0, rich: false }, U { unused: 100, layers: 0, bodies: 1, rich: false }, U { unused: 100, layers: 3, bodies: 0, rich: false }, U { unused: 20, layers: 3, bodies: 0, rich: false }, U { unused: 30, layers: 0, bodies: 1, rich: false }, U { unused: 20, layers: 1, bodies: 2, rich: false }] }

/// every block of the space bad, one at a time: ahead against demand, then healed
#[tokio::test(start_paused = true)]
async fn zz_faults() -> Result<()> {
    for u in few() {
        let origin = universe(u).await?;
        for (name, q) in reads(false) { if !["stored", "stored@this", "link3", "pair", "empty"].contains(&name) { continue; }
            let mut asked = BTreeSet::new(); let mut on_demand = BTreeSet::new();
            for ahead in [false, true] {
                let (env, _r, branch) = cold(&origin, ahead).await?;
                let at = opened(u, &env, &branch).await?;
                let env = Failing::new(env.inner().clone());
                DELAY.store(MS, SeqCst);
                answer(&env, &at, q.clone(), 1).await.map_err(|e| anyhow::anyhow!(e))?;
                DELAY.store(0, SeqCst);
                for b in env.asked() { if !ahead { on_demand.insert(b.clone()); } asked.insert(b); }
            }
            for (i, block) in asked.iter().enumerate() { for fault in [Fault::Fails, Fault::Corrupt, Fault::Absent, Fault::Away, Fault::Tampered] {
                let mut said = Vec::new();
                for ahead in [false, true] {
                    let (env, _r, branch) = cold(&origin, ahead).await?;
                    let at = opened(u, &env, &branch).await?;
                    let env = Failing::new(env.inner().clone());
                    env.fault(block.clone(), fault);
                    DELAY.store(MS, SeqCst);
                    let first = tokio::time::timeout(Duration::from_secs(600), answer(&env, &at, q.clone(), 1)).await.unwrap_or(Err("HANG".into()));
                    env.heal();
                    let then = tokio::time::timeout(Duration::from_secs(600), answer(&env, &at, q.clone(), 1)).await.unwrap_or(Err("HANG".into()));
                    DELAY.store(0, SeqCst);
                    said.push((first, then));
                }
                println!("F u{} l{} b{} {name} block{i}{} {fault:?} | {} | demand {:?} | ahead {:?}", u.unused, u.layers, u.bodies, if on_demand.contains(block) { "" } else { "(guess only)" }, if said[0] == said[1] { "SAME" } else { "OTHER" }, said[0], said[1]);
            } }
        }
    }
    Ok(())
}

/// warmed on demand by one read, then offline: what another read answers
#[tokio::test(start_paused = true)]
async fn zz_offline() -> Result<()> {
    for u in few() {
        let origin = universe(u).await?;
        let all = reads(false);
        for (wn, wq) in &all { for (rn, rq) in &all {
            let mut said = Vec::new();
            for ahead in [false, true] {
                let (env, _r, branch) = cold(&origin, false).await?;
                let at = opened(u, &env, &branch).await?;
                answer(&env, &at, wq.clone(), 1).await.map_err(|e| anyhow::anyhow!(e))?;
                if ahead { Provider::<Speculation>::execute(env.inner(), ()).await.set_budget(FetchBudget::default()); }
                let held: std::collections::HashSet<Vec<u8>> = env.inner().fetched().iter().map(|b| b.to_vec()).collect();
                let _ = held;
                let away = Failing::new(env.inner().clone());
                // learn what the read would fetch, on a twin
                let (twin, _r2, tb) = cold(&origin, true).await?;
                let tat = opened(u, &twin, &tb).await?;
                let twin = Failing::new(twin.inner().clone());
                answer(&twin, &tat, rq.clone(), 1).await.map_err(|e| anyhow::anyhow!(e))?;
                for b in twin.asked() { if !env.asked().contains(&b) { away.fault(b, Fault::Away); } }
                DELAY.store(MS, SeqCst);
                said.push(tokio::time::timeout(Duration::from_secs(600), answer(&away, &at, rq.clone(), 1)).await.unwrap_or(Err("HANG".into())));
                DELAY.store(0, SeqCst);
            }
            println!("O u{} l{} b{} warmed by {wn} read {rn} | {} | {:?} | {:?}", u.unused, u.layers, u.bodies, if said[0] == said[1] { "SAME" } else { "OTHER" }, said[0], said[1]);
        } }
    }
    Ok(())
}

/// a read dropped after k half round trips, then read again; and two at once with one dropped
#[tokio::test(start_paused = true)]
async fn zz_dropped() -> Result<()> {
    for u in few() {
        let origin = universe(u).await?;
        for (name, q) in reads(false) { if !["stored", "link1", "link3", "pair"].contains(&name) { continue; }
            for ahead in [false, true] {
                let (env, _r, branch) = cold(&origin, ahead).await?;
                let at = opened(u, &env, &branch).await?;
                let whole = answer(&env, &at, q.clone(), 1).await;
                for half in 0..14u64 { for beside in [false, true] { for jitter in [0, 1 + half] {
                    let (env, _r, branch) = cold(&origin, ahead).await?;
                    let at = opened(u, &env, &branch).await?;
                    JITTER.store(jitter, SeqCst);
                    let clock = start(&env);
                    let cut = tokio::time::timeout(Duration::from_millis(half * MS / 2 + 1), answer(&env, &at, q.clone(), 1));
                    let mut left = None;
                    let next = async { tokio::time::timeout(Duration::from_secs(600), answer(&env, &at, q.clone(), 1)).await.unwrap_or(Err("HANG".into())) };
                    let got = if beside { let (c, g) = futures_util::join!(cut, next); left = Some(c.is_ok()); g } else { let _ = cut.await; next.await };
                    let cost = clock.stop(&env);
                    JITTER.store(0, SeqCst);
                    let queue = Provider::<Speculation>::execute(env.inner(), ()).await.pending();
                    println!("D u{} l{} b{} {name} {} cut {half} beside {beside} jitter {jitter} | {cost} | {} | pending {queue} {left:?}", u.unused, u.layers, u.bodies, if ahead { "ahead" } else { "demand" }, if got == whole { "SAME".to_string() } else { format!("OTHER {got:?} {whole:?}") });
                } } }
            }
        }
    }
    Ok(())
}

/// broken rules in several layers and one pulled from a peer, rows and reports, under random latency
#[tokio::test(start_paused = true)]
async fn zz_quarantine() -> Result<()> {
    let broken = [(LAYERS[0], "rule:z".parse::<Entity>()?), (LAYERS[1], "rule:a".parse::<Entity>()?), (LAYERS[2], "rule:m".parse::<Entity>()?)];
    let origin = with_a_broken_rule_a_layer(&broken).await?;
    for ahead in [false, true] { for jitter in 0..12u64 {
        let (env, _r, branch) = cold(&origin, ahead).await?;
        let stack = At::S(branch.stack().perform(&env).await?);
        JITTER.store(jitter, SeqCst); DELAY.store(MS, SeqCst);
        let got = answer(&env, &stack, ask(&[("name", "plain/name")], &[])?, 1).await;
        DELAY.store(0, SeqCst); JITTER.store(0, SeqCst);
        println!("Q broken ahead {ahead} jitter {jitter} | {got:?}");
    } }
    // a rule and a bad rule arrive after the replica read once
    for u in few() { for ahead in [false, true] {
        let origin = universe(u).await?;
        let (env, _r, branch) = cold(&origin, ahead).await?;
        let first = { let at = opened(u, &env, &branch).await?; answer(&env, &at, ask(&[("name", "link-3/name")], &[])?, 1).await };
        let mut c = Changes::new();
        copy("stuff/name", "link-3/name")?.assert(&mut c);
        copy("plain/name", "arrived/name")?.assert(&mut c);
        text("plain/name", "id:arrived", "arrived").map(|i| changes(i)).unwrap().assert(&mut c);
        for (id, on) in [("rule:bad", "on:link-3/name"), ("rule:worse", "on:arrived/name")] {
            c.associate(source_attr(), id.parse()?, Value::Bytes(vec![1, 2, 3]), Cardinality::One);
            c.associate(derives_attr(), id.parse()?, Value::Entity(on.parse()?), Cardinality::Many);
        }
        arrive(&origin.branch, &origin.operator, c).await?;
        origin.branch.refresh(&origin.operator).await?;
        origin.branch.push().perform(&origin.operator).await?.context("ships")?;
        DELAY.store(MS, SeqCst);
        branch.pull(Download::MinimalRanges).perform(&env).await?;
        let at = opened(u, &env, &branch).await?;
        let mut line = String::new();
        for the in ["link-3/name", "arrived/name", "plain/name", "nobody/name"] { line += &format!(" {:?}", answer(&env, &at, ask(&[("name", the)], &[])?, 1).await); }
        DELAY.store(0, SeqCst);
        println!("Q pulled u{} l{} b{} ahead {ahead} | {first:?} {line}", u.unused, u.layers, u.bodies);
    } }
    Ok(())
}
/// each step of a session apart: r3 reads link-3, r0 plain, c commits a fact rules read, p one none reads, i installs a rule, x another rule, s polls one subscription
#[tokio::test(start_paused = true)]
async fn zz_steps() -> Result<()> {
    for rich in env_list("RICH", &[0, 1]) { for unused in env_list("UNUSED", &[0, 30, 100, 200, 400]) { for layers in env_list("LAYERS", &[0, 1, 3]) { for bodies in env_list("BODIES", &[0, 1, 2, 3]) {
        let u = U { unused, layers, bodies, rich: rich == 1 };
        let origin = universe(u).await?;
        for ahead in [false, true] { for plan in ["r3 c r3", "r0 c r0", "r0 p r0", "r3 p r3", "c r3 c", "p r0 p", "r3 i r3", "r0 i c", "i x c", "s c s", "s p s", "r0 r3 c"] {
            let (env, _r, branch) = cold(&origin, ahead).await?;
            let at = opened(u, &env, &branch).await?;
            let mut sub = branch.subscribe(ask(&[("name", "link-3/name")], &[])?);
            let (mut line, mut said) = (String::new(), String::new());
            for (n, step) in plan.split(' ').enumerate() {
                let clock = start(&env);
                let go = async |the: &str| answer(&env, &at, ask(&[("name", the)], &[]).unwrap(), 1).await.unwrap_or_else(|e| format!("ERR {e}"));
                let put = async |c: Changes| -> Result<()> { match &at {
                    At::B(b) => { b.transaction().integrate(c).commit().publish().perform(&env).await?; }
                    At::S(s) => { s.transaction().integrate(c).commit().publish().perform(&env).await?; } } Ok(()) };
                let got = match step {
                    "r3" => go("link-3/name").await, "r0" => go("plain/name").await,
                    "c" => { put(changes(text("stuff/name", &format!("id:n{n}"), "new")?)).await?; "ok".into() }
                    "p" => { put(changes(text("signal/name", &format!("id:n{n}"), "new")?)).await?; "ok".into() }
                    "i" | "x" => { let mut c = Changes::new(); copy("link-3/name", &format!("fresh-{n}/name"))?.assert(&mut c); put(c).await?; "ok".into() }
                    _ => format!("{:?}", sub.poll(&env).await?.map(|d| d.asserted.len())),
                };
                let cost = clock.stop(&env);
                line += &format!(" {step}:{}", cost.replace(' ', "/")); said += &got; said += ";";
            }
            println!("T u{unused} l{layers} b{bodies} r{rich} {} [{plan}] |{line} | {:x}", if ahead { "ahead" } else { "demand" }, hash(&said));
        } }
    } } } }
    Ok(())
}
#[allow(unused)] fn unused(f: impl Future<Output = ()>) { let _ = f.now_or_never(); }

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
