#![allow(warnings)]
use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::Blake3Hash;
use dialog_corpus::{Changes, Entity, FetchBudget, Speculation, Relation as R, Value, Update as _, Statement as _, Cardinality};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_query::attribute::Relation as QR;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{AttributeQuery, AttributeStatement, ConceptDescriptor, ConceptQuery, Parameters, Premise, Proposition, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use futures_util::future::join_all;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use crate::helpers::{Counting, Failing, Fault, Order, connect, reachable_blocks};
use crate::repository::branch::subscription::ZZ_OFF;
use crate::{Branch, Download, LayerDeclaration, LayerType, RepositoryExt as _, SiteAddress, Subscription};

struct Rng(u64);
impl Rng { fn n(&mut self, k: usize) -> usize { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; ((self.0 >> 20) % k as u64) as usize } fn p(&mut self, pct: usize) -> bool { self.n(100) < pct } }
fn layer() -> Entity { "memory:notes".parse().unwrap() }
fn ent(at: usize) -> String { format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761)) }
fn st(the: &str, of: &str, is: Value, one: bool) -> AttributeStatement {
    AttributeStatement { the: QR::from(the.parse::<R>().unwrap()), of: of.parse().unwrap(), is, cardinality: Some(if one { dialog_query::attribute::Cardinality::One } else { dialog_query::attribute::Cardinality::Many }) }
}
fn var(n: &str) -> serde_json::Value { json!({ "?": { "name": n } }) }
fn read(the: &str, ty: &str, this: serde_json::Value, v: serde_json::Value) -> serde_json::Value { json!({ "assert": { "with": { "v": { "the": the, "as": ty, "cardinality": "many" } } }, "where": { "this": this, "v": v } }) }
fn rule(to: &str, ty: &str, when: Vec<serde_json::Value>, unless: Vec<serde_json::Value>) -> dialog_query::DeductiveRule {
    let mut d = json!({ "deduce": { "with": { "v": { "the": to, "as": ty, "cardinality": "many" } } }, "when": when });
    if !unless.is_empty() { d["unless"] = json!(unless); }
    serde_json::from_value::<DeductiveRuleDescriptor>(d).unwrap().compile().unwrap()
}
fn rules(which: usize, c: &mut Changes, at: Option<Entity>) {
    let mut put = |r: dialog_query::DeductiveRule| match &at { Some(l) => r.at(l.clone()).assert(c), None => r.assert(c) };
    if which & 1 != 0 { put(rule("d/x", "text:", vec![read("p/a", "text:", var("this"), var("v"))], vec![])); }
    if which & 2 != 0 { put(rule("d/y", "text:", vec![read("p/a", "text:", var("this"), var("v"))], vec![read("p/b", "text:", var("this"), json!({"?": {}}))])); }
    if which & 4 != 0 {
        put(rule("d/r", "entity:", vec![read("p/ref", "entity:", var("this"), var("v"))], vec![]));
        put(rule("d/r", "entity:", vec![read("p/ref", "entity:", var("this"), var("m")), read("d/r", "entity:", var("m"), var("v"))], vec![]));
    }
}
fn concept(fields: &[(&str, &str, &str)]) -> ConceptQuery {
    let (mut with, mut terms) = (serde_json::Map::new(), Parameters::new());
    terms.insert("this".into(), Term::var("this"));
    for (at, (the, ty, card)) in fields.iter().enumerate() { with.insert(format!("f{at}"), json!({ "the": the, "as": ty, "cardinality": card })); terms.insert(format!("f{at}"), Term::var(format!("f{at}"))); }
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": with })).unwrap();
    ConceptQuery { predicate, terms }
}
fn attr(the: &str, value: Option<Value>, l: Option<Term<Entity>>) -> PremiseQuery {
    let is = match value { Some(v) => Term::Constant(v), None => Term::var("is") };
    let mut q = AttributeQuery::new(Term::from(QR::from(the.parse::<R>().unwrap())), Term::<Entity>::var("of"), is.clone(), Term::blank(), Some(dialog_query::Cardinality::Many));
    let mut names = vec!["of"]; if matches!(is, Term::Variable { .. }) { names.push("is"); }
    if let Some(l) = l { if matches!(l, Term::Variable { .. }) { names.push("in"); } q = q.with_layer(l); }
    PremiseQuery::new(vec![Premise::Assert(Proposition::Attribute(Box::new(q)))], names).unwrap()
}
#[derive(Clone)] enum Q { P(PremiseQuery), C(ConceptQuery) }
fn query(k: usize) -> (&'static str, Q) {
    match k {
        0 => ("nothing", Q::C(concept(&[("z/none", "text:", "many")]))),
        1 => ("a", Q::C(concept(&[("p/a", "text:", "many")]))),
        2 => ("a+b", Q::C(concept(&[("p/a", "text:", "many"), ("p/b", "text:", "many")]))),
        3 => ("one b", Q::C(concept(&[("p/b", "text:", "one")]))),
        4 => ("d/x", Q::C(concept(&[("d/x", "text:", "many")]))),
        5 => ("d/y", Q::C(concept(&[("d/y", "text:", "many")]))),
        6 => ("d/r", Q::C(concept(&[("d/r", "entity:", "many")]))),
        7 => ("d/x+b", Q::C(concept(&[("d/x", "text:", "many"), ("p/b", "text:", "many")]))),
        8 => ("attr a", Q::P(attr("p/a", None, None))),
        9 => ("attr a=t1", Q::P(attr("p/a", Some(Value::String("t1".into())), None))),
        10 => ("a in notes", Q::P(attr("p/a", None, Some(Term::from(layer()))))),
        11 => ("a in ?", Q::P(attr("p/a", None, Some(Term::var("in"))))),
        _ => ("big", Q::C(concept(&[("p/big", "text:", "many")]))),
    }
}
enum Live { P(Subscription<PremiseQuery>), C(Subscription<ConceptQuery>) }
type Rows = Vec<String>;
trait Told { fn told(&self) -> String; }
impl Told for dialog_query::query::PremiseRow { fn told(&self) -> String { format!("{self:?}") } }
impl Told for dialog_query::ConceptConclusion { fn told(&self) -> String { let t: Vec<_> = ["f0", "f1"].iter().map(|f| self.get::<String>(f).or_else(|_| self.get::<Entity>(f).map(|e| e.to_string())).ok()).collect(); format!("{:?} {t:?}", self.entity()) } }
fn rows<T: Told>(r: &[T]) -> Rows { let mut r: Rows = r.iter().map(Told::told).collect(); r.sort(); r }
impl Live {
    fn on(q: &Q, branch: &Branch, stack: Option<&crate::Stack>) -> Self { match (q, stack) { (Q::P(q), None) => Self::P(branch.subscribe(q.clone())), (Q::C(q), None) => Self::C(branch.subscribe(q.clone())), (Q::P(q), Some(s)) => Self::P(s.subscription(q.clone())), (Q::C(q), Some(s)) => Self::C(s.subscription(q.clone())) } }
    async fn poll<E: crate::OpenStackEnv + Provider<dialog_effects::blob::Read> + 'static>(&mut self, env: &E) -> std::result::Result<Option<(Rows, Rows)>, String> {
        match self { Self::P(s) => s.poll(env).await.map(|d| d.map(|d| (rows(&d.asserted), rows(&d.retracted)))), Self::C(s) => s.poll(env).await.map(|d| d.map(|d| (rows(&d.asserted), rows(&d.retracted)))) }.map_err(|e| e.to_string().replace('\n', " ").chars().take(160).collect())
    }
    fn rows(&self) -> Rows { match self { Self::P(s) => rows(s.results()), Self::C(s) => rows(s.results()) } }
    fn report(&self) -> String { match self { Self::P(s) => format!("{:?}", s.report().entries()), Self::C(s) => format!("{:?}", s.report().entries()) } }
    fn counts(&self) -> (usize, usize) { match self { Self::P(s) => (s.recomputes(), s.maintenances()), Self::C(s) => (s.recomputes(), s.maintenances()) } }
}
#[derive(Default)] struct Out { trips: Vec<(String, usize, u64)>, bad: usize, polls: Vec<String>, wrong: Vec<String>, anew: usize, errors: usize, what: String }

async fn program(seed: u64, off: bool) -> Result<Out> {
    ZZ_OFF.store(off, Ordering::SeqCst);
    let mut out = Out::default(); let mut r = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1); for _ in 0..5 { r.n(2); }
    let keys = Seed::new(1396); let _entropy = keys.entropy();
    let (operator, profile) = keys.session_with_peer().await;
    let repository = profile.space(keys.name("up")).create().with_credential(keys.signer("space").await?).perform(&operator).await?;
    let location = Location::new(Directory::Temp, unique_name("zz23")); let site = FileSystem::open(&location).await?;
    repository.did().credential().key("self").save(Credential::Signer(repository.credential().clone())).perform(&site).await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let size = [20, 200, 900][r.n(3)]; let which = r.n(8); let layered = r.p(50); let split = r.p(40);
    let write = |r: &mut Rng, c: &mut Changes, from: usize, to: usize, l: Option<Entity>| for at in from..to {
        let of = ent(at); let t = format!("t{}", r.n(9));
        let mut put = |s: AttributeStatement| match &l { Some(l) => s.at(l.clone()).assert(c), None => s.assert(c) };
        if r.p(60) { put(st("p/a", &of, Value::String(t.clone()), false)); }
        if r.p(40) { put(st("p/b", &of, Value::String(format!("{t}{}", "x".repeat(40))), true)); }
        if r.p(15) { put(st("p/ref", &of, Value::Entity(ent(at / 3 + 1).parse().unwrap()), false)); }
        if r.p(3) { put(st("p/big", &of, Value::String("B".repeat(9000 + at)), false)); }
        if r.p(80) { put(st("p/pad", &of, Value::String("p".repeat(60)), false)); }
    };
    if layered { upstream.transaction().assert(LayerDeclaration::new(layer(), LayerType::Branch)).commit().publish().perform(&operator).await?; }
    let mut c = Changes::new(); write(&mut r, &mut c, 0, size, None); rules(which, &mut c, None);
    if layered { write(&mut r, &mut c, size / 2, size + 20, Some(layer())); if r.p(40) { rules(r.n(4), &mut c, Some(layer())); } }
    let up = upstream.stack().perform(&operator).await?;
    up.transaction().assert(c).commit().publish().perform(&operator).await?;
    upstream.refresh(&operator).await?;
    let mut roots = vec![Blake3Hash::from(*upstream.revision().unwrap().tree.hash())];
    if layered { if let Some(p) = up.pointed(&layer()) { roots.push(Blake3Hash::from(*p.tree.hash())); } }
    let mut blocks: Vec<_> = reachable_blocks(&operator, &repository.did(), roots).await?.into_iter().collect(); blocks.sort_by_key(|b| b.as_bytes().to_vec());
    upstream.push().perform(&operator).await?.context("push")?;

    let mine = Seed::new(1510);
    let (session, peer) = mine.session_with_peer().await;
    let ahead = r.p(50); if !ahead { Provider::<Speculation>::execute(&session, ()).await.set_budget(FetchBudget::ZERO); }
    peer.access().save(repository.access().claim(&repository).delegate(peer.did()).perform(&operator).await?).perform(&session).await?;
    let replica = peer.space(mine.name("replica")).create().with_credential(mine.signer("replica").await?).perform(&session).await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Failing::new(Counting::new(session));
    let stack = if r.p(60) { Some(branch.stack().perform(&env).await?) } else { None };
    let own_first = r.p(12); let declared_first = layered && stack.is_some() && r.p(30);
    let mut asked = Vec::new(); let open = 1 + r.n(4);
    for _ in 0..open { let k = r.n(13); let k = if stack.is_none() && (k == 10 || k == 11) { 8 } else { k }; asked.push(query(k)); }
    let mut live: Vec<Live> = asked.iter().map(|(_, q)| Live::on(q, &branch, stack.as_ref())).collect();
    out.what = format!("size {size} rules {which} layered {layered} stack {} ahead {ahead} {:?}", stack.is_some(), asked.iter().map(|a| a.0).collect::<Vec<_>>());
    let mut sum: Vec<BTreeMap<String, i64>> = vec![BTreeMap::new(); open];
    let mut ends: Vec<Rows> = Vec::new();
    macro_rules! take { ($at:expr, $d:expr, $step:expr) => { match $d { Ok(Some((a, b))) => { for x in b { *sum[$at].entry(x).or_insert(0) -= 1; } for x in a { *sum[$at].entry(x).or_insert(0) += 1; } } Ok(None) => {} Err(e) => { out.errors += 1; let _: String = e; } } } }
    macro_rules! polls { ($step:expr, $together:expr) => {{
        env.inner().reset();
        let deltas = async { let mut d = Vec::new(); if $together { d = join_all(live.iter_mut().map(|l| l.poll(&env))).await } else { for l in live.iter_mut() { d.push(l.poll(&env).await) } } d };
        let (deltas, rounds) = env.inner().rounds(Order::Together, deltas).await;
        out.trips.push(($step.to_string(), rounds.len(), env.inner().fetched_blocks().0));
        out.polls.push(format!("{} together {} {rounds:?} {:?} {:?}", $step, $together, live.iter().map(|l| l.counts()).collect::<Vec<_>>(), deltas.iter().map(|d| match d { Ok(Some((a, b))) => format!("+{} -{}", a.len(), b.len()), Ok(None) => "none".into(), Err(e) => format!("ERR {}", e.chars().take(60).collect::<String>()) }).collect::<Vec<_>>()));
        let failed = deltas.iter().any(|d| d.is_err());
        for (at, d) in deltas.into_iter().enumerate() { take!(at, d, $step) }
        failed
    }} }
    macro_rules! compare { ($step:expr) => { for (at, l) in live.iter().enumerate() {
        let mut fresh = Live::on(&asked[at].1, &branch, stack.as_ref()); let f = fresh.poll(&env).await;
        if f.is_err() || fresh.rows() != l.rows() || (fresh.report() != l.report()) { out.wrong.push(format!("{} {} : live {} rows, anew {} rows {:?} | {} | {}", $step, asked[at].0, l.rows().len(), fresh.rows().len(), f.err(), l.report().chars().take(200).collect::<String>(), fresh.report().chars().take(200).collect::<String>())); }
        let mut told = BTreeMap::new(); for x in l.rows() { *told.entry(x).or_insert(0i64) += 1; } sum[at].retain(|_, n| *n != 0);
        if told != sum[at] { out.wrong.push(format!("{} {} : the deltas do not add up to the rows", $step, asked[at].0)); }
        ends.push(l.rows());
    } } }
    if r.p(25) { branch.overlay().assert({ let mut c = Changes::new(); st("p/a", &ent(3), Value::String("mine".into()), false).assert(&mut c); if r.p(50) { st("p/a", &ent(5), Value::String("t1".into()), false).retract(&mut c); } c })?; }
    if own_first { let mut c = Changes::new(); st("p/a", &ent(7), Value::String("own".into()), false).assert(&mut c); branch.transaction().integrate(c).commit().publish().perform(&env).await?; }
    polls!("empty", false);
    if r.p(20) { branch.overlay().assert({ let mut c = Changes::new(); st("p/b", &ent(4), Value::String("late".into()), false).assert(&mut c); c })?; }
    let mode = if r.p(50) { Download::MinimalRanges } else { Download::QueriedRanges };
    let mode = if r.p(15) { Download::Everything } else { mode };
    branch.pull(mode.clone()).perform(&env).await?;
    out.polls.push(format!("pulled {mode:?}"));
    if r.p(50) { for _ in 0..1 + r.n(3) { let k = r.n(13); let k = if stack.is_none() && (k == 10 || k == 11) { 1 } else { k }; out.polls.push(format!("beside {}", query(k).0)); let mut b = Live::on(&query(k).1, &branch, stack.as_ref()); let _ = b.poll(&env).await; } }
    let together = r.p(50); let drops = r.p(35);
    if drops { let kind = [Fault::Away, Fault::Absent][r.n(2)]; for _ in 0..1 + r.n(4) { let b = blocks[r.n(blocks.len())].clone(); env.fault(b, kind); } }
    let mut failed = polls!(if drops { "first, blocks away" } else { "first" }, together);
    if drops { if r.p(50) { polls!("again, blocks away", together); } env.heal(); polls!("healed", together); }
    if r.p(60) { compare!("after the first pull"); }
    for step in 0..2 {
        if r.p(70) {
            let mut c = Changes::new(); let from = r.n(size); let l = (layered && r.p(50)).then(layer); let to = (from + 1 + r.n(8)).min(size + 40); write(&mut r, &mut c, from, to, l.clone());
            for _ in 0..r.n(4) { let s = st("p/a", &ent(r.n(size)), Value::String(format!("t{}", r.n(9))), false); match &l { Some(l) => s.at(l.clone()).retract(&mut c), None => s.retract(&mut c) } }
            if r.p(20) { rules(r.n(8), &mut c, None); }
            up.transaction().assert(c).commit().publish().perform(&operator).await?; upstream.refresh(&operator).await?; upstream.push().perform(&operator).await?;
            branch.pull(mode.clone()).perform(&env).await?;
        } else { let mut c = Changes::new(); st("p/a", &ent(r.n(size)), Value::String("own".into()), false).assert(&mut c); branch.refresh(&env).await?; branch.transaction().integrate(c).commit().publish().perform(&env).await?; }
        polls!(format!("later {step}"), together);
    }
    compare!("at the end");
    out.anew = live.iter().map(|l| l.counts().0).sum();
    Ok(out)
}
#[tokio::test(flavor = "multi_thread")]
async fn zz23() -> Result<()> {
    let from: u64 = std::env::var("FROM").ok().and_then(|c| c.parse().ok()).unwrap_or(0); let n: u64 = std::env::var("SEEDS").ok().and_then(|c| c.parse().ok()).unwrap_or(20);
    let mut total = (0, 0, 0, 0); let mut by: BTreeMap<String, (usize, usize, usize, usize, usize)> = BTreeMap::new();
    let (mut same, mut more, mut fewer, mut wrong, mut anew, mut errors, mut broke) = (0, 0, 0, 0, 0, 0, 0);
    for seed in from..from + n {
        let (on, off) = (program(seed, false).await, program(seed, true).await);
        let (on, off) = match (on, off) { (Ok(a), Ok(b)) => (a, b), (a, b) => { broke += 1; println!("ZB {seed} on {:?} off {:?}", a.err().map(|e| e.to_string()), b.err().map(|e| e.to_string())); continue } };
        for (w, o) in [("on", &on), ("off", &off)] { for x in &o.wrong { println!("ZW {seed} {w} {x} | {}", o.what); if w == "on" { wrong += 1; } } }
        let sum = |o: &Out| o.trips.iter().map(|t| t.1).sum::<usize>(); let (a, b) = (sum(&on), sum(&off)); total.0 += a; total.1 += b; if a > b { total.2 += 1; println!("ZX {seed} trips of the whole program {a} (before {b}) | {}", on.what); } else if a < b { total.3 += 1 }
        if on.errors != off.errors { println!("ZE {seed} polls that failed {} (before {}) | {}", on.errors, off.errors, on.what); }
        for (a, b) in on.trips.iter().zip(&off.trips) { let e = by.entry(a.0.clone()).or_insert((0, 0, 0, 0, 0)); e.0 += 1; e.1 += a.1; e.2 += b.1; if a.1 > b.1 { e.3 += 1 } if a.1 < b.1 { e.4 += 1 } }
        if std::env::var("TELL").is_ok() { for (w, o) in [("on", &on), ("off", &off)] { println!("== {w} {}", o.what); for l in &o.polls { println!("   {l}"); } } }
        anew += on.anew - off.anew.min(on.anew); errors += on.errors;
        for (a, b) in on.trips.iter().zip(&off.trips) { if a.1 > b.1 { more += 1; println!("ZT {seed} {} trips {} (before {}), blocks {} (before {}) | {}", a.0, a.1, b.1, a.2, b.2, on.what); } else if a.1 < b.1 { fewer += 1 } else { same += 1 } }
    }
    for (k, e) in &by { println!("ZK {k}: polls {}, trips {} (before {}), more in {}, fewer in {}", e.0, e.1, e.2, e.3, e.4); } println!("ZA trips {} (before {}), programs with more {}, with fewer {}", total.0, total.1, total.2, total.3);
    println!("ZS seeds {from}+{n}: polls with the same trips {same}, more {more}, fewer {fewer}; wrong {wrong}; asked anew {anew} times more; polls that failed {errors}; broke {broke}");
    Ok(())
}
/// A join held by another reader is polled first; then `open` queries of one relation each, not held.
#[tokio::test(flavor = "multi_thread")]
async fn zz23_page() -> Result<()> {
    use super::cold_lookup_tests::{fact, tracking};
    for size in [1000usize, 6000] { for open in [1usize, 5, 20] { for shape in ["concept", "attr", "joined"] { for ahead in [true, false] { for held in ["join", "nothing", "none held"] { for together in [false, true] {
        let mut seen = Vec::new();
        for off in [false, true] {
            ZZ_OFF.store(off, Ordering::SeqCst);
            let (env, branch) = tracking(&Seed::new(1510), async |_, up, op| {
                let mut facts = Vec::new();
                for at in 0..size { let t = Value::String(format!("{at:0>60}")); facts.push(fact(&format!("k{:02}/v", at % 40), &ent(at), t.clone())?); facts.push(fact("w/w", &ent(at), t.clone())?); if at % 100 == 0 { facts.push(fact("s/a", &ent(at), t.clone())?); facts.push(fact("s/b", &ent(at), t)?); } }
                up.transaction().integrate(facts.into_iter().collect::<Changes>()).commit().publish().perform(op).await?; Ok(())
            }).await?;
            if ahead { Provider::<Speculation>::execute(&env, ()).await.set_budget(FetchBudget::default()); }
            let first = if held == "nothing" { Q::C(concept(&[("z/none", "text:", "many")])) } else { Q::C(concept(&[("s/a", "text:", "many"), ("s/b", "text:", "many")])) };
            let mut asks = vec![first.clone()];
            for k in 0..open { let the: &'static str = Box::leak(format!("k{k:02}/v").into_boxed_str()); asks.push(match shape { "concept" => Q::C(concept(&[(the, "text:", "many")])), "attr" => Q::P(attr(the, None, None)), _ => Q::C(concept(&[(the, "text:", "many"), ("w/w", "text:", "many")])) }); }
            let mut live: Vec<Live> = asks.iter().map(|q| Live::on(q, &branch, None)).collect();
            for l in live.iter_mut() { l.poll(&env).await.map_err(anyhow::Error::msg)?; }
            branch.pull(Download::MinimalRanges).perform(&env).await?;
            if held != "none held" { Live::on(&first, &branch, None).poll(&env).await.map_err(anyhow::Error::msg)?; }
            env.reset();
            let (_, rounds) = env.rounds(Order::Together, async { if together { for d in join_all(live.iter_mut().map(|l| l.poll(&env))).await { d.unwrap(); } } else { for l in live.iter_mut() { l.poll(&env).await.unwrap(); } } }).await;
            seen.push((rounds.len(), env.fetched_blocks().0, live.iter().map(|l| l.rows().len()).sum::<usize>()));
        }
        println!("ZP facts {size} open {open} {shape} ahead {ahead} held {held} together {together}: trips {} (before {}), blocks {} (before {}){}{}", seen[0].0, seen[1].0, seen[0].1, seen[1].1, if seen[0].0 > seen[1].0 { "  MORE" } else { "" }, if seen[0].2 != seen[1].2 { " ROWS DIFFER" } else { "" });
    } } } } } }
    Ok(())
}
