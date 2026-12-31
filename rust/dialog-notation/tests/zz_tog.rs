//! Scratch: random recursions against a plain fixpoint worked out here, live over commits and cold, and the time of large ones.
#![cfg(not(target_arch = "wasm32"))]
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Instant;

use anyhow::{Result, ensure};
use dialog_capability::Provider;
use dialog_corpus::{Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_varsig::Principal as _;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_remote_fs::FsAddress;
use anyhow::Context as _;
use dialog_query::concept::descriptor::ConceptConclusion;
use dialog_query::concept::query::{ConceptQuery, ZB_BACK, ZB_MOST, ZB_OFF, ZB_OVER, ZB_ROUNDS, ZB_ROWS};
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{InductiveRule, Parameters, Term};
use dialog_repository::{HeldCaches, RepositoryExt as _};
use dialog_repository::helpers::{Counting, Order};
use serde_json::{Value as Json, json};

type Vol = dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>;
/// What is upstream, on a remote of its own, and replicas of it that hold none of its blocks.
struct Upstream { operator: Vol, repository: dialog_repository::Repository<dialog_credentials::SignerCredential>, address: dialog_repository::SiteAddress }
impl Upstream {
    async fn of(changes: Changes) -> Result<Self> {
        let seed = Seed::new(1396);
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile.space(unique_name("up")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
        let location = Location::new(Directory::Temp, unique_name("up"));
        let site = FileSystem::open(&location).await?;
        repository.did().credential().key("self").save(dialog_credentials::Credential::Signer(repository.credential().clone())).perform(&site).await?;
        let address: dialog_repository::SiteAddress = dialog_repository::SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
        let upstream = repository.branch("main").open().perform(&operator).await?;
        let served = remote.branch("main").open().perform(&operator).await?;
        upstream.set_upstream(served).perform(&operator).await?;
        upstream.transaction().integrate(changes).commit().publish().perform(&operator).await?;
        upstream.push().perform(&operator).await?.context("push")?;
        Ok(Self { operator, repository, address })
    }
    async fn cold(&self, ahead: bool) -> Result<(Counting<Vol>, dialog_repository::Branch)> {
        let keys = Seed::new(1441);
        let (session, peer) = keys.session_with_peer().await;
        Provider::<Speculation>::execute(&session, ()).await.set_budget(if ahead { FetchBudget::default() } else { FetchBudget::ZERO });
        peer.access().save(self.repository.access().claim(&self.repository).delegate(peer.did()).perform(&self.operator).await?).perform(&session).await?;
        let replica = peer.space(unique_name("replica")).create().with_credential(keys.signer("replica").await?).perform(&session).await?;
        let origin = connect("origin", self.address.clone(), self.repository.did(), &session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        let env = Counting::new(session);
        branch.pull(dialog_repository::Download::MinimalRanges).perform(&env).await?.context("the head")?;
        env.reset();
        Ok((env, branch))
    }
}

async fn connect(name: &str, address: dialog_repository::SiteAddress, subject: dialog_capability::Did, env: &Vol) -> Result<dialog_repository::ConnectedReplica> {
    let origin = dialog_repository::contact(Seed::new(1396).signer("origin").await?.did());
    origin.clone().add_address(address).name(name).perform(env).await?;
    Ok(origin.connect().repository(subject).open().perform(env).await?)
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9); z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb); z ^ (z >> 31) }
    fn below(&mut self, n: usize) -> usize { (self.next() % n as u64) as usize }
    fn pick<T: Copy>(&mut self, of: &[T]) -> T { of[self.below(of.len())] }
    fn one_in(&mut self, n: usize) -> bool { self.below(n) == 0 }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Is { Var(&'static str), Blank, Text(usize), Thing(usize) }
#[derive(Clone, Copy, PartialEq, Debug)]
struct Cond { the: &'static str, of: &'static str, is: Is, concept: bool }
#[derive(Clone, Debug)]
struct Rule { head: &'static str, when: Vec<Cond>, unless: Vec<Cond> }

type Pair = (String, String);
type World = BTreeMap<&'static str, BTreeSet<Pair>>;

const LINKS: [&str; 2] = ["g/link0", "g/link1"];
const TEXTS: [&str; 2] = ["g/kind", "g/text"];

fn textual(the: &str) -> bool { TEXTS.contains(&the) }
fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }
fn thing(at: usize) -> String { format!("t:{at}") }
fn kind(at: usize) -> String { format!("kind{at}") }

fn spelled(cond: &Cond) -> Json {
    let is = match cond.is { Is::Var(name) => var(name), Is::Blank => json!({ "?": {} }), Is::Text(at) => json!(kind(at)), Is::Thing(at) => json!({ "entity:": thing(at) }) };
    match cond.concept {
        true => json!({ "assert": { "with": { "v": { "the": cond.the, "as": if textual(cond.the) { "text:" } else { "entity:" }, "cardinality": "many" } } }, "where": { "this": var(cond.of), "v": is } }),
        false => json!({ "assert": { "the": { "symbol:": cond.the }, "cardinality": "many" }, "where": { "of": var(cond.of), "is": is } }),
    }
}
fn deduced(rule: &Rule) -> Json {
    let mut json = json!({
        "deduce": [{ "attribute": { "the": rule.head, "as": "entity:", "cardinality": "many" }, "of": var("a"), "is": var("z") }],
        "when": rule.when.iter().map(spelled).collect::<Vec<_>>()
    });
    if !rule.unless.is_empty() { json["unless"] = rule.unless.iter().map(spelled).collect::<Vec<_>>().into(); }
    json
}
fn every(the: &str, of: Option<usize>, is: Option<usize>) -> Result<ConceptQuery> {
    let predicate = serde_json::from_value(json!({ "with": { "v": { "the": the, "as": "entity:", "cardinality": "many" } } }))?;
    let mut terms = Parameters::new();
    let term = |at: Option<usize>, name: &str| -> Result<Term<dialog_query::types::Any>> { Ok(match at { Some(at) => Term::Constant(Value::Entity(thing(at).parse()?)), None => Term::var(name) }) };
    terms.insert("this".into(), term(of, "this")?);
    terms.insert("v".into(), term(is, "v")?);
    Ok(ConceptQuery { predicate, terms })
}

fn matches(world: &World, conds: &[Cond], bound: &BTreeMap<&'static str, String>, found: &mut dyn FnMut(&BTreeMap<&'static str, String>)) {
    let Some((cond, rest)) = conds.split_first() else { return found(bound) };
    let Some(pairs) = world.get(cond.the) else { return };
    for (of, is) in pairs {
        if bound.get(cond.of).is_some_and(|held| held != of) { continue }
        let mut next = bound.clone();
        next.insert(cond.of, of.clone());
        match cond.is {
            Is::Blank => {}
            Is::Text(at) => if *is != kind(at) { continue },
            Is::Thing(at) => if *is != thing(at) { continue },
            Is::Var(name) => { if next.get(name).is_some_and(|held| held != is) { continue } next.insert(name, is.clone()); }
        }
        matches(world, rest, &next, found);
    }
}
/// The plain fixpoint: `d/n` first, which is not recursive, then the others until nothing is new.
fn fixpoint(base: &World, rules: &[Rule]) -> World {
    let mut world = base.clone();
    for only in [true, false] {
        loop {
            let mut new = Vec::new();
            for rule in rules.iter().filter(|rule| (rule.head == "d/n") == only) {
                matches(&world, &rule.when, &BTreeMap::new(), &mut |bound| {
                    let kept = !rule.unless.iter().any(|cond| {
                        let mut any = false;
                        matches(&world, std::slice::from_ref(cond), bound, &mut |_| any = true);
                        any
                    });
                    if kept { new.push((rule.head, (bound["a"].clone(), bound["z"].clone()))); }
                });
            }
            let mut grew = false;
            for (the, pair) in new { grew |= world.entry(the).or_default().insert(pair); }
            if !grew { break }
        }
    }
    world
}

fn program(rng: &mut Rng) -> Vec<Rule> {
    let more = at("ZRULES", 5) as usize;
    let mut rules = Vec::new();
    let concept = |rng: &mut Rng, form: usize| match form { 0 => false, 1 => true, _ => rng.one_in(2) };
    let form = rng.below(3);
    let link = |rng: &mut Rng, of, is| Cond { the: rng.pick(&LINKS), of, is: Is::Var(is), concept: concept(rng, form) };
    let side = |rng: &mut Rng, of| match rng.below(6) {
        0 | 1 => Cond { the: "g/kind", of, is: Is::Text(rng.below(3)), concept: concept(rng, form) },
        2 => Cond { the: "g/text", of, is: Is::Blank, concept: concept(rng, form) },
        3 => Cond { the: "g/kind", of, is: Is::Var("k"), concept: concept(rng, form) },
        4 => Cond { the: rng.pick(&LINKS), of, is: Is::Blank, concept: concept(rng, form) },
        _ => Cond { the: rng.pick(&LINKS), of, is: Is::Thing(rng.below(6)), concept: concept(rng, form) },
    };
    let derived = |rng: &mut Rng, the, of, is| Cond { the, of, is: Is::Var(is), concept: concept(rng, form) };
    if rng.one_in(2) { let when = vec![link(rng, "a", "z"), side(rng, "z")]; rules.push(Rule { head: "d/n", when, unless: vec![] }); }
    let mutual = rng.one_in(2);
    let heads: &[&'static str] = if mutual { if rng.one_in(3) { &["d/p", "d/q", "d/r"] } else { &["d/p", "d/q"] } } else { &["d/p"] };
    for (at, head) in heads.iter().enumerate() {
        let other = heads[(at + 1) % heads.len()];
        let mut when = vec![link(rng, "a", "z")];
        if rng.one_in(2) { when.push(side(rng, "a")); }
        rules.push(Rule { head, when, unless: vec![] });
        for _ in 0..1 + rng.below(more) {
            let mut when = match rng.below(6) {
                0 => vec![link(rng, "a", "y"), derived(rng, other, "y", "z")],
                1 => vec![derived(rng, other, "a", "y"), link(rng, "y", "z")],
                2 => vec![derived(rng, head, "a", "y"), derived(rng, other, "y", "z")],
                3 => vec![link(rng, "a", "z"), derived(rng, other, "z", "y")],
                4 => vec![derived(rng, other, "z", "a")],
                _ => vec![link(rng, "a", "y"), derived(rng, other, "y", "w"), derived(rng, head, "w", "z")],
            };
            for _ in 0..rng.below(4) { let names: &[&'static str] = if when.iter().any(|it| it.of == "y" || it.is == Is::Var("y")) { &["a", "z", "y"] } else { &["a", "z"] }; let of = rng.pick(names); when.push(side(rng, of)); }
            if rng.one_in(4) { when.push(link(rng, "a", "z")); }
            for at in (1..when.len()).rev() { let to = rng.below(at + 1); when.swap(at, to); }
            let mut unless = Vec::new();
            if rng.one_in(3) { let of = rng.pick(&["a", "z"]); unless.push(side(rng, of)); if unless[0].is == Is::Var("k") { unless[0].is = Is::Text(0); } }
            if rules[0].head == "d/n" && rng.one_in(2) { unless.push(derived(rng, "d/n", "a", "z")); }
            rules.push(Rule { head, when, unless });
        }
    }
    rules
}

fn change(changes: &mut Changes, the: &str, (of, is): &Pair, add: bool) -> Result<()> {
    let is = if textual(the) { Value::String(is.clone()) } else { Value::Entity(is.parse()?) };
    match add { true => changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many), false => changes.dissociate(the.parse()?, of.parse()?, is) }
    Ok(())
}
fn draw(rng: &mut Rng, things: usize) -> (&'static str, Pair) {
    let the = match rng.below(12) { 0..=3 => "g/link0", 4..=6 => "g/link1", 7..=8 => "g/kind", 9..=10 => "g/text", _ => "d/p" };
    let of = thing(rng.below(things));
    (the, (of, if the == "g/kind" { kind(rng.below(3)) } else if the == "g/text" { format!("text{}", rng.below(4)) } else { thing(rng.below(things)) }))
}
fn pairs(rows: &[ConceptConclusion]) -> Vec<Pair> {
    rows.iter().map(|row| (row.entity().to_string(), match row.source().value_of("v") { Some(Value::Entity(is)) => is.to_string(), other => format!("{other:?}") })).collect()
}

fn at(name: &str, or: u64) -> u64 { std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or) }

fn at_opt(name: &str) -> Option<usize> { std::env::var(name).ok().and_then(|it| it.parse().ok()) }

/// Reads by which a replica comes to hold a part of the index.
async fn hold(env: &Counting<Vol>, branch: &dialog_repository::Branch, seed: u64, part: usize, size: usize, begins: usize) -> Result<()> {
    let mut rng = Rng(seed * 31 + 7);
    let only = at_opt("ZPKIND");
    for _ in 0..part {
        let near = rng.below(begins.max(1)); let any = rng.below(size); let of = if rng.one_in(2) { near } else { any };
        let source = branch.query();
        let query = match only.unwrap_or_else(|| rng.below(6)) {
            0 => every("g/link0", Some(of), None)?, 1 => every("g/link0", None, Some(of))?, 2 => every("g/up", Some(near), None)?,
            3 => kinds(Some(of), None)?, 4 if rng.one_in(4) => kinds(None, Some(1))?, _ => every("d/p", Some(near), None)?,
        };
        source.select(query).perform(env).try_vec().await?;
    }
    Ok(())
}
fn kinds(of: Option<usize>, is: Option<usize>) -> Result<ConceptQuery> {
    let predicate = serde_json::from_value(json!({ "with": { "v": { "the": "g/kind", "as": "text:", "cardinality": "many" } } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), match of { Some(at) => Term::Constant(Value::Entity(thing(at).parse()?)), None => Term::var("this") });
    terms.insert("v".into(), match is { Some(at) => Term::Constant(Value::String(kind(at))), None => Term::var("v") });
    Ok(ConceptQuery { predicate, terms })
}

/// How the rules are read: one by one or side by side, in one order or the other, within how many rows.
const MODES: [(&str, bool, bool, usize); 7] = [("off", true, false, 16_384), ("on", false, false, 16_384), ("off-back", true, true, 16_384), ("on-back", false, true, 16_384), ("on-3", false, false, 3), ("on-40", false, false, 40), ("on-back-15", false, true, 15)];
fn mode(at: usize) { let (_, off, back, rows) = MODES[at]; ZB_OFF.store(off, Ordering::SeqCst); ZB_BACK.store(back, Ordering::SeqCst); ZB_ROWS.store(rows, Ordering::SeqCst); }

/// Answers: live and asked, over commits with retractions, each way.
#[tokio::test(flavor = "multi_thread")]
async fn zz_answers() -> Result<()> {
    let (mut all, mut bad) = (0, 0);
    for seed in at("ZFROM", 0)..at("ZTO", 20) {
        let mut rng = Rng(seed.wrapping_mul(7919) + 5);
        let things = rng.pick(&[4, 8, 14, 40]);
        let rules = program(&mut rng);
        let (session, peer) = test_session_with_peer().await;
        let repo = peer.space(unique_name("rec")).open().perform(&session).await?;
        let branch = repo.branch("main").open().perform(&session).await?;
        let mut world = World::new(); let mut changes = Changes::new();
        for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
        for _ in 0..things * rng.pick(&[2, 4, 6]) { let (the, pair) = draw(&mut rng, things); change(&mut changes, the, &pair, true)?; world.entry(the).or_default().insert(pair); }
        branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
        let mut live = Vec::new();
        for the in ["d/p", "d/q"] { for how in 0..MODES.len() { live.push((the, how, branch.subscribe(every(the, None, None)?), BTreeSet::new())); } }
        let (mut wrong, mut rows) = (0, 0);
        for turn in 0..4 {
            if turn > 0 {
                let mut changes = Changes::new();
                for _ in 0..rng.pick(&[1, 1, 2, 5]) {
                    let held: Vec<(&'static str, Pair)> = world.iter().flat_map(|(the, held)| held.iter().map(move |pair| (*the, pair.clone()))).collect();
                    if rng.one_in(2) && !held.is_empty() { let (the, pair) = held[rng.below(held.len())].clone(); change(&mut changes, the, &pair, false)?; world.get_mut(the).expect("held").remove(&pair); }
                    else { let (the, pair) = draw(&mut rng, things); change(&mut changes, the, &pair, true)?; world.entry(the).or_default().insert(pair); }
                }
                branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
            }
            let whole = fixpoint(&world, &rules);
            for (the, how, live, held) in &mut live {
                let expected = whole.get(*the).cloned().unwrap_or_default(); rows = rows.max(expected.len()); mode(*how);
                if let Some(delta) = live.poll(&session).await? { for gone in pairs(&delta.retracted) { held.remove(&gone); } held.extend(pairs(&delta.asserted)); }
                let asked = pairs(&branch.query().select(every(the, None, None)?).perform(&session).try_vec().await?);
                let count = asked.len(); let asked: BTreeSet<Pair> = asked.into_iter().collect(); all += 1;
                if *held != expected || asked != expected || count != expected.len() { wrong += 1; println!("ZR-WRONG {seed} {} turn {turn} {the}: live {} asked {count} for {}", MODES[*how].0, held.len(), expected.len()); }
            }
        }
        mode(0); bad += wrong;
        println!("ZR {seed} things={things} rules={} rows={rows} wrong={wrong} rounds={} over={}", rules.len(), ZB_ROUNDS.load(Ordering::SeqCst), ZB_OVER.load(Ordering::SeqCst));
    }
    println!("ZR-ALL {all} reads {bad} wrong");
    Ok(())
}

/// Round trips and blocks, cold or with a part held, each way.
#[tokio::test(flavor = "multi_thread")]
async fn zz_cold() -> Result<()> {
    'seeds: for seed in at("ZFROM", 0)..at("ZTO", 20) {
        let mut rng = Rng(seed.wrapping_mul(7919) + 5);
        let things = rng.pick(&[60, 150, 300]); let began = Instant::now();
        let rules = program(&mut rng);
        let mut changes = Changes::new();
        for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
        let few = rng.one_in(4); for at in 0..4000 { changes.associate("b/fill".parse()?, thing(at % things).parse()?, Value::String(format!("{at:0>200}")), Cardinality::Many); }
        for _ in 0..things * rng.pick(&[1, 1, 2]) { let (the, pair) = draw(&mut rng, things); if few && the == "d/p" && rng.below(things) > 20 { continue } change(&mut changes, the, &pair, true)?; }
        let mut first = changes.clone(); let up = Upstream::of(changes).await?;
        let seen = |the: &str| json!({ "with": { "v": { "the": the, "as": "entity:", "cardinality": "many" } } });
        let effect: InductiveRule = serde_json::from_value(json!({ "assert!": seen("log/seen"), "when": [{ "assert": seen("d/p"), "where": { "this": var("this"), "v": var("v") } }], "unless": [{ "assert": seen("log/seen"), "where": { "this": var("this"), "v": var("v") } }] }))?;
        effect.assert(&mut first); let saves = Upstream::of(first).await?;
        for part in [0, 3, 12] { for ahead in [true, false] { for op in ["all", "of", "poll", "save"] {
            if op == "save" && part > 0 { continue }
            let mut line = Vec::new();
            for how in 0..4 {
                let (env, branch) = if op == "save" { &saves } else { &up }.cold(ahead).await?;
                mode(0); if part > 0 { hold(&env, &branch, seed + part, part as usize, things, 40).await?; } env.reset(); mode(how);
                let trips = match op {
                    "poll" => { let mut live = branch.subscribe(every("d/p", None, None)?); let (done, trips) = env.rounds(Order::Together, live.poll(&env)).await; done?; trips }
                    "save" => { let mut changes = Changes::new(); change(&mut changes, "g/link0", &(thing(1), thing(2)), true)?; change(&mut changes, "g/link1", &(thing(2), thing(3)), true)?; let (done, trips) = env.rounds(Order::Together, branch.transaction().integrate(changes).commit().publish().perform(&env)).await; done?; trips }
                    _ => { let source = branch.query(); let (done, trips) = env.rounds(Order::Together, source.select(every("d/p", (op == "of").then_some(1), None)?).perform(&env).try_vec()).await; done?; trips }
                };
                mode(0); line.push(format!("{} trips={} blocks={}", MODES[how].0, trips.len(), trips.iter().sum::<usize>()));
            }
            println!("ZC {seed} rules={} part={part} {} {op} | {}", rules.len(), if ahead { "ahead" } else { "demand" }, line.join(" | "));
            if began.elapsed().as_secs() > 60 { println!("ZC-LEFT {seed} part={part} {op}"); continue 'seeds; }
        } } }
    }
    Ok(())
}

/// The same number derived as several types by rules side by side: which one answers.
#[tokio::test(flavor = "multi_thread")]
async fn zz_numbers() -> Result<()> {
    let kinds = [("natural:", Value::UnsignedInt(4)), ("integer:", Value::SignedInt(4)), ("float:", Value::Float(4.0))];
    let num = |the: &str, kind: &str, of: &str| json!({ "assert": { "with": { "v": { "the": the, "as": kind, "cardinality": "many" } } }, "where": { "this": var(of), "v": var("z") } });
    let head = |the: &str| json!([{ "attribute": { "the": the, "as": "number:", "cardinality": "many" }, "of": var("a"), "is": var("z") }]);
    let up = json!({ "assert": { "with": { "v": { "the": "g/up", "as": "entity:", "cardinality": "many" } } }, "where": { "this": var("a"), "v": var("y") } });
    for apart in [false, true] { for commits in [false, true] { for turn in 0..6 {
        let order: [usize; 3] = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]][turn];
        let (session, peer) = test_session_with_peer().await;
        let repo = peer.space(unique_name("num")).open().perform(&session).await?;
        let mut branch = repo.branch("main").open().perform(&session).await?;
        let mut changes = Changes::new(); let mut all = Vec::new();
        for (at, (kind, _)) in kinds.iter().enumerate() {
            // Through a derived relation for the first, where asked: it is read apart then.
            let from = if apart && at == 0 { all.push(json!({ "deduce": head("m/n"), "when": [num("m/r0", kind, "a")] })); "m/n".into() } else { format!("m/r{at}") };
            all.push(json!({ "deduce": head("d/c"), "when": [up.clone(), num(&from, "number:", "y"), num("d/c", "number:", "y")] }));
            all.push(json!({ "deduce": head("d/c"), "when": [num(&from, "number:", "a")] }));
        }
        for rule in &all { serde_json::from_value::<DeduceDescriptor>(rule.clone())?.compile()?.assert(&mut changes); }
        for one in 1..4 { changes.associate("g/up".parse()?, thing(one).parse()?, Value::Entity(thing(one - 1).parse()?), Cardinality::Many); }
        for at in order { for one in 0..4 { changes.associate(format!("m/r{at}").parse()?, thing(one).parse()?, kinds[at].1.clone(), Cardinality::Many); } if commits { branch.transaction().integrate(std::mem::take(&mut changes)).commit().publish().perform(&session).await?; branch.refresh(&session).await?; } }
        if !commits { branch.transaction().integrate(changes).commit().publish().perform(&session).await?; branch.refresh(&session).await?; }
        let mut line = Vec::new();
        for how in 0..MODES.len() { mode(how);
            let mut terms = Parameters::new(); terms.insert("this".into(), Term::var("this")); terms.insert("v".into(), Term::var("v"));
            let query = ConceptQuery { predicate: serde_json::from_value(json!({ "with": { "v": { "the": "d/c", "as": "number:", "cardinality": "many" } } }))?, terms };
            let mut rows: Vec<String> = branch.query().select(query).perform(&session).try_vec().await?.iter().map(|row| format!("{}={:?}", row.entity(), row.source().value_of("v").expect("a value"))).collect(); rows.sort(); line.push(rows.join(" "));
        }
        mode(0); let same = line.iter().all(|it| *it == line[0]);
        println!("ZN apart={apart} commits={commits} {order:?} {}", if same { format!("same: {}", line[0]) } else { format!("DIFFER {line:#?}") });
    } } }
    Ok(())
}

/// A reader that goes away after some trips: nothing is fetched after it.
#[tokio::test(flavor = "multi_thread")]
async fn zz_leave() -> Result<()> {
    for seed in at("ZFROM", 0)..at("ZTO", 10) {
        let mut rng = Rng(seed.wrapping_mul(7919) + 5); let things = 300; let rules = program(&mut rng); let mut changes = Changes::new();
        for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
        for _ in 0..things * 2 { let (the, pair) = draw(&mut rng, things); change(&mut changes, the, &pair, true)?; }
        let up = Upstream::of(changes).await?; let mut line = Vec::new();
        for how in [0, 1] { for wait in [1u64, 3, 8, 20] { let (env, branch) = up.cold(true).await?; mode(how);
            let source = branch.query();
            let done = tokio::time::timeout(std::time::Duration::from_millis(wait), source.select(every("d/p", None, None)?).perform(&env).try_vec()).await.is_ok();
            let left = env.fetched_blocks().0; tokio::time::sleep(std::time::Duration::from_millis(60)).await; let later = env.fetched_blocks().0;
            let again = branch.query().select(every("d/p", None, None)?).perform(&env).try_vec().await?.len();
            line.push(format!("{} {wait}ms done={done} fetched={left} later=+{} then rows={again}", MODES[how].0, later - left));
        } }
        mode(0); println!("ZV {seed} | {}", line.join(" | "));
    }
    Ok(())
}

/// Time and peak of rules that each derive much, by how much.
#[tokio::test(flavor = "multi_thread")]
async fn zz_much() -> Result<()> {
    let (rules, things) = (at("ZN", 20) as usize, at("ZSIZE", 3000) as usize);
    let (session, peer) = test_session_with_peer().await;
    let repo = peer.space(unique_name("much")).open().perform(&session).await?;
    let branch = repo.branch("main").open().perform(&session).await?;
    let mut changes = Changes::new(); let mut rng = Rng(3);
    let c = |the, of, is| Cond { the, of, is, concept: true }; let v = Is::Var;
    let mut all = vec![Rule { head: "d/p", when: vec![c("g/up", "a", v("z"))], unless: vec![] }];
    for at in 0..rules { all.push(Rule { head: "d/p", when: vec![c("d/p", "a", v("y")), c("g/up", "y", v("z"))], unless: vec![c("g/kind", "a", Is::Text(at))] }); }
    for rule in &all { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
    for one in 0..things { change(&mut changes, "g/up", &(thing(one), thing(one / 2)), true)?; change(&mut changes, "g/kind", &(thing(one), kind(rng.below(rules * 4))), true)?; }
    branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
    mode(at("ZMODE", 1) as usize); if at("ZLIMIT", 0) > 0 { ZB_ROWS.store(at("ZLIMIT", 0) as usize, Ordering::SeqCst); }
    let mut times = Vec::new(); let mut count = 0;
    for _ in 0..5 { let began = Instant::now(); count = branch.query().select(every("d/p", None, None)?).perform(&session).try_vec().await?.len(); times.push(began.elapsed().as_millis()); }
    let peak = std::fs::read_to_string("/proc/self/status")?.lines().find(|it| it.starts_with("VmHWM")).unwrap_or("").to_string();
    println!("ZH {} limit={} rules={rules} rows={count} ms={times:?} rounds={} over={} most={} {peak}", MODES[at("ZMODE", 1) as usize].0, ZB_ROWS.load(Ordering::SeqCst), ZB_ROUNDS.load(Ordering::SeqCst), ZB_OVER.load(Ordering::SeqCst), ZB_MOST.load(Ordering::SeqCst));
    Ok(())
}

/// Facts in three layers, of which one holds what another does too: each program live and asked, with rows kept and without.
#[tokio::test(flavor = "multi_thread")]
async fn zz_layers() -> Result<()> {
    for seed in at("ZFROM", 0)..at("ZTO", 20) { layered(seed).await?; }
    Ok(())
}
async fn layered(seed: u64) -> Result<()> {
    use dialog_repository::{LayerDeclaration, LayerType};
    let mut rng = Rng(seed.wrapping_mul(7919) + 77);
    let things = rng.pick(&[4, 8, 14, 40]);
    let rules = program(&mut rng);
    let (session, peer) = test_session_with_peer().await;
    let repo = peer.space(dialog_peer::helpers::unique_name("lay")).open().perform(&session).await?;
    let mut branch = repo.branch("main").open().perform(&session).await?;
    let layers: Vec<Entity> = vec!["memory:".parse()?, "memory:one".parse()?, "memory:two".parse()?];
    let mut declared = branch.transaction();
    for layer in &layers[1..] { declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch)); }
    let mut changes = Changes::new();
    for rule in &rules { serde_json::from_value::<DeduceDescriptor>(deduced(rule))?.compile()?.assert(&mut changes); }
    declared.integrate(changes).commit().publish().perform(&session).await?;
    let stack = branch.stack().perform(&session).await?;
    let mut worlds: Vec<World> = vec![World::new(), World::new(), World::new()];
    let mut live = Vec::new();
    for the in ["d/p", "d/q"] { for how in 0..MODES.len() { live.push((the, how, stack.subscribe(every(the, None, None)?), BTreeSet::new())); } }
    let (mut wrong, mut apart, mut rows) = (0, 0, 0);
    for turn in 0..5 {
        let mut each: Vec<Changes> = vec![Changes::new(), Changes::new(), Changes::new()];
        for _ in 0..if turn == 0 { things * rng.pick(&[2, 4, 6]) } else { rng.pick(&[1, 2, 5]) } {
            let layer = rng.below(3);
            let held: Vec<(&'static str, Pair)> = worlds[layer].iter().flat_map(|(the, held)| held.iter().map(move |pair| (*the, pair.clone()))).collect();
            if turn > 0 && rng.one_in(2) && !held.is_empty() { let (the, pair) = held[rng.below(held.len())].clone(); change(&mut each[layer], the, &pair, false)?; worlds[layer].get_mut(the).expect("held").remove(&pair); }
            else { let (the, pair) = draw(&mut rng, things); change(&mut each[layer], the, &pair, true)?; worlds[layer].entry(the).or_default().insert(pair); }
        }
        let mut written = stack.transaction();
        for (layer, changes) in layers.iter().zip(each) { written = written.assert(changes.at(layer.clone())); }
        written.commit().publish().perform(&session).await?;
        branch.refresh(&session).await?;
        let mut whole = World::new();
        for world in &worlds { for (the, held) in world { whole.entry(the).or_default().extend(held.iter().cloned()); } }
        let whole = fixpoint(&whole, &rules);
        let mut seen: BTreeMap<&str, BTreeSet<Pair>> = BTreeMap::new();
        for (the, off, live, held) in &mut live {
            let expected = whole.get(*the).cloned().unwrap_or_default();
            rows = rows.max(expected.len());
            mode(*off); let off = &(*off == 0);
            stack.settle(&session).await?; for delta in live.poll() {
                for gone in pairs(&delta.retracted) { held.remove(&gone); }
                held.extend(pairs(&delta.asserted));
            }
            let asked: BTreeSet<Pair> = pairs(&stack.query().select(every(the, None, None)?).perform(&session).try_vec().await?).into_iter().collect();
            if *off { seen.insert(the, asked.clone()); } else if seen[the] != asked { apart += 1; println!("ZL-APART {seed} turn {turn} {the}"); }
            if *held != asked || asked != expected { wrong += 1; println!("ZL-WRONG {seed} off={off} turn {turn} {the}: live {} asked {} for {}", held.len(), asked.len(), expected.len()); }
        }
    }
    ZB_OFF.store(false, Ordering::SeqCst);
    println!("ZL {seed} things={things} rows={rows} wrong={wrong} apart={apart}");
    Ok(())
}
